"""
Fraud ML Pipeline — Apache Flink Streaming Job

Consumes payment events from Kafka, computes features per account,
runs XGBoost inference, and writes risk scores back to Kafka + Redis.

Architecture:
  payments.authorized topic → [Feature Engineering] → [Model Inference] → fraud.risk_scores topic
                                                                        → Redis risk score cache

Run with:
  flink run -py pipeline/flink_job.py -pyfiles pipeline/
"""

import json
import logging
import os
import pickle
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

# These imports require pyflink in the environment
# from pyflink.datastream import StreamExecutionEnvironment
# from pyflink.datastream.connectors.kafka import KafkaSource, KafkaSink
# from pyflink.common.serialization import SimpleStringSchema
# from pyflink.datastream.functions import MapFunction, KeyedProcessFunction
# from pyflink.common.typeinfo import Types

import redis
import xgboost as xgb
import numpy as np

logger = logging.getLogger(__name__)

# ── Configuration ──────────────────────────────────────────────────────────────
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
REDIS_ADDRS   = os.getenv("REDIS_ADDRS", "localhost:7001").split(",")
MODEL_PATH    = os.getenv("MODEL_PATH", "models/risk_model.pkl")

INPUT_TOPIC   = "payments.authorized"
OUTPUT_TOPIC  = "fraud.risk_scores"
CONSUMER_GROUP = "fraud-ml-pipeline"


@dataclass
class PaymentEvent:
    """Deserialized payment.authorized Kafka event."""
    event_id: str
    payment_id: str
    source_account_id: str
    dest_account_id: str
    amount: float
    currency: str
    initiated_at: str
    trace_id: str


@dataclass
class AccountFeatures:
    """Per-account feature vector maintained in Flink state."""
    account_id: str
    tx_count_1h: int = 0
    tx_count_7d: int = 0
    tx_count_30d: int = 0
    total_amount_1h: float = 0.0
    total_amount_7d: float = 0.0
    total_amount_30d: float = 0.0
    avg_amount: float = 0.0
    max_amount: float = 0.0
    unique_recipients_7d: int = 0
    last_tx_timestamp: Optional[str] = None
    # Time-of-day encoding
    hour_of_day: int = 0
    day_of_week: int = 0


@dataclass
class RiskScore:
    """Output of the ML inference step."""
    payment_id: str
    account_id: str
    score: float            # 0.0 (low risk) to 1.0 (high risk)
    model_version: str
    flags: list = field(default_factory=list)
    scored_at: str = ""


class FeatureEngineer:
    """
    Computes features for a payment event.
    In a Flink job, this would be a KeyedProcessFunction with managed state.
    Here it's a plain class to illustrate the feature logic.
    """

    def compute(self, event: PaymentEvent, history: AccountFeatures) -> np.ndarray:
        """
        Returns a feature vector for XGBoost inference.
        Feature order must match the training schema exactly.
        """
        try:
            initiated = datetime.fromisoformat(event.initiated_at)
        except (ValueError, AttributeError):
            initiated = datetime.utcnow()

        # Velocity features
        f_tx_count_1h     = history.tx_count_1h
        f_tx_count_7d     = history.tx_count_7d
        f_amount_1h       = history.total_amount_1h
        f_amount_7d       = history.total_amount_7d

        # Amount features
        f_amount          = event.amount
        f_amount_vs_avg   = event.amount / (history.avg_amount + 1e-9)  # ratio vs historical avg
        f_amount_vs_max   = event.amount / (history.max_amount + 1e-9)

        # Network features
        f_unique_dest_7d  = history.unique_recipients_7d

        # Temporal features
        f_hour            = initiated.hour
        f_day_of_week     = initiated.weekday()
        f_is_weekend      = 1 if f_day_of_week >= 5 else 0
        f_is_night        = 1 if f_hour < 6 or f_hour >= 22 else 0

        return np.array([[
            f_tx_count_1h,
            f_tx_count_7d,
            f_amount_1h,
            f_amount_7d,
            f_amount,
            f_amount_vs_avg,
            f_amount_vs_max,
            f_unique_dest_7d,
            f_hour,
            f_day_of_week,
            f_is_weekend,
            f_is_night,
        ]], dtype=np.float32)


class ModelInference:
    """Wraps the XGBoost model for inference."""

    def __init__(self, model_path: str):
        self.model_version = "unknown"
        try:
            with open(model_path, "rb") as f:
                bundle = pickle.load(f)
                self.model: xgb.XGBClassifier = bundle["model"]
                self.model_version: str = bundle.get("version", "v1.0.0")
                self.threshold_block: float = bundle.get("threshold_block", 0.95)
                self.threshold_review: float = bundle.get("threshold_review", 0.70)
            logger.info("Model loaded", extra={"version": self.model_version, "path": model_path})
        except FileNotFoundError:
            logger.warning("Model file not found at %s — using random scores (dev mode)", model_path)
            self.model = None

    def predict(self, features: np.ndarray) -> float:
        """Returns a risk score between 0.0 and 1.0."""
        if self.model is None:
            # Dev mode: return a low score so payments are not blocked
            return 0.05

        proba = self.model.predict_proba(features)[0]
        # proba[1] = probability of fraud class
        return float(proba[1])

    def get_flags(self, score: float) -> list:
        flags = []
        if score >= self.threshold_block:
            flags.append("ML_HIGH_RISK")
        elif score >= self.threshold_review:
            flags.append("ML_ELEVATED_RISK")
        return flags


class RiskScorePublisher:
    """Writes risk scores to Kafka and Redis."""

    def __init__(self, redis_client: redis.RedisCluster):
        self.redis = redis_client

    def write_to_redis(self, score: RiskScore) -> None:
        """Update the Redis risk cache so the synchronous rules engine sees the latest score."""
        key = f"fraud:risk:{score.account_id}"
        self.redis.hset(key, mapping={
            "score":      f"{score.score:.4f}",
            "model_ver":  score.model_version,
            "scored_at":  score.scored_at,
            "flags":      ",".join(score.flags),
        })
        self.redis.expire(key, 3600)  # 1-hour TTL; refreshed on every payment


def process_event(event_json: str, engineer: FeatureEngineer, inference: ModelInference,
                  publisher: RiskScorePublisher) -> Optional[RiskScore]:
    """
    Process a single payment event: engineer features, run inference, publish score.
    In a Flink job this would be inside a ProcessFunction.process() call.
    """
    try:
        raw = json.loads(event_json)
        event = PaymentEvent(
            event_id=raw.get("event_id", ""),
            payment_id=raw.get("payment_id", ""),
            source_account_id=raw.get("source_account_id", ""),
            dest_account_id=raw.get("dest_account_id", ""),
            amount=float(raw.get("amount", 0)),
            currency=raw.get("currency", "USD"),
            initiated_at=raw.get("initiated_at", ""),
            trace_id=raw.get("trace_id", ""),
        )
    except (json.JSONDecodeError, KeyError, ValueError) as e:
        logger.error("Failed to deserialize payment event: %s", e)
        return None

    # In Flink: retrieve managed state for this account (keyed by source_account_id)
    # Here we use a default for illustration
    history = AccountFeatures(account_id=event.source_account_id)

    features = engineer.compute(event, history)
    raw_score = inference.predict(features)
    flags = inference.get_flags(raw_score)

    score = RiskScore(
        payment_id=event.payment_id,
        account_id=event.source_account_id,
        score=raw_score,
        model_version=inference.model_version,
        flags=flags,
        scored_at=datetime.utcnow().isoformat(),
    )

    # Write to Redis cache (synchronous rules engine reads this on next payment)
    publisher.write_to_redis(score)

    return score


# ── Entry point ────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    redis_client = redis.RedisCluster(
        startup_nodes=[{"host": addr.split(":")[0], "port": int(addr.split(":")[1])} for addr in REDIS_ADDRS],
        decode_responses=True,
    )

    engineer  = FeatureEngineer()
    inference = ModelInference(MODEL_PATH)
    publisher = RiskScorePublisher(redis_client)

    # In production: this is a Flink DataStream job
    # The Flink job would:
    #   1. Create StreamExecutionEnvironment
    #   2. Add KafkaSource for payments.authorized
    #   3. keyBy(source_account_id) for stateful per-account processing
    #   4. Map through process_event()
    #   5. Add KafkaSink for fraud.risk_scores
    #   6. env.execute("fraud-ml-pipeline")

    logger.info("Fraud ML pipeline ready. In production: submit as a Flink job.")
    logger.info("Kafka: %s | Redis: %s | Model: %s", KAFKA_BROKERS, REDIS_ADDRS, MODEL_PATH)
