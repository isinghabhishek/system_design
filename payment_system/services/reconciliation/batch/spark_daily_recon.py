"""
Daily Reconciliation Job — Apache Spark

Runs once per day (via Kubernetes CronJob) to:
  1. Compare the internal ledger against external bank settlement statements
  2. Verify the double-entry invariant: SUM(DEBITS) == SUM(CREDITS)
  3. Find orphaned reservations older than 24h
  4. Output a reconciliation report to S3 + push metrics to Prometheus pushgateway

Submit with:
  spark-submit --master k8s://... --deploy-mode cluster spark_daily_recon.py
"""

import os
import sys
import logging
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType, TimestampType
)

logger = logging.getLogger(__name__)

# ── Configuration ──────────────────────────────────────────────────────────────
DB_URL             = os.getenv("DB_URL", "jdbc:postgresql://cockroachdb:26257/payments")
DB_USER            = os.getenv("DB_USER", "root")
DB_PASSWORD        = os.getenv("DB_PASSWORD", "")
S3_OUTPUT_PATH     = os.getenv("S3_OUTPUT_PATH", "s3://payments-reconciliation/reports")
PUSHGATEWAY_URL    = os.getenv("PUSHGATEWAY_URL", "http://prometheus-pushgateway:9091")
RECON_DATE         = os.getenv("RECON_DATE", (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d"))


@dataclass
class ReconSummary:
    recon_date: str
    total_debits: float
    total_credits: float
    imbalance: float
    matched_count: int
    unmatched_internal: int   # in ledger but not in bank statement
    unmatched_external: int   # in bank statement but not in ledger
    orphaned_reserves: int
    run_at: str


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName(f"payments-daily-recon-{RECON_DATE}")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )


def load_ledger_entries(spark: SparkSession, recon_date: str) -> DataFrame:
    """Load ledger entries for the reconciliation date from CockroachDB."""
    return (
        spark.read
        .format("jdbc")
        .option("url", DB_URL)
        .option("user", DB_USER)
        .option("password", DB_PASSWORD)
        .option("dbtable", f"""(
            SELECT
                le.id,
                le.payment_id,
                le.account_id,
                le.entry_type,
                le.amount,
                le.currency,
                le.created_at
            FROM ledger_entries le
            WHERE le.created_at::date = '{recon_date}'
              AND le.entry_type IN ('DEBIT', 'CREDIT')
        ) AS ledger_entries_{recon_date.replace('-', '_')}""")
        .option("driver", "org.postgresql.Driver")
        .option("numPartitions", "32")      # parallel reads across shard ranges
        .option("partitionColumn", "id")
        .option("lowerBound", "0")
        .option("upperBound", "9999999")
        .load()
    )


def load_bank_statements(spark: SparkSession, recon_date: str) -> DataFrame:
    """
    Load external bank settlement statements.
    In production: files arrive from banks via SFTP, dropped into S3/GCS.
    Format: CSV or ISO 20022 XML (parsed to CSV by a pre-processing step).
    """
    statement_path = f"{S3_OUTPUT_PATH}/statements/{recon_date}/*.csv"

    schema = StructType([
        StructField("network_ref",    StringType(),  True),
        StructField("payment_id",     StringType(),  True),
        StructField("amount",         DecimalType(20, 6), True),
        StructField("currency",       StringType(),  True),
        StructField("settled_at",     TimestampType(), True),
        StructField("direction",      StringType(),  True),  # DEBIT or CREDIT
        StructField("bank_code",      StringType(),  True),
    ])

    return (
        spark.read
        .schema(schema)
        .option("header", "true")
        .csv(statement_path)
    )


def check_double_entry_invariant(ledger_df: DataFrame, currency: str = "USD") -> dict:
    """
    Verify that SUM(all DEBITs) == SUM(all CREDITs) for a given currency.
    Any non-zero imbalance indicates a data integrity problem.
    """
    result = (
        ledger_df
        .filter(F.col("currency") == currency)
        .agg(
            F.sum(F.when(F.col("entry_type") == "DEBIT",  F.col("amount")).otherwise(0)).alias("total_debits"),
            F.sum(F.when(F.col("entry_type") == "CREDIT", F.col("amount")).otherwise(0)).alias("total_credits"),
        )
        .collect()[0]
    )

    imbalance = float(result["total_debits"]) - float(result["total_credits"])
    return {
        "total_debits":  float(result["total_debits"]),
        "total_credits": float(result["total_credits"]),
        "imbalance":     imbalance,
        "currency":      currency,
        "invariant_ok":  abs(imbalance) < 0.000001,  # float tolerance
    }


def reconcile_against_statements(ledger_df: DataFrame, statements_df: DataFrame) -> dict:
    """
    Find payments that are in the internal ledger but missing from the bank statement
    (potential settlement failure) and vice versa (unexpected bank charges).
    """
    # Normalize: one row per payment in each source
    internal = (
        ledger_df
        .filter(F.col("entry_type") == "DEBIT")
        .select(
            F.col("payment_id"),
            F.col("amount").alias("internal_amount"),
            F.col("currency"),
        )
    )

    external = (
        statements_df
        .select(
            F.col("payment_id"),
            F.col("amount").alias("external_amount"),
            F.col("currency"),
        )
        .filter(F.col("payment_id").isNotNull())
    )

    # Full outer join to find mismatches
    joined = internal.join(external, on=["payment_id", "currency"], how="full_outer")

    unmatched_internal = joined.filter(F.col("external_amount").isNull())
    unmatched_external = joined.filter(F.col("internal_amount").isNull())

    return {
        "matched_count":       joined.filter(F.col("internal_amount").isNotNull() & F.col("external_amount").isNotNull()).count(),
        "unmatched_internal":  unmatched_internal.count(),
        "unmatched_external":  unmatched_external.count(),
        "unmatched_internal_df": unmatched_internal,
        "unmatched_external_df": unmatched_external,
    }


def find_orphaned_reserves(spark: SparkSession) -> int:
    """
    Find RESERVE entries older than 24h that have no corresponding SETTLE or RELEASE.
    These represent stuck sagas that need manual investigation.
    """
    cutoff = datetime.now(timezone.utc) - timedelta(hours=24)

    orphans_df = (
        spark.read.format("jdbc")
        .option("url", DB_URL)
        .option("user", DB_USER)
        .option("dbtable", f"""(
            SELECT r.payment_id, r.account_id, r.amount, r.currency, r.created_at
            FROM ledger_entries r
            WHERE r.entry_type = 'RESERVE'
              AND r.created_at < '{cutoff.isoformat()}'
              AND NOT EXISTS (
                SELECT 1 FROM ledger_entries s
                WHERE s.payment_id = r.payment_id
                  AND s.entry_type IN ('DEBIT','RELEASE')
              )
        ) AS orphaned_reserves""")
        .load()
    )

    count = orphans_df.count()
    if count > 0:
        logger.error("ALERT: Found %d orphaned reservations!", count)
        # Write to S3 for investigation
        orphans_df.write.mode("overwrite").parquet(
            f"{S3_OUTPUT_PATH}/orphaned_reserves/{RECON_DATE}/"
        )

    return count


def write_report(spark: SparkSession, summary: ReconSummary, unmatched_internal: DataFrame, unmatched_external: DataFrame) -> None:
    """Write the reconciliation report to S3 as Parquet."""
    report_path = f"{S3_OUTPUT_PATH}/reports/{RECON_DATE}/"

    summary_data = spark.createDataFrame([summary.__dict__])
    summary_data.write.mode("overwrite").json(f"{report_path}summary/")

    if unmatched_internal.count() > 0:
        unmatched_internal.write.mode("overwrite").parquet(f"{report_path}unmatched_internal/")

    if unmatched_external.count() > 0:
        unmatched_external.write.mode("overwrite").parquet(f"{report_path}unmatched_external/")

    logger.info("Reconciliation report written to %s", report_path)


def push_metrics(summary: ReconSummary) -> None:
    """Push summary metrics to Prometheus pushgateway for alerting."""
    try:
        from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

        registry = CollectorRegistry()
        labels = {"recon_date": summary.recon_date}

        Gauge("recon_imbalance",          "Ledger double-entry imbalance", registry=registry).set(summary.imbalance)
        Gauge("recon_unmatched_internal", "Unmatched internal payments",   registry=registry).set(summary.unmatched_internal)
        Gauge("recon_unmatched_external", "Unmatched external payments",   registry=registry).set(summary.unmatched_external)
        Gauge("recon_orphaned_reserves",  "Orphaned fund reservations",    registry=registry).set(summary.orphaned_reserves)

        push_to_gateway(PUSHGATEWAY_URL, job="daily-recon", registry=registry)
        logger.info("Metrics pushed to Prometheus pushgateway")
    except Exception as e:
        logger.warning("Failed to push metrics: %s", e)


# ── Main ───────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    logger.info("Starting daily reconciliation for %s", RECON_DATE)

    spark = create_spark_session()

    try:
        ledger_df     = load_ledger_entries(spark, RECON_DATE)
        statements_df = load_bank_statements(spark, RECON_DATE)

        invariant     = check_double_entry_invariant(ledger_df)
        recon_result  = reconcile_against_statements(ledger_df, statements_df)
        orphaned      = find_orphaned_reserves(spark)

        if not invariant["invariant_ok"]:
            logger.critical("CRITICAL: Double-entry invariant VIOLATED! Imbalance: %s %s",
                            invariant["imbalance"], invariant["currency"])

        summary = ReconSummary(
            recon_date=RECON_DATE,
            total_debits=invariant["total_debits"],
            total_credits=invariant["total_credits"],
            imbalance=invariant["imbalance"],
            matched_count=recon_result["matched_count"],
            unmatched_internal=recon_result["unmatched_internal"],
            unmatched_external=recon_result["unmatched_external"],
            orphaned_reserves=orphaned,
            run_at=datetime.utcnow().isoformat(),
        )

        write_report(spark, summary, recon_result["unmatched_internal_df"], recon_result["unmatched_external_df"])
        push_metrics(summary)

        logger.info("Reconciliation complete: %s", summary)

        # Exit non-zero if any issues found — triggers Kubernetes job failure alert
        if summary.imbalance != 0 or summary.unmatched_internal > 0 or summary.orphaned_reserves > 0:
            logger.error("Reconciliation found issues — see report at %s", S3_OUTPUT_PATH)
            sys.exit(1)

    finally:
        spark.stop()
