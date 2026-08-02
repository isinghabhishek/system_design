-- Migration 003: Payments table (saga state log)
-- Direction: UP

CREATE TABLE IF NOT EXISTS payments (
  id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  idempotency_key   VARCHAR(256) NOT NULL,
  status            VARCHAR(32) NOT NULL DEFAULT 'INITIATED'
                      CHECK (status IN (
                        'INITIATED','VALIDATING','AUTHORIZED','FUNDS_RESERVED',
                        'SETTLING','SETTLED','FAILED','DECLINED','REVERSED','REFUNDED'
                      )),
  payment_type      VARCHAR(32) NOT NULL DEFAULT 'TRANSFER'
                      CHECK (payment_type IN ('TRANSFER','PAYMENT','REVERSAL','REFUND')),
  source_account_id UUID NOT NULL REFERENCES accounts(id),
  dest_account_id   UUID NOT NULL REFERENCES accounts(id),
  amount            NUMERIC(20,6) NOT NULL CHECK (amount > 0),
  currency          CHAR(3) NOT NULL,
  fx_rate           NUMERIC(20,10),
  source_amount     NUMERIC(20,6),
  source_currency   CHAR(3),
  description       VARCHAR(512),
  reference_id      UUID REFERENCES payments(id),
  initiated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  authorized_at     TIMESTAMPTZ,
  settled_at        TIMESTAMPTZ,
  failed_at         TIMESTAMPTZ,
  failure_reason    VARCHAR(512),
  risk_score        NUMERIC(5,4) CHECK (risk_score BETWEEN 0 AND 1),
  metadata          JSONB NOT NULL DEFAULT '{}'::JSONB
) PARTITION BY HASH (source_account_id);

-- Partitions (256 in production; 4 here for local dev)
CREATE TABLE payments_p0 PARTITION OF payments FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE payments_p1 PARTITION OF payments FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE payments_p2 PARTITION OF payments FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE payments_p3 PARTITION OF payments FOR VALUES WITH (MODULUS 4, REMAINDER 3);

CREATE UNIQUE INDEX IF NOT EXISTS idx_payments_idempotency ON payments(idempotency_key);
CREATE INDEX IF NOT EXISTS idx_payments_source   ON payments(source_account_id, initiated_at DESC);
CREATE INDEX IF NOT EXISTS idx_payments_dest     ON payments(dest_account_id, initiated_at DESC);
CREATE INDEX IF NOT EXISTS idx_payments_status   ON payments(status);
