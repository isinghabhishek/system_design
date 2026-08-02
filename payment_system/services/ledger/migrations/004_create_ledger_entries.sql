-- Migration 004: Ledger entries — the financial source of truth
-- Direction: UP
-- IMPORTANT: Rows in this table are NEVER updated or deleted. Append-only.

CREATE TABLE IF NOT EXISTS ledger_entries (
  id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  payment_id    UUID NOT NULL REFERENCES payments(id),
  account_id    UUID NOT NULL REFERENCES accounts(id),
  entry_type    VARCHAR(16) NOT NULL
                  CHECK (entry_type IN ('DEBIT','CREDIT','RESERVE','RELEASE')),
  amount        NUMERIC(20,6) NOT NULL CHECK (amount > 0),
  currency      CHAR(3) NOT NULL,
  balance_after NUMERIC(20,6) NOT NULL, -- snapshot of balance after this entry (for audit)
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  entry_seq     BIGINT NOT NULL         -- monotonically increasing per account
) PARTITION BY HASH (account_id);

-- Partitions (256 in production; 4 here for local dev)
-- Co-located with payments partitions by hashing on account_id
CREATE TABLE ledger_entries_p0 PARTITION OF ledger_entries FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE ledger_entries_p1 PARTITION OF ledger_entries FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE ledger_entries_p2 PARTITION OF ledger_entries FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE ledger_entries_p3 PARTITION OF ledger_entries FOR VALUES WITH (MODULUS 4, REMAINDER 3);

CREATE INDEX IF NOT EXISTS idx_ledger_account_time ON ledger_entries(account_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ledger_payment       ON ledger_entries(payment_id);
CREATE INDEX IF NOT EXISTS idx_ledger_seq           ON ledger_entries(account_id, entry_seq);

-- Double-entry invariant (run by reconciliation; not a DB constraint due to cross-account scope):
-- SELECT SUM(CASE WHEN entry_type='DEBIT'  THEN amount ELSE 0 END)
--      - SUM(CASE WHEN entry_type='CREDIT' THEN amount ELSE 0 END) AS imbalance
-- FROM ledger_entries WHERE currency = 'USD';
-- Expected result: 0.000000
