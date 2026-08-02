-- Migration 002: Account balances materialized cache
-- Direction: UP
-- NOTE: This is NOT the source of truth. Source of truth is ledger_entries.
--       This table is updated atomically in the same transaction as ledger_entries writes.

CREATE TABLE IF NOT EXISTS account_balances (
  account_id         UUID PRIMARY KEY REFERENCES accounts(id),
  available_balance  NUMERIC(20,6) NOT NULL DEFAULT 0
                       CHECK (available_balance >= 0),
  reserved_balance   NUMERIC(20,6) NOT NULL DEFAULT 0
                       CHECK (reserved_balance >= 0),
  currency           CHAR(3) NOT NULL,
  version            BIGINT NOT NULL DEFAULT 0,
  last_entry_id      UUID,
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Invariant: total_balance = available + reserved (enforced by application; checked by reconciliation)
