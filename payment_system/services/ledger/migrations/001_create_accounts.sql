-- Migration 001: Accounts table
-- Direction: UP

CREATE TABLE IF NOT EXISTS accounts (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  external_ref VARCHAR(128) UNIQUE NOT NULL,
  account_type VARCHAR(32) NOT NULL CHECK (account_type IN ('PERSONAL','BUSINESS','MERCHANT','FLOAT')),
  status       VARCHAR(32) NOT NULL DEFAULT 'ACTIVE'
                 CHECK (status IN ('ACTIVE','FROZEN','CLOSED','PENDING_KYC')),
  owner_id     UUID NOT NULL,
  currency     CHAR(3) NOT NULL,
  parent_id    UUID REFERENCES accounts(id),
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  metadata     JSONB NOT NULL DEFAULT '{}'::JSONB
);

CREATE INDEX IF NOT EXISTS idx_accounts_owner      ON accounts(owner_id);
CREATE INDEX IF NOT EXISTS idx_accounts_status     ON accounts(status);
CREATE INDEX IF NOT EXISTS idx_accounts_ext_ref    ON accounts(external_ref);
