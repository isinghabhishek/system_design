-- Migration 005: Transactional outbox for Kafka publishing
-- Direction: UP
-- The relay process polls this table and publishes to Kafka, then marks rows published.
-- This guarantees the DB and Kafka are always in sync — no silent inconsistencies.

CREATE TABLE IF NOT EXISTS outbox (
  id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  topic         VARCHAR(128) NOT NULL,
  partition_key VARCHAR(256) NOT NULL,  -- usually account_id; controls Kafka partition
  event_type    VARCHAR(128) NOT NULL,
  payload       JSONB NOT NULL,
  published     BOOLEAN NOT NULL DEFAULT false,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at  TIMESTAMPTZ,
  retry_count   INT NOT NULL DEFAULT 0
);

-- The relay uses this index to efficiently find unpublished rows
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
  ON outbox(published, created_at ASC)
  WHERE published = false;
