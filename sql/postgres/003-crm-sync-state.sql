-- CRM projection state ledger (PostgreSQL).
--
-- Tracks whether the latest enrichment or score event in the warehouse ledger
-- has been projected to a downstream CRM. Decoupling projection state from
-- `gtm.enrichment_events` guarantees that a failed CRM write replays from the
-- warehouse ledger on the next run at $0.00 additional Parallel spend.

CREATE TABLE IF NOT EXISTS gtm.crm_sync_state (
  sync_key         VARCHAR(64) PRIMARY KEY,
  entity_type      VARCHAR(32) NOT NULL,
  entity_key       VARCHAR(512) NOT NULL,
  target_crm       VARCHAR(64) NOT NULL,
  source_event_id  VARCHAR(64) NOT NULL,
  status           VARCHAR(32) NOT NULL,
  crm_record_id    VARCHAR(128),
  attempts         INTEGER NOT NULL DEFAULT 1,
  last_error       VARCHAR(2000),
  synced_at        TIMESTAMPTZ,
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_crm_sync_state_lookup
  ON gtm.crm_sync_state (target_crm, entity_type, source_event_id);

CREATE INDEX IF NOT EXISTS idx_crm_sync_state_entity
  ON gtm.crm_sync_state (target_crm, entity_type, entity_key, status);
