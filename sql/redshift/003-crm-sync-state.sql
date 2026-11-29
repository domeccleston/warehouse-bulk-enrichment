-- CRM projection state ledger (Amazon Redshift).
--
-- Tracks whether the latest enrichment or score event in the warehouse ledger
-- has been projected to a downstream CRM so failed CRM writes replay from the
-- warehouse ledger at $0.00 additional Parallel spend.

CREATE TABLE IF NOT EXISTS gtm.crm_sync_state (
  sync_key         VARCHAR(64) NOT NULL,
  entity_type      VARCHAR(32) NOT NULL,
  entity_key       VARCHAR(512) NOT NULL,
  target_crm       VARCHAR(64) NOT NULL,
  source_event_id  VARCHAR(64) NOT NULL,
  status           VARCHAR(32) NOT NULL,
  crm_record_id    VARCHAR(128),
  attempts         INTEGER NOT NULL DEFAULT 1,
  last_error       VARCHAR(2000),
  synced_at        TIMESTAMPTZ,
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT GETDATE()
)
DISTSTYLE AUTO
SORTKEY (target_crm, entity_type, source_event_id);
