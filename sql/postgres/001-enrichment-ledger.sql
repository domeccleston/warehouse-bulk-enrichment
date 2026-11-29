-- Append-only enrichment ledger and latest-state projection views (PostgreSQL).
--
-- Write to `gtm.enrichment_events` BEFORE projecting to your CRM so a CRM
-- retry never pays the enrichment API twice.

CREATE SCHEMA IF NOT EXISTS gtm;

CREATE TABLE IF NOT EXISTS gtm.enrichment_events (
  event_id           VARCHAR(64) PRIMARY KEY,
  dedupe_key         VARCHAR(512) NOT NULL,
  entity_type        VARCHAR(32) NOT NULL,
  entity_key         VARCHAR(512) NOT NULL,
  crm_record_id      VARCHAR(128),
  provider           VARCHAR(64) NOT NULL,
  operation          VARCHAR(128) NOT NULL,
  requested_at       TIMESTAMPTZ,
  completed_at       TIMESTAMPTZ NOT NULL,
  outcome            VARCHAR(32) NOT NULL,
  normalized_payload JSONB,
  raw_payload        JSONB,
  source_run_id      VARCHAR(256) NOT NULL,
  schema_version     INTEGER NOT NULL DEFAULT 1,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_enrichment_events_lookup
  ON gtm.enrichment_events (entity_type, entity_key, completed_at DESC);

CREATE OR REPLACE VIEW gtm.company_enrichment_current AS
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY entity_key
    ORDER BY completed_at DESC, created_at DESC, event_id DESC
  ) AS recency_rank
  FROM gtm.enrichment_events
  WHERE entity_type = 'company'
    AND provider = 'parallel'
    AND operation = 'company_profile'
    AND outcome IN ('completed', 'no_data')
)
SELECT
  event_id,
  entity_key AS domain,
  crm_record_id,
  completed_at AS enriched_at,
  normalized_payload->>'name' AS name,
  (normalized_payload->>'employee_count')::INTEGER AS headcount,
  normalized_payload->>'employee_range' AS employee_range,
  normalized_payload->>'industry' AS industry,
  normalized_payload->>'description' AS description,
  normalized_payload->>'linkedin_url' AS linkedin_url,
  (normalized_payload->>'founded')::INTEGER AS founded,
  normalized_payload->>'funding_stage' AS funding_stage,
  normalized_payload->>'total_funding' AS total_funding,
  normalized_payload->>'country' AS country,
  normalized_payload->>'city' AS city,
  normalized_payload->>'category' AS category,
  normalized_payload
FROM ranked
WHERE recency_rank = 1;

CREATE OR REPLACE VIEW gtm.person_enrichment_current AS
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY entity_key
    ORDER BY completed_at DESC, created_at DESC, event_id DESC
  ) AS recency_rank
  FROM gtm.enrichment_events
  WHERE entity_type = 'person'
    AND provider = 'parallel'
    AND operation = 'person_profile'
    AND outcome IN ('completed', 'no_data')
)
SELECT
  event_id,
  entity_key AS email,
  crm_record_id,
  completed_at AS enriched_at,
  normalized_payload->>'job_title' AS job_title,
  normalized_payload->>'department' AS department,
  normalized_payload->>'seniority' AS seniority,
  normalized_payload->>'linkedin_url' AS linkedin_url,
  normalized_payload->>'city' AS city,
  normalized_payload->>'country' AS country,
  (normalized_payload->>'tenure_months')::INTEGER AS tenure_months,
  normalized_payload->>'employment_type' AS employment_type,
  normalized_payload
FROM ranked
WHERE recency_rank = 1;
