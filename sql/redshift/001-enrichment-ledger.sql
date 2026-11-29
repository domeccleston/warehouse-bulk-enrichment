-- Append-only enrichment ledger and latest-state projection views (Amazon Redshift).
--
-- Designed to be executed over the AWS Redshift Serverless Data API using
-- scoped IAM credentials (no VPC peering or static DB passwords required).

CREATE SCHEMA IF NOT EXISTS gtm;

CREATE TABLE IF NOT EXISTS gtm.enrichment_events (
  event_id           VARCHAR(64) NOT NULL,
  dedupe_key         VARCHAR(512) NOT NULL,
  entity_type        VARCHAR(32) NOT NULL,
  entity_key         VARCHAR(512) NOT NULL,
  crm_record_id      VARCHAR(128),
  provider           VARCHAR(64) NOT NULL,
  operation          VARCHAR(128) NOT NULL,
  requested_at       TIMESTAMPTZ,
  completed_at       TIMESTAMPTZ NOT NULL,
  outcome            VARCHAR(32) NOT NULL,
  normalized_payload SUPER,
  raw_payload        SUPER,
  source_run_id      VARCHAR(256) NOT NULL,
  schema_version     INTEGER NOT NULL DEFAULT 1,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT GETDATE()
)
DISTSTYLE AUTO
SORTKEY (entity_type, entity_key, completed_at);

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
  COALESCE(NULLIF(normalized_payload.canonical_domain::VARCHAR, ''), entity_key) AS canonical_domain,
  crm_record_id,
  completed_at AS enriched_at,
  normalized_payload.name::VARCHAR AS name,
  CASE
    WHEN IS_INTEGER(normalized_payload.employee_count)
      THEN normalized_payload.employee_count::INTEGER
    ELSE NULL
  END AS headcount,
  normalized_payload.employee_range::VARCHAR AS employee_range,
  normalized_payload.industry::VARCHAR AS industry,
  normalized_payload.description::VARCHAR AS description,
  normalized_payload.linkedin_url::VARCHAR AS linkedin_url,
  CASE
    WHEN IS_INTEGER(normalized_payload.founded)
      THEN normalized_payload.founded::INTEGER
    ELSE NULL
  END AS founded,
  normalized_payload.funding_stage::VARCHAR AS funding_stage,
  normalized_payload.total_funding::VARCHAR AS total_funding,
  normalized_payload.country::VARCHAR AS country,
  normalized_payload.city::VARCHAR AS city,
  normalized_payload.category::VARCHAR AS category,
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
  normalized_payload.job_title::VARCHAR AS job_title,
  normalized_payload.department::VARCHAR AS department,
  normalized_payload.seniority::VARCHAR AS seniority,
  normalized_payload.linkedin_url::VARCHAR AS linkedin_url,
  normalized_payload.city::VARCHAR AS city,
  normalized_payload.country::VARCHAR AS country,
  CASE
    WHEN IS_INTEGER(normalized_payload.tenure_months)
      THEN normalized_payload.tenure_months::INTEGER
    ELSE NULL
  END AS tenure_months,
  normalized_payload.employment_type::VARCHAR AS employment_type,
  normalized_payload
FROM ranked
WHERE recency_rank = 1;
