-- Append-only account score history & latest-score projection view (PostgreSQL).
--
-- Write score snapshots here BEFORE projecting to your CRM so downstream BI
-- gets full history and CRM writes only fire when a score actually changes.

CREATE TABLE IF NOT EXISTS gtm.company_score_snapshots (
  event_id          VARCHAR(64) PRIMARY KEY,
  snapshot_id       VARCHAR(256) NOT NULL,
  domain            VARCHAR(253) NOT NULL,
  fit_score         NUMERIC(5,1) NOT NULL,
  fit_grade         VARCHAR(8) NOT NULL,
  engagement_score  NUMERIC(5,1) NOT NULL,
  engagement_grade  VARCHAR(8) NOT NULL,
  final_score       NUMERIC(5,1) NOT NULL,
  final_grade       VARCHAR(8) NOT NULL,
  score_breakdown   JSONB,
  scored_at         TIMESTAMPTZ NOT NULL,
  source_run_id     VARCHAR(256),
  created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE gtm.company_score_snapshots
  ADD COLUMN IF NOT EXISTS score_breakdown JSONB;

CREATE INDEX IF NOT EXISTS idx_company_score_snapshots_lookup
  ON gtm.company_score_snapshots (domain, scored_at DESC);

CREATE OR REPLACE VIEW gtm.company_scores_current AS
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY domain
    ORDER BY scored_at DESC, created_at DESC, event_id DESC
  ) AS recency_rank
  FROM gtm.company_score_snapshots
)
SELECT
  event_id,
  snapshot_id,
  domain,
  fit_score,
  fit_grade,
  engagement_score,
  engagement_grade,
  final_score,
  final_grade,
  score_breakdown,
  scored_at,
  source_run_id
FROM ranked
WHERE recency_rank = 1;
