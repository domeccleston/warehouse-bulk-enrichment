import { personalEmailWhereClause } from "../domain/email-domains";
import type { WarehouseDialect } from "../warehouse/types";

export const ENRICHMENT_DEFAULTS = {
  /** Skip re-enriching entities enriched more recently than this many days. */
  recencyTtlDays: 365,
  /** Stage 1: only enrich corporate domains with at least this many distinct users. */
  minUsersPerCompany: 2,
  /** Stage 2: only enrich people at companies with at least this many employees. */
  minCompanyHeadcountForPeople: 100,
  /** Parallel Task Group fan-out count. */
  parallelGroups: 5,
  /** Bounded concurrency for downstream CRM writes. */
  crmConcurrency: 5,
} as const;

export const PARALLEL_PROCESSOR_RATES_USD: Record<string, number> = {
  lite: 0.005,
  base: 0.01,
  core: 0.025,
};

/** Trigger.dev standard compute rate ($/second) for run-level cost visibility. */
export const TRIGGER_RATE_PER_SECOND_USD = 0.0000338;

function intervalFilter(column: string, days: number, dialect: WarehouseDialect): string {
  return dialect === "redshift"
    ? `(${column} IS NULL OR ${column} < CURRENT_DATE - ${days})`
    : `(${column} IS NULL OR ${column} < NOW() - INTERVAL '${days} days')`;
}

/**
 * Stage 1 Cohort SQL: corporate domains with >= N distinct users, ordered by
 * product activity, excluding domains enriched within the last `recencyTtlDays`.
 *
 * Customize `analytics.users` and `analytics.events` to match your own schema.
 */
export function buildCompanyCohortSql(options: {
  fetchLimit: number;
  force: boolean;
  dialect: WarehouseDialect;
}): string {
  const limit = Math.min(5_000, Math.max(1, Math.trunc(options.fetchLimit)));
  const recencyClause = options.force
    ? ""
    : `AND ${intervalFilter("ce.enriched_at", ENRICHMENT_DEFAULTS.recencyTtlDays, options.dialect)}`;

  return `
WITH multi_user_domains AS (
  SELECT
    LOWER(SPLIT_PART(u.email, '@', 2)) AS domain,
    COUNT(DISTINCT u.id) AS user_count
  FROM analytics.users u
  WHERE u.deleted_at IS NULL
    AND ${personalEmailWhereClause("u.email")}
  GROUP BY LOWER(SPLIT_PART(u.email, '@', 2))
  HAVING COUNT(DISTINCT u.id) >= ${ENRICHMENT_DEFAULTS.minUsersPerCompany}
)
SELECT
  m.domain,
  m.user_count
FROM multi_user_domains m
LEFT JOIN gtm.company_enrichment_current ce
  ON ce.domain = m.domain
WHERE 1 = 1
  ${recencyClause}
ORDER BY m.user_count DESC, m.domain ASC
LIMIT ${limit};
`.trim();
}

/**
 * Stage 2 Cohort SQL: users at already-enriched companies with headcount >= threshold,
 * excluding personal emails and anyone enriched within `recencyTtlDays`.
 */
export function buildPeopleCohortSql(options: {
  fetchLimit: number;
  force: boolean;
  dialect: WarehouseDialect;
  minHeadcount?: number;
}): string {
  const limit = Math.min(5_000, Math.max(1, Math.trunc(options.fetchLimit)));
  const minHeadcount =
    options.minHeadcount ?? ENRICHMENT_DEFAULTS.minCompanyHeadcountForPeople;
  const recencyClause = options.force
    ? ""
    : `AND ${intervalFilter("pe.enriched_at", ENRICHMENT_DEFAULTS.recencyTtlDays, options.dialect)}`;

  return `
SELECT
  LOWER(u.email) AS email,
  LOWER(SPLIT_PART(u.email, '@', 2)) AS domain,
  u.full_name,
  ce.name AS company
FROM analytics.users u
JOIN gtm.company_enrichment_current ce
  ON ce.domain = LOWER(SPLIT_PART(u.email, '@', 2))
LEFT JOIN gtm.person_enrichment_current pe
  ON pe.email = LOWER(u.email)
WHERE u.deleted_at IS NULL
  AND ${personalEmailWhereClause("u.email")}
  AND ce.headcount >= ${Math.trunc(minHeadcount)}
  ${recencyClause}
ORDER BY ce.headcount DESC, u.created_at DESC
LIMIT ${limit};
`.trim();
}
