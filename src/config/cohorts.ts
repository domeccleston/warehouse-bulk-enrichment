import {
  canonicalDomainSqlExpr,
  personalEmailWhereClause,
} from "../domain/email-domains";
import type { WarehouseDialect } from "../warehouse/types";
import { SCORING_CONFIG } from "./scoring";

export const ENRICHMENT_DEFAULTS = {
  /** Skip re-enriching entities enriched more recently than this many days. */
  recencyTtlDays: 365,
  /** Cooldown before retrying entities whose last enrichment failed (prevents daily re-billing). */
  failedCooldownDays: 14,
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

function daysAgoExpr(days: number, dialect: WarehouseDialect): string {
  return dialect === "redshift"
    ? `CURRENT_DATE - ${days}`
    : `NOW() - INTERVAL '${days} days'`;
}

function intervalFilter(column: string, days: number, dialect: WarehouseDialect): string {
  return `(${column} IS NULL OR ${column} < ${daysAgoExpr(days, dialect)})`;
}

function recentFailureExclusion(
  entityType: "company" | "person",
  keyExpr: string,
  dialect: WarehouseDialect
): string {
  return `NOT EXISTS (
    SELECT 1
    FROM gtm.enrichment_events fe
    WHERE fe.entity_type = '${entityType}'
      AND fe.entity_key = ${keyExpr}
      AND fe.provider = 'parallel'
      AND fe.outcome = 'failed'
      AND fe.completed_at >= ${daysAgoExpr(ENRICHMENT_DEFAULTS.failedCooldownDays, dialect)}
  )`;
}

/**
 * Stage 1 Cohort SQL: corporate domains with >= N distinct users, ordered by
 * distinct user count (`user_count DESC, domain ASC`), excluding domains
 * enriched within `recencyTtlDays` or failed within `failedCooldownDays`.
 *
 * Customize `analytics.users` (or join `analytics.events` if you want to
 * prioritize by recent product activity) to match your own schema.
 */
export function buildCompanyCohortSql(options: {
  fetchLimit: number;
  force: boolean;
  dialect: WarehouseDialect;
}): string {
  const limit = Math.min(5_000, Math.max(1, Math.trunc(options.fetchLimit)));
  const recencyClause = options.force
    ? ""
    : `AND ${intervalFilter("ce.enriched_at", ENRICHMENT_DEFAULTS.recencyTtlDays, options.dialect)}
  AND ${recentFailureExclusion("company", "m.domain", options.dialect)}`;

  const domainExpr = canonicalDomainSqlExpr("u.email");

  return `
WITH multi_user_domains AS (
  SELECT
    ${domainExpr} AS domain,
    COUNT(DISTINCT u.id) AS user_count
  FROM analytics.users u
  WHERE u.deleted_at IS NULL
    AND ${personalEmailWhereClause("u.email")}
  GROUP BY ${domainExpr}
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
 * excluding personal/disposable/academic emails, anyone enriched within
 * `recencyTtlDays`, and anyone whose last enrichment failed within `failedCooldownDays`.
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
  const domainExpr = canonicalDomainSqlExpr("u.email");
  const recencyClause = options.force
    ? ""
    : `AND ${intervalFilter("pe.enriched_at", ENRICHMENT_DEFAULTS.recencyTtlDays, options.dialect)}
  AND ${recentFailureExclusion("person", "TRIM(LOWER(u.email))", options.dialect)}`;

  return `
SELECT
  TRIM(LOWER(u.email)) AS email,
  ${domainExpr} AS domain,
  u.full_name,
  ce.name AS company
FROM analytics.users u
JOIN gtm.company_enrichment_current ce
  ON ce.domain = ${domainExpr}
LEFT JOIN gtm.person_enrichment_current pe
  ON pe.email = TRIM(LOWER(u.email))
WHERE u.deleted_at IS NULL
  AND ${personalEmailWhereClause("u.email")}
  AND ce.headcount >= ${Math.trunc(minHeadcount)}
  ${recencyClause}
ORDER BY ce.headcount DESC, u.created_at DESC
LIMIT ${limit};
`.trim();
}

/**
 * Stage 3 Cohort SQL: joins Stage 1 (`company_enrichment_current`), Stage 2
 * (`person_enrichment_current` seniority), product usage, and the previous score
 * (`company_scores_current`) so scoring runs straight off the warehouse ledger
 * without waiting for any CRM-to-warehouse sync.
 */
export function buildScoringCohortSql(options: {
  dialect: WarehouseDialect;
  limit?: number;
}): string {
  const seniorList = SCORING_CONFIG.seniorityTitles.map((s) => `'${s}'`).join(", ");
  const powerMinEvents = SCORING_CONFIG.powerSeniorMinEvents30d;
  const domainExpr = canonicalDomainSqlExpr("u.email");
  const last30 = daysAgoExpr(30, options.dialect);
  const last60 = daysAgoExpr(60, options.dialect);
  const limitClause = options.limit ? `LIMIT ${Math.max(1, Math.trunc(options.limit))}` : "";

  return `
WITH user_activity AS (
  SELECT
    ${domainExpr} AS domain,
    u.id AS user_id,
    CASE WHEN pe.seniority IN (${seniorList}) THEN TRUE ELSE FALSE END AS is_senior,
    COUNT(CASE WHEN e.occurred_at >= ${last30} THEN 1 END) AS events_30d,
    COUNT(CASE WHEN e.occurred_at >= ${last60} AND e.occurred_at < ${last30} THEN 1 END) AS events_prev_30d
  FROM analytics.users u
  LEFT JOIN gtm.person_enrichment_current pe ON pe.email = TRIM(LOWER(u.email))
  LEFT JOIN analytics.events e ON e.user_id = u.id AND e.occurred_at >= ${last60}
  WHERE u.deleted_at IS NULL
    AND ${personalEmailWhereClause("u.email")}
  GROUP BY 1, 2, 3
),
domain_engagement AS (
  SELECT
    domain,
    COUNT(DISTINCT CASE WHEN events_30d > 0 THEN user_id END) AS mau_30d,
    COUNT(DISTINCT CASE WHEN events_prev_30d > 0 THEN user_id END) AS mau_previous_month,
    COUNT(DISTINCT CASE WHEN is_senior AND events_30d > 0 THEN user_id END) AS senior_mau_30d,
    COUNT(DISTINCT CASE WHEN is_senior AND events_30d >= ${powerMinEvents} THEN user_id END) AS power_senior_mau_30d
  FROM user_activity
  GROUP BY domain
)
SELECT
  ce.domain,
  ce.category,
  ce.headcount,
  ce.total_funding,
  COALESCE(de.mau_30d, 0) AS mau_30d,
  COALESCE(de.mau_previous_month, 0) AS mau_previous_month,
  COALESCE(de.senior_mau_30d, 0) AS senior_mau_30d,
  COALESCE(de.power_senior_mau_30d, 0) AS power_senior_mau_30d,
  cs.fit_score,
  cs.fit_grade,
  cs.engagement_score,
  cs.engagement_grade,
  cs.final_score,
  cs.final_grade
FROM gtm.company_enrichment_current ce
LEFT JOIN domain_engagement de ON de.domain = ce.domain
LEFT JOIN gtm.company_scores_current cs ON cs.domain = ce.domain
ORDER BY COALESCE(de.mau_30d, 0) DESC, ce.domain ASC
${limitClause};
`.trim();
}
