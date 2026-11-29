import { describe, expect, test } from "bun:test";
import { buildCompanyCohortSql, buildPeopleCohortSql } from "../config/cohorts";
import { calculateRunCost, formatEnrichmentSlackSummary } from "./cost";
import {
  companyHintFromDomain,
  isPersonalEmailDomain,
  personalEmailWhereClause,
} from "./email-domains";

describe("email domain helpers", () => {
  test("identifies personal email domains and builds canonical SQL filter", () => {
    expect(isPersonalEmailDomain("gmail.com")).toBe(true);
    expect(isPersonalEmailDomain("stripe.com")).toBe(false);

    const clause = personalEmailWhereClause("u.email");
    expect(clause).toContain("LOWER(SPLIT_PART(u.email, '@', 2)) NOT IN");
    expect(clause).toContain("'gmail.com'");
  });

  test("strips contractor subdomains when building company hints", () => {
    expect(companyHintFromDomain("partners.acme.com")).toBe("acme");
    expect(companyHintFromDomain("contractors.stripe.com")).toBe("stripe");
    expect(companyHintFromDomain("linear.app")).toBe("linear");
  });
});

describe("cohort SQL builders", () => {
  test("generates dialect-appropriate recency intervals for Postgres and Redshift", () => {
    const pg = buildCompanyCohortSql({ fetchLimit: 50, force: false, dialect: "postgres" });
    const rs = buildCompanyCohortSql({ fetchLimit: 50, force: false, dialect: "redshift" });
    expect(pg).toContain("NOW() - INTERVAL '365 days'");
    expect(rs).toContain("CURRENT_DATE - 365");

    const peoplePg = buildPeopleCohortSql({
      fetchLimit: 100,
      force: false,
      dialect: "postgres",
      minHeadcount: 200,
    });
    expect(peoplePg).toContain("ce.headcount >= 200");
    expect(peoplePg).toContain("LIMIT 100");
  });
});

describe("cost calculator & Slack telemetry", () => {
  test("computes exact Parallel + Trigger.dev spend and formats Slack report", () => {
    const cost = calculateRunCost({
      submitted: 1_000,
      processor: "base",
      wallSeconds: 180,
    });
    expect(cost.parallelCostUsd).toBe(10);
    expect(cost.parallelLabel).toContain("$10.00");

    const msg = formatEnrichmentSlackSummary({
      stage: "People",
      modeNote: "Daily queue",
      submitted: 1_000,
      completed: 992,
      failed: 8,
      wallSeconds: 180,
      processor: "base",
      crm: { ok: 990, skipped: 0, failed: 2, firstError: "a@b.com — HTTP 400" },
      ledger: { written: 992, skipped: 0 },
    });
    expect(msg).toContain("People enrichment complete");
    expect(msg).toContain("$10.00");
    expect(msg).toContain("Ledger: 992 written, 0 dev-skipped");
    expect(msg).toContain("First CRM error: a@b.com — HTTP 400");
  });
});
