import { describe, expect, test } from "bun:test";
import {
  buildCompanyCohortSql,
  buildPeopleCohortSql,
  buildScoringCohortSql,
} from "../config/cohorts";
import { SCORING_CONFIG } from "../config/scoring";
import { toEnrichedCompany } from "../integrations/parallel/company";
import { toEnrichedPerson } from "../integrations/parallel/people";
import { formatEnrichmentSlackSummary } from "./cost";
import {
  canonicalDomainSqlExpr,
  companyHintFromDomain,
  isPersonalEmailDomain,
  normalizeCompanyDomain,
  personalEmailWhereClause,
} from "./email-domains";

describe("email domain helpers", () => {
  test("identifies personal, international, disposable, and academic domains", () => {
    expect(isPersonalEmailDomain("gmail.com")).toBe(true);
    expect(isPersonalEmailDomain("gmx.de")).toBe(true);
    expect(isPersonalEmailDomain("qq.com")).toBe(true);
    expect(isPersonalEmailDomain("mailinator.com")).toBe(true);
    expect(isPersonalEmailDomain("stanford.edu")).toBe(true);
    expect(isPersonalEmailDomain("ox.ac.uk")).toBe(true);
    expect(isPersonalEmailDomain("stripe.com")).toBe(false);

    const clause = personalEmailWhereClause("u.email");
    expect(clause).toContain("'gmail.com'");
    expect(clause).toContain("'gmx.de'");
    expect(clause).toContain("NOT LIKE '%.edu'");
    expect(clause).toContain("NOT LIKE '%.ac.uk'");
  });

  test("normalizes canonical company domains and strips contractor subdomains", () => {
    expect(normalizeCompanyDomain("https://www.partners.acme.com/about")).toBe("acme.com");
    expect(normalizeCompanyDomain("contractors.stripe.com")).toBe("stripe.com");
    expect(normalizeCompanyDomain("WWW.Linear.App")).toBe("linear.app");
    expect(companyHintFromDomain("partners.acme.com")).toBe("acme");
    expect(canonicalDomainSqlExpr("u.email")).toContain("'partners'");
  });
});

describe("normalization safety", () => {
  test("rounds/validates integers and resolves canonical_domain in toEnrichedCompany", () => {
    const company = toEnrichedCompany("partners.acme.com", {
      company_domain: "https://www.acme.com/",
      name: " Acme Corp ",
      employee_count: 150.7,
      founded: "c. 2018" as unknown as number,
      category: "Software & SaaS",
    });

    expect(company.domain).toBe("partners.acme.com");
    expect(company.canonical_domain).toBe("acme.com");
    expect(company.name).toBe("Acme Corp");
    expect(company.employee_count).toBe(151);
    expect(company.founded).toBeNull();
  });

  test("normalizes tenure_months, employment_type, and full_name in toEnrichedPerson", () => {
    const person = toEnrichedPerson(
      {
        job_title: " VP Eng ",
        tenure_months: 18.6,
        employment_type: "Direct",
      },
      " Ada Lovelace "
    );

    expect(person.full_name).toBe("Ada Lovelace");
    expect(person.job_title).toBe("VP Eng");
    expect(person.tenure_months).toBe(19);
    expect(person.department).toBe("Unknown");
    expect(person.employment_type).toBe("Direct");
  });
});

describe("cohort SQL builders & Slack telemetry", () => {
  test("generates dialect-appropriate recency, cooldown, and scoring threshold SQL", () => {
    const pg = buildCompanyCohortSql({ fetchLimit: 50, force: false, dialect: "postgres" });
    const rs = buildCompanyCohortSql({ fetchLimit: 50, force: false, dialect: "redshift" });
    expect(pg).toContain("NOW() - INTERVAL '365 days'");
    expect(pg).toContain("NOW() - INTERVAL '14 days'");
    expect(pg).toContain("fe.outcome = 'failed'");
    expect(rs).toContain("CURRENT_DATE - 365");
    expect(rs).toContain("CURRENT_DATE - 14");

    const peoplePg = buildPeopleCohortSql({
      fetchLimit: 100,
      force: false,
      dialect: "postgres",
      minHeadcount: 200,
    });
    expect(peoplePg).toContain("ce.headcount >= 200");
    expect(peoplePg).toContain("LIMIT 100");

    const scoringPg = buildScoringCohortSql({ dialect: "postgres" });
    expect(scoringPg).toContain(
      `events_30d >= ${SCORING_CONFIG.powerSeniorMinEvents30d}`
    );
  });

  test("formats live vs mock ($0.00) Slack summaries and partial failure warnings", () => {
    const live = formatEnrichmentSlackSummary({
      stage: "People",
      modeNote: "Daily queue",
      submitted: 1_000,
      completed: 992,
      failed: 8,
      wallSeconds: 180,
      processor: "base",
      crm: { ok: 990, skipped: 0, failed: 2, firstError: "a@b.com — HTTP 400" },
      ledger: { written: 992, skipped: 0 },
      warnings: ["Parallel group 4 failed (timeout) — resume with --taskgroup-id tg_4"],
    });
    expect(live).toContain("$10.00");
    expect(live).toContain("First CRM error: a@b.com — HTTP 400");
    expect(live).toContain("--taskgroup-id tg_4");

    const mock = formatEnrichmentSlackSummary({
      stage: "Company",
      modeNote: "Mock enrichment",
      submitted: 6,
      completed: 6,
      failed: 0,
      wallSeconds: 1,
      processor: "base",
      isMock: true,
      crmEnabled: false,
      crm: { ok: 0, skipped: 0, failed: 0 },
      ledger: { written: 6, skipped: 0 },
    });
    expect(mock).toContain("$0.00 (mock");
    expect(mock).toContain("CRM: disabled (warehouse-only)");
  });
});
