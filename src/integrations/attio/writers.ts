import type { AccountScore } from "../../domain/scoring";
import type { EnrichedCompany } from "../parallel/company";
import type { EnrichedPerson } from "../parallel/people";
import { attioWriteJson, type WriteResult } from "./client";

export interface AttioWriteOutcome {
  status: WriteResult;
  recordId: string | null;
}

interface AttioRecordResponse {
  data?: {
    id?: {
      record_id?: string;
    };
  };
}

function extractRecordId(response: AttioRecordResponse | null): string | null {
  return response?.data?.id?.record_id ?? null;
}

/**
 * Projects an enriched company from the warehouse ledger into Attio.
 *
 * Standard Attio attributes (`domains`, `name`, `description`, `linkedin`) are
 * always projected alongside firmographic attributes (`canonical_domain`,
 * `employee_count`, `employee_range`, `industry`, `category`, `founded`,
 * `funding_stage`, `total_funding`, `hq_city`, `hq_country`). See README.md for
 * the full list of custom Attio company attributes.
 */
export async function writeCompanyToAttio(
  company: EnrichedCompany
): Promise<AttioWriteOutcome> {
  const values: Record<string, unknown> = {
    domains: [{ domain: company.domain }],
  };
  if (company.canonical_domain && company.canonical_domain !== company.domain) {
    values.canonical_domain = [{ value: company.canonical_domain }];
  }
  if (company.name) values.name = [{ value: company.name }];
  if (company.description) values.description = [{ value: company.description }];
  if (company.linkedin_url) values.linkedin = [{ value: company.linkedin_url }];
  if (company.employee_count !== null) {
    values.employee_count = [{ value: company.employee_count }];
  }
  if (company.employee_range) values.employee_range = [{ value: company.employee_range }];
  if (company.industry) values.industry = [{ value: company.industry }];
  if (company.category) values.category = [{ value: company.category }];
  if (company.founded !== null) values.founded = [{ value: company.founded }];
  if (company.funding_stage) values.funding_stage = [{ value: company.funding_stage }];
  if (company.total_funding) values.total_funding = [{ value: company.total_funding }];
  if (company.city) values.hq_city = [{ value: company.city }];
  if (company.country) values.hq_country = [{ value: company.country }];

  const result = await attioWriteJson<AttioRecordResponse>(
    "/objects/companies/records?matching_attribute=domains",
    {
      method: "PUT",
      body: JSON.stringify({ data: { values } }),
    }
  );
  return { status: result.status, recordId: extractRecordId(result.data) };
}

/**
 * Projects an enriched person from the warehouse ledger into Attio.
 *
 * Projects standard (`email_addresses`, `job_title`, `linkedin`) and custom
 * (`department`, `seniority`, `city`, `country`, `tenure_months`,
 * `employment_type`) person attributes.
 */
export async function writePersonToAttio(
  email: string,
  person: EnrichedPerson
): Promise<AttioWriteOutcome> {
  const values: Record<string, unknown> = {
    email_addresses: [{ email_address: email.trim().toLowerCase() }],
  };
  if (person.job_title) values.job_title = [{ value: person.job_title }];
  if (person.linkedin_url) values.linkedin = [{ value: person.linkedin_url }];
  if (person.department) values.department = [{ value: person.department }];
  if (person.seniority) values.seniority = [{ value: person.seniority }];
  if (person.city) values.city = [{ value: person.city }];
  if (person.country) values.country = [{ value: person.country }];
  if (person.tenure_months > 0) {
    values.tenure_months = [{ value: person.tenure_months }];
  }
  if (person.employment_type) {
    values.employment_type = [{ value: person.employment_type }];
  }

  const result = await attioWriteJson<AttioRecordResponse>(
    "/objects/people/records?matching_attribute=email_addresses",
    {
      method: "PUT",
      body: JSON.stringify({ data: { values } }),
    }
  );
  return { status: result.status, recordId: extractRecordId(result.data) };
}

/**
 * Projects an account's Fit, Engagement, and Priority scores into Attio using
 * the same standardized `[{ value }]` attribute payload format as company and
 * person upserts.
 */
export async function writeScoreToAttio(
  score: AccountScore
): Promise<AttioWriteOutcome> {
  const result = await attioWriteJson<AttioRecordResponse>(
    "/objects/companies/records?matching_attribute=domains",
    {
      method: "PUT",
      body: JSON.stringify({
        data: {
          values: {
            domains: [{ domain: score.domain }],
            fit_score: [{ value: score.fit.score }],
            fit_grade: [{ value: score.fit.grade }],
            engagement_score: [{ value: score.engagement.score }],
            engagement_grade: [{ value: score.engagement.grade }],
            priority_score: [{ value: score.finalScore }],
            priority_grade: [{ value: score.finalGrade }],
          },
        },
      }),
    }
  );
  return { status: result.status, recordId: extractRecordId(result.data) };
}
