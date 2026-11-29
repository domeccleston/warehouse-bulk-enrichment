import type { AccountScore } from "../../domain/scoring";
import type { EnrichedCompany } from "../parallel/company";
import type { EnrichedPerson } from "../parallel/people";
import { attioWriteJson, type WriteResult } from "./client";

/**
 * Projects an enriched company from the warehouse ledger into Attio.
 * Map additional custom attributes here to match your Attio workspace schema.
 */
export async function writeCompanyToAttio(
  company: EnrichedCompany
): Promise<WriteResult> {
  const values: Record<string, unknown> = {
    domains: [{ domain: company.domain }],
  };
  if (company.name) values.name = [{ value: company.name }];
  if (company.description) values.description = [{ value: company.description }];
  if (company.linkedin_url) values.linkedin = [{ value: company.linkedin_url }];

  const result = await attioWriteJson(
    "/objects/companies/records?matching_attribute=domains",
    {
      method: "PUT",
      body: JSON.stringify({ data: { values } }),
    }
  );
  return result.status;
}

/**
 * Projects an enriched person from the warehouse ledger into Attio.
 */
export async function writePersonToAttio(
  email: string,
  person: EnrichedPerson
): Promise<WriteResult> {
  const values: Record<string, unknown> = {
    email_addresses: [{ email_address: email.trim().toLowerCase() }],
  };
  if (person.job_title) values.job_title = [{ value: person.job_title }];
  if (person.linkedin_url) values.linkedin = [{ value: person.linkedin_url }];

  const result = await attioWriteJson(
    "/objects/people/records?matching_attribute=email_addresses",
    {
      method: "PUT",
      body: JSON.stringify({ data: { values } }),
    }
  );
  return result.status;
}

/**
 * Projects an account's Fit, Engagement, and Priority scores into Attio.
 * Expects custom company attributes `fit_score`, `fit_grade`, `engagement_score`,
 * `engagement_grade`, `priority_score`, and `priority_grade`.
 */
export async function writeScoreToAttio(score: AccountScore): Promise<WriteResult> {
  const result = await attioWriteJson(
    "/objects/companies/records?matching_attribute=domains",
    {
      method: "PUT",
      body: JSON.stringify({
        data: {
          values: {
            domains: [{ domain: score.domain }],
            fit_score: score.fit.score,
            fit_grade: score.fit.grade,
            engagement_score: score.engagement.score,
            engagement_grade: score.engagement.grade,
            priority_score: score.finalScore,
            priority_grade: score.finalGrade,
          },
        },
      }),
    }
  );
  return result.status;
}
