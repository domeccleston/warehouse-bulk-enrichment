export interface CompanyInput {
  domain: string;
}

export interface ParallelCompanyOutput {
  company_domain?: string;
  name: string;
  employee_count: number;
  employee_range: string;
  industry: string;
  description: string;
  linkedin_url: string;
  founded: number;
  funding_stage: string;
  total_funding: string;
  country: string;
  city: string;
  category: string;
}

export interface EnrichedCompany {
  domain: string;
  name: string | null;
  employee_count: number | null;
  employee_range: string | null;
  industry: string | null;
  description: string | null;
  linkedin_url: string | null;
  founded: number | null;
  funding_stage: string | null;
  total_funding: string | null;
  country: string | null;
  city: string | null;
  category: string;
}

export const COMPANY_INPUT_SCHEMA = {
  type: "json",
  json_schema: {
    type: "object",
    properties: { domain: { type: "string" } },
  },
};

export const COMPANY_OUTPUT_SCHEMA = {
  type: "json",
  json_schema: {
    type: "object",
    properties: {
      company_domain: {
        type: "string",
        description:
          "Primary website domain of the company using the input email domain. Return the input domain if no canonical alternative is established.",
      },
      name: { type: "string", description: "Legal or trading name of the company" },
      employee_count: { type: "integer", description: "Best estimate of current headcount" },
      employee_range: {
        type: "string",
        enum: [
          "1-10",
          "11-50",
          "51-200",
          "201-500",
          "501-1000",
          "1001-5000",
          "5001-10000",
          "10001-50000",
          "50001-200000",
          "200001+",
        ],
      },
      industry: { type: "string", description: "Primary industry" },
      description: { type: "string", description: "One sentence summary of what the company does" },
      linkedin_url: { type: "string", description: "LinkedIn company URL, or empty" },
      founded: { type: "integer", description: "Year founded, or 0 if unknown" },
      funding_stage: { type: "string", description: "Latest known funding stage, or empty" },
      total_funding: { type: "string", description: "Total funding raised (e.g. '$120M'), or empty" },
      country: { type: "string", description: "Headquarters country" },
      city: { type: "string", description: "Headquarters city, or empty" },
      category: {
        type: "string",
        enum: [
          "Software & SaaS",
          "Financial Services",
          "Venture Capital & Private Equity",
          "Professional Services",
          "Healthcare & Life Sciences",
          "Consumer & Retail",
          "Industrial & Manufacturing",
          "Education & Government",
          "Other",
        ],
      },
    },
  },
};

export function toEnrichedCompany(
  domain: string,
  out: ParallelCompanyOutput
): EnrichedCompany {
  return {
    domain: domain.trim().toLowerCase(),
    name: out.name || null,
    employee_count:
      typeof out.employee_count === "number" && Number.isFinite(out.employee_count)
        ? out.employee_count
        : null,
    employee_range: out.employee_range || null,
    industry: out.industry || null,
    description: out.description || null,
    linkedin_url: out.linkedin_url || null,
    founded: out.founded || null,
    funding_stage: out.funding_stage || null,
    total_funding: out.total_funding || null,
    country: out.country || null,
    city: out.city || null,
    category: out.category || "Other",
  };
}
