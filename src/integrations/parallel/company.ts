import { normalizeCompanyDomain } from "../../domain/email-domains";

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
  /** Input corporate domain used as the warehouse join key (`analytics.users`). */
  domain: string;
  /** Canonical company website domain resolved from Parallel + contractor subdomain stripping. */
  canonical_domain: string;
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

const VALID_DOMAIN_REGEX =
  /^(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$/;

function sanitizeNonNegativeInt(raw: unknown): number | null {
  if (typeof raw === "number" && Number.isFinite(raw) && raw >= 0) {
    return Math.round(raw);
  }
  if (typeof raw === "string") {
    const parsed = Number(raw.replaceAll(",", "").trim());
    if (Number.isFinite(parsed) && parsed >= 0) return Math.round(parsed);
  }
  return null;
}

function sanitizeFoundedYear(raw: unknown): number | null {
  const year = sanitizeNonNegativeInt(raw);
  const maxYear = new Date().getFullYear() + 1;
  if (year !== null && year >= 1700 && year <= maxYear) return year;
  return null;
}

function cleanString(raw: unknown): string | null {
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  return trimmed.length > 0 ? trimmed : null;
}

export function toEnrichedCompany(
  domain: string,
  out: Partial<ParallelCompanyOutput>
): EnrichedCompany {
  const inputDomain = domain.trim().toLowerCase();
  const rawCanonical = cleanString(out.company_domain);
  const candidateCanonical = rawCanonical
    ? normalizeCompanyDomain(rawCanonical)
    : normalizeCompanyDomain(inputDomain);
  const canonicalDomain = VALID_DOMAIN_REGEX.test(candidateCanonical)
    ? candidateCanonical
    : normalizeCompanyDomain(inputDomain);

  return {
    domain: inputDomain,
    canonical_domain: canonicalDomain,
    name: cleanString(out.name),
    employee_count: sanitizeNonNegativeInt(out.employee_count),
    employee_range: cleanString(out.employee_range),
    industry: cleanString(out.industry),
    description: cleanString(out.description),
    linkedin_url: cleanString(out.linkedin_url),
    founded: sanitizeFoundedYear(out.founded),
    funding_stage: cleanString(out.funding_stage),
    total_funding: cleanString(out.total_funding),
    country: cleanString(out.country),
    city: cleanString(out.city),
    category: cleanString(out.category) ?? "Other",
  };
}

/** Deterministic mock company enrichment for `--mock` local runs. */
export function mockParallelCompanyOutput(domain: string): ParallelCompanyOutput {
  const normalized = domain.trim().toLowerCase();
  const presets: Record<string, ParallelCompanyOutput> = {
    "stripe.com": {
      company_domain: "stripe.com",
      name: "Stripe",
      employee_count: 8_000,
      employee_range: "5001-10000",
      industry: "Financial Infrastructure",
      description: "Financial infrastructure platform for the internet.",
      linkedin_url: "https://www.linkedin.com/company/stripe",
      founded: 2010,
      funding_stage: "Series I",
      total_funding: "$8.7B",
      country: "US",
      city: "South San Francisco",
      category: "Software & SaaS",
    },
    "monzo.com": {
      company_domain: "monzo.com",
      name: "Monzo",
      employee_count: 3_500,
      employee_range: "1001-5000",
      industry: "Digital Banking",
      description: "Digital-first retail and business bank.",
      linkedin_url: "https://www.linkedin.com/company/monzo-bank",
      founded: 2015,
      funding_stage: "Series I",
      total_funding: "$1.5B",
      country: "GB",
      city: "London",
      category: "Financial Services",
    },
    "linear.app": {
      company_domain: "linear.app",
      name: "Linear",
      employee_count: 140,
      employee_range: "51-200",
      industry: "Developer Tools",
      description: "Issue tracking and project planning tool for software teams.",
      linkedin_url: "https://www.linkedin.com/company/linearapp",
      founded: 2019,
      funding_stage: "Series B",
      total_funding: "$52M",
      country: "US",
      city: "San Francisco",
      category: "Software & SaaS",
    },
    "tinyhallucination.io": {
      company_domain: "tinyhallucination.io",
      name: "Tiny Agency",
      employee_count: 14,
      employee_range: "11-50",
      industry: "Software Consulting",
      description: "Boutique software studio (intentionally seeded with hallucinated $737B funding).",
      linkedin_url: "",
      founded: 2022,
      funding_stage: "Seed",
      total_funding: "$737B",
      country: "US",
      city: "Austin",
      category: "Software & SaaS",
    },
    "smallshop.io": {
      company_domain: "smallshop.io",
      name: "Small Shop",
      employee_count: 18,
      employee_range: "11-50",
      industry: "Retail",
      description: "Independent specialty retailer.",
      linkedin_url: "",
      founded: 2018,
      funding_stage: "",
      total_funding: "$0",
      country: "US",
      city: "Denver",
      category: "Consumer & Retail",
    },
  };

  if (presets[normalized]) return presets[normalized]!;

  const canonical = normalizeCompanyDomain(normalized);
  const label = canonical.split(".")[0] ?? canonical;
  const title = label.charAt(0).toUpperCase() + label.slice(1);
  return {
    company_domain: canonical,
    name: `${title} Inc.`,
    employee_count: 350,
    employee_range: "201-500",
    industry: "B2B Software",
    description: `Mock enriched profile for ${canonical}.`,
    linkedin_url: `https://www.linkedin.com/company/${label}`,
    founded: 2019,
    funding_stage: "Series B",
    total_funding: "$45M",
    country: "US",
    city: "San Francisco",
    category: "Software & SaaS",
  };
}
