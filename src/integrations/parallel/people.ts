export interface PersonInput {
  email: string;
  company: string;
  full_name?: string;
}

export interface EnrichedPerson {
  full_name?: string;
  job_title: string;
  department: string;
  seniority: string;
  linkedin_url: string;
  city: string;
  country: string;
  tenure_months: number;
  employment_type: "Direct" | "Partner" | "Unknown" | "No data found";
}

const VALID_EMPLOYMENT_TYPES = new Set<EnrichedPerson["employment_type"]>([
  "Direct",
  "Partner",
  "Unknown",
  "No data found",
]);

export const PERSON_INPUT_SCHEMA = {
  type: "json",
  json_schema: {
    type: "object",
    properties: {
      email: { type: "string" },
      company: { type: "string" },
      full_name: {
        type: "string",
        description: "Display name from auth provider; may be partial or empty",
      },
    },
  },
};

export const PERSON_OUTPUT_SCHEMA = {
  type: "json",
  json_schema: {
    type: "object",
    properties: {
      job_title: { type: "string", description: "Current job title at the company" },
      department: {
        type: "string",
        description:
          "Classify by function, not seniority (a CTO is Engineering, a CFO is Finance). Use 'Unknown' only if unidentified.",
        enum: [
          "Engineering",
          "Data & Analytics",
          "Design",
          "Product",
          "Sales & Business Development",
          "Marketing",
          "Customer Success & Support",
          "Finance & Accounting",
          "People & Talent",
          "Legal & Compliance",
          "Operations",
          "Security & IT",
          "Senior Leadership",
          "Unknown",
        ],
      },
      seniority: {
        type: "string",
        enum: [
          "Entry Level",
          "Associate",
          "Mid-Level IC",
          "Senior IC",
          "Lead IC",
          "Manager",
          "Senior Management",
          "Director",
          "VP",
          "C-Level",
          "Unknown",
        ],
      },
      linkedin_url: {
        type: "string",
        description: "LinkedIn profile URL (/in/<handle>), or empty",
      },
      city: { type: "string", description: "City of residence, or empty" },
      country: { type: "string", description: "Country of residence, or empty" },
      tenure_months: {
        type: "integer",
        description: "Months at current company, or 0 if unknown",
      },
      employment_type: {
        type: "string",
        enum: ["Direct", "Partner", "Unknown", "No data found"],
      },
    },
  },
};

export function toEnrichedPerson(
  out: Partial<EnrichedPerson>,
  fullName?: string | null
): EnrichedPerson {
  const rawTenure =
    typeof out.tenure_months === "number"
      ? out.tenure_months
      : typeof out.tenure_months === "string"
        ? Number(out.tenure_months)
        : 0;
  const tenure =
    Number.isFinite(rawTenure) && rawTenure >= 0 ? Math.round(rawTenure) : 0;

  const employmentType =
    out.employment_type && VALID_EMPLOYMENT_TYPES.has(out.employment_type)
      ? out.employment_type
      : "Unknown";
  const resolvedName =
    typeof fullName === "string" && fullName.trim()
      ? fullName.trim()
      : typeof out.full_name === "string" && out.full_name.trim()
        ? out.full_name.trim()
        : undefined;

  return {
    ...(resolvedName ? { full_name: resolvedName } : {}),
    job_title: typeof out.job_title === "string" ? out.job_title.trim() : "",
    department:
      typeof out.department === "string" && out.department.trim()
        ? out.department.trim()
        : "Unknown",
    seniority:
      typeof out.seniority === "string" && out.seniority.trim()
        ? out.seniority.trim()
        : "Unknown",
    linkedin_url: typeof out.linkedin_url === "string" ? out.linkedin_url.trim() : "",
    city: typeof out.city === "string" ? out.city.trim() : "",
    country: typeof out.country === "string" ? out.country.trim() : "",
    tenure_months: tenure,
    employment_type: employmentType,
  };
}

/** Deterministic mock person enrichment for `--mock` local runs. */
export function mockParallelPersonOutput(email: string): EnrichedPerson {
  const local = email.trim().toLowerCase().split("@")[0] ?? "user";
  if (local === "ada" || local.startsWith("vp")) {
    return {
      job_title: "VP Engineering",
      department: "Engineering",
      seniority: "VP",
      linkedin_url: `https://www.linkedin.com/in/${local}-mock`,
      city: "San Francisco",
      country: "US",
      tenure_months: 30,
      employment_type: "Direct",
    };
  }
  if (local === "grace" || local === "maya" || local.startsWith("dir")) {
    return {
      job_title: "Director of Platform",
      department: "Engineering",
      seniority: "Director",
      linkedin_url: `https://www.linkedin.com/in/${local}-mock`,
      city: "London",
      country: "GB",
      tenure_months: 22,
      employment_type: "Direct",
    };
  }
  if (
    local === "alan" ||
    local === "karri" ||
    local === "founder" ||
    local.startsWith("cto")
  ) {
    return {
      job_title: "CTO",
      department: "Engineering",
      seniority: "C-Level",
      linkedin_url: `https://www.linkedin.com/in/${local}-mock`,
      city: "San Francisco",
      country: "US",
      tenure_months: 48,
      employment_type: "Direct",
    };
  }
  return {
    job_title: "Senior Software Engineer",
    department: "Engineering",
    seniority: "Senior IC",
    linkedin_url: `https://www.linkedin.com/in/${local}-mock`,
    city: "New York",
    country: "US",
    tenure_months: 14,
    employment_type: "Direct",
  };
}
