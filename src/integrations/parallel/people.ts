export interface PersonInput {
  email: string;
  company: string;
  full_name?: string;
}

export interface EnrichedPerson {
  job_title: string;
  department: string;
  seniority: string;
  linkedin_url: string;
  city: string;
  country: string;
  tenure_months: number;
  employment_type: "Direct" | "Partner" | "Unknown" | "No data found";
}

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
