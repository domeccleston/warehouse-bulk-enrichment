export const PERSONAL_EMAIL_DOMAINS = [
  "gmail.com",
  "googlemail.com",
  "outlook.com",
  "hotmail.com",
  "live.com",
  "msn.com",
  "yahoo.com",
  "yahoo.co.uk",
  "ymail.com",
  "aol.com",
  "icloud.com",
  "me.com",
  "mac.com",
  "protonmail.com",
  "proton.me",
  "zoho.com",
  "mail.com",
  "comcast.net",
  "att.net",
  "verizon.net",
  "sbcglobal.net",
  "cox.net",
  "charter.net",
  "earthlink.net",
  "optonline.net",
] as const;

const PERSONAL_SET = new Set<string>(PERSONAL_EMAIL_DOMAINS);

const CONTRACTOR_SUBDOMAINS = new Set([
  "partners",
  "partner",
  "contractors",
  "contractor",
  "external",
  "externals",
  "consultants",
  "consultant",
  "freelance",
  "freelancers",
  "vendor",
  "vendors",
  "agency",
  "agencies",
  "contract",
]);

export function isPersonalEmailDomain(domain: string): boolean {
  return PERSONAL_SET.has(domain.trim().toLowerCase());
}

/**
 * Generates a single canonical SQL predicate for filtering out blank and
 * personal email addresses across every warehouse query.
 */
export function personalEmailWhereClause(emailColumn: string): string {
  const domainExpr = `LOWER(SPLIT_PART(${emailColumn}, '@', 2))`;
  const quoted = PERSONAL_EMAIL_DOMAINS.map((d) => `'${d}'`).join(", ");
  return `${emailColumn} IS NOT NULL AND SPLIT_PART(${emailColumn}, '@', 2) != '' AND ${domainExpr} NOT IN (${quoted})`;
}

/**
 * Derives a clean company name hint from a domain, stripping common
 * contractor subdomains (e.g. `partners.acme.com` -> `acme`).
 */
export function companyHintFromDomain(domain: string): string {
  const parts = domain.trim().toLowerCase().split(".").filter(Boolean);
  if (parts.length >= 3 && CONTRACTOR_SUBDOMAINS.has(parts[0]!)) {
    const root = parts.slice(1);
    return root.slice(0, -1).join(".") || root.join(".");
  }
  return parts.slice(0, -1).join(".") || domain.trim().toLowerCase();
}
