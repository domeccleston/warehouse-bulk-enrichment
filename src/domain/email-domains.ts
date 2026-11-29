export const PERSONAL_EMAIL_DOMAINS = [
  // Global / US freemail & consumer ISPs
  "gmail.com",
  "googlemail.com",
  "outlook.com",
  "hotmail.com",
  "hotmail.co.uk",
  "live.com",
  "live.co.uk",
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
  "pm.me",
  "hey.com",
  "fastmail.com",
  "tutanota.com",
  "tuta.io",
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
  // International consumer providers
  "gmx.de",
  "gmx.net",
  "gmx.com",
  "web.de",
  "t-online.de",
  "btinternet.com",
  "sky.com",
  "orange.fr",
  "free.fr",
  "wanadoo.fr",
  "laposte.net",
  "libero.it",
  "yandex.ru",
  "yandex.com",
  "mail.ru",
  "qq.com",
  "163.com",
  "126.com",
  "naver.com",
  "daum.net",
  "rediffmail.com",
  // Disposable / throwaway email providers
  "mailinator.com",
  "guerrillamail.com",
  "tempmail.com",
  "10minutemail.com",
  "yopmail.com",
  "sharklasers.com",
] as const;

export const NON_CORPORATE_SUFFIXES = [".edu", ".ac.uk"] as const;

export const VALID_DOMAIN_REGEX =
  /^(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$/;

const PERSONAL_SET = new Set<string>(PERSONAL_EMAIL_DOMAINS);

export const CONTRACTOR_SUBDOMAINS = [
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
] as const;

const CONTRACTOR_SUBDOMAIN_SET = new Set<string>(CONTRACTOR_SUBDOMAINS);

export function isPersonalEmailDomain(domain: string): boolean {
  const normalized = domain.trim().toLowerCase();
  if (!normalized) return true;
  if (PERSONAL_SET.has(normalized)) return true;
  return NON_CORPORATE_SUFFIXES.some((suffix) => normalized.endsWith(suffix));
}

/**
 * Generates a single canonical SQL predicate for filtering out blank,
 * personal, disposable, and academic email domains across every warehouse query.
 */
export function personalEmailWhereClause(emailColumn: string): string {
  const domainExpr = `TRIM(LOWER(SPLIT_PART(${emailColumn}, '@', 2)))`;
  const quoted = PERSONAL_EMAIL_DOMAINS.map((d) => `'${d}'`).join(", ");
  const suffixClauses = NON_CORPORATE_SUFFIXES.map(
    (s) => `${domainExpr} NOT LIKE '%${s}'`
  ).join(" AND ");
  return `${emailColumn} IS NOT NULL AND ${domainExpr} != '' AND ${domainExpr} NOT IN (${quoted}) AND ${suffixClauses}`;
}

/**
 * Generates a dialect-portable SQL expression (Postgres & Redshift) that
 * extracts a lowercase email domain and rolls up known contractor subdomains
 * (e.g. `partners.acme.com` -> `acme.com`) into the parent company domain.
 */
export function canonicalDomainSqlExpr(emailColumn: string): string {
  const rawDomain = `TRIM(LOWER(SPLIT_PART(${emailColumn}, '@', 2)))`;
  const prefixes = CONTRACTOR_SUBDOMAINS.map((p) => `'${p}'`).join(", ");
  return `CASE WHEN SPLIT_PART(${rawDomain}, '.', 3) != '' AND SPLIT_PART(${rawDomain}, '.', 1) IN (${prefixes}) THEN SUBSTR(${rawDomain}, STRPOS(${rawDomain}, '.') + 1) ELSE ${rawDomain} END`;
}

/**
 * Normalizes a raw domain or URL into a canonical lowercase root domain,
 * stripping protocols, `www.`, paths, and known contractor subdomains
 * (e.g. `https://www.partners.acme.com/about` -> `acme.com`).
 */
export function normalizeCompanyDomain(raw: string): string {
  const cleaned = raw
    .trim()
    .toLowerCase()
    .replace(/^https?:\/\//, "")
    .replace(/\/.*$/, "")
    .replace(/:\d+$/, "")
    .replace(/^www\./, "");

  const parts = cleaned.split(".").filter(Boolean);
  if (parts.length >= 3 && CONTRACTOR_SUBDOMAIN_SET.has(parts[0]!)) {
    return parts.slice(1).join(".");
  }
  return parts.join(".") || cleaned;
}

/**
 * Derives a clean company name hint from a domain, stripping common
 * contractor subdomains (e.g. `partners.acme.com` -> `acme`).
 */
export function companyHintFromDomain(domain: string): string {
  const canonical = normalizeCompanyDomain(domain);
  const parts = canonical.split(".").filter(Boolean);
  return parts.slice(0, -1).join(".") || canonical;
}
