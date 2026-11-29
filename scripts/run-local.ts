/**
 * Local CLI runner for Stage 1 (companies) or Stage 2 (people).
 *
 * Examples:
 *   bun run run:companies --limit 10
 *   bun run run:companies --domains stripe.com,linear.app
 *   bun run run:people --limit 20
 *   bun run run:people --emails ada@stripe.com,grace@linear.app
 */

import { runCompanyEnrichment } from "../src/pipelines/company-enrichment";
import { runPeopleEnrichment } from "../src/pipelines/people-enrichment";
import { getWarehouseClient } from "../src/warehouse";

function parseFlag(name: string): string | undefined {
  const idx = process.argv.indexOf(name);
  if (idx === -1) return undefined;
  return process.argv[idx + 1];
}

const stage = process.argv[2];
const limitRaw = parseFlag("--limit");
const fetchLimit = limitRaw ? Number(limitRaw) : undefined;
if (limitRaw && (!Number.isInteger(fetchLimit) || fetchLimit! <= 0)) {
  console.error("--limit must be a positive integer");
  process.exit(1);
}

try {
  if (stage === "companies") {
    const domains = parseFlag("--domains")
      ?.split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    const res = await runCompanyEnrichment({ fetchLimit, domains });
    console.log("Result:", res);
  } else if (stage === "people") {
    const emails = parseFlag("--emails")
      ?.split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    const res = await runPeopleEnrichment({ fetchLimit, emails });
    console.log("Result:", res);
  } else {
    console.error("Usage: bun scripts/run-local.ts <companies|people> [--limit N] [--domains a,b] [--emails a,b]");
    process.exit(1);
  }
} finally {
  await getWarehouseClient().close?.();
}
