/**
 * Local CLI runner for Stage 1 (companies), Stage 2 (people), or Stage 3 (score).
 *
 * Examples:
 *   bun run run:companies --limit 10
 *   bun run run:companies --domains stripe.com,linear.app
 *   bun run run:people --limit 20
 *   bun run run:people --emails ada@stripe.com,grace@linear.app
 *   bun run run:score --limit 50
 */

import { runCompanyEnrichment } from "../src/pipelines/company-enrichment";
import { runPeopleEnrichment } from "../src/pipelines/people-enrichment";
import { runScoreCompanies } from "../src/pipelines/score-companies";
import { getWarehouseClient } from "../src/warehouse";

function parseFlag(name: string): string | undefined {
  const idx = process.argv.indexOf(name);
  if (idx === -1) return undefined;
  return process.argv[idx + 1];
}

const stage = process.argv[2];
const limitRaw = parseFlag("--limit");
const limit = limitRaw ? Number(limitRaw) : undefined;
if (limitRaw && (!Number.isInteger(limit) || limit! <= 0)) {
  console.error("--limit must be a positive integer");
  process.exit(1);
}

try {
  if (stage === "companies") {
    const domains = parseFlag("--domains")
      ?.split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    console.log("Result:", await runCompanyEnrichment({ fetchLimit: limit, domains }));
  } else if (stage === "people") {
    const emails = parseFlag("--emails")
      ?.split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    console.log("Result:", await runPeopleEnrichment({ fetchLimit: limit, emails }));
  } else if (stage === "score") {
    const forceAll = process.argv.includes("--force");
    console.log("Result:", await runScoreCompanies({ limit, forceAll }));
  } else {
    console.error(
      "Usage: bun scripts/run-local.ts <companies|people|score> [--limit N] [--domains a,b] [--emails a,b] [--force]"
    );
    process.exit(1);
  }
} finally {
  await getWarehouseClient().close?.();
}
