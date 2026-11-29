import {
  PARALLEL_PROCESSOR_RATES_USD,
  TRIGGER_RATE_PER_SECOND_USD,
} from "../config/cohorts";

export interface RunCostBreakdown {
  processor: string;
  ratePerCallUsd: number | null;
  parallelCostUsd: number | null;
  triggerCostUsd: number;
  parallelLabel: string;
  triggerLabel: string;
}

export function calculateRunCost(input: {
  submitted: number;
  processor: string;
  wallSeconds: number;
}): RunCostBreakdown {
  const rate = PARALLEL_PROCESSOR_RATES_USD[input.processor] ?? null;
  const parallelCostUsd =
    rate !== null ? Number((input.submitted * rate).toFixed(4)) : null;
  const triggerCostUsd = Number(
    (input.wallSeconds * TRIGGER_RATE_PER_SECOND_USD).toFixed(4)
  );

  const parallelLabel =
    parallelCostUsd !== null && rate !== null
      ? `$${parallelCostUsd.toFixed(2)} (${input.submitted} × $${rate} @ ${input.processor})`
      : `${input.submitted} calls @ ${input.processor} (custom rate)`;

  const triggerLabel = `$${triggerCostUsd.toFixed(4)} (${input.wallSeconds}s × $${TRIGGER_RATE_PER_SECOND_USD})`;

  return {
    processor: input.processor,
    ratePerCallUsd: rate,
    parallelCostUsd,
    triggerCostUsd,
    parallelLabel,
    triggerLabel,
  };
}

export function formatEnrichmentSlackSummary(input: {
  stage: "Company" | "People";
  modeNote: string;
  submitted: number;
  completed: number;
  failed: number;
  wallSeconds: number;
  processor: string;
  isMock?: boolean;
  crmEnabled?: boolean;
  crm: { ok: number; skipped: number; failed: number; firstError?: string };
  ledger: { written: number; skipped: number };
  warnings?: string[];
}): string {
  const failRate =
    input.submitted > 0
      ? ((input.failed / input.submitted) * 100).toFixed(1)
      : "0.0";
  const cost = calculateRunCost({
    submitted: input.isMock ? 0 : input.submitted,
    processor: input.processor,
    wallSeconds: input.wallSeconds,
  });
  const parallelLabel = input.isMock
    ? `$0.00 (mock — ${input.submitted} simulated @ ${input.processor})`
    : cost.parallelLabel;
  const crmLine =
    input.crmEnabled === false
      ? `CRM: disabled (warehouse-only) | Ledger: ${input.ledger.written} written, ${input.ledger.skipped} dev-skipped`
      : `CRM: ${input.crm.ok} ok, ${input.crm.skipped} skipped, ${input.crm.failed} failed | Ledger: ${input.ledger.written} written, ${input.ledger.skipped} dev-skipped`;

  const lines = [
    `📊 *${input.stage} enrichment complete*`,
    `_${input.modeNote}_`,
    `✅ ${input.completed} enriched | ❌ ${input.failed} failed (${failRate}%) | ⏱ ${input.wallSeconds}s`,
    `💰 Parallel: ${parallelLabel} | Trigger.dev: ${cost.triggerLabel}`,
    crmLine,
  ];

  if (input.crm.firstError) {
    lines.push(`First CRM error: ${input.crm.firstError}`);
  }
  for (const warning of input.warnings ?? []) {
    lines.push(`⚠️ ${warning}`);
  }
  return lines.join("\n");
}
