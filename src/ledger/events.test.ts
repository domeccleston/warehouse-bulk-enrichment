import { describe, expect, test } from "bun:test";
import { AttioHttpError } from "../integrations/attio/client";
import { REDSHIFT_MAX_SQL_BYTES } from "../warehouse/sql";
import type { WarehouseClient } from "../warehouse/types";
import {
  buildCrmSyncBatchUpsert,
  crmSyncKey,
  isPermanentCrmError,
} from "./crm-sync";
import {
  buildLedgerBatchUpsert,
  enrichmentEventId,
  recordEnrichmentEventsBatch,
  type EnrichmentLedgerEvent,
} from "./events";

const SAMPLE_EVENT: EnrichmentLedgerEvent = {
  entityType: "company",
  entityKey: "Stripe.COM ",
  provider: "parallel",
  operation: "company_profile",
  completedAt: "2026-11-29T05:00:00.000Z",
  outcome: "completed",
  normalizedPayload: { name: "Stripe", employee_count: 8000 },
  rawPayload: { name: "Stripe" },
  sourceRunId: "run_abc123",
};

describe("enrichment ledger", () => {
  test("derives deterministic SHA-256 event_id invariant to key casing", () => {
    const a = enrichmentEventId(SAMPLE_EVENT);
    const b = enrichmentEventId({ ...SAMPLE_EVENT, entityKey: "stripe.com" });
    expect(a).toBe(b);
    expect(a).toHaveLength(64);
  });

  test("batches Postgres parameterized inserts and chunks Redshift statements under 85 KB", () => {
    const events: EnrichmentLedgerEvent[] = Array.from({ length: 5 }, (_, i) => ({
      ...SAMPLE_EVENT,
      entityKey: `co-${i}.com`,
      sourceRunId: `run_${i}`,
      rawPayload: { blob: "a".repeat(25_000) },
    }));

    const pgBatches = buildLedgerBatchUpsert(events, "postgres", {
      postgresBatchSize: 2,
    });
    expect(pgBatches).toHaveLength(3);
    expect(pgBatches[0]!.rowCount).toBe(2);
    expect(pgBatches[0]!.params).toHaveLength(26);
    expect(pgBatches[0]!.sql).toContain("ON CONFLICT (event_id) DO NOTHING");
    expect(pgBatches[0]!.sql).toContain("::JSONB");

    const rsBatches = buildLedgerBatchUpsert(events, "redshift");
    expect(rsBatches.length).toBeGreaterThan(1);
    for (const batch of rsBatches) {
      expect(batch.sql).toContain("WHERE NOT EXISTS");
      expect(batch.sql).toContain("JSON_PARSE(");
      expect(Buffer.byteLength(batch.sql, "utf8")).toBeLessThanOrEqual(
        REDSHIFT_MAX_SQL_BYTES
      );
    }
  });

  test("skips warehouse writes unless ENVIRONMENT=production", async () => {
    const executed: Array<{ sql: string; params?: unknown[] }> = [];
    const fakeWarehouse: WarehouseClient = {
      dialect: "postgres",
      query: async () => [],
      execute: async (sql, opts) => {
        executed.push({ sql, params: opts?.params });
      },
    };

    const prevEnv = process.env.ENVIRONMENT;
    try {
      process.env.ENVIRONMENT = "development";
      const devResult = await recordEnrichmentEventsBatch([SAMPLE_EVENT], fakeWarehouse);
      expect(devResult.written).toBe(0);
      expect(devResult.skipped).toBe(1);
      expect(executed).toHaveLength(0);

      process.env.ENVIRONMENT = "production";
      const batchResult = await recordEnrichmentEventsBatch(
        [SAMPLE_EVENT, { ...SAMPLE_EVENT, entityKey: "linear.app", sourceRunId: "run_2" }],
        fakeWarehouse
      );
      expect(batchResult.written).toBe(2);
      expect(executed).toHaveLength(1);
      expect(executed[0]!.params).toHaveLength(26);
    } finally {
      process.env.ENVIRONMENT = prevEnv;
    }
  });
});

describe("CRM sync state ledger", () => {
  test("classifies permanent 4xx vs retryable 408/429/5xx CRM errors", () => {
    expect(isPermanentCrmError(new AttioHttpError(400, "invalid attribute"))).toBe(true);
    expect(isPermanentCrmError(new AttioHttpError(422, "unprocessable"))).toBe(true);
    expect(isPermanentCrmError(new Error("Attio upsert failed (404): not found"))).toBe(true);
    expect(isPermanentCrmError(new AttioHttpError(408, "timeout"))).toBe(false);
    expect(isPermanentCrmError(new AttioHttpError(429, "rate limit"))).toBe(false);
    expect(isPermanentCrmError(new AttioHttpError(503, "unavailable"))).toBe(false);
    expect(isPermanentCrmError(new Error("ECONNRESET"))).toBe(false);
  });

  test("builds deterministic sync keys and dialect-appropriate batch upserts", () => {
    const k1 = crmSyncKey("Attio", "company", "Stripe.COM ", "ev_1");
    const k2 = crmSyncKey("attio", "company", "stripe.com", "ev_1");
    expect(k1).toBe(k2);
    expect(k1).toHaveLength(64);

    const record = {
      entityType: "company" as const,
      entityKey: "monzo.com",
      targetCrm: "attio",
      sourceEventId: "ev_monzo",
      status: "failed_permanent" as const,
      lastError: "Attio upsert failed (400): invalid field",
      syncedAt: null,
    };

    const pgBatches = buildCrmSyncBatchUpsert([record], "postgres");
    expect(pgBatches).toHaveLength(1);
    expect(pgBatches[0]!.sql).toContain("ON CONFLICT (sync_key) DO UPDATE");
    expect(pgBatches[0]!.params).toHaveLength(9);

    const rsBatches = buildCrmSyncBatchUpsert([record], "redshift");
    expect(rsBatches).toHaveLength(1);
    expect(rsBatches[0]!.sql).toContain("MERGE INTO gtm.crm_sync_state");
  });
});
