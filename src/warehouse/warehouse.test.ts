import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import {
  DescribeStatementCommand,
  ExecuteStatementCommand,
  GetStatementResultCommand,
} from "@aws-sdk/client-redshift-data";
import { parseSqlStatements } from "./migrations";
import { RedshiftDataWarehouseClient } from "./redshift-data-api";
import {
  fitJsonForDialect,
  REDSHIFT_MAX_JSON_BYTES,
  sqlJson,
  sqlString,
} from "./sql";

describe("SQL literal helpers", () => {
  test("escapes single quotes, formats JSON per dialect, and caps oversized Redshift JSON", () => {
    expect(sqlString("O'Reilly")).toBe("'O''Reilly'");
    expect(sqlJson({ a: 1 }, "postgres")).toBe("'{\"a\":1}'::JSONB");
    expect(sqlJson({ a: 1 }, "redshift")).toBe("JSON_PARSE('{\"a\":1}')");

    const huge = { big: "x".repeat(70_000), keepKey: true };
    const rsJson = fitJsonForDialect(huge, "redshift")!;
    expect(Buffer.byteLength(rsJson, "utf8")).toBeLessThanOrEqual(
      REDSHIFT_MAX_JSON_BYTES
    );
    expect(JSON.parse(rsJson)._truncated).toBe(true);
    expect(JSON.parse(rsJson).keys).toContain("big");
  });
});

describe("migration SQL parser", () => {
  test("strips -- comments without dropping leading DDL while preserving -- inside string literals", () => {
    const pg001 = readFileSync(
      join(process.cwd(), "sql", "postgres", "001-enrichment-ledger.sql"),
      "utf8"
    );
    const rs001 = readFileSync(
      join(process.cwd(), "sql", "redshift", "001-enrichment-ledger.sql"),
      "utf8"
    );

    const stmts = parseSqlStatements(pg001);
    expect(stmts[0]).toBe("CREATE SCHEMA IF NOT EXISTS gtm");
    expect(stmts.some((s) => s.startsWith("CREATE TABLE IF NOT EXISTS gtm.enrichment_events"))).toBe(true);
    expect(parseSqlStatements(rs001)[0]).toBe("CREATE SCHEMA IF NOT EXISTS gtm");

    expect(
      parseSqlStatements(
        `-- leading comment\nSELECT 'keep -- this; literal' AS note; -- trailing comment\nSELECT 1;`
      )
    ).toEqual(["SELECT 'keep -- this; literal' AS note", "SELECT 1"]);
  });
});

describe("RedshiftDataWarehouseClient", () => {
  test("polls until FINISHED and paginates decoded rows", async () => {
    let describeCalls = 0;
    const client = new RedshiftDataWarehouseClient({
      database: "analytics",
      workgroupName: "gtm-wg",
      pollIntervalMs: 1,
      sleep: async () => {},
      api: {
        send: async (cmd) => {
          if (cmd instanceof ExecuteStatementCommand) {
            return { Id: "stmt-1" };
          }
          if (cmd instanceof DescribeStatementCommand) {
            describeCalls++;
            return { Status: describeCalls === 1 ? "STARTED" : "FINISHED" };
          }
          if (cmd instanceof GetStatementResultCommand) {
            if (!cmd.input.NextToken) {
              return {
                ColumnMetadata: [{ name: "domain" }, { name: "user_count" }],
                Records: [[{ stringValue: "stripe.com" }, { longValue: 42 }]],
                NextToken: "page-2",
              };
            }
            return {
              ColumnMetadata: [{ name: "domain" }, { name: "user_count" }],
              Records: [[{ stringValue: "linear.app" }, { longValue: 18 }]],
            };
          }
          throw new Error("Unexpected command");
        },
      },
    });

    const rows = await client.query<{ domain: string; user_count: number }>(
      "SELECT domain, user_count FROM test"
    );
    expect(describeCalls).toBe(2);
    expect(rows).toEqual([
      { domain: "stripe.com", user_count: 42 },
      { domain: "linear.app", user_count: 18 },
    ]);
  });
});
