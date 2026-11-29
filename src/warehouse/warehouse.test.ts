import { describe, expect, test } from "bun:test";
import {
  DescribeStatementCommand,
  ExecuteStatementCommand,
  GetStatementResultCommand,
} from "@aws-sdk/client-redshift-data";
import { RedshiftDataWarehouseClient } from "./redshift-data-api";
import { sqlJson, sqlString } from "./sql";

describe("SQL literal helpers", () => {
  test("escapes single quotes and formats JSON per dialect", () => {
    expect(sqlString("O'Reilly")).toBe("'O''Reilly'");
    expect(sqlJson({ a: 1 }, "postgres")).toBe("'{\"a\":1}'::JSONB");
    expect(sqlJson({ a: 1 }, "redshift")).toBe("JSON_PARSE('{\"a\":1}')");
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
