import {
  CancelStatementCommand,
  DescribeStatementCommand,
  ExecuteStatementCommand,
  GetStatementResultCommand,
  RedshiftDataClient,
  type ColumnMetadata,
  type Field,
} from "@aws-sdk/client-redshift-data";
import type { WarehouseClient, WarehouseQueryOptions } from "./types";

type RedshiftCommand =
  | ExecuteStatementCommand
  | DescribeStatementCommand
  | GetStatementResultCommand
  | CancelStatementCommand;

export interface RedshiftDataApi {
  send(command: RedshiftCommand): Promise<unknown>;
}

export interface RedshiftDataClientOptions {
  api?: RedshiftDataApi;
  database?: string;
  workgroupName?: string;
  secretArn?: string;
  pollIntervalMs?: number;
  now?: () => number;
  sleep?: (ms: number) => Promise<void>;
}

const ACTIVE_STATUSES = new Set(["SUBMITTED", "PICKED", "STARTED"]);
const FAILED_STATUSES = new Set(["FAILED", "ABORTED"]);

function requiredEnv(name: string): string {
  const v = process.env[name];
  if (!v) throw new Error(`${name} is required when WAREHOUSE_DRIVER=redshift`);
  return v;
}

function decodeField(field: Field): unknown {
  if (field.isNull) return null;
  if (field.booleanValue !== undefined) return field.booleanValue;
  if (field.longValue !== undefined) return field.longValue;
  if (field.doubleValue !== undefined) return field.doubleValue;
  if (field.blobValue !== undefined) return field.blobValue;
  if (field.stringValue !== undefined) return field.stringValue;
  throw new Error("Redshift Data API returned a field with no value");
}

function decodeRecords(
  columns: ColumnMetadata[],
  records: Field[][]
): Record<string, unknown>[] {
  const names = columns.map((col, idx) => {
    const label = col.label || col.name;
    if (!label) throw new Error(`Unnamed Redshift column at index ${idx}`);
    return label;
  });

  return records.map((row) =>
    Object.fromEntries(row.map((field, idx) => [names[idx]!, decodeField(field)]))
  );
}

/**
 * AWS Redshift Serverless Data API warehouse client.
 *
 * Authenticates via the standard AWS SDK IAM credential chain (or an optional
 * AWS Secrets Manager ARN), eliminating VPC peering and long-lived DB passwords.
 */
export class RedshiftDataWarehouseClient implements WarehouseClient {
  readonly dialect = "redshift" as const;
  private readonly api: RedshiftDataApi;
  private readonly database: string;
  private readonly workgroupName: string;
  private readonly secretArn?: string;
  private readonly pollIntervalMs: number;
  private readonly now: () => number;
  private readonly sleep: (ms: number) => Promise<void>;

  constructor(options: RedshiftDataClientOptions = {}) {
    const client = options.api ? null : new RedshiftDataClient({});
    this.api = options.api ?? {
      send: (cmd) => client!.send(cmd as never),
    };
    this.database = options.database ?? requiredEnv("REDSHIFT_DATABASE");
    this.workgroupName =
      options.workgroupName ?? requiredEnv("REDSHIFT_WORKGROUP_NAME");
    this.secretArn = options.secretArn ?? (process.env.REDSHIFT_SECRET_ARN || undefined);
    this.pollIntervalMs = options.pollIntervalMs ?? 1_000;
    this.now = options.now ?? Date.now;
    this.sleep =
      options.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)));
  }

  async query<T = Record<string, unknown>>(
    sql: string,
    options: WarehouseQueryOptions = {}
  ): Promise<T[]> {
    const statementId = await this.submitAndWait(sql, options);
    const rows: Record<string, unknown>[] = [];
    let nextToken: string | undefined;

    do {
      const result = (await this.api.send(
        new GetStatementResultCommand({ Id: statementId, NextToken: nextToken })
      )) as {
        ColumnMetadata?: ColumnMetadata[];
        Records?: Field[][];
        NextToken?: string;
      };
      rows.push(...decodeRecords(result.ColumnMetadata ?? [], result.Records ?? []));
      nextToken = result.NextToken;
    } while (nextToken);

    return rows as T[];
  }

  async execute(sql: string, options: WarehouseQueryOptions = {}): Promise<void> {
    await this.submitAndWait(sql, options);
  }

  private async submitAndWait(
    sql: string,
    options: WarehouseQueryOptions
  ): Promise<string> {
    const timeoutMs = options.timeoutMs ?? 120_000;
    const startedAt = this.now();

    const submitted = (await this.api.send(
      new ExecuteStatementCommand({
        Database: this.database,
        WorkgroupName: this.workgroupName,
        SecretArn: this.secretArn,
        Sql: sql,
        StatementName: options.name,
      })
    )) as { Id?: string };

    const statementId = submitted.Id;
    if (!statementId) {
      throw new Error("Redshift Data API did not return a statement ID");
    }

    while (true) {
      const status = (await this.api.send(
        new DescribeStatementCommand({ Id: statementId })
      )) as { Status?: string; Error?: string };

      if (status.Status === "FINISHED") return statementId;
      if (status.Status && FAILED_STATUSES.has(status.Status)) {
        throw new Error(
          `Redshift statement ${statementId} ${status.Status}: ${status.Error ?? "unknown error"}`
        );
      }
      if (!status.Status || !ACTIVE_STATUSES.has(status.Status)) {
        throw new Error(`Unexpected Redshift statement status: ${status.Status}`);
      }
      if (this.now() - startedAt > timeoutMs) {
        await this.api.send(new CancelStatementCommand({ Id: statementId })).catch(() => {});
        throw new Error(`Redshift statement ${statementId} timed out after ${timeoutMs}ms`);
      }

      await this.sleep(this.pollIntervalMs);
    }
  }
}
