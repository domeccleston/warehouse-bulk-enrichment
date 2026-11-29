import { Pool } from "pg";
import type { WarehouseClient, WarehouseQueryOptions } from "./types";

export class PostgresWarehouseClient implements WarehouseClient {
  readonly dialect = "postgres" as const;
  private readonly pool: Pool;

  constructor(connectionString = process.env.DATABASE_URL) {
    if (!connectionString) {
      throw new Error("DATABASE_URL is required when WAREHOUSE_DRIVER=postgres");
    }
    this.pool = new Pool({ connectionString, max: 5 });
  }

  async query<T = Record<string, unknown>>(
    sql: string,
    options?: WarehouseQueryOptions
  ): Promise<T[]> {
    const result = options?.params?.length
      ? await this.pool.query(sql, options.params)
      : await this.pool.query(sql);
    return result.rows as T[];
  }

  async execute(sql: string, options?: WarehouseQueryOptions): Promise<void> {
    if (options?.params?.length) {
      await this.pool.query(sql, options.params);
    } else {
      await this.pool.query(sql);
    }
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}
