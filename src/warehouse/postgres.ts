import { Pool } from "pg";
import type { WarehouseClient } from "./types";

export class PostgresWarehouseClient implements WarehouseClient {
  readonly dialect = "postgres" as const;
  private readonly pool: Pool;

  constructor(connectionString = process.env.DATABASE_URL) {
    if (!connectionString) {
      throw new Error("DATABASE_URL is required when WAREHOUSE_DRIVER=postgres");
    }
    this.pool = new Pool({ connectionString, max: 5 });
  }

  async query<T = Record<string, unknown>>(sql: string): Promise<T[]> {
    const result = await this.pool.query(sql);
    return result.rows as T[];
  }

  async execute(sql: string): Promise<void> {
    await this.pool.query(sql);
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}
