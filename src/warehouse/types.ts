export type WarehouseDialect = "postgres" | "redshift";

export interface WarehouseQueryOptions {
  name?: string;
  timeoutMs?: number;
  /** Positional query parameters (`$1, $2, ...`) supported by Postgres. */
  params?: unknown[];
}

export interface WarehouseClient {
  readonly dialect: WarehouseDialect;
  query<T = Record<string, unknown>>(
    sql: string,
    options?: WarehouseQueryOptions
  ): Promise<T[]>;
  execute(sql: string, options?: WarehouseQueryOptions): Promise<void>;
  close?(): Promise<void>;
}
