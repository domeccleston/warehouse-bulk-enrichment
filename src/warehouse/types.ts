export type WarehouseDialect = "postgres" | "redshift";

export interface WarehouseQueryOptions {
  name?: string;
  timeoutMs?: number;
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
