import { PostgresWarehouseClient } from "./postgres";
import { RedshiftDataWarehouseClient } from "./redshift-data-api";
import type { WarehouseClient, WarehouseDialect } from "./types";

let activeClient: WarehouseClient | null = null;

export function getWarehouseDialect(): WarehouseDialect {
  const driver = (process.env.WAREHOUSE_DRIVER ?? "postgres").toLowerCase();
  if (driver === "redshift") return "redshift";
  if (driver === "postgres") return "postgres";
  throw new Error(`Unsupported WAREHOUSE_DRIVER: ${driver}`);
}

export function getWarehouseClient(): WarehouseClient {
  if (!activeClient) {
    activeClient =
      getWarehouseDialect() === "redshift"
        ? new RedshiftDataWarehouseClient()
        : new PostgresWarehouseClient();
  }
  return activeClient;
}

export async function closeWarehouseClient(): Promise<void> {
  if (activeClient) {
    const client = activeClient;
    activeClient = null;
    await client.close?.();
  }
}

export function setWarehouseClientForTests(client: WarehouseClient | null): void {
  activeClient = client;
}
