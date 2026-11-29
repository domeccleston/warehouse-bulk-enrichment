const ATTIO_BASE_URL = "https://api.attio.com/v2";
const MAX_RETRIES = 5;

export type WriteResult = "written" | "skipped";

export class AttioHttpError extends Error {
  readonly status: number;

  constructor(status: number, body: string) {
    super(`Attio upsert failed (${status}): ${body}`);
    this.name = "AttioHttpError";
    this.status = status;
  }
}

export async function attioFetch(
  path: string,
  init: RequestInit = {}
): Promise<Response> {
  const apiKey = process.env.ATTIO_API_KEY;
  if (!apiKey) throw new Error("ATTIO_API_KEY is not set");

  const url = path.startsWith("http") ? path : `${ATTIO_BASE_URL}${path}`;
  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    const res = await fetch(url, {
      ...init,
      headers: {
        Authorization: `Bearer ${apiKey}`,
        "Content-Type": "application/json",
        ...init.headers,
      },
    });
    if (res.status !== 429 && res.status < 500) return res;

    const retryAfter = Number.parseFloat(res.headers.get("Retry-After") ?? "");
    const delayMs =
      Number.isFinite(retryAfter) && retryAfter > 0
        ? retryAfter * 1000
        : 1_000 * 2 ** (attempt - 1);
    await new Promise((r) => setTimeout(r, delayMs));
  }
  throw new Error(`Attio exceeded ${MAX_RETRIES} retries for ${path}`);
}

/**
 * Safety-guarded Attio JSON client: skips all non-GET writes (except `/query`)
 * unless `ENVIRONMENT=production` AND `ATTIO_API_KEY` is configured.
 */
export async function attioWriteJson<T>(
  path: string,
  init: RequestInit
): Promise<{ status: WriteResult; data: T | null }> {
  if (!process.env.ATTIO_API_KEY || process.env.ENVIRONMENT !== "production") {
    console.log(
      `[attio:skip] ${init.method ?? "POST"} ${path} ENVIRONMENT=${process.env.ENVIRONMENT ?? "unset"}`
    );
    return { status: "skipped", data: null };
  }

  const res = await attioFetch(path, init);
  if (!res.ok) {
    throw new AttioHttpError(res.status, await res.text());
  }
  return { status: "written", data: (await res.json()) as T };
}
