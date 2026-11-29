import { PARALLEL_PROCESSOR_RATES_USD } from "../../config/cohorts";

const PARALLEL_BASE_URL = "https://api.parallel.ai";
const BATCH_SIZE = 100;
const DEFAULT_POLL_INTERVAL_MS = 5_000;
const DEFAULT_POLL_TIMEOUT_MS = 15 * 60_000;
const DEFAULT_HTTP_MAX_RETRIES = 4;
const DEFAULT_RETRY_BASE_MS = 500;
/** Once 99% of runs in a group finish, wait 30s then cancel stragglers. */
const STRAGGLER_THRESHOLD = 0.99;
const STRAGGLER_GRACE_MS = 30_000;

export interface ParallelTaskEvent<TInput, TOutput> {
  input: { input: TInput };
  run: { status: string; run_id: string; error: string | null };
  output?: { content: TOutput };
}

export interface ParallelHttpDeps {
  fetchFn?: typeof fetch;
  sleep?: (ms: number) => Promise<void>;
  now?: () => number;
  maxRetries?: number;
  retryBaseMs?: number;
  apiKey?: string;
}

function getApiKey(override?: string): string {
  const key = override ?? process.env.PARALLEL_API_KEY;
  if (!key) throw new Error("PARALLEL_API_KEY is not set");
  return key;
}

export function chunkArray<T>(items: T[], groups: number): T[][] {
  if (items.length === 0) return [];
  const count = Math.max(1, Math.min(groups, items.length));
  const chunks: T[][] = Array.from({ length: count }, () => []);
  items.forEach((item, idx) => chunks[idx % count]!.push(item));
  return chunks;
}

/**
 * Pre-flight spend guardrail: rejects runs whose estimated Parallel cost
 * exceeds `MAX_RUN_SPEND_USD` before any Task Group is created.
 */
export function checkRunSpendBudget(input: {
  itemCount: number;
  processor: string;
  maxSpendUsd?: number | null;
}): { estimatedCostUsd: number | null; maxSpendUsd: number | null } {
  const envRaw = process.env.MAX_RUN_SPEND_USD;
  const maxSpendUsd =
    input.maxSpendUsd !== undefined
      ? input.maxSpendUsd
      : envRaw !== undefined && envRaw.trim() !== ""
        ? Number.parseFloat(envRaw)
        : null;

  if (maxSpendUsd !== null && (!Number.isFinite(maxSpendUsd) || maxSpendUsd < 0)) {
    throw new Error(`Invalid MAX_RUN_SPEND_USD: ${envRaw}`);
  }

  const rate = PARALLEL_PROCESSOR_RATES_USD[input.processor] ?? null;
  const estimatedCostUsd =
    rate !== null ? Number((input.itemCount * rate).toFixed(4)) : null;

  if (
    maxSpendUsd !== null &&
    estimatedCostUsd !== null &&
    estimatedCostUsd > maxSpendUsd
  ) {
    throw new Error(
      `Estimated Parallel spend $${estimatedCostUsd.toFixed(2)} (${input.itemCount} × $${rate} @ ${input.processor}) exceeds MAX_RUN_SPEND_USD=$${maxSpendUsd.toFixed(2)}`
    );
  }

  return { estimatedCostUsd, maxSpendUsd };
}

/**
 * Retry-aware HTTP wrapper for Parallel API calls: retries transient 429, 5xx,
 * and network errors with exponential backoff (honoring Retry-After headers).
 */
export async function parallelFetchWithRetry(
  url: string,
  init: RequestInit,
  deps: ParallelHttpDeps = {}
): Promise<Response> {
  const fetchFn = deps.fetchFn ?? fetch;
  const sleep =
    deps.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  const maxRetries = deps.maxRetries ?? DEFAULT_HTTP_MAX_RETRIES;
  const retryBaseMs = deps.retryBaseMs ?? DEFAULT_RETRY_BASE_MS;

  let lastError: Error | null = null;

  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    try {
      const res = await fetchFn(url, init);
      if (res.status !== 429 && res.status < 500) {
        return res;
      }

      const retryAfter = Number.parseFloat(res.headers.get("Retry-After") ?? "");
      const bodyPreview = await res.text().catch(() => "");
      lastError = new Error(
        `Parallel HTTP ${res.status} for ${url}: ${bodyPreview.slice(0, 200)}`
      );

      if (attempt === maxRetries) {
        throw lastError;
      }

      const delayMs =
        Number.isFinite(retryAfter) && retryAfter > 0
          ? retryAfter * 1_000
          : retryBaseMs * 2 ** (attempt - 1);
      await sleep(delayMs);
    } catch (err) {
      lastError = err as Error;
      if (attempt === maxRetries) throw lastError;
      await sleep(retryBaseMs * 2 ** (attempt - 1));
    }
  }

  throw lastError ?? new Error(`Parallel request failed for ${url}`);
}

async function createTaskGroup(deps: ParallelHttpDeps): Promise<string> {
  const res = await parallelFetchWithRetry(
    `${PARALLEL_BASE_URL}/v1beta/tasks/groups`,
    {
      method: "POST",
      headers: {
        "x-api-key": getApiKey(deps.apiKey),
        "Content-Type": "application/json",
      },
      body: JSON.stringify({}),
    },
    deps
  );
  if (!res.ok) {
    throw new Error(`Parallel create group failed (${res.status}): ${await res.text()}`);
  }
  return ((await res.json()) as { taskgroup_id: string }).taskgroup_id;
}

async function addRunsBatch<TInput>(
  taskgroupId: string,
  inputs: TInput[],
  inputSchema: Record<string, unknown>,
  outputSchema: Record<string, unknown>,
  processor: string,
  deps: ParallelHttpDeps
): Promise<string[]> {
  const res = await parallelFetchWithRetry(
    `${PARALLEL_BASE_URL}/v1beta/tasks/groups/${taskgroupId}/runs`,
    {
      method: "POST",
      headers: {
        "x-api-key": getApiKey(deps.apiKey),
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        default_task_spec: {
          input_schema: inputSchema,
          output_schema: outputSchema,
        },
        inputs: inputs.map((input) => ({ input, processor })),
      }),
    },
    deps
  );
  if (!res.ok) {
    throw new Error(`Parallel add runs failed (${res.status}): ${await res.text()}`);
  }
  return ((await res.json()) as { run_ids: string[] }).run_ids;
}

async function getGroupStatus(taskgroupId: string, deps: ParallelHttpDeps) {
  const res = await parallelFetchWithRetry(
    `${PARALLEL_BASE_URL}/v1beta/tasks/groups/${taskgroupId}`,
    { headers: { "x-api-key": getApiKey(deps.apiKey) } },
    deps
  );
  if (!res.ok) {
    throw new Error(`Parallel group status failed (${res.status}): ${await res.text()}`);
  }
  return (
    (await res.json()) as {
      status: {
        is_active: boolean;
        task_run_status_counts: Record<string, number>;
      };
    }
  ).status;
}

async function cancelGroup(taskgroupId: string, deps: ParallelHttpDeps): Promise<void> {
  try {
    const res = await parallelFetchWithRetry(
      `${PARALLEL_BASE_URL}/v1beta/tasks/groups/${taskgroupId}/cancel`,
      { method: "POST", headers: { "x-api-key": getApiKey(deps.apiKey) } },
      { ...deps, maxRetries: 2 }
    );
    if (!res.ok) {
      console.warn(`[parallel] cancel ${taskgroupId} returned ${res.status}`);
    }
  } catch (err) {
    console.warn(`[parallel] cancel ${taskgroupId} error: ${(err as Error).message}`);
  }
}

async function streamGroupRuns<TInput, TOutput>(
  taskgroupId: string,
  deps: ParallelHttpDeps,
  onEvent?: (evt: ParallelTaskEvent<TInput, TOutput>) => void
): Promise<ParallelTaskEvent<TInput, TOutput>[]> {
  const res = await parallelFetchWithRetry(
    `${PARALLEL_BASE_URL}/v1beta/tasks/groups/${taskgroupId}/runs?include_input=true&include_output=true`,
    {
      headers: {
        "x-api-key": getApiKey(deps.apiKey),
        Accept: "text/event-stream",
      },
    },
    deps
  );
  if (!res.ok) {
    throw new Error(`Parallel stream failed (${res.status}): ${await res.text()}`);
  }
  if (!res.body) throw new Error("Parallel stream returned an empty body");

  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  const events: ParallelTaskEvent<TInput, TOutput>[] = [];

  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });

    let idx: number;
    while ((idx = buffer.indexOf("\n\n")) !== -1) {
      const frame = buffer.slice(0, idx);
      buffer = buffer.slice(idx + 2);
      const dataLines = frame
        .split("\n")
        .filter((line) => line.startsWith("data:"))
        .map((line) => line.slice(5).trim());
      if (dataLines.length === 0) continue;

      try {
        const parsed = JSON.parse(dataLines.join("\n")) as ParallelTaskEvent<
          TInput,
          TOutput
        >;
        if (parsed?.run?.run_id) {
          events.push(parsed);
          onEvent?.(parsed);
        }
      } catch {
        // Ignore heartbeat/comment SSE frames
      }
    }
  }

  return events;
}

/**
 * Executes (or resumes) one Parallel Task Group:
 * 1. Creates a group (or attaches to `existingTaskgroupId` without re-submitting)
 *    and logs/reports the `taskgroup_id` immediately so operators can resume on failure.
 * 2. Submits inputs in batches of 100.
 * 3. Polls group status until inactive, cancelling stragglers after 99% + 30s grace,
 *    or cancelling & throwing if `pollTimeoutMs` (`PARALLEL_POLL_TIMEOUT_MS`) expires.
 * 4. Reads all completed and failed events from the SSE results endpoint.
 */
export async function executeParallelGroup<TInput, TOutput>(options: {
  groupIndex: number;
  inputs: TInput[];
  inputSchema: Record<string, unknown>;
  outputSchema: Record<string, unknown>;
  processor: string;
  existingTaskgroupId?: string;
  pollIntervalMs?: number;
  pollTimeoutMs?: number;
  onTaskgroupCreated?: (taskgroupId: string) => void;
  onCompleted?: (evt: ParallelTaskEvent<TInput, TOutput>) => void;
  deps?: ParallelHttpDeps;
}): Promise<{
  taskgroupId: string;
  submitted: number;
  completed: ParallelTaskEvent<TInput, TOutput>[];
  failed: Array<{ runId: string; input?: TInput; error: string }>;
}> {
  const deps = options.deps ?? {};
  const sleep =
    deps.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  const now = deps.now ?? Date.now;
  const pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
  const envPollTimeout = process.env.PARALLEL_POLL_TIMEOUT_MS
    ? Number.parseInt(process.env.PARALLEL_POLL_TIMEOUT_MS, 10)
    : NaN;
  const pollTimeoutMs =
    options.pollTimeoutMs ??
    (Number.isFinite(envPollTimeout) && envPollTimeout > 0
      ? envPollTimeout
      : DEFAULT_POLL_TIMEOUT_MS);

  const isResumed = Boolean(options.existingTaskgroupId);
  const taskgroupId =
    options.existingTaskgroupId ?? (await createTaskGroup(deps));

  console.log(
    `[parallel] group ${options.groupIndex}: ${isResumed ? "resuming" : "created"} taskgroup_id=${taskgroupId}`
  );
  options.onTaskgroupCreated?.(taskgroupId);

  let submitted = 0;
  if (!isResumed) {
    for (let i = 0; i < options.inputs.length; i += BATCH_SIZE) {
      const slice = options.inputs.slice(i, i + BATCH_SIZE);
      const runIds = await addRunsBatch(
        taskgroupId,
        slice,
        options.inputSchema,
        options.outputSchema,
        options.processor,
        deps
      );
      submitted += runIds.length;
    }
  }

  const pollStartedAt = now();
  let stragglerSince: number | null = null;
  while (true) {
    const status = await getGroupStatus(taskgroupId, deps);
    const counts = status.task_run_status_counts ?? {};
    const done = (counts.completed ?? 0) + (counts.failed ?? 0) + (counts.cancelled ?? 0);
    const total =
      submitted > 0
        ? submitted
        : Object.values(counts).reduce((sum, n) => sum + (n ?? 0), 0);

    if (!status.is_active) {
      if (isResumed) submitted = total;
      break;
    }

    if (now() - pollStartedAt >= pollTimeoutMs) {
      console.warn(
        `[parallel] group ${options.groupIndex}: poll timeout (${pollTimeoutMs}ms) reached for ${taskgroupId}; cancelling remaining runs`
      );
      await cancelGroup(taskgroupId, deps);
      throw new Error(
        `Parallel taskgroup ${taskgroupId} exceeded poll timeout of ${pollTimeoutMs}ms (resume with --taskgroup-id ${taskgroupId})`
      );
    }

    if (total > 0 && done / total >= STRAGGLER_THRESHOLD) {
      stragglerSince ??= now();
      if (now() - stragglerSince >= STRAGGLER_GRACE_MS) {
        console.warn(
          `[parallel] group ${options.groupIndex}: cancelling ${total - done} straggler(s) after grace period`
        );
        await cancelGroup(taskgroupId, deps);
        if (isResumed) submitted = total;
        break;
      }
    }

    await sleep(pollIntervalMs);
  }

  const completed: ParallelTaskEvent<TInput, TOutput>[] = [];
  const failed: Array<{ runId: string; input?: TInput; error: string }> = [];

  await streamGroupRuns<TInput, TOutput>(taskgroupId, deps, (evt) => {
    if (evt.run.status === "completed" && evt.output?.content) {
      completed.push(evt);
      options.onCompleted?.(evt);
    } else if (evt.run.status !== "completed") {
      failed.push({
        runId: evt.run.run_id,
        input: evt.input?.input,
        error: evt.run.error ?? evt.run.status,
      });
    }
  });

  if (isResumed && submitted === 0) {
    submitted = completed.length + failed.length;
  }

  return { taskgroupId, submitted, completed, failed };
}
