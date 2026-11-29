const PARALLEL_BASE_URL = "https://api.parallel.ai";
const BATCH_SIZE = 100;
const POLL_INTERVAL_MS = 5_000;
/** Once 99% of runs in a group finish, wait 30s then cancel stragglers. */
const STRAGGLER_THRESHOLD = 0.99;
const STRAGGLER_GRACE_MS = 30_000;

export interface ParallelTaskEvent<TInput, TOutput> {
  input: { input: TInput };
  run: { status: string; run_id: string; error: string | null };
  output?: { content: TOutput };
}

function getApiKey(): string {
  const key = process.env.PARALLEL_API_KEY;
  if (!key) throw new Error("PARALLEL_API_KEY is not set");
  return key;
}

export function chunkArray<T>(items: T[], groups: number): T[][] {
  const count = Math.max(1, Math.min(groups, items.length));
  const chunks: T[][] = Array.from({ length: count }, () => []);
  items.forEach((item, idx) => chunks[idx % count]!.push(item));
  return chunks;
}

async function createTaskGroup(): Promise<string> {
  const res = await fetch(`${PARALLEL_BASE_URL}/v1beta/tasks/groups`, {
    method: "POST",
    headers: { "x-api-key": getApiKey(), "Content-Type": "application/json" },
    body: JSON.stringify({}),
  });
  if (!res.ok) throw new Error(`Parallel create group failed (${res.status}): ${await res.text()}`);
  return ((await res.json()) as { taskgroup_id: string }).taskgroup_id;
}

async function addRunsBatch<TInput>(
  taskgroupId: string,
  inputs: TInput[],
  inputSchema: Record<string, unknown>,
  outputSchema: Record<string, unknown>,
  processor: string
): Promise<string[]> {
  const res = await fetch(
    `${PARALLEL_BASE_URL}/v1beta/tasks/groups/${taskgroupId}/runs`,
    {
      method: "POST",
      headers: { "x-api-key": getApiKey(), "Content-Type": "application/json" },
      body: JSON.stringify({
        default_task_spec: {
          input_schema: inputSchema,
          output_schema: outputSchema,
        },
        inputs: inputs.map((input) => ({ input, processor })),
      }),
    }
  );
  if (!res.ok) throw new Error(`Parallel add runs failed (${res.status}): ${await res.text()}`);
  return ((await res.json()) as { run_ids: string[] }).run_ids;
}

async function getGroupStatus(taskgroupId: string) {
  const res = await fetch(
    `${PARALLEL_BASE_URL}/v1beta/tasks/groups/${taskgroupId}`,
    { headers: { "x-api-key": getApiKey() } }
  );
  if (!res.ok) throw new Error(`Parallel group status failed (${res.status}): ${await res.text()}`);
  return (
    (await res.json()) as {
      status: {
        is_active: boolean;
        task_run_status_counts: Record<string, number>;
      };
    }
  ).status;
}

async function cancelGroup(taskgroupId: string): Promise<void> {
  const res = await fetch(
    `${PARALLEL_BASE_URL}/v1beta/tasks/groups/${taskgroupId}/cancel`,
    { method: "POST", headers: { "x-api-key": getApiKey() } }
  );
  if (!res.ok) {
    console.warn(`[parallel] cancel ${taskgroupId} returned ${res.status}`);
  }
}

async function streamGroupRuns<TInput, TOutput>(
  taskgroupId: string,
  onEvent?: (evt: ParallelTaskEvent<TInput, TOutput>) => void
): Promise<ParallelTaskEvent<TInput, TOutput>[]> {
  const res = await fetch(
    `${PARALLEL_BASE_URL}/v1beta/tasks/groups/${taskgroupId}/runs?include_input=true&include_output=true`,
    { headers: { "x-api-key": getApiKey(), Accept: "text/event-stream" } }
  );
  if (!res.ok) throw new Error(`Parallel stream failed (${res.status}): ${await res.text()}`);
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
 * Executes one Parallel Task Group:
 * 1. Submits inputs in batches of 100.
 * 2. Polls status until complete (cancelling stragglers after 99% + 30s grace).
 * 3. Streams completed events and invokes `onCompleted` as they arrive.
 */
export async function executeParallelGroup<TInput, TOutput>(options: {
  groupIndex: number;
  inputs: TInput[];
  inputSchema: Record<string, unknown>;
  outputSchema: Record<string, unknown>;
  processor: string;
  onCompleted?: (evt: ParallelTaskEvent<TInput, TOutput>) => void;
}): Promise<{
  submitted: number;
  completed: ParallelTaskEvent<TInput, TOutput>[];
  failed: Array<{ runId: string; error: string }>;
}> {
  const taskgroupId = await createTaskGroup();
  let submitted = 0;

  for (let i = 0; i < options.inputs.length; i += BATCH_SIZE) {
    const slice = options.inputs.slice(i, i + BATCH_SIZE);
    const runIds = await addRunsBatch(
      taskgroupId,
      slice,
      options.inputSchema,
      options.outputSchema,
      options.processor
    );
    submitted += runIds.length;
  }

  let stragglerSince: number | null = null;
  while (true) {
    const status = await getGroupStatus(taskgroupId);
    const counts = status.task_run_status_counts ?? {};
    const done = (counts.completed ?? 0) + (counts.failed ?? 0) + (counts.cancelled ?? 0);

    if (!status.is_active) break;

    if (submitted > 0 && done / submitted >= STRAGGLER_THRESHOLD) {
      stragglerSince ??= Date.now();
      if (Date.now() - stragglerSince >= STRAGGLER_GRACE_MS) {
        console.warn(
          `[parallel] group ${options.groupIndex}: cancelling ${submitted - done} straggler(s) after grace period`
        );
        await cancelGroup(taskgroupId);
        break;
      }
    }

    await new Promise((r) => setTimeout(r, POLL_INTERVAL_MS));
  }

  const completed: ParallelTaskEvent<TInput, TOutput>[] = [];
  const failed: Array<{ runId: string; error: string }> = [];

  await streamGroupRuns<TInput, TOutput>(taskgroupId, (evt) => {
    if (evt.run.status === "completed" && evt.output?.content) {
      completed.push(evt);
      options.onCompleted?.(evt);
    } else if (evt.run.status !== "completed") {
      failed.push({
        runId: evt.run.run_id,
        error: evt.run.error ?? evt.run.status,
      });
    }
  });

  return { submitted, completed, failed };
}
