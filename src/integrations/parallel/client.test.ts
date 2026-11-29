import { describe, expect, test } from "bun:test";
import {
  checkRunSpendBudget,
  executeParallelGroup,
  parallelFetchWithRetry,
} from "./client";

describe("Parallel AI client resilience & cost guardrails", () => {
  test("retries transient 429/5xx/network errors with backoff", async () => {
    let attempts = 0;
    const delays: number[] = [];

    const res = await parallelFetchWithRetry(
      "https://api.parallel.ai/v1beta/tasks/groups",
      { method: "POST" },
      {
        maxRetries: 4,
        retryBaseMs: 10,
        sleep: async (ms) => {
          delays.push(ms);
        },
        fetchFn: (async () => {
          attempts++;
          if (attempts === 1) {
            return new Response("rate limited", {
              status: 429,
              headers: { "Retry-After": "1" },
            });
          }
          if (attempts === 2) {
            return new Response("bad gateway", { status: 502 });
          }
          if (attempts === 3) {
            throw new Error("ECONNRESET");
          }
          return new Response(JSON.stringify({ taskgroup_id: "tg_ok" }), {
            status: 200,
          });
        }) as unknown as typeof fetch,
      }
    );

    expect(attempts).toBe(4);
    expect(delays).toEqual([1_000, 20, 40]);
    expect(res.status).toBe(200);
  });

  test("enforces MAX_RUN_SPEND_USD pre-flight budget guardrail", () => {
    const ok = checkRunSpendBudget({
      itemCount: 100,
      processor: "base",
      maxSpendUsd: 5,
    });
    expect(ok.estimatedCostUsd).toBe(1);

    expect(() =>
      checkRunSpendBudget({
        itemCount: 1_000,
        processor: "base",
        maxSpendUsd: 5,
      })
    ).toThrow(/exceeds MAX_RUN_SPEND_USD=\$5\.00/);
  });

  test("resumes an existing taskgroup_id without re-submitting runs and captures failed outcomes", async () => {
    const calledUrls: string[] = [];
    const ssePayload = [
      `data: ${JSON.stringify({
        input: { input: { domain: "stripe.com" } },
        run: { status: "completed", run_id: "run_1", error: null },
        output: { content: { name: "Stripe" } },
      })}`,
      `data: ${JSON.stringify({
        input: { input: { domain: "dead.invalid" } },
        run: { status: "failed", run_id: "run_2", error: "Domain unreachable" },
      })}`,
    ].join("\n\n") + "\n\n";

    const result = await executeParallelGroup<
      { domain: string },
      { name: string }
    >({
      groupIndex: 0,
      inputs: [],
      inputSchema: {},
      outputSchema: {},
      processor: "base",
      existingTaskgroupId: "tg_existing_123",
      pollIntervalMs: 1,
      deps: {
        apiKey: "test-key",
        sleep: async () => {},
        fetchFn: (async (url: string, init?: RequestInit) => {
          calledUrls.push(`${init?.method ?? "GET"} ${url}`);
          if (url.endsWith("/groups/tg_existing_123")) {
            return new Response(
              JSON.stringify({
                status: {
                  is_active: false,
                  task_run_status_counts: { completed: 1, failed: 1 },
                },
              }),
              { status: 200 }
            );
          }
          if (url.includes("/runs?include_input=true")) {
            return new Response(ssePayload, { status: 200 });
          }
          throw new Error(`Unexpected URL: ${url}`);
        }) as unknown as typeof fetch,
      },
    });

    expect(result.taskgroupId).toBe("tg_existing_123");
    expect(calledUrls.some((u) => u.startsWith("POST "))).toBe(false);
    expect(result.completed).toHaveLength(1);
    expect(result.failed).toEqual([
      {
        runId: "run_2",
        input: { domain: "dead.invalid" },
        error: "Domain unreachable",
      },
    ]);
  });

  test("cancels and throws when pollTimeoutMs expires", async () => {
    let clock = 0;
    let cancelled = false;

    await expect(
      executeParallelGroup<{ domain: string }, { name: string }>({
        groupIndex: 0,
        inputs: [{ domain: "slow.com" }],
        inputSchema: {},
        outputSchema: {},
        processor: "base",
        pollIntervalMs: 10,
        pollTimeoutMs: 50,
        deps: {
          apiKey: "test-key",
          now: () => clock,
          sleep: async (ms) => {
            clock += ms;
          },
          fetchFn: (async (url: string, init?: RequestInit) => {
            if (url.endsWith("/groups") && init?.method === "POST") {
              return new Response(JSON.stringify({ taskgroup_id: "tg_slow" }), {
                status: 200,
              });
            }
            if (url.endsWith("/runs") && init?.method === "POST") {
              return new Response(JSON.stringify({ run_ids: ["r1"] }), {
                status: 200,
              });
            }
            if (url.endsWith("/cancel")) {
              cancelled = true;
              return new Response("{}", { status: 200 });
            }
            return new Response(
              JSON.stringify({
                status: { is_active: true, task_run_status_counts: { running: 1 } },
              }),
              { status: 200 }
            );
          }) as unknown as typeof fetch,
        },
      })
    ).rejects.toThrow(/exceeded poll timeout/);

    expect(cancelled).toBe(true);
  });
});
