import { describe, expect, test } from "bun:test";
import { AsyncWriterPool } from "./pool";
import { parseFullNameForAttio, writePersonToAttio } from "./writers";

describe("AsyncWriterPool & Attio writers", () => {
  test("processes concurrent items, retries 429s, and isolates permanent failures", async () => {
    let attemptsForFlaky = 0;

    const pool = new AsyncWriterPool<{ id: string }>(
      3,
      async (item) => {
        if (item.id === "skip-me") return "skipped";
        if (item.id === "flaky") {
          attemptsForFlaky++;
          if (attemptsForFlaky < 2) throw new Error("Attio upsert failed (429): rate limit");
          return "written";
        }
        if (item.id === "bad-400") {
          throw new Error("Attio upsert failed (400): invalid field");
        }
        return "written";
      },
      (item) => item.id,
      3,
      5
    );

    pool.enqueue([
      { id: "ok-1" },
      { id: "skip-me" },
      { id: "flaky" },
      { id: "bad-400" },
      { id: "ok-2" },
    ]);
    pool.close();
    await pool.drain();

    expect(attemptsForFlaky).toBe(2);
    expect(pool.ok).toBe(3);
    expect(pool.skipped).toBe(1);
    expect(pool.failed).toBe(1);
    expect(pool.errors[0]?.id).toBe("bad-400");
  });

  test("parses full names for Attio and skips No data found people", async () => {
    expect(parseFullNameForAttio("Ada Byron Lovelace")).toEqual({
      first_name: "Ada",
      last_name: "Byron Lovelace",
      full_name: "Ada Byron Lovelace",
    });
    expect(parseFullNameForAttio("Prince")).toEqual({
      first_name: "Prince",
      last_name: "",
      full_name: "Prince",
    });
    expect(parseFullNameForAttio("   ")).toBeNull();

    const skipped = await writePersonToAttio("ghost@acme.com", {
      full_name: "Ghost User",
      job_title: "",
      department: "Unknown",
      seniority: "Unknown",
      linkedin_url: "",
      city: "",
      country: "",
      tenure_months: 0,
      employment_type: "No data found",
    });
    expect(skipped).toEqual({ status: "skipped", recordId: null });
  });
});
