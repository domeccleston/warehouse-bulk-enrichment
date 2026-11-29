/**
 * Bounded-concurrency writer pool for downstream CRM projection.
 *
 * Isolates permanent per-record failures so one invalid record never aborts a
 * 1,000-record batch. Defaults to `maxRetries = 1` because `attioFetch` already
 * handles HTTP 429/5xx retries, avoiding duplicate retry amplification.
 */

const DEFAULT_MAX_RETRIES = 1;

export class AsyncWriterPool<TEvent> {
  private queue: TEvent[] = [];
  private closed = false;
  private workers: Promise<void>[] = [];
  private wakers: Array<() => void> = [];

  public ok = 0;
  public skipped = 0;
  public failed = 0;
  public errors: Array<{ id: string; error: string }> = [];

  constructor(
    concurrency: number,
    private readonly writeItem: (evt: TEvent) => Promise<"written" | "skipped" | void>,
    private readonly identify: (evt: TEvent) => string,
    private readonly maxRetries = DEFAULT_MAX_RETRIES,
    private readonly retryDelayMs = 1_000
  ) {
    for (let i = 0; i < Math.max(1, concurrency); i++) {
      this.workers.push(this.worker());
    }
  }

  enqueue(events: TEvent[]): void {
    this.queue.push(...events);
    while (this.wakers.length > 0 && this.queue.length > 0) {
      this.wakers.shift()!();
    }
  }

  close(): void {
    this.closed = true;
    while (this.wakers.length > 0) {
      this.wakers.shift()!();
    }
  }

  async drain(): Promise<void> {
    await Promise.all(this.workers);
  }

  private async waitForWork(): Promise<void> {
    if (this.queue.length > 0 || this.closed) return;
    await new Promise<void>((resolve) => this.wakers.push(resolve));
  }

  private async worker(): Promise<void> {
    while (true) {
      await this.waitForWork();
      const evt = this.queue.shift();
      if (!evt) {
        if (this.closed) return;
        continue;
      }

      const id = this.identify(evt);
      try {
        const result = await this.writeWithRetry(evt);
        if (result === "skipped") this.skipped++;
        else this.ok++;
      } catch (err) {
        this.failed++;
        this.errors.push({ id, error: (err as Error).message });
      }
    }
  }

  private async writeWithRetry(evt: TEvent): Promise<"written" | "skipped"> {
    let lastError: Error | null = null;
    for (let attempt = 1; attempt <= this.maxRetries; attempt++) {
      try {
        const res = await this.writeItem(evt);
        return res === "skipped" ? "skipped" : "written";
      } catch (err) {
        lastError = err as Error;
        if (!/(429|5\d\d)/.test(lastError.message) || attempt === this.maxRetries) {
          throw lastError;
        }
        await new Promise((r) => setTimeout(r, this.retryDelayMs * attempt));
      }
    }
    throw lastError!;
  }
}
