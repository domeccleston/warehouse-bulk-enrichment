# Warehouse-First Bulk Enrichment Pipeline

A production-grade, two-stage daily bulk enrichment template built on **SQL + Trigger.dev + Parallel AI Task Groups + Append-Only Warehouse Ledger + Attio CRM + Slack Cost Telemetry**.

Designed for product-led / high-volume B2B teams that want to surface enterprise buyers inside self-serve signups at roughly **1/10th the unit cost** of no-code enrichment platforms — without ever paying an enrichment API twice on a CRM retry.

```text
Stage 1 (05:00 UTC) — Company Enrichment
  Warehouse Cohort SQL (corporate domains with >=2 users, not enriched in 365d)
     │
     ▼
  Parallel AI Task Groups (5 concurrent groups, 99% straggler grace cutoff, SSE stream)
     │
     ▼
  1. Write to Warehouse Ledger FIRST (`gtm.enrichment_events` — idempotent UPSERT/MERGE)
  2. Project to CRM (`AsyncWriterPool`, concurrency=5, 429/5xx backoff)
  3. Post exact run cost (Parallel + Trigger.dev) to Slack

Stage 2 (05:30 UTC) — People Enrichment
  Warehouse Cohort SQL (users at companies with headcount >= 100 from Stage 1)
     │
     ▼
  Parallel AI Task Groups (`base` tier @ $0.01/call) → Ledger FIRST → CRM → Slack spend alert
```

## Five patterns this template encodes

1. **Two-stage SQL funnel**: Instead of enriching every signup, Stage 1 enriches multi-user corporate domains to get headcount, and Stage 2 only enriches people at companies clearing your ICP size threshold (e.g. ≥100 employees).
2. **Warehouse-first append-only ledger (`gtm.enrichment_events` + `*_current` views)**: Every completed enrichment is written idempotently (`sha256(provider:operation:entity:key:runId)`) *before* projecting to Attio/CRM. If the CRM rate-limits or fails, retries read from your ledger and never pay Parallel twice.
3. **Dual warehouse adapter (`postgres` default + `redshift` Data API)**: Works out of the box with Postgres / Supabase / Neon via `DATABASE_URL`, or flip `WAREHOUSE_DRIVER=redshift` to use the **AWS Redshift Serverless Data API** with IAM roles / Secrets Manager (zero VPC peering or static DB passwords).
4. **Streaming bounded-concurrency sink + straggler cutoff**: Parallel Task Groups stream SSE completions straight into `AsyncWriterPool` while running, and cancel 1% tail stragglers after a 30-second grace period so a single stuck task never hangs a 1,000-record run.
5. **Exact per-run spend visibility + safe-by-default non-prod guards**: Every run posts exact Parallel API + Trigger.dev compute cost to Slack. Outside `ENVIRONMENT=production`, ledger writes and CRM upserts are skipped and cron schedules downgrade to manual-only tasks.

## Quickstart

Requires [Bun](https://bun.sh/) 1.2+.

```bash
bun install
cp .env.example .env
bun run check        # strict TypeScript check + offline unit tests
```

### 1. Create the enrichment ledger schema

For **Postgres / Supabase / Neon** (default):

```bash
WAREHOUSE_DRIVER=postgres DATABASE_URL=postgres://... bun run migrate
```

For **AWS Redshift Serverless Data API**:

```bash
WAREHOUSE_DRIVER=redshift \
AWS_REGION=us-east-1 \
REDSHIFT_WORKGROUP_NAME=your-workgroup \
REDSHIFT_DATABASE=analytics \
bun run migrate
```

### 2. Customize your cohort SQL

Edit [`src/config/cohorts.ts`](src/config/cohorts.ts) to point `analytics.users` to your own users table, adjust `minUsersPerCompany` / `minCompanyHeadcountForPeople`, and tune `recencyTtlDays`.

### 3. Run a small manual sample locally

With `ENVIRONMENT=development` (default), Parallel executes and prints results while warehouse ledger and Attio writes are safely dry-run skipped:

```bash
bun run run:companies --domains stripe.com,linear.app
bun run run:people --emails ada@stripe.com
```

Or pull a bounded slice from your warehouse queue:

```bash
bun run run:companies --limit 10
bun run run:people --limit 10
```

Set `ENVIRONMENT=production` once you've verified the sample output.

### 4. Deploy scheduled pipelines on Trigger.dev

```bash
bun run trigger:dev     # local Trigger.dev worker
bun run trigger:deploy  # deploy company-enrichment & people-enrichment tasks + crons
```

Schedules only activate when `ENVIRONMENT=production` is set in your Trigger.dev environment variables.

## Unit economics example (Parallel `base` tier)

At $0.01/call on Parallel's `base` processor:
- **100,000 enrichments / month** ≈ **$1,000 / month**
- Every daily run posts exact spend (`submitted × processorRate` + Trigger.dev compute seconds) to Slack so RevOps and Finance can track burn against forecast in real time.

## Repository layout

```text
sql/
  postgres/001-enrichment-ledger.sql   # JSONB append-only ledger + *_current views
  redshift/001-enrichment-ledger.sql   # SUPER append-only ledger + *_current views
src/
  config/cohorts.ts                    # Editable Stage 1 & Stage 2 cohort SQL + thresholds
  domain/email-domains.ts              # Shared personal-email SQL filter + contractor stripping
  domain/cost.ts                       # Exact Parallel + Trigger.dev spend calculator & Slack report
  warehouse/                           # Minimal WarehouseClient (Postgres + Redshift Data API)
  ledger/events.ts                     # Deterministic SHA-256 eventId + idempotent UPSERT/MERGE
  integrations/parallel/               # Task Group batching, 99% straggler cutoff, SSE streaming
  integrations/attio/                  # Guarded REST client + AsyncWriterPool + company/person writers
  pipelines/                           # Stage 1 (company) & Stage 2 (people) orchestration
trigger/
  company-enrichment.ts                # Trigger.dev task + prod-only cron (05:00 UTC)
  people-enrichment.ts                 # Trigger.dev task + prod-only cron (05:30 UTC)
scripts/
  migrate.ts                           # Dialect-aware ledger migration runner
  run-local.ts                         # Manual CLI runner (--limit / --domains / --emails)
```

## License

MIT
