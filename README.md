# Warehouse Bulk Enrichment

[![CI](https://github.com/domeccleston/warehouse-bulk-enrichment/actions/workflows/ci.yml/badge.svg)](https://github.com/domeccleston/warehouse-bulk-enrichment/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Enrich self-serve signups and score enterprise accounts directly from your SQL warehouse—using **Parallel AI**, **Trigger.dev**, an **append-only warehouse ledger**, and **Attio CRM**.

Built for product-led teams that want to surface enterprise buyers at ~$0.01/enrichment without paying twice on CRM retries or maintaining brittle no-code tables.

---

## Try it locally (30 seconds, no API keys or database)

Requires [Bun](https://bun.sh/) 1.2+.

```bash
git clone https://github.com/domeccleston/warehouse-bulk-enrichment.git
cd warehouse-bulk-enrichment
bun install
bun run demo
```

Open **http://localhost:3001** to step through all three stages against a seeded in-memory warehouse:

- Run **Stage 1 → Stage 2 → Stage 3** and watch exact per-run Slack spend & grade summaries appear.
- Toggle **Simulate CRM 429** on Stage 1, then re-run Stage 1 to see the **ledger-first retry** sync the failed record with **$0.00** extra Parallel API spend.
- Re-run **Stage 3** to see **delta-only CRM writes** (`0 changed, N skipped`) and test the **hallucinated funding sanity cap** (`<50` headcount + `≥$1B` funding) in the live Fit × Engagement calculator.

---

## How it works

```mermaid
flowchart LR
  SQL["Warehouse Cohort SQL<br/>(Postgres or Redshift Data API)"] --> S1["Stage 1 · 05:00 UTC<br/>Enrich multi-user domains"]
  S1 --> L1["Ledger FIRST<br/>gtm.enrichment_events"]
  L1 --> S2["Stage 2 · 05:30 UTC<br/>Enrich people at ≥100 HC"]
  S2 --> L1
  L1 --> S3["Stage 3 · 06:00 UTC<br/>Fit × Engagement Score"]
  S3 --> L2["gtm.company_score_snapshots<br/>(delta-only CRM writes)"]
  L1 -.-> CRM["Attio CRM<br/>(AsyncWriterPool)"]
  L2 -.-> CRM
  S1 -.-> Slack["Slack Spend Telemetry<br/>(exact $/run)"]
  S2 -.-> Slack
  S3 -.-> Slack
```

1. **Stage 1 — Company Enrichment (`05:00 UTC`)**: Queries corporate domains with ≥2 users not enriched in the last 365 days, runs Parallel Task Groups (with 99% straggler grace cutoff), persists to `gtm.enrichment_events` **before** upserting Attio, and posts exact Parallel + Trigger.dev spend to Slack.
2. **Stage 2 — People Enrichment (`05:30 UTC`)**: Joins Stage 1's `gtm.company_enrichment_current` view to enrich only users at companies with ≥100 employees—capturing job title, department, seniority, and LinkedIn URL.
3. **Stage 3 — Account Scoring (`06:00 UTC`)**: Combines **Fit** (category, headcount, funding with hallucination cap) and **Engagement** (MAU, senior MAU, power senior users, MoM growth) into an `A+` / `A` / `B` / `C` priority score, writes immutable daily snapshots to `gtm.company_score_snapshots`, and projects **only changed scores** to Attio.

---

## Customize cohorts and scoring

- **Cohort SQL & thresholds**: [`src/config/cohorts.ts`](src/config/cohorts.ts) — point `analytics.users` and `analytics.events` to your schema, and adjust `minUsersPerCompany`, `minCompanyHeadcountForPeople`, and `recencyTtlDays`.
- **Fit × Engagement weights**: [`src/config/scoring.ts`](src/config/scoring.ts) — customize ICP categories, priority weights (`0.33 × Fit + 0.67 × Engagement`), senior titles, and engagement ramps.

```bash
bun run check   # strict TypeScript check + offline unit tests
```

---

## Connect your warehouse & deploy

Copy `.env.example` to `.env`, choose your warehouse driver, and run migrations:

### Option A: Postgres / Supabase / Neon (default)

```bash
WAREHOUSE_DRIVER=postgres DATABASE_URL=postgres://... bun run migrate
```

### Option B: AWS Redshift Serverless Data API (zero VPC / static creds)

Uses the standard AWS SDK IAM credential chain (or an optional `REDSHIFT_SECRET_ARN`):

```bash
WAREHOUSE_DRIVER=redshift \
AWS_REGION=us-east-1 \
REDSHIFT_WORKGROUP_NAME=your-workgroup \
REDSHIFT_DATABASE=analytics \
bun run migrate
```

*Using Snowflake, BigQuery, or ClickHouse?* Implement the 3-method [`WarehouseClient`](src/warehouse/types.ts) interface, add a `sql/<dialect>/` folder, and add a dialect branch in [`src/warehouse/sql.ts`](src/warehouse/sql.ts) and [`src/ledger/`](src/ledger/events.ts)—no changes needed in Parallel, scoring, Attio, or Trigger tasks.

### Run a manual sample locally

With `ENVIRONMENT=development` (default), warehouse ledger and CRM writes are safely dry-run skipped:

```bash
bun run run:companies --domains stripe.com,linear.app
bun run run:people --emails ada@stripe.com
bun run run:score --limit 25
```

### Deploy schedules on Trigger.dev

```bash
bun run trigger:dev
bun run trigger:deploy
```

Cron schedules only register when `ENVIRONMENT=production` is set in Trigger.dev; staging and dev deployments expose the same task IDs as manual-only tasks.

---

## Project structure

```text
demo/                        # Zero-dependency local 3-stage simulator (`bun run demo`)
sql/
  postgres/                  # Enrichment ledger + score snapshots migrations (JSONB)
  redshift/                  # Enrichment ledger + score snapshots migrations (SUPER)
src/
  config/                    # Editable SQL cohorts (`cohorts.ts`) & scoring rules (`scoring.ts`)
  domain/                    # Personal-email filter, Fit × Engagement scoring, exact spend math
  warehouse/                 # Minimal WarehouseClient (Postgres + Redshift Data API)
  ledger/                    # Idempotent SHA-256 upserts (`ON CONFLICT` / `MERGE`)
  integrations/parallel/     # Parallel Task Groups batching, straggler cutoff, SSE streaming
  integrations/attio/        # Prod-guarded REST client + bounded AsyncWriterPool + writers
  pipelines/                 # Stage 1 (companies), Stage 2 (people), Stage 3 (scoring)
trigger/                     # Trigger.dev tasks + production-only cron schedules
scripts/                     # Migration runner + manual CLI runner
```

## License

[MIT](LICENSE)
