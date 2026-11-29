# warehouse-bulk-enrichment

[![CI](https://github.com/domeccleston/warehouse-bulk-enrichment/actions/workflows/ci.yml/badge.svg)](https://github.com/domeccleston/warehouse-bulk-enrichment/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Scheduled company enrichment, people enrichment, and account scoring driven by your SQL warehouse. Uses Parallel AI, Trigger.dev, Postgres or the AWS Redshift Data API, Attio, and Slack.

> **Note — Reference implementation:** This repository is primarily reference material extracted from real production warehouse enrichment and PLG scoring pipelines, not a generic plug-and-play framework. It is intentionally opinionated around Postgres/Redshift, Parallel AI, Attio, Trigger.dev, and Slack—meant to be read, forked, and adapted to your own warehouse tables, enrichment providers, and CRM schema.

Results are batch-written to append-only ledger tables in your warehouse (`gtm.enrichment_events`, `gtm.company_score_snapshots`) before a decoupled projection pass syncs unsynced rows to Attio and tracks sync status in `gtm.crm_sync_state`. If a CRM write fails transiently, the next run replays it directly from the warehouse ledger at **$0.00 additional Parallel spend**.

## Local demo (no DB or API keys)

Requires [Bun](https://bun.sh/) 1.2+.

```bash
git clone https://github.com/domeccleston/warehouse-bulk-enrichment.git
cd warehouse-bulk-enrichment
bun install
bun run demo
```

Open http://localhost:3001 (set `DEMO_PORT` to override) to step through all three stages against seeded sample data. You can simulate a CRM 429 failure on Stage 1 to see the ledger retry without extra Parallel spend, re-run Stage 3 to see unchanged scores skipped, and test the scoring inputs interactively.

## Local Postgres quickstart (`migrate` + `seed:local` + `--mock`)

To exercise the real SQL migrations, cohort queries, batched ledger writes, and `gtm.crm_sync_state` replay locally against Postgres with zero paid API keys:

```bash
export WAREHOUSE_DRIVER=postgres
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/app

# 1. Apply migrations (tracked idempotently in gtm.schema_migrations)
bun run migrate

# 2. Seed sample analytics.users and analytics.events tables
bun run seed:local

# 3. Inspect cohort & estimated Parallel cost without calling any APIs
bun run run:companies --dry-run

# 4. Run Stages 1 -> 2 -> 3 locally using deterministic mock enrichments
ENVIRONMENT=production bun run run:companies --mock
ENVIRONMENT=production bun run run:people --mock
ENVIRONMENT=production bun run run:score
```

You can also run explicit domain/email tests in mock mode with no database at all:

```bash
bun run run:companies --domains stripe.com,linear.app --mock
bun run run:people --emails ada@stripe.com --mock
```

## Pipeline architecture

```mermaid
flowchart LR
  Warehouse[(analytics.*)] --> S1[1. Company enrichment]
  S1 --> Ledger[(gtm.enrichment_events)]
  Ledger --> S2[2. People enrichment]
  S2 --> Ledger
  Ledger --> S3[3. Account scoring]
  S3 --> Scores[(gtm.company_score_snapshots)]
  Ledger --> Sync[Decoupled CRM projection]
  Scores --> Sync
  Sync --> SyncState[(gtm.crm_sync_state)]
  Sync -.-> CRM[Attio]
```

1. **Company enrichment.** Pulls corporate domains with at least 2 distinct users (`ORDER BY user_count DESC, domain ASC`), excluding personal/international/disposable/academic domains, domains enriched within 365 days, and domains whose last enrichment failed within 14 days. Enforces `MAX_RUN_SPEND_USD` pre-flight, runs Parallel Task Groups with HTTP retries, poll deadline (`PARALLEL_POLL_TIMEOUT_MS`), and 99%+30s straggler cancellation, batch-writes `completed` and `failed` events to `gtm.enrichment_events`, then replays any unsynced rows in `gtm.company_enrichment_current` to Attio.
2. **People enrichment.** Joins `gtm.company_enrichment_current` directly to enrich users at companies with 100+ employees (capturing title, department, seniority, LinkedIn URL, location, tenure, employment type), batch-writes to `gtm.enrichment_events`, and projects unsynced rows from `gtm.person_enrichment_current` to Attio.
3. **Account scoring.** Combines firmographic fit (category, monotonic headcount bands where ≥2,000 earns 100 pts, funding) and product engagement (MAU, senior MAU, power senior users, monthly growth) into an A+/A/B/C priority score. Guards against hallucinated funding (<50 employees with ≥$1B funding zeroed out), batch-writes changed daily snapshots (including `score_breakdown` JSON) to `gtm.company_score_snapshots`, and projects unsynced scores from `gtm.company_scores_current` to Attio.

### Decoupled CRM replay (`gtm.crm_sync_state`)

Each stage separates warehouse persistence from CRM projection:
- **Step A:** Batch-write enrichment events or score snapshots to the warehouse ledger (parameterized multi-row `INSERT` on Postgres; size-bounded <85 KB chunks with JSON literal capping on Redshift). Parallel Task Groups flush to the ledger individually as each group finishes so a partial timeout never discards paid results from other groups.
- **Step B:** When `ATTIO_API_KEY` is configured in production, query `*_current LEFT JOIN gtm.crm_sync_state` for rows whose latest `event_id` is unsynced (excluding `no_data` people, permanently dead-lettered 4xx errors, and rows that have hit the 5-attempt cap), upsert to Attio, capture `crm_record_id`, and upsert `synced` / `failed` / `failed_permanent` + `attempts` + `last_error` into `gtm.crm_sync_state`. When `ATTIO_API_KEY` is unset (warehouse-only mode), Step B short-circuits cleanly without querying or replaying.

If Attio returns 429/5xx or times out on Stage 1, 2, or 3, the warehouse ledger still retains the enrichment/score and the next run replays only the failed Attio records at **$0.00 Parallel spend** (even when the enrichment cohort is empty or scores are unchanged).

If a Parallel Task Group times out or disconnects mid-poll, the logged `taskgroup_id` can be resumed without re-submitting or double-paying:

```bash
bun run run:companies --taskgroup-id tg_your_logged_id
```

## Expected upstream warehouse schema

Cohort queries in [`src/config/cohorts.ts`](src/config/cohorts.ts) read from two upstream tables (customize table/column names there to match your warehouse, or run `bun run seed:local` to create local Postgres fixtures):

- **`analytics.users`**: `id`, `email`, `full_name`, `deleted_at`, `created_at`
- **`analytics.events`**: `user_id`, `occurred_at`

## Attio custom attributes

Attio projection is optional (skipped when `ATTIO_API_KEY` is unset or `ENVIRONMENT !== "production"`). When enabled, all writers use Attio's `[{ value }]` format (with `domains` / `email_addresses` matching keys) and project:

- **Companies (standard):** `domains`, `name`, `description`, `linkedin`
- **Companies (custom attributes to create in Attio):**
  - Enrichment: `canonical_domain` (text), `employee_count` (number), `employee_range` (text), `industry` (text), `category` (text), `founded` (number), `funding_stage` (text), `total_funding` (text), `hq_city` (text), `hq_country` (text)
  - Scoring: `fit_score` (number), `fit_grade` (text), `engagement_score` (number), `engagement_grade` (text), `priority_score` (number), `priority_grade` (text)
- **People (standard):** `email_addresses`, `name`, `job_title`, `linkedin`
- **People (custom attributes to create in Attio):** `department` (text), `seniority` (text), `city` (text), `country` (text), `tenure_months` (number), `employment_type` (text)

## Configuration & testing

- Cohort SQL and thresholds: [`src/config/cohorts.ts`](src/config/cohorts.ts)
- Fit and engagement weights: [`src/config/scoring.ts`](src/config/scoring.ts)
- Environment variables: [`.env.example`](.env.example)

Run typechecks and unit tests (never touches `DATABASE_URL`):

```bash
bun run check
```

To also run the live PostgreSQL integration tests against a **disposable** database (drops and recreates the `gtm` and `analytics` schemas), pass `TEST_DATABASE_URL` explicitly:

```bash
TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/warehouse_enrichment_test bun run check
```

## Setup and deployment

Copy `.env.example` to `.env`, select a warehouse driver, and apply the SQL migrations.

Postgres (default):

```bash
WAREHOUSE_DRIVER=postgres DATABASE_URL=postgres://... bun run migrate
```

AWS Redshift Serverless Data API (uses the standard AWS SDK credential chain, or `REDSHIFT_SECRET_ARN`):

```bash
WAREHOUSE_DRIVER=redshift \
AWS_REGION=us-east-1 \
REDSHIFT_WORKGROUP_NAME=your-workgroup \
REDSHIFT_DATABASE=analytics \
bun run migrate
```

To use another warehouse (Snowflake, BigQuery, ClickHouse), implement [`WarehouseClient`](src/warehouse/types.ts), add a `sql/<dialect>/` directory, and add a dialect branch in [`src/warehouse/sql.ts`](src/warehouse/sql.ts) and [`src/ledger/`](src/ledger/events.ts).

Deploy scheduled jobs on Trigger.dev. Production registers a single orchestrated `daily-pipeline-schedule` (`0 5 * * *` in [`trigger/daily-pipeline.ts`](trigger/daily-pipeline.ts)) that chains `company-enrichment` → `people-enrichment` → `score-companies` via `triggerAndWait` with `queue: { concurrencyLimit: 1 }` on every task so stages never drift or double-bill:

```bash
bun run trigger:dev
bun run trigger:deploy
```

## Structure

```text
demo/                        Local 3-stage simulator (bun run demo)
sql/postgres/                JSONB ledger, score snapshot, CRM sync state & local seed SQL
sql/redshift/                SUPER ledger, score snapshot & CRM sync state migrations
src/config/                  Cohort SQL and scoring weights
src/domain/                  Personal/academic domain filter, scoring, cost calculation
src/warehouse/               WarehouseClient adapters (Postgres, Redshift Data API) & migration runner
src/ledger/                  Batched idempotent enrichment, score, and CRM sync state ledgers
src/integrations/parallel/   Retry-aware Task Group batching, budget cap, straggler cancel, resume
src/integrations/attio/      Retry-aware Attio client, bounded writer pool, full-attribute upserts
src/pipelines/               Decoupled Stage 1, 2, and 3 orchestration
trigger/                     Trigger.dev tasks and chained daily-pipeline schedule
scripts/                     Migration, local seed, and manual/mock/dry-run CLIs
```

## License

[MIT](LICENSE)
