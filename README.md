# warehouse-bulk-enrichment

[![CI](https://github.com/domeccleston/warehouse-bulk-enrichment/actions/workflows/ci.yml/badge.svg)](https://github.com/domeccleston/warehouse-bulk-enrichment/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Scheduled company enrichment, people enrichment, and account scoring driven by your SQL warehouse. Uses Parallel AI, Trigger.dev, Postgres or the AWS Redshift Data API, Attio, and Slack.

Results are written to an append-only ledger table in your warehouse before being synced to the CRM. If a CRM write fails and retries, you do not pay the enrichment API twice.

## Local demo

Requires [Bun](https://bun.sh/) 1.2+. No API keys or database needed.

```bash
git clone https://github.com/domeccleston/warehouse-bulk-enrichment.git
cd warehouse-bulk-enrichment
bun install
bun run demo
```

Open http://localhost:3001 to step through all three stages against seeded sample data. You can simulate a CRM 429 failure on stage 1 to see the ledger retry without extra Parallel spend, re-run stage 3 to see unchanged scores skipped, and test the scoring inputs interactively.

## Pipeline stages

```mermaid
flowchart LR
  Warehouse[(Warehouse)] --> S1[1. Company enrichment]
  S1 --> Ledger[(gtm.enrichment_events)]
  Ledger --> S2[2. People enrichment]
  S2 --> Ledger
  Ledger --> S3[3. Account scoring]
  S3 --> Scores[(gtm.company_score_snapshots)]
  Ledger -.-> CRM[Attio]
  Scores -.-> CRM
```

1. **Company enrichment (05:00 UTC).** Pulls corporate domains with at least 2 users that have not been enriched in 365 days. Runs Parallel Task Groups in batches, writes results to `gtm.enrichment_events`, upserts companies in Attio, and posts run cost to Slack.
2. **People enrichment (05:30 UTC).** Joins `gtm.company_enrichment_current` to enrich users at companies with 100+ employees, capturing title, department, seniority, and LinkedIn URL.
3. **Account scoring (06:00 UTC).** Combines firmographic fit (category, headcount, funding) and product engagement (MAU, senior MAU, power senior users, monthly growth) into an A+/A/B/C priority score. Writes daily snapshots to `gtm.company_score_snapshots` and only updates Attio when a score changes. Small companies (<50 employees) with reported funding over $1B have funding zeroed out before scoring to guard against bad web data.

## Configuration

- Cohort SQL and thresholds: [`src/config/cohorts.ts`](src/config/cohorts.ts)
- Fit and engagement weights: [`src/config/scoring.ts`](src/config/scoring.ts)
- Environment variables: [`.env.example`](.env.example)

Run typechecks and unit tests:

```bash
bun run check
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

Run a small manual sample locally. Ledger and CRM writes are skipped unless `ENVIRONMENT=production`:

```bash
bun run run:companies --domains stripe.com,linear.app
bun run run:people --emails ada@stripe.com
bun run run:score --limit 25
```

Deploy scheduled jobs on Trigger.dev (cron schedules only register when `ENVIRONMENT=production`):

```bash
bun run trigger:dev
bun run trigger:deploy
```

## Structure

```text
demo/                        Local 3-stage simulator (bun run demo)
sql/postgres/                JSONB ledger and score snapshot migrations
sql/redshift/                SUPER ledger and score snapshot migrations
src/config/                  Cohort SQL and scoring weights
src/domain/                  Personal email filter, scoring, cost calculation
src/warehouse/               WarehouseClient adapters (Postgres, Redshift Data API)
src/ledger/                  Idempotent SHA-256 event and score upserts
src/integrations/parallel/   Task Group batching, straggler cancellation, SSE reader
src/integrations/attio/      Retry-aware Attio client, bounded writer pool, upserts
src/pipelines/               Stage 1, 2, and 3 orchestration
trigger/                     Trigger.dev tasks and schedules
scripts/                     Migration and manual run CLIs
```

## License

[MIT](LICENSE)
