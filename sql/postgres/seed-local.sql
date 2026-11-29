-- Local PostgreSQL development seed for `analytics.users` and `analytics.events`.
--
-- Applies idempotently (replaces sample seed rows) so you can run Stages 1-3
-- locally against a real Postgres database using `bun run seed:local`.

CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.users (
  id          BIGSERIAL PRIMARY KEY,
  email       TEXT NOT NULL UNIQUE,
  full_name   TEXT,
  deleted_at  TIMESTAMPTZ,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS analytics.events (
  id          BIGSERIAL PRIMARY KEY,
  user_id     BIGINT NOT NULL REFERENCES analytics.users(id) ON DELETE CASCADE,
  occurred_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_analytics_events_user_time
  ON analytics.events (user_id, occurred_at DESC);

TRUNCATE TABLE analytics.events, analytics.users RESTART IDENTITY CASCADE;

INSERT INTO analytics.users (email, full_name, created_at) VALUES
  -- High-fit enterprise SaaS (stripe.com)
  ('ada@stripe.com', 'Ada Lovelace', NOW() - INTERVAL '90 days'),
  ('grace@stripe.com', 'Grace Hopper', NOW() - INTERVAL '75 days'),
  ('linus@stripe.com', 'Linus Dev', NOW() - INTERVAL '60 days'),
  ('margaret@stripe.com', 'Margaret Hamilton', NOW() - INTERVAL '40 days'),
  -- Mid-enterprise Financial Services (monzo.com)
  ('alan@monzo.com', 'Alan Turing', NOW() - INTERVAL '80 days'),
  ('maya@monzo.com', 'Maya Ops', NOW() - INTERVAL '50 days'),
  ('liam@monzo.com', 'Liam Eng', NOW() - INTERVAL '25 days'),
  -- High-fit growth SaaS (linear.app)
  ('karri@linear.app', 'Karri Product', NOW() - INTERVAL '120 days'),
  ('sam@linear.app', 'Sam Designer', NOW() - INTERVAL '45 days'),
  -- Tiny company used to verify hallucinated funding guard (tinyhallucination.io)
  ('founder@tinyhallucination.io', 'Alex Founder', NOW() - INTERVAL '30 days'),
  ('ops@tinyhallucination.io', 'Jordan Ops', NOW() - INTERVAL '20 days'),
  -- Small retail shop below 100 HC (smallshop.io)
  ('owner@smallshop.io', 'Ben Owner', NOW() - INTERVAL '35 days'),
  ('staff@smallshop.io', 'Clara Staff', NOW() - INTERVAL '15 days'),
  -- Contractor subdomain (partners.acme.com -> canonical acme.com)
  ('lead@partners.acme.com', 'Pat Partner', NOW() - INTERVAL '18 days'),
  ('eng@partners.acme.com', 'Casey Contractor', NOW() - INTERVAL '12 days'),
  -- Filtered out (<2 users)
  ('solo@solo-founder.ai', 'Solo Founder', NOW() - INTERVAL '10 days'),
  -- Filtered out (personal / academic domains)
  ('alice@gmail.com', 'Alice Personal', NOW() - INTERVAL '50 days'),
  ('bob@gmail.com', 'Bob Personal', NOW() - INTERVAL '40 days'),
  ('student@stanford.edu', 'Stu Academic', NOW() - INTERVAL '30 days'),
  ('prof@stanford.edu', 'Prof Academic', NOW() - INTERVAL '20 days');

-- Power senior users (25 events in last 30d)
INSERT INTO analytics.events (user_id, occurred_at)
SELECT u.id, NOW() - (g || ' hours')::INTERVAL
FROM analytics.users u, generate_series(1, 25) g
WHERE u.email IN ('ada@stripe.com', 'grace@stripe.com', 'alan@monzo.com', 'karri@linear.app');

-- Regular active users (6 events in last 30d)
INSERT INTO analytics.events (user_id, occurred_at)
SELECT u.id, NOW() - (g || ' days')::INTERVAL
FROM analytics.users u, generate_series(1, 6) g
WHERE u.email IN ('linus@stripe.com', 'margaret@stripe.com', 'maya@monzo.com', 'sam@linear.app', 'founder@tinyhallucination.io');

-- Prior-month baseline events (35-40 days ago) for growth calculation
INSERT INTO analytics.events (user_id, occurred_at)
SELECT u.id, NOW() - ((34 + g) || ' days')::INTERVAL
FROM analytics.users u, generate_series(1, 5) g
WHERE u.email IN ('ada@stripe.com', 'alan@monzo.com', 'karri@linear.app');
