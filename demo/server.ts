import { readFileSync } from "node:fs";
import { join } from "node:path";
import { ENRICHMENT_DEFAULTS } from "../src/config/cohorts";
import { SCORING_CONFIG } from "../src/config/scoring";
import { formatEnrichmentSlackSummary } from "../src/domain/cost";
import { isPersonalEmailDomain } from "../src/domain/email-domains";
import {
  hasScoreChanged,
  parseFundingUsd,
  scoreAccountPriority,
  type AccountScore,
  type StoredScoreSummary,
} from "../src/domain/scoring";
import { enrichmentEventId } from "../src/ledger/events";

interface SeedUser {
  email: string;
  fullName: string;
  seniority: string;
  jobTitle: string;
  active30d: boolean;
  powerUser: boolean;
}

interface SeedAccount {
  domain: string;
  userCount: number;
  mau30d: number;
  mauPreviousMonth: number;
  enrichedDaysAgo: number | null;
  parallelCompany: {
    name: string;
    headcount: number;
    category: string;
    totalFunding: string;
    country: string;
  };
  users: SeedUser[];
}

const SEED_ACCOUNTS: SeedAccount[] = [
  {
    domain: "stripe.com",
    userCount: 25,
    mau30d: 34,
    mauPreviousMonth: 14,
    enrichedDaysAgo: null,
    parallelCompany: {
      name: "Stripe",
      headcount: 8_000,
      category: "Software & SaaS",
      totalFunding: "$8.7B",
      country: "US",
    },
    users: [
      { email: "ada@stripe.com", fullName: "Ada Lovelace", seniority: "VP", jobTitle: "VP Engineering", active30d: true, powerUser: true },
      { email: "grace@stripe.com", fullName: "Grace Hopper", seniority: "Director", jobTitle: "Director of Platform", active30d: true, powerUser: true },
      { email: "linus@stripe.com", fullName: "Linus Dev", seniority: "Senior IC", jobTitle: "Staff Engineer", active30d: true, powerUser: false },
    ],
  },
  {
    domain: "monzo.com",
    userCount: 16,
    mau30d: 24,
    mauPreviousMonth: 12,
    enrichedDaysAgo: null,
    parallelCompany: {
      name: "Monzo",
      headcount: 3_500,
      category: "Financial Services",
      totalFunding: "$1.5B",
      country: "GB",
    },
    users: [
      { email: "alan@monzo.com", fullName: "Alan Turing", seniority: "C-Level", jobTitle: "CTO", active30d: true, powerUser: true },
      { email: "maya@monzo.com", fullName: "Maya Ops", seniority: "Director", jobTitle: "Director of Product", active30d: true, powerUser: false },
    ],
  },
  {
    domain: "linear.app",
    userCount: 12,
    mau30d: 18,
    mauPreviousMonth: 11,
    enrichedDaysAgo: null,
    parallelCompany: {
      name: "Linear",
      headcount: 140,
      category: "Software & SaaS",
      totalFunding: "$52M",
      country: "US",
    },
    users: [
      { email: "karri@linear.app", fullName: "Karri Product", seniority: "C-Level", jobTitle: "CEO", active30d: true, powerUser: true },
      { email: "sam@linear.app", fullName: "Sam Designer", seniority: "Mid-Level IC", jobTitle: "Product Designer", active30d: true, powerUser: false },
    ],
  },
  {
    domain: "tinyhallucination.io",
    userCount: 3,
    mau30d: 4,
    mauPreviousMonth: 3,
    enrichedDaysAgo: null,
    parallelCompany: {
      name: "Tiny Agency",
      headcount: 14,
      category: "Software & SaaS",
      totalFunding: "$737B", // Intentional hallucinated mega-funding to demo sanity cap
      country: "US",
    },
    users: [
      { email: "founder@tinyhallucination.io", fullName: "Alex Founder", seniority: "C-Level", jobTitle: "Founder", active30d: true, powerUser: false },
    ],
  },
  {
    domain: "smallshop.io",
    userCount: 4,
    mau30d: 5,
    mauPreviousMonth: 5,
    enrichedDaysAgo: null,
    parallelCompany: {
      name: "Small Shop",
      headcount: 18,
      category: "Consumer & Retail",
      totalFunding: "$0",
      country: "US",
    },
    users: [
      { email: "owner@smallshop.io", fullName: "Ben Owner", seniority: "C-Level", jobTitle: "Owner", active30d: true, powerUser: false },
    ],
  },
  {
    domain: "alreadyenriched.com",
    userCount: 8,
    mau30d: 12,
    mauPreviousMonth: 9,
    enrichedDaysAgo: 12, // Within 365-day TTL
    parallelCompany: {
      name: "Already Enriched Co",
      headcount: 650,
      category: "Software & SaaS",
      totalFunding: "$180M",
      country: "US",
    },
    users: [
      { email: "vp@alreadyenriched.com", fullName: "Priya VP", seniority: "VP", jobTitle: "VP Sales", active30d: true, powerUser: true },
    ],
  },
  {
    domain: "solo-founder.ai",
    userCount: 1, // Below >= 2 users filter
    mau30d: 1,
    mauPreviousMonth: 0,
    enrichedDaysAgo: null,
    parallelCompany: {
      name: "Solo AI",
      headcount: 1,
      category: "Software & SaaS",
      totalFunding: "$0",
      country: "US",
    },
    users: [],
  },
  {
    domain: "gmail.com",
    userCount: 420, // Filtered out as personal email domain
    mau30d: 180,
    mauPreviousMonth: 150,
    enrichedDaysAgo: null,
    parallelCompany: {
      name: "Personal Gmail",
      headcount: 0,
      category: "Other",
      totalFunding: "$0",
      country: "US",
    },
    users: [],
  },
];

interface DemoState {
  companyLedger: Map<
    string,
    {
      eventId: string;
      name: string;
      headcount: number;
      category: string;
      totalFunding: string;
      country: string;
      crmSynced: boolean;
      enrichedDaysAgo: number;
    }
  >;
  personLedger: Map<
    string,
    {
      email: string;
      eventId: string;
      domain: string;
      fullName: string;
      jobTitle: string;
      seniority: string;
      crmSynced: boolean;
    }
  >;
  scoreLedger: Map<string, AccountScore>;
  totalParallelSpendUsd: number;
  slackFeed: Array<{ stage: string; timestamp: string; text: string }>;
}

function createInitialState(): DemoState {
  const state: DemoState = {
    companyLedger: new Map(),
    personLedger: new Map(),
    scoreLedger: new Map(),
    totalParallelSpendUsd: 0,
    slackFeed: [],
  };

  // Pre-seed the already-enriched company (enriched 12 days ago) in the ledger
  const existing = SEED_ACCOUNTS.find((a) => a.domain === "alreadyenriched.com")!;
  state.companyLedger.set(existing.domain, {
    eventId: enrichmentEventId({
      entityType: "company",
      entityKey: existing.domain,
      provider: "parallel",
      operation: "company_profile",
      completedAt: new Date(Date.now() - 12 * 86_400_000),
      outcome: "completed",
      sourceRunId: "run_prev_12d",
    }),
    ...existing.parallelCompany,
    crmSynced: true,
    enrichedDaysAgo: 12,
  });

  return state;
}

let state = createInitialState();

function serializeState() {
  const seniorSet = new Set<string>(SCORING_CONFIG.seniorityTitles);
  const accounts = SEED_ACCOUNTS.map((acc) => {
    const ledgerCo = state.companyLedger.get(acc.domain) ?? null;
    const enrichedPeople = [...state.personLedger.values()].filter(
      (p) => p.domain === acc.domain
    );
    const score = state.scoreLedger.get(acc.domain) ?? null;

    let stage1Status = "Queued (needs enrichment)";
    if (isPersonalEmailDomain(acc.domain)) stage1Status = "Filtered (personal email)";
    else if (acc.userCount < ENRICHMENT_DEFAULTS.minUsersPerCompany)
      stage1Status = "Filtered (<2 users)";
    else if (ledgerCo && ledgerCo.enrichedDaysAgo > 0)
      stage1Status = `Skipped (enriched ${ledgerCo.enrichedDaysAgo}d ago)`;
    else if (ledgerCo && !ledgerCo.crmSynced)
      stage1Status = "Ledger saved · CRM retry pending";
    else if (ledgerCo) stage1Status = "Enriched → Ledger + CRM";

    let stage2Status = "Waiting on Stage 1";
    if (isPersonalEmailDomain(acc.domain) || acc.userCount < 2) {
      stage2Status = "—";
    } else if (ledgerCo && ledgerCo.headcount < ENRICHMENT_DEFAULTS.minCompanyHeadcountForPeople) {
      stage2Status = `Filtered (<100 HC: ${ledgerCo.headcount})`;
    } else if (enrichedPeople.length > 0) {
      const seniors = enrichedPeople.filter((p) => seniorSet.has(p.seniority)).length;
      stage2Status = `${enrichedPeople.length} enriched (${seniors} senior)`;
    } else if (ledgerCo) {
      stage2Status = `Eligible (${acc.users.length} people)`;
    }

    return {
      domain: acc.domain,
      userCount: acc.userCount,
      mau30d: acc.mau30d,
      stage1Status,
      stage2Status,
      company: ledgerCo,
      people: enrichedPeople,
      score,
    };
  });

  return {
    accounts,
    totals: {
      companyLedgerRows: state.companyLedger.size,
      personLedgerRows: state.personLedger.size,
      scoreSnapshots: state.scoreLedger.size,
      totalParallelSpendUsd: Number(state.totalParallelSpendUsd.toFixed(4)),
    },
    slackFeed: state.slackFeed,
  };
}

function runStage1(simulateCrmFailure: boolean) {
  let parallelCalls = 0;
  let ledgerWritten = 0;
  let crmOk = 0;
  let crmFailed = 0;
  let firstError: string | undefined;

  for (const acc of SEED_ACCOUNTS) {
    if (isPersonalEmailDomain(acc.domain)) continue;
    if (acc.userCount < ENRICHMENT_DEFAULTS.minUsersPerCompany) continue;

    const existing = state.companyLedger.get(acc.domain);
    // Already in ledger and synced within 365d -> skip!
    if (existing && existing.crmSynced) continue;

    // Ledger-first guarantee: if already in ledger (CRM retry), DO NOT call Parallel again!
    if (!existing) {
      parallelCalls++;
      state.totalParallelSpendUsd += 0.01;
      const eventId = enrichmentEventId({
        entityType: "company",
        entityKey: acc.domain,
        provider: "parallel",
        operation: "company_profile",
        completedAt: new Date(),
        outcome: "completed",
        sourceRunId: `demo_co_${Date.now()}`,
      });
      state.companyLedger.set(acc.domain, {
        eventId,
        ...acc.parallelCompany,
        crmSynced: false,
        enrichedDaysAgo: 0,
      });
      ledgerWritten++;
    }

    const row = state.companyLedger.get(acc.domain)!;
    if (simulateCrmFailure && acc.domain === "monzo.com") {
      crmFailed++;
      firstError = "monzo.com — Simulated Attio 429 rate limit";
      continue;
    }

    row.crmSynced = true;
    crmOk++;
  }

  const text =
    parallelCalls === 0 && crmOk === 0 && crmFailed === 0
      ? "ℹ️ *Company enrichment* — cohort is empty (all eligible domains enriched within 365d)."
      : formatEnrichmentSlackSummary({
          stage: "Company",
          modeNote:
            parallelCalls === 0
              ? "CRM retry from warehouse ledger — $0.00 Parallel spend"
              : "Multi-user corporate domains not enriched in 365d",
          submitted: parallelCalls,
          completed: parallelCalls,
          failed: 0,
          wallSeconds: Math.max(1, parallelCalls * 2),
          processor: "base",
          crm: { ok: crmOk, skipped: 0, failed: crmFailed, firstError },
          ledger: { written: ledgerWritten, skipped: 0 },
        });

  state.slackFeed.unshift({
    stage: "Stage 1 · Companies",
    timestamp: new Date().toLocaleTimeString(),
    text,
  });
}

function runStage2() {
  let parallelCalls = 0;
  let ledgerWritten = 0;
  let crmOk = 0;

  for (const acc of SEED_ACCOUNTS) {
    const company = state.companyLedger.get(acc.domain);
    if (!company || company.headcount < ENRICHMENT_DEFAULTS.minCompanyHeadcountForPeople) {
      continue;
    }
    for (const user of acc.users) {
      if (state.personLedger.has(user.email)) continue;
      parallelCalls++;
      state.totalParallelSpendUsd += 0.01;
      const eventId = enrichmentEventId({
        entityType: "person",
        entityKey: user.email,
        provider: "parallel",
        operation: "person_profile",
        completedAt: new Date(),
        outcome: "completed",
        sourceRunId: `demo_pe_${Date.now()}`,
      });
      state.personLedger.set(user.email, {
        email: user.email,
        eventId,
        domain: acc.domain,
        fullName: user.fullName,
        jobTitle: user.jobTitle,
        seniority: user.seniority,
        crmSynced: true,
      });
      ledgerWritten++;
      crmOk++;
    }
  }

  const text =
    parallelCalls === 0
      ? "ℹ️ *People enrichment* — no new eligible people (requires Stage 1 headcount >= 100)."
      : formatEnrichmentSlackSummary({
          stage: "People",
          modeNote: "People at companies with >=100 headcount, not enriched in 365d",
          submitted: parallelCalls,
          completed: parallelCalls,
          failed: 0,
          wallSeconds: Math.max(1, parallelCalls * 2),
          processor: "base",
          crm: { ok: crmOk, skipped: 0, failed: 0 },
          ledger: { written: ledgerWritten, skipped: 0 },
        });

  state.slackFeed.unshift({
    stage: "Stage 2 · People",
    timestamp: new Date().toLocaleTimeString(),
    text,
  });
}

function runStage3() {
  const seniorSet = new Set<string>(SCORING_CONFIG.seniorityTitles);
  let scored = 0;
  let changed = 0;
  let fundingCapped = 0;
  const grades: Record<string, number> = { "A+": 0, A: 0, B: 0, C: 0 };

  for (const acc of SEED_ACCOUNTS) {
    const company = state.companyLedger.get(acc.domain);
    if (!company) continue;

    const people = [...state.personLedger.values()].filter(
      (p) => p.domain === acc.domain
    );
    const seedByEmail = new Map(acc.users.map((u) => [u.email, u]));
    const seniorMau = people.filter(
      (p) => seniorSet.has(p.seniority) && seedByEmail.get(p.email)?.active30d
    ).length;
    const powerSeniorMau = people.filter(
      (p) => seniorSet.has(p.seniority) && seedByEmail.get(p.email)?.powerUser
    ).length;

    const next = scoreAccountPriority(
      acc.domain,
      {
        category: company.category,
        headcount: company.headcount,
        fundingUsd: parseFundingUsd(company.totalFunding),
      },
      {
        mau30d: acc.mau30d,
        mauPreviousMonth: acc.mauPreviousMonth,
        seniorMau30d: seniorMau,
        powerSeniorMau30d: powerSeniorMau,
      }
    );

    scored++;
    if (next.fit.fundingCapped) fundingCapped++;
    grades[next.finalGrade] = (grades[next.finalGrade] ?? 0) + 1;

    const prev = state.scoreLedger.get(acc.domain);
    const prevSummary: StoredScoreSummary | null = prev
      ? {
          fit_score: prev.fit.score,
          fit_grade: prev.fit.grade,
          engagement_score: prev.engagement.score,
          engagement_grade: prev.engagement.grade,
          final_score: prev.finalScore,
          final_grade: prev.finalGrade,
        }
      : null;

    if (hasScoreChanged(next, prevSummary)) {
      state.scoreLedger.set(acc.domain, next);
      changed++;
    }
  }

  const unchanged = scored - changed;
  const text = [
    `🎯 *Account scoring complete* (${new Date().toISOString().slice(0, 10)})`,
    `Scored ${scored} accounts — ${changed} changed, ${unchanged} unchanged (delta-skipped)`,
    `Grades: A+ ${grades["A+"]} | A ${grades.A} | B ${grades.B} | C ${grades.C}` +
      (fundingCapped > 0 ? ` | 🛡 ${fundingCapped} hallucinated funding cap(s)` : ""),
  ].join("\n");

  state.slackFeed.unshift({
    stage: "Stage 3 · Scoring",
    timestamp: new Date().toLocaleTimeString(),
    text,
  });
}

const port = Number(process.env.DEMO_PORT ?? 3001);
const demoHtml = readFileSync(join(import.meta.dir, "index.html"), "utf8");

Bun.serve({
  port,
  async fetch(req) {
    const url = new URL(req.url);

    if (url.pathname === "/" && req.method === "GET") {
      return new Response(demoHtml, {
        headers: { "Content-Type": "text/html; charset=utf-8" },
      });
    }

    if (url.pathname === "/api/state" && req.method === "GET") {
      return Response.json(serializeState());
    }

    if (url.pathname === "/api/run/companies" && req.method === "POST") {
      const body = (await req.json().catch(() => ({}))) as {
        simulateCrmFailure?: boolean;
      };
      runStage1(Boolean(body.simulateCrmFailure));
      return Response.json(serializeState());
    }

    if (url.pathname === "/api/run/people" && req.method === "POST") {
      runStage2();
      return Response.json(serializeState());
    }

    if (url.pathname === "/api/run/score" && req.method === "POST") {
      runStage3();
      return Response.json(serializeState());
    }

    if (url.pathname === "/api/reset" && req.method === "POST") {
      state = createInitialState();
      return Response.json(serializeState());
    }

    if (url.pathname === "/api/score" && req.method === "POST") {
      const body = (await req.json()) as {
        domain?: string;
        category?: string;
        headcount?: number;
        funding?: string;
        mau30d?: number;
        mauPreviousMonth?: number;
        seniorMau30d?: number;
        powerSeniorMau30d?: number;
      };
      const result = scoreAccountPriority(
        body.domain || "example.com",
        {
          category: body.category ?? "Software & SaaS",
          headcount: Number(body.headcount ?? 0),
          fundingUsd: parseFundingUsd(body.funding ?? "$0"),
        },
        {
          mau30d: Number(body.mau30d ?? 0),
          mauPreviousMonth: Number(body.mauPreviousMonth ?? 0),
          seniorMau30d: Number(body.seniorMau30d ?? 0),
          powerSeniorMau30d: Number(body.powerSeniorMau30d ?? 0),
        }
      );
      return Response.json(result);
    }

    return new Response("Not found", { status: 404 });
  },
});

console.log(`Bulk enrichment demo running at http://localhost:${port}`);
