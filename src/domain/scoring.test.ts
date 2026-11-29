import { describe, expect, test } from "bun:test";
import {
  hasScoreChanged,
  parseFundingUsd,
  scoreAccountPriority,
  scoreEngagement,
  scoreFit,
} from "./scoring";
import { buildScoreSnapshotUpsertSql } from "../ledger/scores";

describe("funding parser", () => {
  test("parses human-readable funding suffixes into USD", () => {
    expect(parseFundingUsd("$120M")).toBe(120_000_000);
    expect(parseFundingUsd("$1.5B")).toBe(1_500_000_000);
    expect(parseFundingUsd("$450K")).toBe(450_000);
    expect(parseFundingUsd(null)).toBeNull();
  });
});

describe("two-dimensional account scoring", () => {
  test("scores high-fit SaaS enterprise with strong senior usage as A+", () => {
    const account = scoreAccountPriority(
      "stripe.com",
      { category: "Software & SaaS", headcount: 3_000, fundingUsd: 600_000_000 },
      { mau30d: 35, mauPreviousMonth: 10, seniorMau30d: 12, powerSeniorMau30d: 4 }
    );

    expect(account.fit.score).toBe(100);
    expect(account.fit.grade).toBe("A+");
    expect(account.engagement.score).toBeGreaterThanOrEqual(75);
    expect(account.finalGrade).toBe("A+");
  });

  test("caps hallucinated mega-funding on small companies (<50 HC, >=$1B)", () => {
    const fit = scoreFit({
      category: "Software & SaaS",
      headcount: 14,
      fundingUsd: 737_000_000_000,
    });

    expect(fit.fundingCapped).toBe(true);
    expect(fit.breakdown.fundingPts).toBe(0);
    expect(fit.score).toBe(40);
  });

  test("engagement clamps smoothly between ramp bounds", () => {
    const low = scoreEngagement({
      mau30d: 2,
      mauPreviousMonth: 5,
      seniorMau30d: 0,
      powerSeniorMau30d: 0,
    });
    expect(low.score).toBe(0);
    expect(low.grade).toBe("C");

    const high = scoreEngagement({
      mau30d: 80,
      mauPreviousMonth: 10,
      seniorMau30d: 20,
      powerSeniorMau30d: 8,
    });
    expect(high.score).toBe(100);
    expect(high.grade).toBe("A+");
  });

  test("detects unchanged scores for delta-only CRM projection", () => {
    const score = scoreAccountPriority(
      "acme.io",
      { category: "Software & SaaS", headcount: 300, fundingUsd: 0 },
      { mau30d: 10, mauPreviousMonth: 8, seniorMau30d: 2, powerSeniorMau30d: 0 }
    );

    expect(
      hasScoreChanged(score, {
        fit_score: score.fit.score,
        fit_grade: score.fit.grade,
        engagement_score: score.engagement.score,
        engagement_grade: score.engagement.grade,
        final_score: score.finalScore,
        final_grade: score.finalGrade,
      })
    ).toBe(false);

    expect(
      hasScoreChanged(score, {
        fit_score: score.fit.score,
        fit_grade: score.fit.grade,
        engagement_score: score.engagement.score,
        engagement_grade: score.engagement.grade,
        final_score: score.finalScore + 1,
        final_grade: score.finalGrade,
      })
    ).toBe(true);
  });

  test("generates idempotent score snapshot SQL for Postgres and Redshift", () => {
    const score = scoreAccountPriority(
      "acme.io",
      { category: "Software & SaaS", headcount: 300, fundingUsd: 0 },
      { mau30d: 10, mauPreviousMonth: 8, seniorMau30d: 2, powerSeniorMau30d: 0 }
    );
    const pg = buildScoreSnapshotUpsertSql(
      { snapshotId: "2026-11-29", score, scoredAt: "2026-11-29T06:00:00Z" },
      "postgres"
    );
    const rs = buildScoreSnapshotUpsertSql(
      { snapshotId: "2026-11-29", score, scoredAt: "2026-11-29T06:00:00Z" },
      "redshift"
    );
    expect(pg).toContain("ON CONFLICT (event_id) DO NOTHING");
    expect(rs).toContain("MERGE INTO gtm.company_score_snapshots");
  });
});
