import { SCORING_CONFIG } from "../config/scoring";

export type ScoreGrade = "A+" | "A" | "B" | "C";

export interface FitInputs {
  category: string | null;
  headcount: number | null;
  fundingUsd: number | null;
}

export interface FitResult {
  score: number;
  grade: ScoreGrade;
  fundingCapped: boolean;
  breakdown: {
    categoryPts: number;
    headcountPts: number;
    fundingPts: number;
  };
}

export interface EngagementInputs {
  mau30d: number;
  mauPreviousMonth: number;
  seniorMau30d: number;
  powerSeniorMau30d: number;
}

export interface EngagementResult {
  score: number;
  grade: ScoreGrade;
  breakdown: {
    mauPts: number;
    seniorMauPts: number;
    powerSeniorMauPts: number;
    growthPts: number;
  };
}

export interface AccountScore {
  domain: string;
  fit: FitResult;
  engagement: EngagementResult;
  finalScore: number;
  finalGrade: ScoreGrade;
}

function round1(value: number): number {
  return Math.round(value * 10) / 10;
}

function clamp(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value));
}

function ramp(value: number, min: number, max: number): number {
  if (max <= min) return 0;
  return clamp(((value - min) * 100) / (max - min), 0, 100);
}

export function scoreToGrade(score: number): ScoreGrade {
  if (score >= 75) return "A+";
  if (score >= 50) return "A";
  if (score >= 25) return "B";
  return "C";
}

/**
 * Parses human-formatted funding strings returned by enrichment APIs
 * (e.g. "$120M", "$120 million", "€50M", "~$100M+", "$1.5B", "$2T", "$450K",
 * "USD 85,000,000") into approximate numeric amounts.
 */
export function parseFundingUsd(raw: string | number | null | undefined): number | null {
  if (typeof raw === "number") return Number.isFinite(raw) ? raw : null;
  if (!raw) return null;

  const cleaned = raw
    .trim()
    .replaceAll(",", "")
    .replace(/^(?:approx\.?|about|around|over|nearly|more\s+than|~|>|>=)\s*/i, "")
    .replace(/^(?:us\$|usd|eur|gbp|cad|aud|[$€£])\s*/i, "")
    .replace(/\s*(?:usd|eur|gbp)$/i, "")
    .replace(/\+$/, "")
    .trim();

  const match = cleaned.match(
    /^(\d+(?:\.\d+)?)\s*(t|trillion|b|bn|billion|m|mm|million|k|thousand)?$/i
  );
  if (!match) return null;

  const base = Number.parseFloat(match[1]!);
  const suffix = match[2]?.toLowerCase();
  const multiplier =
    suffix === "t" || suffix === "trillion"
      ? 1_000_000_000_000
      : suffix === "b" || suffix === "bn" || suffix === "billion"
        ? 1_000_000_000
        : suffix === "m" || suffix === "mm" || suffix === "million"
          ? 1_000_000
          : suffix === "k" || suffix === "thousand"
            ? 1_000
            : 1;
  return base * multiplier;
}

export function scoreFit(inputs: FitInputs): FitResult {
  const hc = inputs.headcount ?? 0;
  const rawFunding = inputs.fundingUsd ?? 0;

  // Guard against hallucinated mega-funding on tiny firms
  const fundingCapped =
    hc < SCORING_CONFIG.hallucinatedFundingGuard.maxHeadcount &&
    rawFunding >= SCORING_CONFIG.hallucinatedFundingGuard.minSuspiciousFundingUsd;
  const effectiveFunding = fundingCapped ? 0 : rawFunding;

  const category = inputs.category ?? "";
  const categoryPts = SCORING_CONFIG.highFitCategories.has(category)
    ? 100
    : SCORING_CONFIG.mediumFitCategories.has(category)
      ? 33
      : 0;

  const headcountPts =
    SCORING_CONFIG.headcountBands.find((band) => hc >= band.minHeadcount)?.points ?? 0;

  const fundingPts =
    effectiveFunding >= 500_000_000
      ? 100
      : effectiveFunding >= 100_000_000
        ? 67
        : 0;

  const total = round1(
    clamp(
      SCORING_CONFIG.fitWeights.category * categoryPts +
        SCORING_CONFIG.fitWeights.headcount * headcountPts +
        SCORING_CONFIG.fitWeights.funding * fundingPts,
      0,
      100
    )
  );

  return {
    score: total,
    grade: scoreToGrade(total),
    fundingCapped,
    breakdown: { categoryPts, headcountPts, fundingPts },
  };
}

export function scoreEngagement(inputs: EngagementInputs): EngagementResult {
  const r = SCORING_CONFIG.engagementRamps;
  const mauPts = round1(ramp(inputs.mau30d, r.mau30d.min, r.mau30d.max));
  const seniorMauPts = round1(
    ramp(inputs.seniorMau30d, r.seniorMau30d.min, r.seniorMau30d.max)
  );
  const powerSeniorMauPts = round1(
    ramp(inputs.powerSeniorMau30d, r.powerSeniorMau30d.min, r.powerSeniorMau30d.max)
  );
  const growthPts = round1(
    ramp(
      inputs.mau30d - inputs.mauPreviousMonth,
      r.mauGrowth30d.min,
      r.mauGrowth30d.max
    )
  );

  const score = round1((mauPts + seniorMauPts + powerSeniorMauPts + growthPts) / 4);
  return {
    score,
    grade: scoreToGrade(score),
    breakdown: { mauPts, seniorMauPts, powerSeniorMauPts, growthPts },
  };
}

export function scoreAccountPriority(
  domain: string,
  fitInputs: FitInputs,
  engagementInputs: EngagementInputs
): AccountScore {
  const fit = scoreFit(fitInputs);
  const engagement = scoreEngagement(engagementInputs);
  const finalScore = round1(
    SCORING_CONFIG.priorityWeights.fit * fit.score +
      SCORING_CONFIG.priorityWeights.engagement * engagement.score
  );
  return {
    domain: domain.trim().toLowerCase(),
    fit,
    engagement,
    finalScore,
    finalGrade: scoreToGrade(finalScore),
  };
}

export interface StoredScoreSummary {
  fit_score: number | null;
  fit_grade: string | null;
  engagement_score: number | null;
  engagement_grade: string | null;
  final_score: number | null;
  final_grade: string | null;
}

/**
 * Delta check: skip CRM projection when none of the six persisted score fields changed.
 */
export function hasScoreChanged(
  next: AccountScore,
  previous: StoredScoreSummary | null | undefined
): boolean {
  if (!previous || previous.final_score === null) return true;
  return (
    Number(previous.fit_score) !== next.fit.score ||
    previous.fit_grade !== next.fit.grade ||
    Number(previous.engagement_score) !== next.engagement.score ||
    previous.engagement_grade !== next.engagement.grade ||
    Number(previous.final_score) !== next.finalScore ||
    previous.final_grade !== next.finalGrade
  );
}
