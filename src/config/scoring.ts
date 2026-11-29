/**
 * Editable two-dimensional account scoring configuration (Fit × Engagement).
 *
 * Customize category tiers, headcount bands, engagement ramps, and priority
 * weights here—then backtest against your historical closed-won deals.
 */

export const SCORING_CONFIG = {
  /** Combined Account Priority weights (must sum to 1.0). */
  priorityWeights: {
    fit: 0.33,
    engagement: 0.67,
  },

  /** Fit score component weights (must sum to 1.0). */
  fitWeights: {
    category: 0.4,
    headcount: 0.4,
    funding: 0.2,
  },

  /**
   * Monotonic headcount scoring bands (evaluated top-down, first match wins).
   * Enterprise accounts with >=2,000 employees earn full headcount points.
   */
  headcountBands: [
    { minHeadcount: 2_000, points: 100 },
    { minHeadcount: 500, points: 67 },
    { minHeadcount: 200, points: 33 },
  ] as const,

  /** Top-tier ICP categories (100 pts). */
  highFitCategories: new Set([
    "Software & SaaS",
    "Venture Capital & Private Equity",
  ]),

  /** Secondary ICP categories (33 pts). */
  mediumFitCategories: new Set([
    "Financial Services",
    "Professional Services",
    "Consumer & Retail",
  ]),

  /**
   * Sanity cap for LLM/web enrichment hallucinations: when a tiny company
   * (<50 employees) reports >= $1B in funding, drop funding to 0 before scoring.
   */
  hallucinatedFundingGuard: {
    maxHeadcount: 50,
    minSuspiciousFundingUsd: 1_000_000_000,
  },

  /** Seniority labels treated as senior buyers in Engagement scoring. */
  seniorityTitles: [
    "C-Level",
    "VP",
    "Director",
    "Senior Management",
  ] as const,

  /** Minimum 30-day product events for a senior user to count as a power senior user. */
  powerSeniorMinEvents30d: 20,

  /**
   * Engagement linear ramps: 0 below `min`, 100 at/above `max`.
   * Each of the four metrics contributes 25% of the Engagement score.
   */
  engagementRamps: {
    mau30d: { min: 3, max: 30 },
    seniorMau30d: { min: 0, max: 15 },
    powerSeniorMau30d: { min: 0, max: 5 },
    mauGrowth30d: { min: 0, max: 50 },
  },
} as const;
