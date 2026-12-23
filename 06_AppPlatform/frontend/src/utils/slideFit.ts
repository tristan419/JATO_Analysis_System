export type SlideFitStatus = "safe" | "compress" | "split";

export interface SlideFitInput {
  chartCount?: number;
  metricCount?: number;
  narrativeCount?: number;
  primaryItemCount?: number;
  secondaryItemCount?: number;
  seriesCount?: number;
  labelCount?: number;
  longestLabelLength?: number;
  exportWidth?: number;
  exportHeight?: number;
}

export interface SlideFitIssue {
  key: string;
  severity: Exclude<SlideFitStatus, "safe">;
  message: string;
  recommendation: string;
  splitSlides?: number;
}

export interface SlideFitAssessment {
  status: SlideFitStatus;
  score: number;
  summary: string;
  splitSlides: number;
  issues: SlideFitIssue[];
  recommendedActions: string[];
}

interface SlideFitBudget {
  soft: number;
  hard: number;
  message: (value: number) => string;
  recommend: (value: number) => string;
  splitBase?: number;
}

const FIT_BUDGETS: Record<Exclude<keyof SlideFitInput, "exportWidth" | "exportHeight">, SlideFitBudget> = {
  chartCount: {
    soft: 3,
    hard: 4,
    message: (value) => `This slide has ${value} charts or rankings and may look crowded.`,
    recommend: () => "Use 2–3 charts per slide.",
    splitBase: 2,
  },
  metricCount: {
    soft: 6,
    hard: 8,
    message: (value) => `${value} KPI cards leave little room for the charts.`,
    recommend: () => "Keep up to 6 KPIs here. Move the rest to the next slide.",
    splitBase: 6,
  },
  narrativeCount: {
    soft: 2,
    hard: 3,
    message: (value) => `${value} text blocks leave little room for charts.`,
    recommend: () => "Keep 1–2 paragraphs and move the rest to notes.",
    splitBase: 2,
  },
  primaryItemCount: {
    soft: 12,
    hard: 18,
    message: (value) => `The main chart has ${value} items and may be hard to read.`,
    recommend: (value) => `Show about ${Math.min(12, value)} items per slide.`,
    splitBase: 12,
  },
  secondaryItemCount: {
    soft: 16,
    hard: 24,
    message: (value) => `${value} secondary categories may crowd the legend.`,
    recommend: () => "Use at most 16 secondary categories. Combine the rest as Others.",
    splitBase: 16,
  },
  seriesCount: {
    soft: 5,
    hard: 7,
    message: (value) => `${value} series may be difficult to distinguish.`,
    recommend: () => "Show up to 5 series per slide or tab.",
    splitBase: 5,
  },
  labelCount: {
    soft: 16,
    hard: 24,
    message: (value) => `${value} labels may crowd the axes and rankings.`,
    recommend: () => "Reduce the chart to 16 labels or fewer before export.",
    splitBase: 16,
  },
  longestLabelLength: {
    soft: 18,
    hard: 28,
    message: (value) => `The longest label has ${value} characters and may not fit.`,
    recommend: () => "Shorten labels to 18 characters or move them to a separate slide.",
    splitBase: 18,
  },
};

function normalizeMetric(value: number | undefined): number {
  if (typeof value !== "number" || Number.isNaN(value)) {
    return 0;
  }
  return Math.max(0, Math.round(value));
}

function buildIssue(key: keyof typeof FIT_BUDGETS, value: number): SlideFitIssue | null {
  const budget = FIT_BUDGETS[key];
  if (value <= budget.soft) {
    return null;
  }

  const severity: SlideFitIssue["severity"] = value > budget.hard ? "split" : "compress";
  return {
    key,
    severity,
    message: budget.message(value),
    recommendation: budget.recommend(value),
    splitSlides: severity === "split" && budget.splitBase
      ? Math.max(2, Math.ceil(value / budget.splitBase))
      : undefined,
  };
}

function buildDimensionIssue(exportWidth: number, exportHeight: number): SlideFitIssue | null {
  if (!exportWidth || !exportHeight) {
    return null;
  }
  const ratio = exportWidth / exportHeight;
  if (Math.abs(ratio - (16 / 9)) <= 0.02) {
    return null;
  }
  return {
    key: "dimensions",
    severity: "compress",
    message: `The export aspect ratio is ${(ratio).toFixed(2)}, not 16:9.`,
    recommendation: "Use a 16:9 canvas, such as 1920×1080.",
  };
}

export function measureLongestLabel(labels: Array<string | null | undefined>): number {
  return labels.reduce((max, label) => {
    const text = typeof label === "string" ? label.trim() : "";
    return Math.max(max, text.length);
  }, 0);
}

export function assessSlideFit(input: SlideFitInput): SlideFitAssessment {
  const issues: SlideFitIssue[] = [];
  let score = 0;

  (Object.keys(FIT_BUDGETS) as Array<keyof typeof FIT_BUDGETS>).forEach((key) => {
    const value = normalizeMetric(input[key]);
    const issue = buildIssue(key, value);
    if (!issue) {
      return;
    }
    issues.push(issue);
    score += issue.severity === "split" ? 28 : 14;
  });

  const dimensionIssue = buildDimensionIssue(
    normalizeMetric(input.exportWidth),
    normalizeMetric(input.exportHeight),
  );
  if (dimensionIssue) {
    issues.push(dimensionIssue);
    score += 10;
  }

  const status: SlideFitStatus = issues.some((issue) => issue.severity === "split")
    ? "split"
    : issues.length > 0
      ? "compress"
      : "safe";
  const splitSlides = Math.max(1, ...issues.map((issue) => issue.splitSlides ?? 1));
  const recommendedActions = Array.from(new Set(issues.map((issue) => issue.recommendation)));

  const summary = status === "safe"
    ? "This slide fits a 1920×1080 export."
    : status === "compress"
      ? "Reduce categories, series or labels before export."
      : `This slide is crowded. Split it into at least ${splitSlides} slides.`;

  return {
    status,
    score,
    summary,
    splitSlides,
    issues,
    recommendedActions,
  };
}
