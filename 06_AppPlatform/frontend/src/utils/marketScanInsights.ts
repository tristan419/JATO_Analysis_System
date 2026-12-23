import { englishLabel } from "../utils/englishLabel";
import type {
  MarketScanBodyShareTrendItem,
  MarketScanDelta,
  MarketScanDrilldownPage,
  MarketScanFuelPanel,
  MarketScanFuelTrendItem,
  MarketScanMatrix,
  MarketScanMetricCell,
  MarketScanOriginBrandGroup,
  MarketScanOriginPage,
  MarketScanOverviewPage,
  MarketScanOverviewTrendItem,
  MarketScanRankingItem,
  MarketScanSegmentPage,
} from "../types";

export type InsightTone = "positive" | "negative" | "neutral";

export interface MarketInsightCard {
  label: string;
  value: string;
  detail: string;
  tone: InsightTone;
}

export interface MarketInsightSnapshot {
  headline: string;
  summary: string;
  tone: InsightTone;
  cards: MarketInsightCard[];
}

interface RollingTrendRead {
  value: string;
  detail: string;
  tone: InsightTone;
  changeRatio: number | null;
}

interface StructureRead {
  value: string;
  detail: string;
  tone: InsightTone;
  driverFuel: string | null;
  driverShare: number | null;
}

function deltaValue(delta: MarketScanDelta | undefined): number | null {
  return typeof delta?.value === "number" && Number.isFinite(delta.value) ? delta.value : null;
}

function average(values: number[]): number {
  if (values.length === 0) {
    return 0;
  }
  return values.reduce((sum, value) => sum + value, 0) / values.length;
}

function safeShare(numerator: number, denominator: number): number {
  if (!Number.isFinite(numerator) || !Number.isFinite(denominator) || denominator <= 0) {
    return 0;
  }
  return numerator / denominator;
}

function formatVolume(value: number | null | undefined): string {
  if (value === null || value === undefined || Number.isNaN(value)) {
    return "-";
  }
  return Number(value).toLocaleString("en-US");
}

function formatPercent(value: number | null | undefined, digits = 1): string {
  if (value === null || value === undefined || Number.isNaN(value)) {
    return "-";
  }
  return `${(value * 100).toFixed(digits)}%`;
}

function formatSignedPercent(value: number | null | undefined, digits = 1): string {
  if (value === null || value === undefined || Number.isNaN(value)) {
    return "-";
  }
  const sign = value > 0 ? "+" : value < 0 ? "" : "";
  return `${sign}${(value * 100).toFixed(digits)}%`;
}

function formatSignedPctPoints(value: number | null | undefined, digits = 1): string {
  if (value === null || value === undefined || Number.isNaN(value)) {
    return "-";
  }
  const sign = value > 0 ? "+" : value < 0 ? "" : "";
  return `${sign}${(value * 100).toFixed(digits)} pp`;
}

function formatSignedVolume(value: number | null | undefined): string {
  if (value === null || value === undefined || Number.isNaN(value)) {
    return "-";
  }
  const sign = value > 0 ? "+" : value < 0 ? "" : "";
  return `${sign}${Math.abs(value).toLocaleString("en-US")}`;
}

export function shiftPeriod(period: string, deltaMonths: number): string {
  const [yearText, monthText] = period.split("-");
  const year = Number(yearText);
  const month = Number(monthText);
  if (!Number.isFinite(year) || !Number.isFinite(month)) {
    return period;
  }
  const shifted = new Date(Date.UTC(year, month - 1 + deltaMonths, 1));
  return `${shifted.getUTCFullYear()}-${String(shifted.getUTCMonth() + 1).padStart(2, "0")}`;
}

function rankingItemLabel(item: Pick<MarketScanRankingItem, "brand" | "model">): string {
  return item.brand ?? item.model ?? "-";
}

function orderedTrendItems(items: MarketScanOverviewTrendItem[]): MarketScanOverviewTrendItem[] {
  return [...items].sort((left, right) => left.period.localeCompare(right.period));
}

function matrixRow(matrix: MarketScanMatrix, metricKey: string) {
  return matrix.rows.find((row) => row.metricKey === metricKey);
}

function topMatrixCell(row: { cells: MarketScanMetricCell[] } | undefined): MarketScanMetricCell | null {
  if (!row || row.cells.length === 0) {
    return null;
  }
  return row.cells.reduce<MarketScanMetricCell | null>((winner, cell) => {
    if (!winner || (cell.value ?? Number.NEGATIVE_INFINITY) > (winner.value ?? Number.NEGATIVE_INFINITY)) {
      return cell;
    }
    return winner;
  }, null);
}

function totalMatrixRow(row: { cells: MarketScanMetricCell[] } | undefined): number {
  return row?.cells.reduce((sum, cell) => sum + Number(cell.value ?? 0), 0) ?? 0;
}

function topPositiveMatrixCell(row: { cells: MarketScanMetricCell[] } | undefined): MarketScanMetricCell | null {
  if (!row || row.cells.length === 0) {
    return null;
  }
  const ranked = [...row.cells]
    .filter((cell) => typeof cell.value === "number")
    .sort((left, right) => Number(right.value ?? 0) - Number(left.value ?? 0));
  return ranked[0] ?? null;
}

function lastItem<T>(items: T[]): T | undefined {
  return items[items.length - 1];
}

function buildRollingTrendRead(items: MarketScanOverviewTrendItem[]): RollingTrendRead {
  const ordered = orderedTrendItems(items);
  const recent = ordered.slice(-6);
  if (recent.length < 4) {
    return {
      value: "Not enough monthly data",
      detail: "Compare monthly and rolling year-over-year growth for now.",
      tone: "neutral",
      changeRatio: null,
    };
  }

  const splitIndex = Math.ceil(recent.length / 2);
  const earlyValues = recent.slice(0, splitIndex).map((item) => item.totalVolume);
  const lateValues = recent.slice(splitIndex).map((item) => item.totalVolume);
  const earlyAverage = average(earlyValues);
  const lateAverage = average(lateValues);
  const changeRatio = safeShare(lateAverage - earlyAverage, Math.max(earlyAverage, 1));

  if (changeRatio >= 0.06) {
    return {
      value: "Rolling 12M rising",
      detail: `The last six months averaged ${formatSignedPercent(changeRatio)} versus the previous period.`,
      tone: "positive",
      changeRatio,
    };
  }
  if (changeRatio <= -0.06) {
    return {
      value: "Rolling 12M falling",
      detail: `Average sales changed by ${formatSignedPercent(changeRatio)} over the past six months.`,
      tone: "negative",
      changeRatio,
    };
  }
  return {
    value: "Rolling 12M stable",
    detail: `The six-month average changed by just ${formatSignedPercent(changeRatio)}.`,
    tone: "neutral",
    changeRatio,
  };
}

function buildStructureRead(items: MarketScanOverviewTrendItem[]): StructureRead {
  const ordered = orderedTrendItems(items);
  const latest = ordered[ordered.length - 1];
  if (!latest) {
    return {
      value: "No mix data",
      detail: "No powertrain breakdown available.",
      tone: "neutral",
      driverFuel: null,
      driverShare: null,
    };
  }

  const yearAgo = ordered.find((item) => item.period === shiftPeriod(latest.period, -12));
  const previous = ordered[ordered.length - 2];
  const compareItem = yearAgo ?? previous;
  const compareLabel = yearAgo ? "last year" : "last month";
  const fuelKeys = Object.keys(latest.fuelMix ?? {});
  if (fuelKeys.length === 0) {
    return {
      value: "No mix data",
      detail: "No powertrain breakdown available.",
      tone: "neutral",
      driverFuel: null,
      driverShare: null,
    };
  }

  const ranked = fuelKeys
    .map((fuel) => {
      const currentVolume = Number(latest.fuelMix?.[fuel] ?? 0);
      const compareVolume = Number(compareItem?.fuelMix?.[fuel] ?? 0);
      const currentShare = safeShare(currentVolume, latest.totalVolume);
      const compareShare = safeShare(compareVolume, compareItem?.totalVolume ?? 0);
      return {
        fuel,
        currentVolume,
        currentShare,
        deltaVolume: currentVolume - compareVolume,
        shareDelta: currentShare - compareShare,
      };
    })
    .sort((left, right) => (
      right.deltaVolume - left.deltaVolume
      || right.shareDelta - left.shareDelta
      || right.currentVolume - left.currentVolume
    ));

  const leader = ranked[0];
  if (!leader) {
    return {
      value: "No mix data",
      detail: "No powertrain breakdown available.",
      tone: "neutral",
      driverFuel: null,
      driverShare: null,
    };
  }

  if (leader.deltaVolume > 0) {
    return {
      value: `${leader.fuel} drives growth`,
      detail: `${formatSignedVolume(leader.deltaVolume)} units vs ${compareLabel}; share changed by ${formatSignedPctPoints(leader.shareDelta)}.`,
      tone: leader.shareDelta > 0 ? "positive" : "neutral",
      driverFuel: leader.fuel,
      driverShare: leader.currentShare,
    };
  }

  return {
    value: `${leader.fuel} remains largest`,
    detail: `${leader.fuel} accounts for ${formatPercent(leader.currentShare)}. No single powertrain is a clear growth driver.`,
    tone: "neutral",
    driverFuel: leader.fuel,
    driverShare: leader.currentShare,
  };
}

function buildOverviewSignalCard(page: MarketScanOverviewPage, latest?: MarketScanOverviewTrendItem): MarketInsightCard {
  const currentYoY = deltaValue(page.summary.currentMonthYoY);
  const latestMoM = deltaValue(latest?.mom);
  const rolling12YoY = deltaValue(page.summary.rolling12YoY);
  const positiveCount = [currentYoY, latestMoM, rolling12YoY].filter((value) => (value ?? 0) > 0).length;

  if (positiveCount === 3) {
      return {
        label: "Direction",
        value: "Monthly and rolling growth align",
        detail: `Monthly YoY ${page.summary.currentMonthYoY.display}, MoM ${latest?.mom.display ?? "-"}, rolling 12M YoY ${page.summary.rolling12YoY.display}.`,
        tone: "positive",
      };
  }
  if (positiveCount === 2) {
      return {
        label: "Direction",
        value: "Recovery is uneven",
        detail: `Monthly YoY ${page.summary.currentMonthYoY.display}, MoM ${latest?.mom.display ?? "-"}, rolling 12M YoY ${page.summary.rolling12YoY.display}.`,
        tone: "neutral",
      };
  }
  return {
    label: "Direction",
    value: "Market signals are weak",
    detail: `Monthly YoY ${page.summary.currentMonthYoY.display}, MoM ${latest?.mom.display ?? "-"}, rolling 12M YoY ${page.summary.rolling12YoY.display}.`,
    tone: "negative",
  };
}

function buildOverviewLeaderCard(page: MarketScanOverviewPage): MarketInsightCard {
  const monthlyLeader = page.monthlyBrandRanking.items[0];
  const rolling12Leader = page.rolling12BrandRanking.items[0];
  if (!monthlyLeader && !rolling12Leader) {
    return {
      label: "Leading brand",
      value: "No leader available",
      detail: "No brand rankings for this selection.",
      tone: "neutral",
    };
  }
  if (monthlyLeader && rolling12Leader && rankingItemLabel(monthlyLeader) === rankingItemLabel(rolling12Leader)) {
    return {
      label: "Leading brand",
      value: `${rankingItemLabel(monthlyLeader)} leads both periods`,
      detail: `Share: ${monthlyLeader.shareDisplay ?? formatPercent(monthlyLeader.sharePct)} this month and ${rolling12Leader.shareDisplay ?? formatPercent(rolling12Leader.sharePct)} over 12 months.`,
      tone: "positive",
    };
  }
  if (monthlyLeader && rolling12Leader) {
    return {
      label: "Leading brand",
      value: `${rankingItemLabel(monthlyLeader)} leads this month; ${rankingItemLabel(rolling12Leader)} leads over 12 months`,
      detail: "Different monthly and rolling leaders suggest a shift in competition.",
      tone: "neutral",
    };
  }
  const leader = monthlyLeader ?? rolling12Leader;
  return {
    label: "Leading brand",
    value: `${rankingItemLabel(leader!)} leads`,
    detail: `Current share: ${leader?.shareDisplay ?? formatPercent(leader?.sharePct)}.`,
    tone: "neutral",
  };
}

function competitionCard(page: MarketScanOverviewPage): MarketInsightCard {
  const monthlyItems = page.monthlyBrandRanking.items;
  const rolling12Items = page.rolling12BrandRanking.items;
  if (monthlyItems.length === 0 || rolling12Items.length === 0) {
    return {
      label: "Competition",
      value: "No brand ranking",
      detail: "Not enough brands for this comparison.",
      tone: "neutral",
    };
  }

  const monthlyLeader = rankingItemLabel(monthlyItems[0]);
  const rolling12Leader = rankingItemLabel(rolling12Items[0]);
  const monthlyTop3Share = monthlyItems.slice(0, 3).reduce((sum, item) => sum + (item.sharePct ?? 0), 0);

  if (monthlyLeader === rolling12Leader && monthlyTop3Share >= 0.5) {
    return {
      label: "Competition",
      value: "Concentrated at the top",
      detail: `${monthlyLeader} leads both periods. The top three hold ${formatPercent(monthlyTop3Share)} this month.`,
      tone: "positive",
    };
  }
  if (monthlyLeader === rolling12Leader) {
    return {
      label: "Competition",
      value: "Stable leader, broad competition",
      detail: `${monthlyLeader} leads both periods, but the top three hold only ${formatPercent(monthlyTop3Share)} this month.`,
      tone: "neutral",
    };
  }
  if (monthlyTop3Share < 0.35) {
    return {
      label: "Competition",
      value: "Monthly rankings are fragmented",
      detail: `${monthlyLeader} leads this month; ${rolling12Leader} leads over 12 months. The top three have ${formatPercent(monthlyTop3Share)} of monthly sales.`,
      tone: "neutral",
    };
  }
  return {
    label: "Competition",
    value: "Monthly and rolling leaders differ",
    detail: `${monthlyLeader} led this month, but ${rolling12Leader} still leads over 12 months.`,
    tone: "neutral",
  };
}

function watchoutCard(
  page: MarketScanOverviewPage,
  structure: StructureRead,
  rolling: RollingTrendRead,
): MarketInsightCard {
  const monthlyItems = page.monthlyBrandRanking.items;
  const monthlyLeader = monthlyItems[0];
  const monthlyLeaderName = monthlyLeader ? rankingItemLabel(monthlyLeader) : "Leading brand";
  const monthlyLeaderShare = monthlyLeader?.sharePct ?? 0;
  const monthlyTop3Share = monthlyItems.slice(0, 3).reduce((sum, item) => sum + (item.sharePct ?? 0), 0);

  const currentYoY = deltaValue(page.summary.currentMonthYoY);
  const latest = orderedTrendItems(page.trend.items).slice(-1)[0];
  const latestMoM = deltaValue(latest?.mom);
  const rolling12YoY = deltaValue(page.summary.rolling12YoY);
  const conflictingSignals = (
    currentYoY !== null
    && latestMoM !== null
    && ((currentYoY > 0 && latestMoM < 0) || (currentYoY < 0 && latestMoM > 0))
  ) || (
    currentYoY !== null
    && rolling12YoY !== null
    && ((currentYoY > 0 && rolling12YoY < 0) || (currentYoY < 0 && rolling12YoY > 0))
  );

  if (monthlyLeaderShare >= 0.18 || monthlyTop3Share >= 0.55) {
    return {
      label: "Next month",
      value: "Watch for sales pulled forward",
      detail: `${monthlyLeaderName} holds ${formatPercent(monthlyLeaderShare)} of monthly sales and the top three hold ${formatPercent(monthlyTop3Share)}.`,
      tone: "negative",
    };
  }
  if (structure.driverFuel && (structure.driverShare ?? 0) >= 0.35) {
    return {
      label: "Next month",
      value: `Watch ${structure.driverFuel} demand`,
      detail: `${structure.driverFuel} accounts for ${formatPercent(structure.driverShare)} and drives much of the shift in mix.`,
      tone: "negative",
    };
  }
  if (conflictingSignals) {
    return {
      label: "Next month",
      value: "Watch for diverging trends",
      detail: `Monthly YoY ${page.summary.currentMonthYoY.display}, MoM ${latest?.mom.display ?? "-"}, rolling 12M YoY ${page.summary.rolling12YoY.display}. Check again next month.`,
      tone: "neutral",
    };
  }
  if (rolling.tone === "negative") {
    return {
      label: "Next month",
      value: "Watch for stabilisation",
      detail: "Rolling 12-month sales weakened. A further decline may slow annual growth.",
      tone: "negative",
    };
  }
  return {
    label: "Next month",
    value: "Watch for sustained recovery",
    detail: "Another monthly gain in rolling sales would suggest a broader recovery.",
    tone: "neutral",
  };
}

export function buildOverviewInsight(page: MarketScanOverviewPage): MarketInsightSnapshot {
  if (!page?.trend?.items?.length) return { headline: "", summary: "", tone: "neutral", cards: [] };
  const ordered = orderedTrendItems(page.trend.items);
  const latest = ordered[ordered.length - 1];
  const currentYoY = deltaValue(page.summary.currentMonthYoY);
  const latestMoM = deltaValue(latest?.mom);
  const rolling12YoY = deltaValue(page.summary.rolling12YoY);
  const rolling = buildRollingTrendRead(page.trend.items);
  const structure = buildStructureRead(page.trend.items);
  const competition = competitionCard(page);
  const watchout = watchoutCard(page, structure, rolling);

  let headline = "Market remains volatile";
  let tone: InsightTone = "neutral";
  if ((currentYoY ?? 0) > 0 && (latestMoM ?? 0) > 0 && (rolling12YoY ?? 0) > 0) {
    headline = "Market is growing";
    tone = "positive";
  } else if ((currentYoY ?? 0) > 0 && (rolling12YoY ?? 0) > 0 && (latestMoM ?? 0) < 0) {
    headline = "Recovery continues despite a monthly dip";
    tone = "neutral";
  } else if ((currentYoY ?? 0) > 0 && (rolling12YoY ?? 0) > 0) {
    headline = "Market recovery continues";
    tone = "positive";
  } else if ((currentYoY ?? 0) < 0 && (rolling12YoY ?? 0) > 0) {
    headline = "Rolling sales improve despite a weak month";
    tone = "neutral";
  } else if ((currentYoY ?? 0) < 0 && (rolling12YoY ?? 0) < 0) {
    headline = "Market is weakening";
    tone = "negative";
  }

  return {
    headline,
    summary: `${page.summary.headline}; ${page.summary.subheadline}; ${rolling.value}.`,
    tone,
    cards: [
      buildOverviewSignalCard(page, latest),
      {
        label: "Sales trend",
        value: rolling.tone === "positive" ? "Recovery is accelerating" : rolling.tone === "negative" ? "Sales are slowing" : "Sales remain flat",
        detail: `Monthly YoY ${page.summary.currentMonthYoY.display}, MoM ${latest?.mom.display ?? "-"}, rolling 12M YoY ${page.summary.rolling12YoY.display}; ${rolling.detail}`,
        tone: rolling.tone === "neutral" ? tone : rolling.tone,
      },
      {
        label: "Mix driver",
        value: structure.value,
        detail: structure.detail,
        tone: structure.tone,
      },
      buildOverviewLeaderCard(page),
      competition,
      watchout,
    ],
  };
}

function buildOriginBrandRead(group: MarketScanOriginBrandGroup | undefined): MarketInsightCard {
  if (!group || group.series.length === 0) {
    return {
      label: "Key brand",
      value: "Not enough brand history",
      detail: "Not enough data to compare brands in this origin group.",
      tone: "neutral",
    };
  }
  const rankedBrands = [...group.series]
    .map((series) => ({
      brand: series.brand,
      latestPoint: lastItem(series.points),
    }))
    .filter((item): item is { brand: string; latestPoint: NonNullable<typeof item.latestPoint> } => Boolean(item.latestPoint))
    .sort((left, right) => (right.latestPoint.volume ?? 0) - (left.latestPoint.volume ?? 0));
  const leader = rankedBrands[0];
  const runnerUp = rankedBrands[1];
  if (!leader) {
    return {
      label: "Key brand",
      value: "Not enough brand history",
      detail: "Not enough data to compare brands in this origin group.",
      tone: "neutral",
    };
  }
  return {
    label: "Key brand",
    value: `${leader.brand} leads the ${englishLabel(group.origin)} group`,
    detail: runnerUp
      ? `${formatVolume(leader.latestPoint.volume)} units in the latest month, ahead of ${runnerUp.brand} by ${formatVolume((leader.latestPoint.volume ?? 0) - (runnerUp.latestPoint.volume ?? 0))} units.`
      : `${formatVolume(leader.latestPoint.volume)} units last month.`,
    tone: "neutral",
  };
}

export function buildOriginInsight(page: MarketScanOriginPage): MarketInsightSnapshot {
  if (!page?.matrix?.rows?.length) return { headline: "", summary: "", tone: "neutral", cards: [] };
  const currentRow = matrixRow(page.matrix, "current_volume");
  const yoyRow = matrixRow(page.matrix, "yoy");
  const rolling12Row = matrixRow(page.matrix, "rolling12");
  const rolling12YoYRow = matrixRow(page.matrix, "rolling12_yoy");
  const currentLeader = topMatrixCell(currentRow);
  const yoyLeader = topPositiveMatrixCell(yoyRow);
  const rolling12Leader = topMatrixCell(rolling12Row);
  const rolling12YoYLeader = topPositiveMatrixCell(rolling12YoYRow);
  const latestShares = page.trend.series
    .map((series) => ({ origin: series.origin, point: lastItem(series.points) }))
    .filter((entry): entry is { origin: string; point: NonNullable<typeof entry.point> } => Boolean(entry.point))
    .sort((left, right) => (right.point.volume ?? 0) - (left.point.volume ?? 0));
  const latestLeader = latestShares[0];
  const runnerUp = latestShares[1];
  const shareGap = (latestLeader?.point.sharePct ?? 0) - (runnerUp?.point.sharePct ?? 0);
  const currentTotal = totalMatrixRow(currentRow);
  const currentLeaderShare = safeShare(Number(currentLeader?.value ?? 0), currentTotal);
  const brandCard = buildOriginBrandRead(
    page.brandTrend.groups.find((group) => group.origin === currentLeader?.key) ?? page.brandTrend.groups[0],
  );

  let headline = "Leadership by brand origin is shifting";
  let tone: InsightTone = "neutral";
  if (currentLeader?.key && rolling12Leader?.key && currentLeader.key === rolling12Leader.key) {
    headline = `${englishLabel(currentLeader.key)} brands remain on top`;
    tone = "positive";
  } else if (currentLeader?.key) {
    headline = `${englishLabel(currentLeader.key)} brands gained ground this month`;
    tone = "neutral";
  }

  return {
    headline,
    summary: `${page.summaryText}${yoyLeader ? ` ${englishLabel(yoyLeader.key)} brands have the strongest YoY growth.` : ""}`,
    tone,
    cards: [
      {
        label: "Leading origin",
        value: currentLeader?.key ? `${englishLabel(currentLeader.key)} brands lead this month` : "No leading group",
        detail: currentLeader?.key
          ? `Monthly share: ${formatPercent(currentLeaderShare)}, ahead by ${formatSignedPctPoints(shareGap)}.`
          : "Not enough sales data by origin.",
        tone: shareGap >= 0.03 ? "positive" : "neutral",
      },
      {
        label: "Growth leader",
        value: yoyLeader?.key ? `${englishLabel(yoyLeader.key)} brands lead YoY growth` : "No clear leader",
        detail: yoyLeader?.key
          ? `Monthly YoY: ${yoyLeader.display}, the strongest result for this period.`
          : "No YoY data available.",
        tone: (yoyLeader?.value ?? 0) > 0 ? "positive" : "neutral",
      },
      {
        label: "Rolling 12M",
        value: rolling12Leader?.key ? `${englishLabel(rolling12Leader.key)} brands lead over 12 months` : "No rolling trend",
        detail: rolling12Leader?.key
          ? `${englishLabel(rolling12Leader.key)} brands lead sales${rolling12YoYLeader?.key ? `; ${englishLabel(rolling12YoYLeader.key)} brands grew fastest.` : "."}`
          : "Not enough rolling sales data by origin.",
        tone: currentLeader?.key && rolling12Leader?.key && currentLeader.key === rolling12Leader.key ? "positive" : "neutral",
      },
      brandCard,
      {
        label: "Next month",
        value: currentLeader?.key && rolling12Leader?.key && currentLeader.key !== rolling12Leader.key
          ? "Watch for the monthly lead to carry over"
          : yoyLeader?.key && yoyLeader.key !== currentLeader?.key
            ? `Track the share of ${englishLabel(yoyLeader.key)} brands`
            : "Watch market concentration",
        detail: currentLeader?.key && rolling12Leader?.key && currentLeader.key !== rolling12Leader.key
          ? `${englishLabel(currentLeader.key)} brands lead this month, but ${englishLabel(rolling12Leader.key)} brands still lead over 12 months.`
          : yoyLeader?.key && yoyLeader.key !== currentLeader?.key
            ? `Further growth by ${englishLabel(yoyLeader.key)} brands could change the ranking.`
            : "The leading group may account for more brand sales if its share keeps rising.",
        tone: currentLeader?.key && rolling12Leader?.key && currentLeader.key !== rolling12Leader.key ? "neutral" : "negative",
      },
    ],
  };
}

function compareBodyShare(
  latest: MarketScanBodyShareTrendItem | undefined,
  compare: MarketScanBodyShareTrendItem | undefined,
): { body: "SUV" | "Sedan"; latestShare: number; delta: number } {
  const suvShare = latest?.suvSharePct ?? 0;
  const sedanShare = latest?.sedanSharePct ?? 0;
  const leader = suvShare >= sedanShare ? "SUV" : "Sedan";
  if (leader === "SUV") {
    return { body: leader, latestShare: suvShare, delta: suvShare - (compare?.suvSharePct ?? 0) };
  }
  return { body: leader, latestShare: sedanShare, delta: sedanShare - (compare?.sedanSharePct ?? 0) };
}

export function buildSegmentInsight(page: MarketScanSegmentPage): MarketInsightSnapshot {
  if (!page?.matrix?.rows?.length) return { headline: "", summary: "", tone: "neutral", cards: [] };
  const latestBody = lastItem(page.bodyShareTrend.items);
  const compareBody = page.bodyShareTrend.items.length >= 6
    ? page.bodyShareTrend.items[page.bodyShareTrend.items.length - 6]
    : page.bodyShareTrend.items[page.bodyShareTrend.items.length - 2];
  const bodyRead = compareBodyShare(latestBody, compareBody);
  const latestSuvSplit = lastItem(page.suvSegmentShareTrend.items);
  const rankedSuvBuckets = Object.entries(latestSuvSplit?.segmentSharePct ?? {})
    .sort((left, right) => right[1] - left[1]);
  const topSuvBucket = rankedSuvBuckets[0];

  const currentRow = matrixRow(page.matrix, "current_volume");
  const yoyRow = matrixRow(page.matrix, "yoy");
  const rolling12Row = matrixRow(page.matrix, "rolling12");
  const currentLeader = topMatrixCell(currentRow);
  const yoyLeader = topPositiveMatrixCell(yoyRow);
  const rolling12Leader = topMatrixCell(rolling12Row);
  const currentTotal = totalMatrixRow(currentRow);
  const currentLeaderShare = safeShare(Number(currentLeader?.value ?? 0), currentTotal);

  let headline = "Body type mix remains balanced";
  let tone: InsightTone = "neutral";
  if (bodyRead.body === "SUV" && bodyRead.latestShare >= 0.55) {
    headline = "SUVs continue to dominate";
    tone = "positive";
  } else if (bodyRead.body === "Sedan" && bodyRead.latestShare >= 0.5) {
    headline = "Sedans regain share";
    tone = "positive";
  }

  return {
    headline,
    summary: `${page.summaryText} ${bodyRead.body} share change: ${formatSignedPctPoints(bodyRead.delta)}.`,
    tone,
    cards: [
      {
        label: "Body type mix",
        value: `${bodyRead.body} share: ${formatPercent(bodyRead.latestShare)}`,
        detail: `${bodyRead.body} share changed by ${formatSignedPctPoints(bodyRead.delta)} versus the start of the period.`,
        tone: bodyRead.delta > 0.01 ? "positive" : bodyRead.delta < -0.01 ? "negative" : "neutral",
      },
      {
        label: "Length class",
        value: currentLeader?.key ? `${englishLabel(currentLeader.key)} has the most monthly sales` : "No length data",
        detail: currentLeader?.key
          ? `${formatPercent(currentLeaderShare)} of sales across length classes, or ${formatVolume(currentLeader.value)} units.`
          : "Insufficient sales data by length class.",
        tone: "neutral",
      },
      {
        label: "Fastest growth",
        value: yoyLeader?.key ? `${englishLabel(yoyLeader.key)} leads YoY growth` : "No YoY data",
        detail: yoyLeader?.key
          ? `YoY: ${yoyLeader.display}, the fastest change among length classes.`
          : "No YoY data available.",
        tone: (yoyLeader?.value ?? 0) > 0 ? "positive" : "neutral",
      },
      {
        label: "SUV mix",
        value: topSuvBucket ? `${topSuvBucket[0]} is the leading SUV class` : "No SUV breakdown",
        detail: topSuvBucket
          ? `Around ${formatPercent(topSuvBucket[1])} of the total market.`
          : "Not enough SUV mix data.",
        tone: "neutral",
      },
      {
        label: "Next month",
        value: currentLeader?.key && rolling12Leader?.key && currentLeader.key !== rolling12Leader.key
          ? "Check monthly vs rolling leaders"
          : topSuvBucket
            ? `Watch ${topSuvBucket[0]} growth`
            : "Watch for continued shifts",
        detail: currentLeader?.key && rolling12Leader?.key && currentLeader.key !== rolling12Leader.key
          ? `${englishLabel(currentLeader.key)} leads this month; ${englishLabel(rolling12Leader.key)} still leads over 12 months.`
          : topSuvBucket
            ? `Further gains by ${topSuvBucket[0]} could shift the overall length mix.`
            : "A shift between SUVs and sedans could change rankings by length.",
        tone: "neutral",
      },
    ],
  };
}

function buildFuelDominanceRead(items: MarketScanFuelTrendItem[]) {
  const latest = lastItem(items);
  const prior = items.length >= 2 ? items[items.length - 2] : undefined;
  const ranked = Object.entries(latest?.fuelMix ?? {}).sort((left, right) => right[1] - left[1]);
  const dominant = ranked[0];
  if (!latest || !dominant) {
    return null;
  }
  const dominantShare = safeShare(dominant[1], latest.totalVolume);
  const priorShare = safeShare(Number(prior?.fuelMix?.[dominant[0]] ?? 0), prior?.totalVolume ?? 0);
  return {
    fuel: dominant[0],
    share: dominantShare,
    shareDelta: dominantShare - priorShare,
    volume: dominant[1],
  };
}

function buildFuelPanelLeaderRead(panel: MarketScanFuelPanel | undefined) {
  const rolling12Leader = panel?.rolling12Ranking[0];
  const monthLeader = panel?.monthRanking[0];
  if (!panel || !rolling12Leader) {
    return null;
  }
  return {
    fuelType: panel.fuelType,
    rolling12Leader,
    monthLeader,
  };
}

export function buildDrilldownInsight(page: MarketScanDrilldownPage): MarketInsightSnapshot {
  if (!page?.monthTotalRanking?.items?.length) return { headline: "", summary: "", tone: "neutral", cards: [] };
  const totalLeader = page.rolling12TotalRanking.items[0];
  const totalTop3Share = page.rolling12TotalRanking.items.slice(0, 3).reduce((sum, item) => sum + (item.sharePct ?? 0), 0);
  const dominantFuel = buildFuelDominanceRead(page.rolling12FuelTrend.items);
  const strongestFuelPanel = [...page.fuelPanels]
    .map((panel) => buildFuelPanelLeaderRead(panel))
    .filter((entry): entry is NonNullable<typeof entry> => Boolean(entry))
    .sort((left, right) => (right.rolling12Leader.sharePct ?? 0) - (left.rolling12Leader.sharePct ?? 0))[0];

  let headline = `Leadership in ${englishLabel(page.segmentLabel)} is changing`;
  let tone: InsightTone = "neutral";
  if (totalLeader?.model) {
    headline = `${totalLeader.model} leads ${englishLabel(page.segmentLabel)}`;
    tone = (totalLeader.yoy.value ?? 0) > 0 ? "positive" : "neutral";
  }

  return {
    headline,
    summary: `${page.summaryText}${dominantFuel ? ` ${dominantFuel.fuel} accounts for ${formatPercent(dominantFuel.share)} of rolling 12-month sales.` : ""}`,
    tone,
    cards: [
      {
        label: "Leading model",
        value: totalLeader?.model ? `${totalLeader.model} leads over 12 months` : "No leading model",
        detail: totalLeader?.model
          ? `Share ${totalLeader.shareDisplay ?? formatPercent(totalLeader.sharePct)}, YoY ${totalLeader.yoy.display}.`
          : "Not enough model rankings for these filters.",
        tone: (totalLeader?.yoy.value ?? 0) > 0 ? "positive" : "neutral",
      },
      {
        label: "Leading powertrain",
        value: dominantFuel ? `${dominantFuel.fuel} leads over 12 months` : "No leading powertrain",
        detail: dominantFuel
          ? `Rolling 12-month share: ${formatPercent(dominantFuel.share)}, a change of ${formatSignedPctPoints(dominantFuel.shareDelta)} from the previous period.`
          : "Not enough rolling powertrain data.",
        tone: dominantFuel && dominantFuel.shareDelta > 0 ? "positive" : "neutral",
      },
      {
        label: "Concentration",
        value: `Top 3: ${formatPercent(totalTop3Share)}`,
        detail: totalTop3Share >= 0.4
          ? "A few models dominate. Changes in their sales can move the whole segment."
          : "Sales are spread across several models. Rankings may change.",
        tone: totalTop3Share >= 0.4 ? "negative" : "neutral",
      },
      {
        label: "Segment leader",
        value: strongestFuelPanel ? `${strongestFuelPanel.fuelType} has the strongest leading model` : "No ranking data",
        detail: strongestFuelPanel
          ? `${rankingItemLabel(strongestFuelPanel.rolling12Leader)} leads ${strongestFuelPanel.fuelType} over 12 months${
            strongestFuelPanel.monthLeader && rankingItemLabel(strongestFuelPanel.monthLeader) !== rankingItemLabel(strongestFuelPanel.rolling12Leader)
              ? `, but ${rankingItemLabel(strongestFuelPanel.monthLeader)} now leads the monthly ranking`
              : ""
            }.`
          : "Not enough data to rank models by powertrain.",
        tone: "neutral",
      },
      {
        label: "Next month",
        value: strongestFuelPanel?.monthLeader && rankingItemLabel(strongestFuelPanel.monthLeader) !== rankingItemLabel(strongestFuelPanel.rolling12Leader)
          ? `Watch the new ${strongestFuelPanel.fuelType} leader`
          : dominantFuel && dominantFuel.share >= 0.5
            ? `Watch for further ${dominantFuel.fuel} gains`
            : "Watch concentration among leading models",
        detail: strongestFuelPanel?.monthLeader && rankingItemLabel(strongestFuelPanel.monthLeader) !== rankingItemLabel(strongestFuelPanel.rolling12Leader)
          ? `A new model led ${strongestFuelPanel.fuelType} this month. A sustained lead may change the rolling ranking.`
          : dominantFuel && dominantFuel.share >= 0.5
            ? `${dominantFuel.fuel} already has a large share. Its performance could drive the segment.`
            : "Further gains in top-three share would concentrate sales among fewer models.",
        tone: dominantFuel && dominantFuel.share >= 0.5 ? "negative" : "neutral",
      },
    ],
  };
}
