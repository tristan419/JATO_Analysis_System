/**
 * Pure helper functions, constants, and type definitions extracted from DashboardPage.
 *
 * Keeps the main DashboardPage component focused on rendering logic.
 */

import type { Data } from "plotly.js";
import type { TimeRange } from "../components/TimeAxis";
import { applyDataLabelsToTraces, withExportLabels, type ExportSettings } from "../components/ExportPanelHelpers";
import type { FilterKey } from "../dashboardFilters";
import { parseMonthLabel, toTimeOrdinal } from "../utils/timeFormatting";
import type {
  OverviewResponse,
  TimeSeriesPoint,
  GroupedTimeSeriesItem,
  ModelVersionItem,
  PositioningMapItem,
  PositioningPeerCorridor,
  OthersDetailItem,
} from "../types";

/* ── types ──────────────────────────────────────────── */

export type BubbleGroupDimension = "segment" | "powertrain";
export type TimeSeriesShareSplitDimension = "total" | "segment" | "powertrain";

export interface DashboardPageCache {
  search: string;
  columns: string[];
  selections: Record<string, string[]>;
  optionsMap: Record<string, string[]>;
  heroCollapsed: boolean;
  sidebarCollapsed: boolean;
  filteredRowCount: number | null;
  overview: OverviewResponse | null;
  yearSeries: TimeSeriesPoint[];
  monthSeries: TimeSeriesPoint[];
  tsExport: ExportSettings;
  activeTab: "year" | "month" | "ytd" | "yoy";
  chartType: "line" | "bar" | "period" | "rank";
  rankLimit: number;
  tsMode: "总和" | "分组";
  tsGroupDim: string;
  tsShareSplit: TimeSeriesShareSplitDimension;
  tsTopN: number;
  tsTopNEnabled: boolean;
  tsIncludeOthers: boolean;
  groupedItems: GroupedTimeSeriesItem[];
  hiddenSeries: string[];
  othersDetail: OthersDetailItem[];
  advGroup: string;
  advChart: string;
  advItems: Record<string, string | number>[];
  advMeta: Record<string, unknown> | null;
  advBandSize: number;
  advTopN: number;
  advMigrationMode: "area" | "line";
  advBubbleScale: number;
  advBubbleGrain: "model" | "version";
  advBubbleLabelDimension: "model" | "version";
  advBubbleFacet: boolean;
  advBubbleFacetMax: number;
  advBubbleShowYoy: boolean;
  advBubbleYoyYear: string;
  advBubbleGroupTopN: boolean;
  advBubbleGroupDimension: BubbleGroupDimension;
  advBubbleGroupValues: string[];
  advBubbleGroupTopNMap: Record<string, number>;
  advPowertrains: string[];
  advNevTopNEnabled: boolean;
  advNevAxisMax: number;
  advNevMetricMode: "window_sales" | "net_change";
  advNevStackByModel: boolean;
  advNevFacetBrand: boolean;
  advNevMaxBrandFacets: number;
  advNevRangeQuery: string;
  advRangeStep: number;
  advHeatmapScale: string;
  tcoYears: number;
  tcoAnnualKm: number;
  tcoDepreciation: number;
  tcoMaintenance: number;
  tcoTaxInsurance: number;
  tcoEnergyCost: number;
  mvModelName: string;
  mvTopN: number;
  mvItems: ModelVersionItem[];
  mvColorBy: "Powertrain" | "Trim";
  pmTargetLength: string;
  pmTargetMsrp: string;
  pmLengthRange: number;
  pmManualCompetitors: string[];
  pmTopN: number;
  pmNClusters: number;
  pmItems: PositioningMapItem[];
  pmTarget: { Length: number; MSRP: number } | null;
  pmClusterTop3: string[];
  pmPeerCorridor: PositioningPeerCorridor | null;
  timeRange: TimeRange | null;
  monthGrain: "month" | "quarter" | "year";
  advExport: ExportSettings;
  mvExport: ExportSettings;
  pmExport: ExportSettings;
}

/* ── constants ──────────────────────────────────────── */

export const DASHBOARD_CACHE_KEY = "dashboard-page";
export const PAGE_CACHE_TTL_MS = 30 * 60 * 1000;

export const ADV_GROUPS: { v: string; l: string }[] = [
  { v: "market_structure", l: "Market structure" },
  { v: "nev_analysis", l: "NEV analysis" },
  { v: "price_value", l: "Price and value" },
  { v: "cost_analysis", l: "Running costs" },
];

export const ADV_CHARTS: Record<string, { v: string; l: string }[]> = {
  market_structure: [
    { v: "powertrain_bubble", l: "Powertrain bubbles" },
    { v: "seasonality_heatmap", l: "Seasonality heatmap" },
    { v: "segment_share_by_length", l: "Length by segment" },
  ],
  nev_analysis: [
    { v: "nev_range_distribution", l: "Range distribution" },
    { v: "nev_length_vs_range", l: "Length vs electric range" },
    { v: "nev_capacity_vs_msrp", l: "Battery capacity vs MSRP" },
  ],
  price_value: [
    { v: "price_migration", l: "Price migration" },
    { v: "length_vs_price", l: "Length vs price" },
    { v: "price_per_meter", l: "Price per metre" },
    { v: "sales_vs_price", l: "Sales vs price" },
  ],
  cost_analysis: [
    { v: "rv_finance_dashboard", l: "RV finance" },
    { v: "estimated_tco", l: "Estimated TCO vs MSRP" },
    { v: "powertrain_vs_price", l: "Powertrain by price band" },
  ],
};

export const GROUP_BY_OPTIONS = [
  { v: "动总规整", l: "Powertrain" },
  { v: "细分市场（按车长）", l: "Segment" },
  { v: "Body type", l: "Body type" },
  { v: "Make", l: "Brand" },
  { v: "Model", l: "Model" },
  { v: "Version name", l: "Version" },
  { v: "国家", l: "Country" },
  { v: "四驱占比", l: "AWD share" },
  { v: "Business/Private 占比", l: "Business/private share" },
];

export const TIME_SERIES_SHARE_GROUP_DIMENSIONS = new Set([
  "四驱占比",
  "Business/Private 占比",
]);

export const TIME_SERIES_SHARE_SPLIT_OPTIONS: Array<{
  value: TimeSeriesShareSplitDimension;
  label: string;
}> = [
  { value: "total", label: "Total" },
  { value: "segment", label: "By segment" },
  { value: "powertrain", label: "By powertrain" },
];

export const BUBBLE_GROUP_DIMENSIONS: { v: BubbleGroupDimension; l: string; dataKey: "Segment" | "Powertrain" }[] = [
  { v: "segment", l: "Segment", dataKey: "Segment" },
  { v: "powertrain", l: "Powertrain", dataKey: "Powertrain" },
];

export const SCATTER_CHARTS = new Set([
  "powertrain_bubble", "nev_capacity_vs_msrp", "nev_length_vs_range",
  "length_vs_price", "price_per_meter", "sales_vs_price", "estimated_tco",
]);

export const STACKED_CHARTS = new Set([
  "segment_share_by_length", "nev_range_distribution", "powertrain_vs_price",
]);

/* ── pure helper functions ──────────────────────────── */

export function ensureArray<T>(value: T[] | null | undefined): T[] {
  return Array.isArray(value) ? value : [];
}

export function isTimeSeriesShareGroupDimension(value: string): boolean {
  return TIME_SERIES_SHARE_GROUP_DIMENSIONS.has(value);
}

export function comparisonRange(
  months: TimeSeriesPoint[], range: TimeRange | null, ytd: boolean, latest?: string,
): TimeRange | null {
  const limit = Math.min(toTimeOrdinal(range?.end ?? "") ?? Infinity, toTimeOrdinal(latest ?? "") ?? Infinity);
  const available = months.filter(p => (toTimeOrdinal(p.time) ?? Infinity) <= limit && parseMonthLabel(p.time));
  const end = available.at(-1)?.time;
  if (!end) return null;
  const year = parseMonthLabel(end)!.year;
  const start = !ytd && range && parseMonthLabel(range.start) && (toTimeOrdinal(range.start) ?? Infinity) <= limit
    ? range.start : available.find(p => parseMonthLabel(p.time)?.year === year)!.time;
  return { start, end };
}

type ComparisonPeriod = { values: Array<number | null>; value: number | null };

export function compareMonthlySales(
  points: Array<TimeSeriesPoint & Pick<GroupedTimeSeriesItem, "numerator" | "denominator">>,
  range: TimeRange, ytd: boolean, share: boolean,
): { labels: string[]; priorLabels: string[]; current: ComparisonPeriod; previous: ComparisonPeriod; delta: number | null } {
  const index = new Map(points.map(p => [toTimeOrdinal(p.time), p]));
  const start = parseMonthLabel(range.start)!;
  const end = parseMonthLabel(range.end)!;
  const count = (end.year - start.year) * 12 + end.month - start.month + 1;
  const ordinals = Array.from({ length: count }, (_, i) => {
    const m = start.month - 1 + i;
    return (start.year + Math.floor(m / 12)) * 100 + m % 12 + 1;
  });
  const period = (offset: number): ComparisonPeriod => {
    let total = 0, base = 0;
    let complete = !ytd || start.month === 1;
    const accumulated = (): number | null => !complete || (share && !base) ? null : share ? 100 * total / base : total;
    const values = ordinals.map(key => {
      const point = index.get(key - offset);
      if (!point || (share && (point.numerator == null || point.denominator == null))) {
        complete = false;
        return null;
      }
      total += point.numerator ?? point.value;
      base += point.denominator ?? 0;
      return ytd ? accumulated() : share && !point.denominator ? null : point.value;
    });
    return { values, value: accumulated() };
  };
  const current = period(0);
  const previous = period(100);
  const delta = current.value == null || previous.value == null ? null
    : share ? current.value - previous.value
    : previous.value === 0 ? null : (current.value / previous.value - 1) * 100;
  const formatMonth = (n: number): string => String(Math.floor(n / 100)) + "-" + String(n % 100).padStart(2, "0");
  const labels = ordinals.map(formatMonth);
  const priorLabels = ordinals.map(n => formatMonth(n - 100));
  return { labels, priorLabels, current, previous, delta };
}

export function applyGroupedTimeSeriesLabels(traces: Data[], settings: ExportSettings, isShare: boolean): Data[] {
  if (!isShare) return applyDataLabelsToTraces(traces, settings);
  // Each split has its own denominator. The API already returns percentage points.
  const shares = traces.map(trace => {
    const values = "y" in trace && Array.isArray(trace.y) ? trace.y : [];
    const labels = values.map(value => value == null ? "" : `${Number(value).toFixed(settings.decimalPlaces)}%`);
    return withExportLabels({
      ...trace, hovertemplate: "hovertemplate" in trace && trace.hovertemplate || `%{x}: %{y:.${settings.decimalPlaces}f}%<extra>%{fullData.name}</extra>`,
    }, { value: labels });
  });
  return applyDataLabelsToTraces(shares, settings.dataLabelMode === "percent" ? { ...settings, dataLabelMode: "value" } : settings);
}

export function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function asMetaNumber(value: unknown): number | null {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string" && value.trim()) {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

export function asMetaText(value: unknown): string {
  return typeof value === "string" ? value : "";
}

export function asMetaStringArray(value: unknown): string[] {
  return Array.isArray(value) ? value.map((item) => String(item)).filter(Boolean) : [];
}

export function asMetaRecordArray(value: unknown): Record<string, unknown>[] {
  return Array.isArray(value) ? value.filter(isPlainRecord) : [];
}

export function isDashboardBootstrapping(
  filtersReady: boolean,
  loading: boolean,
  overview: OverviewResponse | null,
): boolean {
  return !filtersReady && loading && overview === null;
}

export function formatDashboardSummaryMetric(
  value: number | null | undefined,
  bootstrapping: boolean,
): string {
  if (bootstrapping) return "...";
  return Math.max(0, Math.round(Number(value ?? 0))).toLocaleString();
}

export function getDashboardLensSummary(
  activeFilterSummary: string,
  activeFilterCount: number,
  bootstrapping: boolean,
): string {
  if (bootstrapping && activeFilterCount === 0) {
    return "Loading default powertrain lens...";
  }
  return activeFilterSummary;
}

export function summarizeScopeValues(values: string[]): string {
  if (values.length === 0) return "-";
  if (values.length <= 2) return values.join(" · ");
  return `${values.slice(0, 2).join(" · ")} +${values.length - 2}`;
}

export function getMetricDensityClass(valueText: string): string {
  const digits = valueText.replace(/\D/g, "").length;
  if (digits >= 7) return " metric-value--ultra";
  if (digits >= 6) return " metric-value--compact";
  return "";
}

export function getUnifiedMetricDensityClass(values: string[]): string {
  const maxDigits = Math.max(0, ...values.map((value) => value.replace(/\D/g, "").length));
  if (maxDigits >= 7) return " metric-value--ultra";
  if (maxDigits >= 6) return " metric-value--compact";
  return "";
}
