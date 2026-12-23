import { englishLabel } from "../utils/englishLabel";
import {
  useEffect,
  useMemo,
  useState,
  type ReactElement,
} from "react";
import type { Data, Layout as PlotlyLayout } from "plotly.js";

import { api } from "../api/client";
import {
  resolveCountryChatDeckScope,
  type CountryChatDeckLens,
} from "../contexts/countryChatHelpers";
import type { CountryChatTranscriptMessage } from "../contexts/CountryChatContext";
import type {
  TimeSeriesPoint,
} from "../types";
import type {
  CountryChatAnalysisMeta,
  CountryChatDeckResponse,
  CountryChatMarketEvent,
  CountryChatNewsDigest,
  CountryChatSnapshot,
} from "../types/countryChat";
import { ptColor } from "../utils/colors";
import {
  buildCategoryAxis,
  TRANSPARENT_CHART_LAYOUT as CHART_LAYOUT,
} from "../utils/plotlyDefaults";
import {
  LazyPlotlyChart as PlotlyChart,
  preloadPlotlyChartRuntime,
} from "./LazyPlotlyChart";
import { LoadingSurface } from "./LoadingSurface";

const PALETTE = [
  "#2563eb",
  "#0f766e",
  "#d97706",
  "#dc2626",
  "#7c3aed",
  "#db2777",
  "#0891b2",
  "#65a30d",
  "#ea580c",
  "#4f46e5",
];

const MONTH_ORDER: Record<string, number> = {
  Jan: 1,
  Feb: 2,
  Mar: 3,
  Apr: 4,
  May: 5,
  Jun: 6,
  Jul: 7,
  Aug: 8,
  Sep: 9,
  Oct: 10,
  Nov: 11,
  Dec: 12,
};

interface RankDatum {
  label: string;
  value: number;
}

interface ShareTrendDatum {
  label: string;
  suv: number;
  sedan: number;
}

interface MatrixDatum {
  columns: string[];
  rows: Array<{ label: string; values: string[] }>;
}

interface StackedDataset {
  rows: Array<Record<string, string | number>>;
  series: string[];
  xKey: string;
}

interface MigrationDataset {
  rows: Array<Record<string, string | number>>;
  years: string[];
}

interface ScatterPoint {
  x: number;
  y: number;
  z: number;
  label: string;
  group: string;
}

interface PositioningPeerCorridorSummary {
  peerCount: number;
  lengthMin: number;
  lengthMax: number;
  msrpP25: number;
  msrpMedian: number;
  msrpP75: number;
  targetMsrp: number | null;
  targetResidual: number | null;
  targetResidualPct: number | null;
  pricePerMeterMedian: number | null;
  targetPricePerMeter: number | null;
  targetPricePerMeterResidualPct: number | null;
  positionLabel: string;
  stanceLabel: string;
  stanceDetail: string;
}

interface HeatmapDataset {
  rows: string[];
  columns: string[];
  values: Map<string, number>;
  max: number;
}

interface DeckEmptyReason {
  title: string;
  detail: string;
}

type GenericRecord = Record<string, unknown>;

function isRecord(value: unknown): value is GenericRecord {
  return typeof value === "object" && value !== null;
}

function toRecordArray(value: unknown): GenericRecord[] {
  return Array.isArray(value) ? value.filter(isRecord) : [];
}

function toNumber(value: unknown): number | null {
  if (typeof value === "number" && Number.isFinite(value)) {
    return value;
  }
  if (typeof value === "string") {
    const normalized = value.trim();
    if (!normalized) {
      return null;
    }
    const parsed = Number(normalized);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

function toText(value: unknown): string {
  if (typeof value === "string") {
    return value.trim();
  }
  if (typeof value === "number") {
    return String(value);
  }
  return "";
}

function formatMetric(value: number | undefined): string {
  if (value === undefined || Number.isNaN(value)) {
    return "-";
  }
  return value.toLocaleString();
}

function formatPercent(value: number | null): string {
  if (value === null) {
    return "-";
  }
  const scaled = Math.abs(value) <= 1 ? value * 100 : value;
  return `${scaled.toFixed(1)}%`;
}

function formatSignedMetric(value: number | null): string {
  if (value === null) {
    return "-";
  }
  const prefix = value > 0 ? "+" : "";
  return `${prefix}${formatMetric(value)}`;
}

function formatSignedPercent(value: number | null): string {
  if (value === null) {
    return "-";
  }
  const prefix = value > 0 ? "+" : "";
  return `${prefix}${formatPercent(value)}`;
}

function formatDateLabel(value: string | null | undefined): string {
  const text = toText(value);
  if (!text) {
    return "Latest sync";
  }
  const parsed = new Date(text);
  if (Number.isNaN(parsed.getTime())) {
    return text;
  }
  return new Intl.DateTimeFormat("en-GB", {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  }).format(parsed);
}

function newsProviderLabel(provider: string | null | undefined): string {
  const normalized = toText(provider).toLowerCase();
  if (!normalized) {
    return "News snapshot";
  }
  if (normalized === "gemini") {
    return "Gemini summary";
  }
  if (normalized === "rss-live") {
    return "Live RSS";
  }
  if (normalized === "rss-stored") {
    return "RSS snapshot";
  }
  if (normalized === "rss-fallback") {
    return "Direct RSS";
  }
  return titleCaseLabel(normalized);
}

function normalizeMarketEvents(source: unknown): CountryChatMarketEvent[] {
  const events: CountryChatMarketEvent[] = [];
  for (const record of toRecordArray(source)) {
    const title = toText(record.title);
    const url = toText(record.url);
    if (!title || !url) {
      continue;
    }
    const tags = Array.isArray(record.tags)
      ? record.tags.map((item) => toText(item)).filter(Boolean)
      : [];
    events.push({
      sourceCode: toText(record.sourceCode) || undefined,
      countryCode: toText(record.countryCode) || undefined,
      countryLabel: toText(record.countryLabel) || undefined,
      publisher: toText(record.publisher) || undefined,
      title,
      summary: toText(record.summary) || undefined,
      url,
      publishedAt: toText(record.publishedAt) || undefined,
      tags,
    });
  }
  return events;
}

function normalizeNewsDigest(source: unknown): CountryChatNewsDigest | null {
  if (!isRecord(source)) {
    return null;
  }
  const articleCount = toNumber(source.articleCount);
  if (articleCount === null) {
    return null;
  }
  const highlights = Array.isArray(source.highlights)
    ? source.highlights.map((item) => toText(item)).filter(Boolean)
    : [];
  return {
    countryCode: toText(source.countryCode) || undefined,
    countryLabel: toText(source.countryLabel) || undefined,
    articleCount,
    updatedAt: toText(source.updatedAt) || undefined,
    headline: toText(source.headline) || undefined,
    summary: toText(source.summary) || undefined,
    highlights,
    stale: Boolean(source.stale),
    summaryProvider: toText(source.summaryProvider) || undefined,
    summaryModel: toText(source.summaryModel) || undefined,
    syncTimestamp: toText(source.syncTimestamp) || undefined,
  };
}

function rankItemsFromUnknown(
  source: unknown,
  labelKeys: string[] = ["label", "brand", "Brand", "model", "Model", "Powertrain"],
  valueKeys: string[] = ["value", "volume", "Sales", "sales", "Value"],
): RankDatum[] {
  const records = isRecord(source) && Array.isArray(source.items)
    ? toRecordArray(source.items)
    : toRecordArray(source);
  return records
    .map((record) => {
      const label = labelKeys
        .map((key) => toText(record[key]))
        .find(Boolean) ?? "";
      const value = valueKeys
        .map((key) => toNumber(record[key]))
        .find((item) => item !== null) ?? null;
      return label && value !== null ? { label, value } : null;
    })
    .filter((item): item is RankDatum => item !== null)
    .sort((left, right) => right.value - left.value);
}

function shareTrendFromUnknown(source: unknown): ShareTrendDatum[] {
  const records = isRecord(source) && Array.isArray(source.items)
    ? toRecordArray(source.items)
    : toRecordArray(source);
  return records
    .map((record) => {
      const label = toText(record.label) || toText(record.period);
      const suv = toNumber(record.suvSharePct);
      const sedan = toNumber(record.sedanSharePct);
      if (!label || suv === null || sedan === null) {
        return null;
      }
      return {
        label,
        suv: Math.abs(suv) <= 1 ? suv * 100 : suv,
        sedan: Math.abs(sedan) <= 1 ? sedan * 100 : sedan,
      };
    })
    .filter((item): item is ShareTrendDatum => item !== null);
}

function matrixFromUnknown(source: unknown): MatrixDatum | null {
  if (!isRecord(source)) {
    return null;
  }
  const columns = Array.isArray(source.columns)
    ? source.columns.map((column) => toText(column)).filter(Boolean)
    : [];
  const rows = toRecordArray(source.rows)
    .map((row) => {
      const label = toText(row.label) || toText(row.metricKey) || toText(row.segment);
      const cells = Array.isArray(row.cells)
        ? row.cells.map((cell) => {
            if (!isRecord(cell)) {
              return "-";
            }
            return toText(cell.display)
              || formatMetric(toNumber(cell.value) ?? undefined)
              || "-";
          })
        : columns.map((column) => {
            const raw = row[column];
            const numeric = toNumber(raw);
            return numeric !== null ? formatMetric(numeric) : toText(raw) || "-";
          });
      return label ? { label, values: cells } : null;
    })
    .filter((item): item is { label: string; values: string[] } => item !== null);
  if (rows.length === 0) {
    return null;
  }
  return {
    columns: columns.length > 0 ? columns : rows[0]?.values.map((_, index) => `Column ${index + 1}`) ?? [],
    rows,
  };
}

function stackedDatasetFromUnknown(
  source: unknown,
  xCandidates: string[],
  seriesCandidates: string[],
  valueCandidates: string[] = ["Sales", "sales", "value", "Value"],
): StackedDataset | null {
  const records = toRecordArray(source);
  if (records.length === 0) {
    return null;
  }
  const xKey = xCandidates.find((candidate) => records.some((record) => record[candidate] !== undefined));
  const seriesKey = seriesCandidates.find((candidate) => records.some((record) => record[candidate] !== undefined));
  const valueKey = valueCandidates.find((candidate) => records.some((record) => record[candidate] !== undefined));
  if (!xKey || !seriesKey || !valueKey) {
    return null;
  }

  const pivot = new Map<string, Record<string, string | number>>();
  const seriesNames = new Set<string>();
  for (const record of records) {
    const xValue = toText(record[xKey]);
    const seriesValue = toText(record[seriesKey]);
    const metricValue = toNumber(record[valueKey]);
    if (!xValue || !seriesValue || metricValue === null) {
      continue;
    }
    seriesNames.add(seriesValue);
    const row = pivot.get(xValue) ?? { [xKey]: xValue };
    row[seriesValue] = (toNumber(row[seriesValue]) ?? 0) + metricValue;
    pivot.set(xValue, row);
  }

  const series = Array.from(seriesNames);
  const rows = Array.from(pivot.values());
  if (series.length === 0 || rows.length === 0) {
    return null;
  }
  return { rows, series, xKey };
}

function migrationDatasetFromUnknown(source: unknown): MigrationDataset | null {
  const records = toRecordArray(source);
  if (records.length === 0) {
    return null;
  }

  const bandMap = new Map<string, Record<string, string | number>>();
  const years = new Set<string>();
  for (const record of records) {
    const band = toText(record.priceBand) || toText(record.PriceBand);
    const year = toText(record.year) || toText(record.Year);
    const sales = toNumber(record.sales) ?? toNumber(record.Sales);
    if (!band || !year || sales === null) {
      continue;
    }
    years.add(year);
    const row = bandMap.get(band) ?? { priceBand: band };
    row[year] = sales;
    bandMap.set(band, row);
  }
  const migrationRows = Array.from(bandMap.values());
  const migrationYears = Array.from(years).sort((left, right) => left.localeCompare(right));
  if (migrationRows.length === 0 || migrationYears.length === 0) {
    return null;
  }
  return { rows: migrationRows, years: migrationYears };
}

function heatmapDatasetFromUnknown(source: unknown): HeatmapDataset | null {
  const records = toRecordArray(source);
  if (records.length === 0) {
    return null;
  }

  const rows = new Set<string>();
  const columns = new Set<string>();
  const values = new Map<string, number>();
  let max = 0;

  for (const record of records) {
    const row = toText(record.year) || toText(record.Year);
    const column = toText(record.month) || toText(record.Month);
    const value = toNumber(record.value) ?? toNumber(record.Value);
    if (!row || !column || value === null) {
      continue;
    }
    rows.add(row);
    columns.add(column);
    values.set(`${row}::${column}`, value);
    max = Math.max(max, value);
  }

  const orderedColumns = Array.from(columns).sort((left, right) => {
    const monthCompare = (MONTH_ORDER[left] ?? 999) - (MONTH_ORDER[right] ?? 999);
    return monthCompare || left.localeCompare(right);
  });
  const orderedRows = Array.from(rows).sort((left, right) => left.localeCompare(right));
  if (orderedColumns.length === 0 || orderedRows.length === 0) {
    return null;
  }
  return { rows: orderedRows, columns: orderedColumns, values, max };
}

function buildScatterDataset(
  source: unknown,
  options: {
    xKeys: string[];
    yKeys: string[];
    zKeys: string[];
    labelKeys: string[];
    groupKeys: string[];
  },
): ScatterPoint[] {
  return toRecordArray(source)
    .map((record) => {
      const x = options.xKeys.map((key) => toNumber(record[key])).find((value) => value !== null);
      const y = options.yKeys.map((key) => toNumber(record[key])).find((value) => value !== null);
      const z = options.zKeys.map((key) => toNumber(record[key])).find((value) => value !== null) ?? 1;
      const label = options.labelKeys.map((key) => toText(record[key])).find(Boolean)
        || [toText(record.Brand), toText(record.Model)].filter(Boolean).join(" ");
      const group = options.groupKeys.map((key) => toText(record[key])).find(Boolean) || "Series";
      if (x === null || y === null || !label) {
        return null;
      }
      return { x, y, z, label, group };
    })
    .filter((item): item is ScatterPoint => item !== null);
}

function peerCorridorFromUnknown(source: unknown): PositioningPeerCorridorSummary | null {
  if (!isRecord(source)) {
    return null;
  }
  const peerCount = toNumber(source.peerCount);
  const lengthMin = toNumber(source.lengthMin);
  const lengthMax = toNumber(source.lengthMax);
  const msrpP25 = toNumber(source.msrpP25);
  const msrpMedian = toNumber(source.msrpMedian);
  const msrpP75 = toNumber(source.msrpP75);
  if (
    peerCount === null
    || lengthMin === null
    || lengthMax === null
    || msrpP25 === null
    || msrpMedian === null
    || msrpP75 === null
  ) {
    return null;
  }
  return {
    peerCount,
    lengthMin,
    lengthMax,
    msrpP25,
    msrpMedian,
    msrpP75,
    targetMsrp: toNumber(source.targetMsrp),
    targetResidual: toNumber(source.targetResidual),
    targetResidualPct: toNumber(source.targetResidualPct),
    pricePerMeterMedian: toNumber(source.pricePerMeterMedian),
    targetPricePerMeter: toNumber(source.targetPricePerMeter),
    targetPricePerMeterResidualPct: toNumber(source.targetPricePerMeterResidualPct),
    positionLabel: toText(source.positionLabel) || "unknown",
    stanceLabel: toText(source.stanceLabel),
    stanceDetail: toText(source.stanceDetail),
  };
}

function titleCaseLabel(value: string): string {
  return value.replace(/([a-z])([A-Z])/g, "$1 $2");
}

function translatePeerPosition(value: string): string {
  switch (value) {
    case "below-peer-range":
      return "Below peer range";
    case "above-peer-range":
      return "Above peer range";
    case "within-peer-range":
      return "Within peer range";
    default:
      return "Peer range unavailable";
  }
}

function buildDeckLayout(
  overrides: Partial<PlotlyLayout> = {},
): Partial<PlotlyLayout> {
  return {
    ...CHART_LAYOUT,
    ...overrides,
    margin: {
      l: 56,
      r: 22,
      t: 24,
      b: 52,
      ...(CHART_LAYOUT.margin ?? {}),
      ...(overrides.margin ?? {}),
    },
    legend: {
      ...(CHART_LAYOUT.legend ?? {}),
      orientation: "h",
      yanchor: "bottom",
      y: 1.02,
      xanchor: "left",
      x: 0,
      ...(overrides.legend ?? {}),
    },
    hoverlabel: {
      bgcolor: "#0f172a",
      font: { color: "#f8fafc" },
      ...(CHART_LAYOUT.hoverlabel ?? {}),
      ...(overrides.hoverlabel ?? {}),
    },
  };
}

function buildBubbleSizes(
  points: ScatterPoint[],
  compact: boolean,
): number[] {
  const values = points.map((point) => Math.max(point.z, 1));
  const max = Math.max(...values);
  const min = Math.min(...values);
  if (!Number.isFinite(max) || !Number.isFinite(min)) {
    return points.map(() => (compact ? 14 : 18));
  }
  return values.map((value) => {
    if (max === min) {
      return compact ? 14 : 18;
    }
    const ratio = (value - min) / (max - min);
    return (compact ? 12 : 14) + ratio * (compact ? 16 : 22);
  });
}

function SectionCard({
  title,
  subtitle,
  fullWidth = false,
  children,
}: {
  title: string;
  subtitle?: string;
  fullWidth?: boolean;
  children: ReactElement | ReactElement[];
}) {
  return (
    <section className={`copilot-analysis-card${fullWidth ? " is-full" : ""}`}>
      <div className="copilot-analysis-card-head">
        <div>
          <strong>{title}</strong>
          {subtitle ? <span>{subtitle}</span> : null}
        </div>
      </div>
      {children}
    </section>
  );
}

function InsightListCard({
  title,
  subtitle,
  items,
}: {
  title: string;
  subtitle: string;
  items: Array<{ label: string; value: string }>;
}) {
  if (items.length === 0) {
    return null;
  }
  return (
    <SectionCard title={title} subtitle={subtitle}>
      <div className="copilot-analysis-insight-list">
        {items.map((item) => (
          <div key={`${title}-${item.label}`} className="copilot-analysis-insight-item">
            <span>{item.label}</span>
            <strong>{item.value}</strong>
          </div>
        ))}
      </div>
    </SectionCard>
  );
}

function RankBarCard({
  title,
  data,
  compact,
  usePowertrainColors = false,
}: {
  title: string;
  data: RankDatum[];
  compact: boolean;
  usePowertrainColors?: boolean;
}) {
  const top = data.slice(0, compact ? 8 : 10);
  if (top.length === 0) {
    return null;
  }
  const rows = [...top].reverse();
  const trace: Data = {
    type: "bar",
    orientation: "h",
    x: rows.map((item) => item.value),
    y: rows.map((item) => item.label),
    marker: {
      color: rows.map((item, index) => (
        usePowertrainColors
          ? ptColor(item.label, PALETTE[index % PALETTE.length])
          : PALETTE[index % PALETTE.length]
      )),
    },
    text: rows.map((item) => item.value.toLocaleString()),
    textposition: "outside",
    cliponaxis: false,
    hovertemplate: "%{y}<br>Sales %{x:,}<extra></extra>",
  };
  return (
    <SectionCard title={title} subtitle={`${top.length} ranked entries`}>
      <PlotlyChart
        data={[trace]}
        layout={buildDeckLayout({
          margin: { l: 108, r: 28, t: 18, b: 24 },
          showlegend: false,
          xaxis: { title: { text: "Sales" }, zeroline: false },
          yaxis: { automargin: true, type: "category" },
        })}
        height={Math.max(220, top.length * 32)}
      />
    </SectionCard>
  );
}

function TrendCard({
  title,
  data,
  compact,
}: {
  title: string;
  data: TimeSeriesPoint[];
  compact: boolean;
}) {
  if (data.length < 2) {
    return null;
  }
  const trace: Data = {
    type: "scatter",
    mode: "lines+markers",
    x: data.map((item) => item.time),
    y: data.map((item) => item.value),
    line: { color: "#2563eb", width: 2.5 },
    marker: { color: "#2563eb", size: 6 },
    hovertemplate: "%{x}<br>Sales %{y:,}<extra></extra>",
  };
  return (
    <SectionCard title={title} subtitle={`${data.length} periods`}>
      <PlotlyChart
        data={[trace]}
        layout={buildDeckLayout({
          xaxis: buildCategoryAxis(data.map((item) => item.time)),
          yaxis: { title: { text: "Sales" } },
          showlegend: false,
        })}
        height={compact ? 220 : 260}
      />
    </SectionCard>
  );
}

function ShareTrendCard({ data, compact }: { data: ShareTrendDatum[]; compact: boolean }) {
  if (data.length < 2) {
    return null;
  }
  const traces: Data[] = [
    {
      type: "scatter",
      mode: "lines",
      name: "SUV",
      x: data.map((item) => item.label),
      y: data.map((item) => item.suv),
      stackgroup: "share",
      line: { color: "#2563eb", width: 2.2 },
      fillcolor: "rgba(37, 99, 235, 0.34)",
      hovertemplate: "%{x}<br>SUV %{y:.1f}%<extra></extra>",
    },
    {
      type: "scatter",
      mode: "lines",
      name: "Sedan",
      x: data.map((item) => item.label),
      y: data.map((item) => item.sedan),
      stackgroup: "share",
      line: { color: "#f97316", width: 2.2 },
      fillcolor: "rgba(249, 115, 22, 0.26)",
      hovertemplate: "%{x}<br>Sedan %{y:.1f}%<extra></extra>",
    },
  ];
  return (
    <SectionCard title="SUV and sedan sales mix" subtitle="Market share by category">
      <PlotlyChart
        data={traces}
        layout={buildDeckLayout({
          xaxis: buildCategoryAxis(data.map((item) => item.label)),
          yaxis: { title: { text: "MS" }, ticksuffix: "%" },
        })}
        height={compact ? 220 : 260}
      />
    </SectionCard>
  );
}

function ScatterCard({
  title,
  points,
  compact,
  xLabel,
  yLabel,
  target,
}: {
  title: string;
  points: ScatterPoint[];
  compact: boolean;
  xLabel: string;
  yLabel: string;
  target?: ScatterPoint | null;
}) {
  if (points.length === 0) {
    return null;
  }
  const grouped = Array.from(new Set(points.map((point) => point.group)));
  const sizes = buildBubbleSizes(points, compact);
  const sizedPoints = points.map((point, index) => ({
    ...point,
    markerSize: sizes[index],
  }));
  const traces: Data[] = grouped.map((group, index) => {
    const groupPoints = sizedPoints.filter((point) => point.group === group);
    return {
      type: "scatter",
      mode: "markers",
      name: group,
      x: groupPoints.map((point) => point.x),
      y: groupPoints.map((point) => point.y),
      text: groupPoints.map((point) => point.label),
      customdata: groupPoints.map((point) => point.z),
      marker: {
        color: PALETTE[index % PALETTE.length],
        size: groupPoints.map((point) => point.markerSize),
        opacity: 0.78,
        line: { width: 1, color: "rgba(15, 23, 42, 0.18)" },
      },
      hovertemplate:
        "%{text}<br>"
        + xLabel + ": %{x:,}<br>"
        + yLabel + ": %{y:,}<br>"
        + "Sales %{customdata:,}<extra></extra>",
    };
  });
  if (target) {
    traces.push({
      type: "scatter",
      mode: "markers",
      name: "Target",
      x: [target.x],
      y: [target.y],
      text: [target.label],
      marker: {
        color: "#dc2626",
        size: compact ? 16 : 20,
        symbol: "diamond-open",
        line: { width: 2, color: "#dc2626" },
      },
      hovertemplate:
        "%{text}<br>"
        + xLabel + ": %{x:,}<br>"
        + yLabel + ": %{y:,}<extra></extra>",
    });
  }
  return (
    <SectionCard title={title} subtitle={`${points.length} data points`} fullWidth>
      <PlotlyChart
        data={traces}
        layout={buildDeckLayout({
          xaxis: { title: { text: xLabel }, zeroline: false },
          yaxis: { title: { text: yLabel }, zeroline: false },
        })}
        height={compact ? 260 : 320}
      />
    </SectionCard>
  );
}

function StackedBarCard({
  title,
  dataset,
  compact,
}: {
  title: string;
  dataset: StackedDataset;
  compact: boolean;
}) {
  const traces: Data[] = dataset.series.map((series, index) => ({
    type: "bar",
    name: series,
    x: dataset.rows.map((row) => String(row[dataset.xKey] ?? "")),
    y: dataset.rows.map((row) => Number(row[series] ?? 0)),
    marker: {
      color: ptColor(series, PALETTE[index % PALETTE.length]),
    },
    hovertemplate: "%{x}<br>" + series + " %{y:,}<extra></extra>",
  }));
  return (
    <SectionCard title={title} subtitle={`${dataset.series.length} stacked series`} fullWidth>
      <PlotlyChart
        data={traces}
        layout={buildDeckLayout({
          barmode: "stack",
          xaxis: buildCategoryAxis(
            dataset.rows.map((row) => String(row[dataset.xKey] ?? "")),
            { tickangle: -30 },
          ),
          yaxis: { title: { text: "Sales" } },
        })}
        height={compact ? 260 : 320}
      />
    </SectionCard>
  );
}

function MigrationCard({ dataset, compact }: { dataset: MigrationDataset; compact: boolean }) {
  const traces: Data[] = dataset.years.map((year, index) => ({
    type: "scatter",
    mode: "lines+markers",
    name: year,
    x: dataset.rows.map((row) => String(row.priceBand ?? "")),
    y: dataset.rows.map((row) => Number(row[year] ?? 0)),
    line: { color: PALETTE[index % PALETTE.length], width: 2.3 },
    marker: { size: 6 },
    hovertemplate: "%{x}<br>" + year + " %{y:,}<extra></extra>",
  }));
  return (
    <SectionCard title="Price band shifts" subtitle={`${dataset.years.length} annual series`} fullWidth>
      <PlotlyChart
        data={traces}
        layout={buildDeckLayout({
          xaxis: buildCategoryAxis(
            dataset.rows.map((row) => String(row.priceBand ?? "")),
            { tickangle: -30 },
          ),
          yaxis: { title: { text: "Sales" } },
        })}
        height={compact ? 250 : 310}
      />
    </SectionCard>
  );
}

function MatrixCard({ title, matrix }: { title: string; matrix: MatrixDatum }) {
  return (
    <SectionCard title={title} subtitle={`${matrix.rows.length} rows`} fullWidth>
      <div className="copilot-analysis-table-wrap">
        <table className="copilot-analysis-table">
          <thead>
            <tr>
              <th>Dimension</th>
              {matrix.columns.map((column) => (
                <th key={column}>{column}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {matrix.rows.map((row) => (
              <tr key={row.label}>
                <th>{row.label}</th>
                {row.values.map((value, index) => (
                  <td key={`${row.label}-${index}`}>{value}</td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </SectionCard>
  );
}

function HeatmapCard({ dataset }: { dataset: HeatmapDataset }) {
  const zValues = dataset.rows.map((row) => (
    dataset.columns.map((column) => dataset.values.get(`${row}::${column}`) ?? 0)
  ));
  const trace: Data = {
    type: "heatmap",
    x: dataset.columns,
    y: dataset.rows,
    z: zValues,
    colorscale: [
      [0, "rgba(226, 232, 240, 0.16)"],
      [1, "rgba(37, 99, 235, 0.92)"],
    ],
    hovertemplate: "%{y} / %{x}<br>Sales %{z:,}<extra></extra>",
    colorbar: { title: { text: "Sales" } },
  };
  return (
    <SectionCard title="Seasonal heatmap" subtitle={`${dataset.rows.length} × ${dataset.columns.length} grid`} fullWidth>
      <PlotlyChart
        data={[trace]}
        layout={buildDeckLayout({
          xaxis: buildCategoryAxis(dataset.columns),
          yaxis: { autorange: "reversed" },
        })}
        height={320}
      />
    </SectionCard>
  );
}

function NewsDigestCard({ digest }: { digest: CountryChatNewsDigest }) {
  return (
    <SectionCard
      title="News digest"
      subtitle={`Latest ${digest.articleCount} articles`}
      fullWidth
    >
      <div className="copilot-analysis-news-digest">
        <div className="copilot-analysis-news-meta">
          <span className="copilot-analysis-news-badge">
            {newsProviderLabel(digest.summaryProvider)}
          </span>
          {digest.summaryModel ? (
            <span className="copilot-analysis-news-badge is-muted">
              {digest.summaryModel}
            </span>
          ) : null}
          {digest.updatedAt ? (
            <span className="copilot-analysis-news-badge is-muted">
              Updated {formatDateLabel(digest.updatedAt)}
            </span>
          ) : null}
          {digest.syncTimestamp ? (
            <span className="copilot-analysis-news-badge is-muted">
              Synced {formatDateLabel(digest.syncTimestamp)}
            </span>
          ) : null}
          {digest.stale ? (
            <span className="copilot-analysis-news-badge is-stale">
              Outdated snapshot
            </span>
          ) : null}
        </div>
        {digest.headline ? (
          <strong className="copilot-analysis-news-headline">
            {digest.headline}
          </strong>
        ) : null}
        {digest.summary ? (
          <p className="copilot-analysis-news-summary">{digest.summary}</p>
        ) : null}
        {digest.highlights && digest.highlights.length > 0 ? (
          <ul className="copilot-analysis-news-highlights">
            {digest.highlights.map((highlight) => (
              <li key={highlight}>{highlight}</li>
            ))}
          </ul>
        ) : null}
      </div>
    </SectionCard>
  );
}

function NewsTimelineCard({
  events,
  compact,
}: {
  events: CountryChatMarketEvent[];
  compact: boolean;
}) {
  const visibleEvents = events.slice(0, compact ? 4 : 6);
  if (visibleEvents.length === 0) {
    return null;
  }
  return (
    <SectionCard
      title="Market events"
      subtitle={`${visibleEvents.length} news, policy and competitor updates`}
      fullWidth
    >
      <div className="copilot-analysis-news-list">
        {visibleEvents.map((event) => (
          <article key={event.url} className="copilot-analysis-news-item">
            <div className="copilot-analysis-news-item-head">
              <div>
                <strong>{event.publisher || "Market feed"}</strong>
                <span>{formatDateLabel(event.publishedAt)}</span>
              </div>
              <a
                className="copilot-analysis-news-link"
                href={event.url}
                target="_blank"
                rel="noreferrer"
              >
                Original article
              </a>
            </div>
            <h4 className="copilot-analysis-news-title">{event.title}</h4>
            {event.summary ? (
              <p className="copilot-analysis-news-summary">{event.summary}</p>
            ) : null}
            {event.tags && event.tags.length > 0 ? (
              <div className="copilot-analysis-news-tags">
                {event.tags.map((tag) => (
                  <span key={`${event.url}-${tag}`} className="copilot-analysis-news-tag">
                    {englishLabel(tag)}
                  </span>
                ))}
              </div>
            ) : null}
          </article>
        ))}
      </div>
    </SectionCard>
  );
}

function buildPositioningTarget(snapshot: CountryChatSnapshot): ScatterPoint | null {
  if (!isRecord(snapshot.positioningMap) || !isRecord(snapshot.positioningMap.target)) {
    return null;
  }
  const x = toNumber(snapshot.positioningMap.target.Length);
  const y = toNumber(snapshot.positioningMap.target.MSRP);
  if (x === null || y === null) {
    return null;
  }
  return {
    x,
    y,
    z: 4,
    label: "Target",
    group: "Target",
  };
}

interface DeckSectionDefinition {
  id: Exclude<CountryChatDeckLens, "all">;
  title: string;
  subtitle: string;
  cards: ReactElement[];
  emptyReason: DeckEmptyReason;
}

function joinLabels(labels: string[]): string {
  return labels.length > 0 ? labels.join(", ") : "Chart data";
}

function countAvailableViews(snapshot: CountryChatSnapshot | null): number {
  if (!snapshot) {
    return 0;
  }
  let count = 0;
  const rankKeys = [
    snapshot.topBrands,
    snapshot.topModels,
    snapshot.powertrainMix,
    rankItemsFromUnknown(snapshot.ytdBrandRanking),
    rankItemsFromUnknown(snapshot.monthlyBrandRanking),
    rankItemsFromUnknown(snapshot.nevRangeDistribution),
    rankItemsFromUnknown(snapshot.bevShareBySegment),
  ];
  count += rankKeys.filter((items) => items.length > 0).length;
  count += snapshot.yearSeries.length > 1 ? 1 : 0;
  count += snapshot.monthSeries.length > 1 ? 1 : 0;
  count += shareTrendFromUnknown(snapshot.suvSedanTrend).length > 1 ? 1 : 0;
  count += matrixFromUnknown(snapshot.segmentMatrix)?.rows.length ? 1 : 0;
  count += matrixFromUnknown(snapshot.originAnalysis?.matrix)?.rows.length ? 1 : 0;
  count += buildScatterDataset(snapshot.positioningMap?.items, {
    xKeys: ["Length"],
    yKeys: ["MSRP"],
    zKeys: ["Sales"],
    labelKeys: ["Model", "Brand"],
    groupKeys: ["cluster", "Segment"],
  }).length > 0 ? 1 : 0;
  count += buildScatterDataset(snapshot.modelVersionBubble, {
    xKeys: ["Length"],
    yKeys: ["MSRP"],
    zKeys: ["Sales"],
    labelKeys: ["Version", "Trim"],
    groupKeys: ["Powertrain", "Trim"],
  }).length > 0 ? 1 : 0;
  count += rankItemsFromUnknown(snapshot.marketScanScope?.modelPerformance?.versionDistribution).length > 0 ? 1 : 0;
  count += stackedDatasetFromUnknown(snapshot.powertrainVsPrice, ["PriceBand"], ["Powertrain"]) ? 1 : 0;
  count += stackedDatasetFromUnknown(snapshot.segmentShareByLength, ["LengthBand"], ["Segment"]) ? 1 : 0;
  count += migrationDatasetFromUnknown(snapshot.priceMigration) ? 1 : 0;
  count += heatmapDatasetFromUnknown(snapshot.seasonalityHeatmap) ? 1 : 0;
  count += normalizeNewsDigest(snapshot.newsDigest) ? 1 : 0;
  count += normalizeMarketEvents(snapshot.marketEvents).length > 0 ? 1 : 0;
  return count;
}

function analysisMetaFromSources(
  snapshot: CountryChatSnapshot | null,
  deck: CountryChatDeckResponse | null,
): CountryChatAnalysisMeta {
  const snapshotMeta = isRecord(snapshot?.analysisMeta)
    ? snapshot.analysisMeta as CountryChatAnalysisMeta
    : {};
  const controlMeta = isRecord(deck?.controls)
    ? deck?.controls as CountryChatAnalysisMeta
    : {};
  return {
    ...snapshotMeta,
    ...controlMeta,
  };
}

function normalizeYearList(meta: CountryChatAnalysisMeta): number[] {
  const source = Array.isArray(meta.availableYears) ? meta.availableYears : [];
  return source
    .map((value) => toNumber(value))
    .filter((value): value is number => value !== null)
    .sort((left, right) => left - right);
}

function normalizeModelList(meta: CountryChatAnalysisMeta): string[] {
  const source = Array.isArray(meta.availableModels) ? meta.availableModels : [];
  return source.map((value) => toText(value)).filter(Boolean);
}

function clampModelTopN(value: number | null | undefined): number {
  const resolved = value ?? 24;
  return Math.max(8, Math.min(60, Math.round(resolved)));
}

function DeckSection({
  title,
  subtitle,
  cards,
  emptyReason,
}: {
  title: string;
  subtitle: string;
  cards: ReactElement[];
  emptyReason: DeckEmptyReason;
}) {
  return (
    <section className="copilot-analysis-section">
      <div className="copilot-analysis-section-head">
        <strong>{title}</strong>
        <span>{subtitle}</span>
      </div>
      {cards.length > 0 ? (
        <div className="copilot-analysis-grid">{cards}</div>
      ) : (
        <div className="copilot-analysis-section-empty">
          <strong>{emptyReason.title}</strong>
          <span>{emptyReason.detail}</span>
        </div>
      )}
    </section>
  );
}

export function CountryChatAnalysisDeck({
  message,
  compact = false,
  defaultExpanded = false,
}: {
  message: CountryChatTranscriptMessage;
  compact?: boolean;
  defaultExpanded?: boolean;
}) {
  const initialSnapshot = message.contextSnapshot ?? null;
  const country = message.country ?? initialSnapshot?.country ?? "";
  const initialMeta = analysisMetaFromSources(initialSnapshot, null);
  const [expanded, setExpanded] = useState(defaultExpanded);
  const [loading, setLoading] = useState(false);
  const [loadError, setLoadError] = useState("");
  const [deck, setDeck] = useState<CountryChatDeckResponse | null>(null);
  const deckScope = useMemo(
    () => resolveCountryChatDeckScope(deck?.intentRoute ?? message.intentRoute),
    [deck?.intentRoute, message.intentRoute],
  );
  const [activeLens, setActiveLens] = useState<CountryChatDeckLens>(deckScope.defaultLens);
  const [selectedYear, setSelectedYear] = useState<number | undefined>(() => {
    const value = toNumber(initialMeta.selectedYear);
    return value ?? undefined;
  });
  const [selectedModel, setSelectedModel] = useState(() => toText(initialMeta.selectedModel));
  const [modelTopN, setModelTopN] = useState(() => clampModelTopN(toNumber(initialMeta.modelTopN)));

  useEffect(() => {
    if (expanded) {
      preloadPlotlyChartRuntime().catch(() => undefined);
    }
  }, [expanded]);

  useEffect(() => {
    setExpanded(defaultExpanded);
    setDeck(null);
    setLoadError("");
    setActiveLens(deckScope.defaultLens);
    setSelectedYear(toNumber(initialMeta.selectedYear) ?? undefined);
    setSelectedModel(toText(initialMeta.selectedModel));
    setModelTopN(clampModelTopN(toNumber(initialMeta.modelTopN)));
  }, [
    deckScope.defaultLens,
    defaultExpanded,
    initialMeta.modelTopN,
    initialMeta.selectedModel,
    initialMeta.selectedYear,
    message.id,
  ]);

  useEffect(() => {
    if (!expanded || !country) {
      return;
    }
    let cancelled = false;
    setLoading(true);
    setLoadError("");
    api.countryChatDeck({
      country,
      question: message.question,
      intents: message.focusedIntents ?? message.intents,
      extracted_params: message.extractedParams ?? undefined,
      ...(selectedYear ? { selected_year: selectedYear } : {}),
      ...(selectedModel.trim() ? { selected_model: selectedModel.trim() } : {}),
      model_top_n: modelTopN,
    })
      .then((response) => {
        if (cancelled) {
          return;
        }
        setDeck(response);
        const nextMeta = analysisMetaFromSources(response.contextSnapshot, response);
        const nextYear = toNumber(nextMeta.selectedYear);
        const nextModel = toText(nextMeta.selectedModel);
        const nextTopN = clampModelTopN(toNumber(nextMeta.modelTopN));
        if (nextYear !== null && nextYear !== selectedYear) {
          setSelectedYear(nextYear);
        }
        if (nextModel && nextModel !== selectedModel) {
          setSelectedModel(nextModel);
        }
        if (nextTopN !== modelTopN) {
          setModelTopN(nextTopN);
        }
      })
      .catch((reason: unknown) => {
        if (!cancelled) {
          setLoadError(reason instanceof Error ? reason.message : String(reason));
        }
      })
      .finally(() => {
        if (!cancelled) {
          setLoading(false);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [
    country,
    expanded,
    message.extractedParams,
    message.focusedIntents,
    message.intents,
    message.question,
    modelTopN,
    selectedModel,
    selectedYear,
  ]);

  const snapshot = deck?.contextSnapshot ?? initialSnapshot;
  const meta = useMemo(
    () => analysisMetaFromSources(snapshot, deck),
    [deck, snapshot],
  );
  const availableViews = useMemo(() => countAvailableViews(snapshot), [snapshot]);
  const availableYears = useMemo(() => normalizeYearList(meta), [meta]);
  const availableModels = useMemo(() => normalizeModelList(meta), [meta]);
  const scopeYear = selectedYear ?? toNumber(meta.selectedYear) ?? undefined;
  const scopeModel = selectedModel.trim() || toText(meta.selectedModel);
  const scopeTopN = clampModelTopN(modelTopN);
  const deckNewsDigest = useMemo(
    () => normalizeNewsDigest(snapshot?.newsDigest),
    [snapshot?.newsDigest],
  );
  const deckMarketEvents = useMemo(
    () => normalizeMarketEvents(snapshot?.marketEvents),
    [snapshot?.marketEvents],
  );

  const sections = useMemo(() => {
    if (!snapshot) {
      return [] as DeckSectionDefinition[];
    }

    const yearSeries = snapshot.yearSeries ?? [];
    const monthSeries = snapshot.monthSeries ?? [];
    const topBrands = rankItemsFromUnknown(snapshot.topBrands);
    const topModels = rankItemsFromUnknown(snapshot.topModels);
    const powertrainMix = rankItemsFromUnknown(snapshot.powertrainMix);
    const ytdRank = rankItemsFromUnknown(snapshot.ytdBrandRanking);
    const monthlyRank = rankItemsFromUnknown(snapshot.monthlyBrandRanking);
    const nevRange = rankItemsFromUnknown(
      snapshot.nevRangeDistribution,
      ["label", "RangeBandLabel", "brand"],
      ["Value", "value", "GrowthWindow", "Sales", "sales", "volume"],
    );
    const bevShare = rankItemsFromUnknown(snapshot.bevShareBySegment);
    const shareTrend = shareTrendFromUnknown(snapshot.suvSedanTrend);
    const segmentMatrix = matrixFromUnknown(snapshot.segmentMatrix);
    const originMatrix = matrixFromUnknown(snapshot.originAnalysis?.matrix);
    const positioningPoints = buildScatterDataset(snapshot.positioningMap?.items, {
      xKeys: ["Length"],
      yKeys: ["MSRP"],
      zKeys: ["Sales"],
      labelKeys: ["Model", "Brand"],
      groupKeys: ["cluster", "Segment", "Brand"],
    });
    const positioningPeerCorridor = peerCorridorFromUnknown(snapshot.positioningMap?.peerCorridor);
    const positioningTarget = buildPositioningTarget(snapshot);
    const priceScatter = buildScatterDataset(snapshot.priceDistribution, {
      xKeys: ["Length", "BatteryCapacity", "PricePerMeter"],
      yKeys: ["MSRP", "Sales"],
      zKeys: ["Sales", "SegmentSharePct"],
      labelKeys: ["DisplayName", "Model", "Brand"],
      groupKeys: ["Segment", "Powertrain", "Brand"],
    });
    const modelVersionBubble = buildScatterDataset(snapshot.modelVersionBubble, {
      xKeys: ["Length"],
      yKeys: ["MSRP"],
      zKeys: ["Sales"],
      labelKeys: ["Version", "Trim"],
      groupKeys: ["Powertrain", "Trim"],
    });
    const scopedVersionMix = rankItemsFromUnknown(
      snapshot.marketScanScope?.modelPerformance?.versionDistribution,
    );
    const scopedVersionAxis = toText(snapshot.marketScanScope?.modelPerformance?.versionAxis) || "version";
    const bubbleScatter = buildScatterDataset(snapshot.powertrainBubble, {
      xKeys: ["Length"],
      yKeys: ["MSRP"],
      zKeys: ["Sales"],
      labelKeys: ["DisplayName", "Model", "Brand"],
      groupKeys: ["Powertrain", "Brand"],
    });
    const tcoScatter = buildScatterDataset(snapshot.estimatedTco, {
      xKeys: ["MSRP"],
      yKeys: ["EstimatedTCO"],
      zKeys: ["Sales"],
      labelKeys: ["Model", "Brand", "Powertrain"],
      groupKeys: ["Powertrain", "Brand"],
    });
    const powertrainVsPrice = stackedDatasetFromUnknown(snapshot.powertrainVsPrice, ["PriceBand"], ["Powertrain"]);
    const segmentByLength = stackedDatasetFromUnknown(snapshot.segmentShareByLength, ["LengthBand"], ["Segment"]);
    const migration = migrationDatasetFromUnknown(snapshot.priceMigration);
    const heatmap = heatmapDatasetFromUnknown(snapshot.seasonalityHeatmap);
    const newsDigest = deckNewsDigest;
    const marketEvents = deckMarketEvents;

    const workbenchCards: ReactElement[] = [];
    const marketCards: ReactElement[] = [];
    const intelligenceCards: ReactElement[] = [];
    const trendCards: ReactElement[] = [];
    const workbenchMissing: string[] = [];
    const marketMissing: string[] = [];
    const intelligenceMissing: string[] = [];
    const trendMissing: string[] = [];

    if (positioningPoints.length === 0) {
      workbenchMissing.push("Competitor positioning");
    }
    if (!positioningPeerCorridor) {
      workbenchMissing.push("Peer price range");
    }
    if (modelVersionBubble.length === 0) {
      workbenchMissing.push("Version bubbles");
    }
    if (snapshot.marketScanScope?.focusModel && scopedVersionMix.length === 0) {
      workbenchMissing.push("Version and trim breakdown");
    }
    if (priceScatter.length === 0) {
      workbenchMissing.push("Price versus size");
    }
    if (bubbleScatter.length === 0) {
      workbenchMissing.push("Powertrain bubbles");
    }
    if (!powertrainVsPrice) {
      workbenchMissing.push("Powertrain by price band");
    }
    if (tcoScatter.length === 0) {
      workbenchMissing.push("Estimated TCO");
    }

    if (topBrands.length === 0) {
      marketMissing.push("Brands by sales");
    }
    if (topModels.length === 0) {
      marketMissing.push("Models by sales");
    }
    if (powertrainMix.length === 0) {
      marketMissing.push("Powertrain mix");
    }
    if (ytdRank.length === 0) {
      marketMissing.push("YTD brand ranking");
    }
    if (monthlyRank.length === 0) {
      marketMissing.push("Monthly brand ranking");
    }
    if (bevShare.length === 0) {
      marketMissing.push("BEV penetration by segment");
    }
    if (nevRange.length === 0) {
      marketMissing.push("NEV range distribution");
    }
    if (!segmentByLength) {
      marketMissing.push("Segment by length band");
    }
    if (!segmentMatrix) {
      marketMissing.push("Market segment matrix");
    }
    if (!originMatrix) {
      marketMissing.push("Brand origin matrix");
    }
    if (!newsDigest) {
      intelligenceMissing.push("News digest");
    }
    if (marketEvents.length === 0) {
      intelligenceMissing.push("Market events");
    }

    if (monthSeries.length <= 1) {
      trendMissing.push("Monthly sales trend");
    }
    if (yearSeries.length <= 1) {
      trendMissing.push("Annual sales trend");
    }
    if (shareTrend.length <= 1) {
      trendMissing.push("SUV and sedan sales mix");
    }
    if (!migration) {
      trendMissing.push("Price band shifts");
    }
    if (!heatmap) {
      trendMissing.push("Seasonal heatmap");
    }

    if (positioningPoints.length > 0) {
      workbenchCards.push(
        <ScatterCard
          key="positioning"
          title="Competitor positioning"
          points={positioningPoints}
          compact={compact}
          xLabel="Length"
          yLabel="MSRP"
          target={positioningTarget}
        />,
      );
    }
    if (positioningPeerCorridor) {
      const corridorItems = [
        {
          label: "Price position",
          value: positioningPeerCorridor.stanceLabel || translatePeerPosition(positioningPeerCorridor.positionLabel),
        },
        {
          label: "Peer corridor",
          value: `${formatMetric(positioningPeerCorridor.msrpP25)} - ${formatMetric(positioningPeerCorridor.msrpP75)}`,
        },
        {
          label: "Peer median",
          value: formatMetric(positioningPeerCorridor.msrpMedian),
        },
        {
          label: "Length range",
          value: `${formatMetric(positioningPeerCorridor.lengthMin)} - ${formatMetric(positioningPeerCorridor.lengthMax)} mm`,
        },
      ];
      if (positioningPeerCorridor.targetMsrp !== null) {
        corridorItems.push(
          {
            label: "Target MSRP",
            value: formatMetric(positioningPeerCorridor.targetMsrp),
          },
          {
            label: "Residual",
            value: `${formatSignedMetric(positioningPeerCorridor.targetResidual)} / ${formatSignedPercent(positioningPeerCorridor.targetResidualPct)}`,
          },
          {
            label: "Position",
            value: translatePeerPosition(positioningPeerCorridor.positionLabel),
          },
        );
      }
      if (positioningPeerCorridor.targetPricePerMeterResidualPct !== null) {
        corridorItems.push({
          label: "Price per metre residual",
          value: formatSignedPercent(positioningPeerCorridor.targetPricePerMeterResidualPct),
        });
      }
      workbenchCards.push(
        <InsightListCard
          key="positioning-peer-corridor"
          title="Peer price range and residual"
          subtitle={
            positioningPeerCorridor.stanceDetail
              ? `${formatMetric(positioningPeerCorridor.peerCount)} peers · ${positioningPeerCorridor.stanceDetail}`
              : `${formatMetric(positioningPeerCorridor.peerCount)} peers`
          }
          items={corridorItems}
        />,
      );
    }
    if (modelVersionBubble.length > 0) {
      workbenchCards.push(
        <ScatterCard
          key="model-version-bubble"
          title={scopeModel ? `Model Version Bubble · ${scopeModel}` : "Model Version Bubble"}
          points={modelVersionBubble}
          compact={compact}
          xLabel="Length"
          yLabel="MSRP"
        />,
      );
    }
    if (scopedVersionMix.length > 0) {
      workbenchCards.push(
        <RankBarCard
          key="scoped-version-mix"
          title={scopeModel ? `${scopeModel} ${scopedVersionAxis === "trim" ? "Trim" : "Version"} distribution` : "Version and trim distribution"}
          data={scopedVersionMix}
          compact={compact}
        />,
      );
    }
    if (priceScatter.length > 0) {
      workbenchCards.push(
        <ScatterCard
          key="price-scatter"
          title="Price versus size"
          points={priceScatter}
          compact={compact}
          xLabel="Length (mm)"
          yLabel="MSRP"
        />,
      );
    }
    if (bubbleScatter.length > 0) {
      workbenchCards.push(
        <ScatterCard
          key="powertrain-bubble"
          title="Powertrain bubbles"
          points={bubbleScatter}
          compact={compact}
          xLabel="Length"
          yLabel="MSRP"
        />,
      );
    }
    if (powertrainVsPrice) {
      workbenchCards.push(
        <StackedBarCard
          key="pt-price"
          title="Powertrain by price band"
          dataset={powertrainVsPrice}
          compact={compact}
        />,
      );
    }
    if (tcoScatter.length > 0) {
      workbenchCards.push(
        <ScatterCard
          key="tco"
          title="Estimated TCO scatter plot"
          points={tcoScatter}
          compact={compact}
          xLabel="MSRP"
          yLabel="Estimated TCO"
        />,
      );
    }

    if (topBrands.length > 0) {
      marketCards.push(<RankBarCard key="brands" title="Brands by sales" data={topBrands} compact={compact} />);
    }
    if (topModels.length > 0) {
      marketCards.push(<RankBarCard key="models" title="Models by sales" data={topModels} compact={compact} />);
    }
    if (powertrainMix.length > 0) {
      marketCards.push(
        <RankBarCard
          key="powertrain"
          title="Powertrain mix"
          data={powertrainMix}
          compact={compact}
          usePowertrainColors
        />,
      );
    }
    if (ytdRank.length > 0) {
      marketCards.push(<RankBarCard key="ytd" title="YTD brand ranking" data={ytdRank} compact={compact} />);
    }
    if (monthlyRank.length > 0) {
      marketCards.push(<RankBarCard key="monthly" title="Monthly brand ranking" data={monthlyRank} compact={compact} />);
    }
    if (bevShare.length > 0) {
      marketCards.push(<RankBarCard key="bev-share" title="BEV penetration by segment" data={bevShare} compact={compact} />);
    }
    if (nevRange.length > 0) {
      marketCards.push(<RankBarCard key="nev-range" title="NEV range distribution" data={nevRange} compact={compact} />);
    }
    if (segmentByLength) {
      marketCards.push(
        <StackedBarCard
          key="segment-length"
          title="Segment by length band"
          dataset={segmentByLength}
          compact={compact}
        />,
      );
    }
    if (segmentMatrix) {
      marketCards.push(<MatrixCard key="segment-matrix" title="Market segment matrix" matrix={segmentMatrix} />);
    }
    if (originMatrix) {
      marketCards.push(<MatrixCard key="origin-matrix" title="Brand origin matrix" matrix={originMatrix} />);
    }

    if (newsDigest) {
      intelligenceCards.push(
        <NewsDigestCard key="news-digest" digest={newsDigest} />,
      );
    }
    if (marketEvents.length > 0) {
      intelligenceCards.push(
        <NewsTimelineCard
          key="market-events"
          events={marketEvents}
          compact={compact}
        />,
      );
    }

    if (monthSeries.length > 1) {
      trendCards.push(<TrendCard key="month" title="Monthly sales trend" data={monthSeries} compact={compact} />);
    }
    if (yearSeries.length > 1) {
      trendCards.push(<TrendCard key="year" title="Annual sales trend" data={yearSeries} compact={compact} />);
    }
    if (shareTrend.length > 1) {
      trendCards.push(<ShareTrendCard key="share-trend" data={shareTrend} compact={compact} />);
    }
    if (migration) {
      trendCards.push(<MigrationCard key="migration" dataset={migration} compact={compact} />);
    }
    if (heatmap) {
      trendCards.push(<HeatmapCard key="heatmap" dataset={heatmap} />);
    }

    return [
      {
        id: "workbench",
        title: "Product workspace",
        subtitle: "Review current-year positioning, pricing, versions and ownership costs.",
        cards: workbenchCards,
        emptyReason: {
          title: "No chart data available for this workspace yet",
          detail: `Missing: ${joinLabels(workbenchMissing)}. The assistant uses a question-specific snapshot, which may differ from the dashboard. MSRP, versions and TCO need additional pricing and specification data.`,
        },
      },
      {
        id: "market",
        title: "Market mix",
        subtitle: "Compare brands, models, powertrains and segments.",
        cards: marketCards,
        emptyReason: {
          title: "No market mix data available",
          detail: `Missing: ${joinLabels(marketMissing)}. The country snapshot may lack these totals, or filters may exclude all results.`,
        },
      },
      {
        id: "intelligence",
        title: "Market intelligence",
        subtitle: "Browse news, policy changes and Gemini summaries together.",
        cards: intelligenceCards,
        emptyReason: {
          title: "No news snapshot available",
          detail: `Missing: ${joinLabels(intelligenceMissing)}. Sync the news digest first. Answers use saved news by default.`,
        },
      },
      {
        id: "trend",
        title: "Trends and seasonality",
        subtitle: "Compare patterns over time and seasonal changes.",
        cards: trendCards,
        emptyReason: {
          title: "Not enough periods to show a trend",
          detail: `Missing: ${joinLabels(trendMissing)}. Trends need at least two periods. Heatmaps and price shifts require their respective datasets.`,
        },
      },
    ];
  }, [compact, deckMarketEvents, deckNewsDigest, scopeModel, snapshot]);

  const scopedSections = useMemo(
    () => sections.filter((section) => deckScope.visibleLenses.includes(section.id as CountryChatDeckLens)),
    [deckScope.visibleLenses, sections],
  );
  const scopedViewCount = useMemo(
    () => scopedSections.reduce((sum, section) => sum + section.cards.length, 0),
    [scopedSections],
  );
  const visibleSections = useMemo(() => {
    if (activeLens === "all" && deckScope.visibleLenses.includes("all")) {
      return scopedSections;
    }
    const fallbackLens = deckScope.visibleLenses.includes(activeLens)
      ? activeLens
      : deckScope.defaultLens;
    return scopedSections.filter((section) => section.id === fallbackLens);
  }, [activeLens, deckScope.defaultLens, deckScope.visibleLenses, scopedSections]);

  if (!snapshot) {
    return null;
  }

  return (
    <div className={`copilot-analysis-deck${compact ? " is-compact" : ""}`}>
      <button
        type="button"
        className={`copilot-analysis-toggle${expanded ? " is-open" : ""}`}
        onClick={() => setExpanded((current) => !current)}
      >
        <span>{expanded ? "Hide full analysis" : `Show full analysis · ${Math.max(scopedViewCount || availableViews, 1)} charts`}</span>
        <strong>{expanded ? "−" : "+"}</strong>
      </button>
      {expanded ? (
        <div className="copilot-analysis-panel">
          <div className="copilot-analysis-kpis">
            <div className="copilot-analysis-kpi">
              <span>Country</span>
              <strong>{englishLabel(snapshot.country)}</strong>
            </div>
            <div className="copilot-analysis-kpi">
              <span>Period</span>
              <strong>{snapshot.periodLabel || snapshot.resolvedPeriod || "Live"}</strong>
            </div>
            <div className="copilot-analysis-kpi">
              <span>Scope Year</span>
              <strong>{scopeYear ? String(scopeYear) : "Latest"}</strong>
            </div>
            <div className="copilot-analysis-kpi">
              <span>Model Lens</span>
              <strong>{scopeModel || "Top-selling model"}</strong>
            </div>
            {snapshot.originAnalysis?.summaryText ? (
              <div className="copilot-analysis-kpi is-wide">
                <span>Origin Readout</span>
                <strong>{snapshot.originAnalysis.summaryText}</strong>
              </div>
            ) : null}
            {snapshot.overviewSummary && isRecord(snapshot.overviewSummary) ? (
              <div className="copilot-analysis-kpi is-wide">
                <span>Market Pulse</span>
                <strong>
                  {[
                    `This month: ${formatMetric(toNumber(snapshot.overviewSummary.currentMonthVolume) ?? undefined)}`,
                    `YoY ${formatPercent(toNumber(snapshot.overviewSummary.currentMonthYoY))}`,
                    `YTD ${formatMetric(toNumber(snapshot.overviewSummary.ytdVolume) ?? undefined)}`,
                  ].join(" · ")}
                </strong>
              </div>
            ) : null}
            {deckNewsDigest ? (
              <div className="copilot-analysis-kpi is-wide">
                <span>News Pulse</span>
                <strong>
                  {[
                    deckNewsDigest.headline || deckNewsDigest.summary || `${deckMarketEvents.length} news items`,
                    newsProviderLabel(deckNewsDigest.summaryProvider),
                    deckNewsDigest.stale ? "Outdated cache" : null,
                  ].filter(Boolean).join(" · ")}
                </strong>
              </div>
            ) : null}
          </div>

          <div className="copilot-analysis-controls">
            <label className="copilot-analysis-control">
              <span>Year</span>
              <select
                value={scopeYear ? String(scopeYear) : ""}
                onChange={(event) => {
                  const next = toNumber(event.target.value);
                  setSelectedYear(next ?? undefined);
                }}
              >
                {availableYears.map((year) => (
                  <option key={year} value={String(year)}>{year}</option>
                ))}
              </select>
            </label>
            <label className="copilot-analysis-control is-wide">
              <span>Model Version Bubble</span>
              <select
                value={scopeModel}
                onChange={(event) => setSelectedModel(event.target.value)}
              >
                {!scopeModel ? <option value="">Automatic</option> : null}
                {availableModels.map((model) => (
                  <option key={model} value={model}>{model}</option>
                ))}
              </select>
            </label>
            <label className="copilot-analysis-control">
              <span>Version Top N</span>
              <input
                type="number"
                min={8}
                max={60}
                value={scopeTopN}
                onChange={(event) => setModelTopN(clampModelTopN(toNumber(event.target.value)))}
              />
            </label>
            <div className="copilot-analysis-control is-wide">
              <span>Focus</span>
              <div className="copilot-analysis-lenses">
                {[
                  { id: "all", label: "All" },
                  { id: "workbench", label: "Product workspace" },
                  { id: "market", label: "Market mix" },
                  { id: "intelligence", label: "Market intelligence" },
                  { id: "trend", label: "Trend monitor" },
                ].filter((item) => deckScope.visibleLenses.includes(item.id as CountryChatDeckLens)).map((item) => (
                  <button
                    key={item.id}
                    type="button"
                    className={`copilot-analysis-lens${activeLens === item.id ? " is-active" : ""}`}
                    onClick={() => setActiveLens(item.id as CountryChatDeckLens)}
                  >
                    {englishLabel(item.label)}
                  </button>
                ))}
              </div>
            </div>
          </div>

          <div className="copilot-analysis-scope-note">
            {meta.yearLockedByQuestion
              ? `Showing ${scopeYear ? `${scopeYear} only` : "the specified period"}. You can change the period.`
              : (meta.defaultLatestYearApplied
                ? `Using the latest available year: ${scopeYear ?? ""}.`
                : "Showing all available periods.")}
          </div>

          {loading ? (
            <LoadingSurface
              mode="inline"
              kicker="Assistant Deck"
              label="Loading chart data"
              detail="Loading trends, market mix, positioning and prices for this question and country."
            />
          ) : null}
          {loadError ? <div className="copilot-analysis-error">{loadError}</div> : null}

          <div className="copilot-analysis-sections">
            {visibleSections.map((section) => (
              <DeckSection
                key={section.id}
                title={section.title}
                subtitle={section.subtitle}
                cards={section.cards}
                emptyReason={section.emptyReason}
              />
            ))}
          </div>

          {!loading && availableViews === 0 ? (
            <div className="copilot-analysis-empty">No charts available for this message yet.</div>
          ) : null}
        </div>
      ) : null}
    </div>
  );
}
