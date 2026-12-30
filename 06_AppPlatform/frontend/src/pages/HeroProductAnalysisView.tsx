import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { CSSProperties, MouseEvent as ReactMouseEvent, PointerEvent as ReactPointerEvent, ReactNode } from "react";
import {
  AllCommunityModule,
  ModuleRegistry,
  themeAlpine,
  type CellValueChangedEvent,
  type ColDef,
} from "ag-grid-community";
import { AgGridReact } from "ag-grid-react";
import { useSearchParams } from "react-router-dom";

import { api } from "../api/client";
import { englishLabel } from "../utils/englishLabel";
import { DeckExportDrawer, DeckFloatingDrawer } from "../components/deckControls";
import { DeckSubpageNav } from "../components/DeckSubpageNav";
import { PageLoadingShell } from "../components/PageFeedback";
import { DEFAULT_EXPORT, ExportPanel, type ExportSettings } from "../components/ExportPanel";
import { RankingTrendPopover } from "../components/RankingTrendDrawer";
import { SlideLayoutEditor } from "../components/SlideLayoutEditor";
import { useAuth } from "../contexts/AuthContext";
import type {
  HeroProductDeckResponse,
  HeroProductCountryRanking,
  HeroProductModelRow,
  HeroProductPriceSource,
  HeroProductSalesMode,
  HeroProductTrendSeries,
  MarketScanCountryOption,
} from "../types";
import { useFixedCanvasPreview } from "../utils/useFixedCanvasPreview";
import {
  DEFAULT_SLIDE_LAYOUT,
  readStoredSlideLayouts,
  updateSlideLayout,
  writeStoredSlideLayouts,
  type SlideLayoutSettings,
} from "../utils/slideLayout";
import { fuelColor } from "../utils/colors";
import "./HeroProductAnalysisView.css";

ModuleRegistry.registerModules([AllCommunityModule]);

type HeroProductPageKey =
  | "benchmark"
  | "benchmarkWithChannel"
  | "topTrend"
  | "topDistribution"
  | "heroTrend"
  | "heroDistribution";

type HeroProductScopeMode = "all" | "price";
type HeroProductDistributionLayout = "ranked" | "aligned";
type HeroProductInsightTone = "positive" | "negative" | "neutral" | "new";
type HeroProductSpecEditableField =
  | "brand"
  | "model"
  | "rangeKm"
  | "batteryKwh"
  | "consumptionKwh100km"
  | "accelerationSec"
  | "chargingText";
type HeroProductSystemSpecColumnKey =
  | "brand"
  | "model"
  | "sales"
  | "sharePct"
  | "yoy"
  | "fourWd"
  | "business"
  | "rangeKm"
  | "batteryKwh"
  | "consumptionKwh100km"
  | "accelerationSec"
  | "chargingText"
  | "price";
type HeroProductCustomSpecColumnKey = `custom:${string}`;
type HeroProductSpecColumnKey = HeroProductSystemSpecColumnKey | HeroProductCustomSpecColumnKey;

interface HeroProductSpecColumnOption {
  key: HeroProductSpecColumnKey;
  label: string;
  isCustom?: boolean;
}

interface HeroProductInsightCard {
  label: string;
  value: string;
  detail: string;
  tone?: HeroProductInsightTone;
}

interface HeroProductInsight {
  eyebrow: string;
  headline: string;
  summary: string;
  cards: HeroProductInsightCard[];
}

type HeroProductPriceEditableRow = Pick<HeroProductModelRow, "brand" | "model" | "sourceBrand" | "sourceModel" | "price">;

interface HeroProductPriceEditorBinding {
  canEdit: boolean;
  priceDrafts: Record<string, string>;
  savingPriceKey: string;
  savingSpecKey: string;
  saveMessage: string;
  onDraftChange: (row: HeroProductPriceEditableRow, value: string) => void;
  onSavePrice: (row: HeroProductPriceEditableRow) => void;
  onSavePriceValue: (row: HeroProductPriceEditableRow, value: string) => Promise<void>;
  onSaveSpecValue: (row: HeroProductPriceEditableRow, fieldName: HeroProductSpecEditableField | HeroProductCustomSpecColumnKey, value: string) => Promise<void>;
}

interface HeroProductSpecGridRow {
  [key: string]: unknown;
  rowId: string;
  brand: string;
  model: string;
  sourceBrand?: string;
  sourceModel?: string;
  pricePayload: HeroProductModelRow["price"];
  sales: string;
  sharePct: string;
  yoy: string;
  yoyTone: string;
  fourWd: string;
  business: string;
  rangeKm: string;
  batteryKwh: string;
  consumptionKwh100km: string;
  accelerationSec: string;
  chargingText: string;
  price: string;
}

interface HeroProductPricePanelGridRow {
  rowId: string;
  brand: string;
  model: string;
  sourceBrand?: string;
  sourceModel?: string;
  origin: string;
  pricePayload: HeroProductModelRow["price"];
  raw: string;
  source: string;
  saved: string;
  status: string;
  isMissing: boolean;
}

const HERO_PAGE_ITEMS: Array<{ key: HeroProductPageKey; code: string; label: string; sublabel: string }> = [
  { key: "benchmark", code: "01", label: "Benchmark", sublabel: "Powertrains" },
  { key: "benchmarkWithChannel", code: "02", label: "Channel Benchmark", sublabel: "Channels" },
  { key: "topTrend", code: "03", label: "Top Trend", sublabel: "Top models" },
  { key: "topDistribution", code: "04", label: "Top Markets", sublabel: "Country mix" },
  { key: "heroTrend", code: "05", label: "China Trend", sublabel: "Chinese models" },
  { key: "heroDistribution", code: "06", label: "China Markets", sublabel: "Country mix" },
];

const DEFAULT_HERO_EXPORT: ExportSettings = {
  ...DEFAULT_EXPORT,
  exportWidth: 1920,
  exportHeight: 1080,
  paperBg: "#ffffff",
  plotBg: "#ffffff",
  dataLabelMode: "value",
  fontSize: 12,
};
const DEFAULT_HERO_LAYOUTS: Record<HeroProductPageKey, SlideLayoutSettings> = {
  benchmark: DEFAULT_SLIDE_LAYOUT,
  benchmarkWithChannel: DEFAULT_SLIDE_LAYOUT,
  topTrend: DEFAULT_SLIDE_LAYOUT,
  topDistribution: DEFAULT_SLIDE_LAYOUT,
  heroTrend: DEFAULT_SLIDE_LAYOUT,
  heroDistribution: DEFAULT_SLIDE_LAYOUT,
};
const SALES_MODES: Array<{ value: HeroProductSalesMode; label: string }> = [
  { value: "month", label: "Current month" },
  { value: "ytd", label: "YTD" },
  { value: "rolling12", label: "Rolling 12 months" },
];
const PRICE_SOURCES: Array<{ value: HeroProductPriceSource; label: string }> = [
  { value: "msrp", label: "Tracked MSRP" },
  { value: "jato", label: "JATO price" },
];
const DISTRIBUTION_LAYOUTS: Array<{ value: HeroProductDistributionLayout; label: string }> = [
  { value: "ranked", label: "Rank by model" },
  { value: "aligned", label: "Align countries" },
];
const DEFAULT_HERO_PRODUCT_FUEL_TYPES = ["BEV"];
const FALLBACK_HERO_PRODUCT_FUEL_OPTIONS: MarketScanCountryOption[] = [
  { value: "BEV", label: "BEV" },
  { value: "PHEV", label: "PHEV" },
  { value: "HEV", label: "HEV" },
  { value: "MHEV", label: "MHEV" },
  { value: "REEV", label: "REEV" },
  { value: "ICE", label: "ICE" },
];
const HERO_PRODUCT_TOP_N_PRESETS = [10, 20, 30] as const;
const HERO_PRODUCT_MIN_TOP_N = 10;
const HERO_PRODUCT_MAX_TOP_N = 30;
const HERO_PRODUCT_SPEC_COLUMN_OPTIONS: Array<{ key: HeroProductSystemSpecColumnKey; label: string }> = [
  { key: "brand", label: "Brand" },
  { key: "model", label: "Model" },
  { key: "sales", label: "Sales" },
  { key: "sharePct", label: "Share" },
  { key: "yoy", label: "YoY" },
  { key: "fourWd", label: "4WD" },
  { key: "business", label: "Business" },
  { key: "rangeKm", label: "Range" },
  { key: "batteryKwh", label: "Battery" },
  { key: "consumptionKwh100km", label: "Consumption" },
  { key: "accelerationSec", label: "0–100 km/h" },
  { key: "chargingText", label: "Charging" },
  { key: "price", label: "Price" },
];
const ALL_HERO_PRODUCT_SPEC_COLUMNS = HERO_PRODUCT_SPEC_COLUMN_OPTIONS.map((option) => option.key);
const DEFAULT_HERO_PRODUCT_SPEC_COLUMNS: HeroProductSystemSpecColumnKey[] = [
  "brand",
  "model",
  "rangeKm",
  "batteryKwh",
  "consumptionKwh100km",
  "accelerationSec",
  "chargingText",
  "price",
];
const HERO_PRODUCT_CUSTOM_SPEC_STORAGE_KEY = "jato.hero-product.customSpecColumns.v1";
const HERO_PRODUCT_DECK_CACHE_LIMIT = 8;
const LINE_COLORS = ["#2563eb", "#f97316", "#16a34a", "#7c3aed", "#0ea5e9", "#dc2626", "#64748b", "#ca8a04", "#059669", "#db2777"];
const HERO_PRODUCT_CHANNEL_ORDER = ["Business", "Private", "Other"] as const;
const HERO_PRODUCT_CHANNEL_META: Record<(typeof HERO_PRODUCT_CHANNEL_ORDER)[number], { label: string; color: string; textColor: string }> = {
  Business: { label: "Business", color: "#9ca3af", textColor: "#111827" },
  Private: { label: "Private", color: "#b7d5ed", textColor: "#0f172a" },
  Other: { label: "Other", color: "#e5e7eb", textColor: "#475569" },
};
const HERO_PRODUCT_DRIVE_META = {
  front: { label: "front", color: "#11a8dd" },
  rear: { label: "rear", color: "#f27a2e" },
  "4x4": { label: "4x4", color: "#a3a3a3" },
} as const;

function isHeroProductPageKey(value: string | null): value is HeroProductPageKey {
  return HERO_PAGE_ITEMS.some((item) => item.key === value);
}

function isSalesMode(value: string | null): value is HeroProductSalesMode {
  return value === "month" || value === "ytd" || value === "rolling12";
}

function isPriceSource(value: string | null): value is HeroProductPriceSource {
  return value === "msrp" || value === "jato";
}

function isDistributionLayout(value: string | null): value is HeroProductDistributionLayout {
  return value === "ranked" || value === "aligned";
}

function normalizeExportDimension(value: number, fallback: number, min: number): number {
  return Number.isFinite(value) ? Math.max(min, Math.round(value)) : fallback;
}

function formatNumber(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "-";
  return Math.round(value).toLocaleString();
}

function formatPercent(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "-";
  return `${(value * 100).toFixed(1)}%`;
}

function formatWholePercent(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "-";
  return `${Math.round(value * 100)}%`;
}

function formatPrice(value: number | null | undefined, currency: string): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "";
  return `${Math.round(value).toLocaleString()} ${currency || "EUR"}`;
}

function formatPriceNumber(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "";
  return Math.round(value).toLocaleString();
}

function editableRowFromSpecGridRow(row: HeroProductSpecGridRow): HeroProductPriceEditableRow {
  return {
    brand: row.brand,
    model: row.model,
    sourceBrand: row.sourceBrand,
    sourceModel: row.sourceModel,
    price: row.pricePayload,
  };
}

function editableRowFromPriceGridRow(row: HeroProductPricePanelGridRow): HeroProductPriceEditableRow {
  return {
    brand: row.brand,
    model: row.model,
    sourceBrand: row.sourceBrand,
    sourceModel: row.sourceModel,
    price: row.pricePayload,
  };
}

function cleanPriceInput(value: unknown): string {
  return String(value ?? "").replace(/[^\d.-]/g, "").trim();
}

function isCustomSpecColumnKey(value: string | undefined): value is HeroProductCustomSpecColumnKey {
  return typeof value === "string" && value.startsWith("custom:") && value.length > "custom:".length;
}

function isEditableSpecGridField(field: string | undefined): field is HeroProductSpecEditableField | HeroProductCustomSpecColumnKey | "price" {
  return field === "price"
    || field === "brand"
    || field === "model"
    || field === "rangeKm"
    || field === "batteryKwh"
    || field === "consumptionKwh100km"
    || field === "accelerationSec"
    || field === "chargingText"
    || isCustomSpecColumnKey(field);
}

function salesModeColumnPrefix(mode: HeroProductSalesMode): string {
  if (mode === "month") return "Current month";
  if (mode === "rolling12") return "Rolling 12 months";
  return "YTD";
}

function salesModeLabel(mode: HeroProductSalesMode): string {
  return SALES_MODES.find((item) => item.value === mode)?.label ?? "YTD";
}

function rankingTrendSourceTableForSalesMode(mode: HeroProductSalesMode): string {
  return mode === "month" ? "monthly_brand_ranking" : "ytd_brand_ranking";
}

function shortPeriodLabel(period: string): string {
  const match = /^(\d{4})-(\d{2})$/.exec(period.trim());
  if (!match) return period;
  return `${match[1].slice(2)}.${match[2]}`;
}

function sanitizeCustomSpecColumnLabel(value: string): string {
  return value
    .replace(/[.:|]/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 32);
}

function customSpecColumnLabelFromKey(key: HeroProductCustomSpecColumnKey): string {
  return sanitizeCustomSpecColumnLabel(key.replace(/^custom:/, "")) || "Custom column";
}

function makeCustomSpecColumn(label: string, existingKeys: Iterable<HeroProductSpecColumnKey>): HeroProductSpecColumnOption | null {
  const baseLabel = sanitizeCustomSpecColumnLabel(label);
  if (!baseLabel) return null;
  const used = new Set(existingKeys);
  let nextLabel = baseLabel;
  let suffix = 2;
  while (used.has(`custom:${nextLabel}` as HeroProductCustomSpecColumnKey)) {
    nextLabel = `${baseLabel} ${suffix}`;
    suffix += 1;
  }
  return { key: `custom:${nextLabel}` as HeroProductCustomSpecColumnKey, label: nextLabel, isCustom: true };
}

function readStoredCustomSpecColumns(): HeroProductSpecColumnOption[] {
  if (typeof window === "undefined" || typeof window.localStorage === "undefined") return [];
  try {
    const raw = window.localStorage.getItem(HERO_PRODUCT_CUSTOM_SPEC_STORAGE_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed.flatMap((item) => {
      if (!item || typeof item !== "object") return [];
      const record = item as Record<string, unknown>;
      const key = typeof record.key === "string" && isCustomSpecColumnKey(record.key) ? record.key : null;
      if (!key) return [];
      return [{ key, label: sanitizeCustomSpecColumnLabel(String(record.label ?? "")) || customSpecColumnLabelFromKey(key), isCustom: true }];
    });
  } catch {
    return [];
  }
}

function writeStoredCustomSpecColumns(columns: HeroProductSpecColumnOption[]): void {
  if (typeof window === "undefined" || typeof window.localStorage === "undefined") return;
  try {
    window.localStorage.setItem(
      HERO_PRODUCT_CUSTOM_SPEC_STORAGE_KEY,
      JSON.stringify(columns.flatMap((column) => {
        if (!isCustomSpecColumnKey(column.key)) return [];
        return [{
          key: column.key,
          label: sanitizeCustomSpecColumnLabel(column.label) || customSpecColumnLabelFromKey(column.key),
        }];
      })),
    );
  } catch {
    // Ignore localStorage failures; custom columns still work for the current session.
  }
}

function parseModelList(value: string): string[] {
  return value.split(",").map((item) => item.trim()).filter(Boolean);
}

function parseCountryLimit(value: string): number {
  const trimmed = value.trim();
  if (!trimmed) return 0;
  const numeric = Number(trimmed);
  if (!Number.isFinite(numeric)) return 0;
  return Math.max(0, Math.min(80, Math.round(numeric)));
}

function normalizeHeroFuelType(value: string): string {
  return value.trim().toUpperCase();
}

function normalizeHeroFuelTypes(values: Iterable<string>): string[] {
  const selected: string[] = [];
  const seen = new Set<string>();
  for (const value of values) {
    const normalized = normalizeHeroFuelType(value);
    if (!normalized || seen.has(normalized)) continue;
    selected.push(normalized);
    seen.add(normalized);
  }
  return selected.length > 0 ? selected : [...DEFAULT_HERO_PRODUCT_FUEL_TYPES];
}

function parseFuelTypesParam(value: string | null): string[] {
  if (!value) return [...DEFAULT_HERO_PRODUCT_FUEL_TYPES];
  return normalizeHeroFuelTypes(value.split(","));
}

function sameFuelTypes(left: string[], right: string[]): boolean {
  const normalizedLeft = normalizeHeroFuelTypes(left);
  const normalizedRight = normalizeHeroFuelTypes(right);
  return normalizedLeft.length === normalizedRight.length && normalizedLeft.every((value, index) => value === normalizedRight[index]);
}

function parseTopNParam(value: string | null): number {
  const numeric = Number(value);
  if (!Number.isFinite(numeric)) return HERO_PRODUCT_MIN_TOP_N;
  return Math.max(HERO_PRODUCT_MIN_TOP_N, Math.min(HERO_PRODUCT_MAX_TOP_N, Math.round(numeric)));
}

function sanitizeFileNameSegment(value: string): string {
  return value.trim().replace(/[^0-9a-zA-Z\u4e00-\u9fa5_-]+/g, "-").replace(/-+/g, "-") || "hero-product";
}

function canEditPrices(role: string | undefined): boolean {
  return role === "editor" || role === "admin" || role === "developer";
}

function specList(values: number[] | undefined, suffix: string): string {
  if (!values || values.length === 0) return "";
  return values.map((value) => `${Number.isInteger(value) ? value.toFixed(0) : value.toFixed(1)}${suffix}`).join(" / ");
}

function specDisplay(values: number[] | undefined, suffix: string): string {
  return specList(values, suffix) || "-";
}

function maxSpecValue(values: number[] | undefined): number | null {
  if (!values || values.length === 0) return null;
  const finiteValues = values.filter(Number.isFinite);
  return finiteValues.length > 0 ? Math.max(...finiteValues) : null;
}

function minSpecValue(values: number[] | undefined): number | null {
  if (!values || values.length === 0) return null;
  const finiteValues = values.filter(Number.isFinite);
  return finiteValues.length > 0 ? Math.min(...finiteValues) : null;
}

function selectedPricePayload(price: HeroProductModelRow["price"], source: HeroProductPriceSource) {
  return price.sources[source] ?? price.selected;
}

function selectedPrice(row: HeroProductModelRow, source: HeroProductPriceSource) {
  return selectedPricePayload(row.price, source);
}

function sourceBrand(row: Pick<HeroProductModelRow, "brand" | "sourceBrand">): string {
  return row.sourceBrand || row.brand;
}

function sourceModel(row: Pick<HeroProductModelRow, "model" | "sourceModel">): string {
  return row.sourceModel || row.model;
}

function rowKey(row: Pick<HeroProductModelRow, "brand" | "model">, source: HeroProductPriceSource): string {
  const stable = row as Pick<HeroProductModelRow, "brand" | "model" | "sourceBrand" | "sourceModel">;
  return `${source}:${sourceBrand(stable)}:${sourceModel(stable)}`;
}

function priceStatusLabel(status: string): string {
  if (status === "manual_override") return "manual";
  if (status === "missing") return "Not entered";
  return "source";
}

function getRowsForPage(deck: HeroProductDeckResponse | null, pageKey: HeroProductPageKey): HeroProductModelRow[] {
  if (!deck) return [];
  if (pageKey === "benchmark" || pageKey === "benchmarkWithChannel") {
    return deck.pages[pageKey].productRows;
  }
  if (pageKey === "topTrend") return deck.pages.topTrend.models;
  if (pageKey === "topDistribution") return deck.pages.topDistribution.models;
  if (pageKey === "heroTrend") return deck.pages.heroTrend.models;
  return deck.pages.heroDistribution.models;
}

function countryValue(options: MarketScanCountryOption[], value: string): string {
  return options.find((option) => option.value === value || option.label === value)?.value ?? value;
}

function normalizeCountryText(value: string): string {
  return value.trim().toLowerCase();
}

function resolveCountryOption(options: MarketScanCountryOption[], value: string, fallback: MarketScanCountryOption): MarketScanCountryOption {
  const normalized = normalizeCountryText(value);
  if (!normalized) return fallback;
  return options.find((option) => (
    normalizeCountryText(option.value) === normalized ||
    normalizeCountryText(option.label) === normalized
  )) ?? fallback;
}

function countryRankingMatches(ranking: HeroProductCountryRanking, country: MarketScanCountryOption): boolean {
  const values = [
    ranking.country.value,
    ranking.country.label,
  ].map(normalizeCountryText);
  return values.includes(normalizeCountryText(country.value)) || values.includes(normalizeCountryText(country.label));
}

function countryRankingForTrendPage(page: HeroProductDeckResponse["pages"]["topTrend"], country: MarketScanCountryOption): HeroProductCountryRanking {
  if (countryRankingMatches(page.countryRanking, country)) return page.countryRanking;
  return Object.values(page.countryRankings ?? {}).find((ranking) => countryRankingMatches(ranking, country)) ?? page.countryRanking;
}

function hasCountryRankingForTrendPage(page: HeroProductDeckResponse["pages"]["topTrend"], country: MarketScanCountryOption): boolean {
  return countryRankingMatches(countryRankingForTrendPage(page, country), country);
}

function clampShare(value: number | null | undefined): number {
  if (value === null || value === undefined || !Number.isFinite(value)) return 0;
  return Math.max(0, Math.min(1, value));
}

function toneClassName(tone?: string): string {
  if (tone === "positive") return "is-positive";
  if (tone === "negative") return "is-negative";
  if (tone === "new") return "is-new";
  return "is-neutral";
}

function channelShare(row: HeroProductModelRow, channel: (typeof HERO_PRODUCT_CHANNEL_ORDER)[number]): number {
  const direct = row.channelSharePct[channel];
  if (Number.isFinite(direct)) return clampShare(direct);
  const total = Object.values(row.channelMix ?? {}).reduce((sum, value) => sum + Math.max(0, Number(value) || 0), 0);
  if (total <= 0) return 0;
  return clampShare(Number(row.channelMix[channel] ?? 0) / total);
}

function businessShare(row: HeroProductModelRow): number {
  return channelShare(row, "Business");
}

function channelMixText(row: HeroProductModelRow): string {
  const parts = HERO_PRODUCT_CHANNEL_ORDER.map((channel) => {
    const share = channelShare(row, channel);
    return share > 0 ? `${HERO_PRODUCT_CHANNEL_META[channel].label} ${formatWholePercent(share)}` : null;
  }).filter((value): value is string => Boolean(value));
  return parts.length > 0 ? parts.join(" · ") : "No channel data";
}

function driveTotal(row: HeroProductModelRow): number {
  return Object.values(row.driveMix ?? {}).reduce((sum, value) => sum + Math.max(0, Number(value) || 0), 0);
}

function driveVolume(row: HeroProductModelRow, key: keyof typeof HERO_PRODUCT_DRIVE_META): number {
  return Math.max(0, Number(row.driveMix?.[key] ?? 0) || 0);
}

function driveShare(row: HeroProductModelRow, key: keyof typeof HERO_PRODUCT_DRIVE_META): number {
  const total = driveTotal(row);
  if (total <= 0) return 0;
  return clampShare(driveVolume(row, key) / total);
}

function fourWheelShare(row: HeroProductModelRow): number {
  return driveShare(row, "4x4");
}

function specTone(value: number | null, values: number[], higherBetter: boolean): string {
  if (value === null || values.length < 2) return "";
  const finiteValues = values.filter(Number.isFinite);
  if (finiteValues.length < 2) return "";
  const min = Math.min(...finiteValues);
  const max = Math.max(...finiteValues);
  if (max <= min) return "";
  const score = higherBetter ? (value - min) / (max - min) : (max - value) / (max - min);
  if (score >= 0.72) return "is-good";
  if (score <= 0.28) return "is-watch";
  return "";
}

function isFiniteNumber(value: number | null | undefined): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

function maxBy<T>(items: T[], pickValue: (item: T) => number | null | undefined): T | null {
  let bestItem: T | null = null;
  let bestValue = -Infinity;
  items.forEach((item) => {
    const value = pickValue(item);
    if (isFiniteNumber(value) && value > bestValue) {
      bestItem = item;
      bestValue = value;
    }
  });
  return bestItem;
}

function minBy<T>(items: T[], pickValue: (item: T) => number | null | undefined): T | null {
  let bestItem: T | null = null;
  let bestValue = Infinity;
  items.forEach((item) => {
    const value = pickValue(item);
    if (isFiniteNumber(value) && value < bestValue) {
      bestItem = item;
      bestValue = value;
    }
  });
  return bestItem;
}

function formatSignedNumber(value: number | null | undefined): string {
  if (!isFiniteNumber(value)) return "-";
  const rounded = Math.round(value);
  return `${rounded > 0 ? "+" : ""}${rounded.toLocaleString()}`;
}

function firstTrendVolume(series: HeroProductTrendSeries): number | null {
  return series.points[0]?.volume ?? null;
}

function lastTrendVolume(series: HeroProductTrendSeries): number | null {
  return series.points[series.points.length - 1]?.volume ?? null;
}

function trendDelta(series: HeroProductTrendSeries): number | null {
  const first = firstTrendVolume(series);
  const last = lastTrendVolume(series);
  return isFiniteNumber(first) && isFiniteNumber(last) ? last - first : null;
}

function modelLabel(row: Pick<HeroProductModelRow, "brand" | "model"> | null | undefined): string {
  if (!row) return "-";
  return row.brand ? `${row.brand} ${row.model}` : row.model;
}

function seriesLabel(row: Pick<HeroProductTrendSeries, "brand" | "model"> | null | undefined): string {
  if (!row) return "-";
  return row.brand ? `${row.brand} ${row.model}` : row.model;
}

function countryTotals(items: HeroProductDeckResponse["pages"]["topDistribution"]["distribution"]["items"]) {
  const totals = new Map<string, number>();
  items.forEach((item) => {
    item.countries.forEach((country) => {
      totals.set(country.country, (totals.get(country.country) ?? 0) + Math.max(0, country.sales));
    });
  });
  return Array.from(totals.entries()).map(([country, sales]) => ({ country, sales }));
}

function distributionFourWheelShare(item: HeroProductDeckResponse["pages"]["topDistribution"]["distribution"]["items"][number]): number {
  const fourWheelVolume = item.countries.reduce((sum, country) => sum + Math.max(0, Number(country.driveMix["4x4"] ?? 0) || 0), 0);
  return item.totalSales > 0 ? clampShare(fourWheelVolume / item.totalSales) : 0;
}

function buildBenchmarkInsight(rows: HeroProductModelRow[], productRows: HeroProductModelRow[], priceSource: HeroProductPriceSource, showChannel: boolean): HeroProductInsight {
  const salesLeader = rows[0] ?? null;
  const topLabel = `TOP${rows.length}`;
  const rangeLeader = maxBy(productRows, (row) => maxSpecValue(row.specs.rangeKm));
  const batteryLeader = maxBy(productRows, (row) => maxSpecValue(row.specs.batteryKwh));
  const accelerationLeader = minBy(productRows, (row) => minSpecValue(row.specs.accelerationSec));
  const priceLeader = minBy(productRows, (row) => selectedPrice(row, priceSource).value);
  const businessLeader = maxBy(rows, businessShare);
  const privateLeader = maxBy(rows, (row) => channelShare(row, "Private"));
  const fourWheelLeader = maxBy(rows, fourWheelShare);
  const missingSpecs = [
    rangeLeader ? null : "Range",
    accelerationLeader ? null : "0–100 km/h",
    priceLeader ? null : `${priceSource.toUpperCase()} price`,
  ].filter((value): value is string => Boolean(value));
  const benchmarkHeadline = missingSpecs.length > 0
      ? `${batteryLeader?.model ?? salesLeader?.model ?? "Chinese models"}: battery or sales data available. Missing: ${missingSpecs.join(", ")}.`
      : `${rangeLeader?.model ?? "Range leader"} leads on range; ${accelerationLeader?.model ?? "Performance leader"} is quickest to 100 km/h.`;
  const rangeOrBatteryCard = rangeLeader
    ? { label: "Range", value: modelLabel(rangeLeader), detail: `${specDisplay(rangeLeader.specs.rangeKm, "km")}`, tone: "positive" as const }
    : { label: "Battery", value: modelLabel(batteryLeader), detail: batteryLeader ? `${specDisplay(batteryLeader.specs.batteryKwh, "kWh")}` : "Missing", tone: batteryLeader ? "positive" as const : "new" as const };

  if (showChannel) {
    return {
      eyebrow: "Channel judgement",
      headline: `${privateLeader?.model ?? "Private leader"}: ${formatWholePercent(privateLeader ? channelShare(privateLeader, "Private") : null)} private sales. ${businessLeader?.model ?? "Business leader"}: ${formatWholePercent(businessLeader ? businessShare(businessLeader) : null)} business sales.`,
      summary: `Compare the ${topLabel} sales and channel mix with Chinese models on range, performance, charging and ${priceSource.toUpperCase()} price.`,
      cards: [
        { label: "Private Leader", value: modelLabel(privateLeader), detail: `Private ${formatWholePercent(privateLeader ? channelShare(privateLeader, "Private") : null)}`, tone: "positive" },
        { label: "Business Leader", value: modelLabel(businessLeader), detail: `Business ${formatWholePercent(businessLeader ? businessShare(businessLeader) : null)}` },
        { label: "4WD Exposure", value: modelLabel(fourWheelLeader), detail: `4WD ${formatWholePercent(fourWheelLeader ? fourWheelShare(fourWheelLeader) : null)}`, tone: "new" },
        { label: "Sales Leader", value: modelLabel(salesLeader), detail: `${formatNumber(salesLeader?.sales)} units · MS ${formatPercent(salesLeader?.sharePct)}` },
      ],
    };
  }

  return {
    eyebrow: "Powertrain benchmark",
    headline: benchmarkHeadline,
    summary: `Compare ${topLabel} sales with range, battery size, efficiency, acceleration, charging and ${priceSource.toUpperCase()} prices for Chinese models.`,
    cards: [
      rangeOrBatteryCard,
      { label: "Acceleration", value: modelLabel(accelerationLeader), detail: accelerationLeader ? `${specDisplay(accelerationLeader.specs.accelerationSec, "s")}` : "Missing", tone: accelerationLeader ? "positive" : "new" },
      { label: "Price Floor", value: modelLabel(priceLeader), detail: priceLeader ? (formatPrice(selectedPrice(priceLeader, priceSource).value, selectedPrice(priceLeader, priceSource).currency) || "Missing") : "Missing" },
      { label: "Sales Leader", value: modelLabel(salesLeader), detail: `${formatNumber(salesLeader?.sales)} units · MS ${formatPercent(salesLeader?.sharePct)}` },
    ],
  };
}

function buildTrendInsight(page: HeroProductDeckResponse["pages"]["topTrend"], priceSource: HeroProductPriceSource, variant: "top" | "hero"): HeroProductInsight {
  const endLeader = maxBy(page.series, lastTrendVolume);
  const risingSeries = maxBy(page.series, trendDelta);
  const fallingSeries = minBy(page.series, trendDelta);
  const priceLeader = minBy(page.priceRows, (row) => selectedPricePayload(row.price, priceSource).value);
  const missingPriceCount = page.priceRows.filter((row) => {
    const price = selectedPricePayload(row.price, priceSource);
    return price.value == null || price.status === "missing";
  }).length;
  const priceLeaderValue = priceLeader ? selectedPricePayload(priceLeader.price, priceSource) : null;
  const risingDelta = risingSeries ? trendDelta(risingSeries) : null;
  const fallingDelta = fallingSeries ? trendDelta(fallingSeries) : null;
  const headline = variant === "hero"
    ? `${seriesLabel(risingSeries)} gained the most among Chinese models; ${seriesLabel(fallingSeries)} lost ground. Compare prices with sales trends.`
    : `${seriesLabel(endLeader)} leads today; ${seriesLabel(risingSeries)} gained the most over this period.`;

  return {
    eyebrow: variant === "hero" ? "Hero model trend" : "Top model trend",
    headline,
    summary: "Compare business and private channels against the leading model’s share. Switch between MSRP and JATO prices.",
    cards: [
      { label: "Current Leader", value: seriesLabel(endLeader), detail: `${formatNumber(endLeader ? lastTrendVolume(endLeader) : null)} units`, tone: "positive" },
      { label: "Biggest Rise", value: seriesLabel(risingSeries), detail: `${formatSignedNumber(risingDelta)} units`, tone: "positive" },
      { label: "Biggest Drop", value: seriesLabel(fallingSeries), detail: `${formatSignedNumber(fallingDelta)} units`, tone: "negative" },
      { label: "Price Coverage", value: missingPriceCount > 0 ? `${missingPriceCount} Missing` : (priceLeader?.model ?? "-"), detail: missingPriceCount > 0 ? "Editor input needed" : `Lowest ${priceLeaderValue ? formatPrice(priceLeaderValue.value, priceLeaderValue.currency) : "-"}`, tone: missingPriceCount > 0 ? "new" : "neutral" },
    ],
  };
}

function buildDistributionInsight(page: HeroProductDeckResponse["pages"]["topDistribution"], variant: "top" | "hero"): HeroProductInsight {
  const items = page.distribution.items;
  const topCountry = maxBy(countryTotals(items), (country) => country.sales);
  const salesLeader = maxBy(items, (item) => item.totalSales);
  const coverageLeader = maxBy(items, (item) => item.countries.filter((country) => country.sales > 0).length);
  const fourWheelLeader = maxBy(items, distributionFourWheelShare);
  const headline = variant === "hero"
    ? `${topCountry?.country ?? "The leading market"} drives Chinese model sales. ${salesLeader?.model ?? "The top model"} leads on volume. Compare reach and drivetrain mix.`
    : `${topCountry?.country ?? "The leading market"} leads for top models. ${salesLeader?.model ?? "The top model"} has the highest volume. Check FWD and 4WD demand in Western Europe.`;

  return {
    eyebrow: variant === "hero" ? "Hero market split" : "Top market split",
    headline,
    summary: "Compare each model’s sales by country, split into front-, rear- and all-wheel drive.",
    cards: [
      { label: "Core Market", value: topCountry?.country ?? "-", detail: `${formatNumber(topCountry?.sales)} units`, tone: "positive" },
      { label: "Volume Leader", value: salesLeader?.model ?? "-", detail: `${formatNumber(salesLeader?.totalSales)} units`, tone: "positive" },
      { label: "Coverage", value: coverageLeader?.model ?? "-", detail: `${coverageLeader?.countries.filter((country) => country.sales > 0).length ?? 0} markets` },
      { label: "4WD Mix", value: fourWheelLeader?.model ?? "-", detail: `4WD ${formatWholePercent(fourWheelLeader ? distributionFourWheelShare(fourWheelLeader) : null)}`, tone: "new" },
    ],
  };
}

export function HeroProductAnalysisView({ onSwitchToTransfer }: { onSwitchToTransfer: () => void }) {
  const { user } = useAuth();
  const [searchParams, setSearchParams] = useSearchParams();
  const [activePage, setActivePage] = useState<HeroProductPageKey>(() => (
    isHeroProductPageKey(searchParams.get("heroPage")) ? searchParams.get("heroPage") as HeroProductPageKey : "benchmark"
  ));
  const [priceCountry, setPriceCountry] = useState(() => searchParams.get("priceCountry") || "");
  const [trackingCountry, setTrackingCountry] = useState(() => searchParams.get("trackCountry") || "");
  const [period, setPeriod] = useState(() => searchParams.get("period") || "");
  const [selectedFuelTypes, setSelectedFuelTypes] = useState<string[]>(() => parseFuelTypesParam(searchParams.get("fuelTypes")));
  const [topN, setTopN] = useState(() => parseTopNParam(searchParams.get("topN")));
  const [salesMode, setSalesMode] = useState<HeroProductSalesMode>(() => (
    isSalesMode(searchParams.get("salesMode")) ? searchParams.get("salesMode") as HeroProductSalesMode : "ytd"
  ));
  const [priceSource, setPriceSource] = useState<HeroProductPriceSource>(() => (
    isPriceSource(searchParams.get("priceSource")) ? searchParams.get("priceSource") as HeroProductPriceSource : "msrp"
  ));
  const [scopeMode, setScopeMode] = useState<HeroProductScopeMode>(() => (
    searchParams.get("scope") === "price" ? "price" : "all"
  ));
  const [distributionLayout, setDistributionLayout] = useState<HeroProductDistributionLayout>(() => (
    isDistributionLayout(searchParams.get("distributionLayout")) ? searchParams.get("distributionLayout") as HeroProductDistributionLayout : "ranked"
  ));
  const [topModelText, setTopModelText] = useState(() => searchParams.get("topModels") || "");
  const [heroModelText, setHeroModelText] = useState(() => searchParams.get("heroModels") || "");
  const [countryLimitText, setCountryLimitText] = useState(() => {
    const initialLimit = parseCountryLimit(searchParams.get("countryLimit") || "");
    return initialLimit > 0 ? String(initialLimit) : "";
  });
  const [deck, setDeck] = useState<HeroProductDeckResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [reloadToken, setReloadToken] = useState(0);
  const [controlOpen, setControlOpen] = useState(false);
  const [exportOpen, setExportOpen] = useState(false);
  const [exportingSlide, setExportingSlide] = useState(false);
  const [exportError, setExportError] = useState("");
  const [slideEditMode, setSlideEditMode] = useState(false);
  const [trendDrawer, setTrendDrawer] = useState<{
    open: boolean;
    brand: string;
    model?: string;
    sourceTable: string;
  }>({ open: false, brand: "", sourceTable: "ytd_brand_ranking" });
  const [saveMessage, setSaveMessage] = useState("");
  const [savingPriceKey, setSavingPriceKey] = useState("");
  const [savingSpecKey, setSavingSpecKey] = useState("");
  const [priceDrafts, setPriceDrafts] = useState<Record<string, string>>({});
  const [specColumns, setSpecColumns] = useState<HeroProductSpecColumnKey[]>(DEFAULT_HERO_PRODUCT_SPEC_COLUMNS);
  const [customSpecColumns, setCustomSpecColumns] = useState<HeroProductSpecColumnOption[]>(readStoredCustomSpecColumns);
  const [hiddenCustomSpecColumns, setHiddenCustomSpecColumns] = useState<HeroProductCustomSpecColumnKey[]>([]);
  const [customColumnDraft, setCustomColumnDraft] = useState("");
  const [exportSettings, setExportSettings] = useState<ExportSettings>(DEFAULT_HERO_EXPORT);
  const [slideLayouts, setSlideLayouts] = useState<Record<HeroProductPageKey, SlideLayoutSettings>>(
    () => readStoredSlideLayouts("hero-product-analysis", DEFAULT_HERO_LAYOUTS),
  );
  const slideRef = useRef<HTMLDivElement | null>(null);
  const fallbackRankingReloadKeyRef = useRef("");
  const deckCache = useRef<Map<string, HeroProductDeckResponse>>(new Map());
  const deckRequestIdRef = useRef(0);
  const canEdit = canEditPrices(user?.role);
  const activeTab = HERO_PAGE_ITEMS.find((item) => item.key === activePage) ?? HERO_PAGE_ITEMS[0];
  const countryLimit = parseCountryLimit(countryLimitText);
  const currentPriceCountry = priceCountry || deck?.metadata.selectedPriceCountry.value || "";
  const currentTrackingCountry = trackingCountry || deck?.metadata.selectedTrackingCountry?.value || currentPriceCountry;
  const resolvedTrackingCountry = deck
    ? resolveCountryOption(deck.metadata.availableCountries, currentTrackingCountry, deck.metadata.selectedTrackingCountry)
    : null;
  const availablePeriodValues = useMemo(
    () => new Set((deck?.metadata.availablePeriods ?? []).map((option) => option.value)),
    [deck?.metadata.availablePeriods],
  );
  const controlPriceCountry = deck ? countryValue(deck.metadata.availableCountries, currentPriceCountry) : currentPriceCountry;
  const controlTrackingCountry = deck ? countryValue(deck.metadata.availableCountries, currentTrackingCountry) : currentTrackingCountry;
  const controlPeriod = period && availablePeriodValues.has(period) ? period : deck?.metadata.resolvedPeriod ?? period;
  const requestTopModels = useMemo(() => parseModelList(topModelText), [topModelText]);
  const requestHeroModels = useMemo(() => parseModelList(heroModelText), [heroModelText]);
  const requestSelectedCountries = useMemo(() => (
    scopeMode === "price" && currentPriceCountry
      ? [countryValue(deck?.metadata.availableCountries ?? [], currentPriceCountry)]
      : []
  ), [currentPriceCountry, deck?.metadata.availableCountries, scopeMode]);
  const deckRequestPayload = useMemo(() => ({
    countries: requestSelectedCountries,
    price_country: priceCountry || undefined,
    // The server defaults to the price country. Echoing that default would fetch the deck twice.
    tracking_country: trackingCountry || undefined,
    target_period: period || undefined,
    sales_mode: salesMode,
    segment: "SUV A0",
    fuel_type: selectedFuelTypes[0] ?? DEFAULT_HERO_PRODUCT_FUEL_TYPES[0],
    fuel_types: selectedFuelTypes,
    price_source: priceSource,
    top_n: topN,
    ranking_limit: topN,
    country_limit: countryLimit,
    trend_window_months: 16,
    country_rank_scope: "selected" as const,
    top_models: requestTopModels,
    hero_models: requestHeroModels,
  }), [countryLimit, period, priceCountry, priceSource, requestHeroModels, requestSelectedCountries, requestTopModels, salesMode, selectedFuelTypes, topN, trackingCountry]);
  const deckRequestKey = useMemo(() => JSON.stringify(deckRequestPayload), [deckRequestPayload]);
  const refreshDeck = useCallback(() => {
    deckCache.current.clear();
    fallbackRankingReloadKeyRef.current = "";
    setReloadToken((value) => value + 1);
  }, []);
  const refreshCurrentDeck = useCallback(() => {
    deckCache.current.delete(deckRequestKey);
    setReloadToken((value) => value + 1);
  }, [deckRequestKey]);
  const discoveredCustomSpecColumns = useMemo<HeroProductSpecColumnOption[]>(() => {
    const byKey = new Map<HeroProductCustomSpecColumnKey, HeroProductSpecColumnOption>();
    const storedLabels = new Map(customSpecColumns.filter((column) => isCustomSpecColumnKey(column.key)).map((column) => [column.key, column.label]));
    const rowsToInspect = [
      ...(deck?.pages.benchmark.productRows ?? []),
      ...(deck?.pages.benchmarkWithChannel.productRows ?? []),
    ];
    for (const row of rowsToInspect) {
      for (const key of Object.keys(row.specs.overrides ?? {})) {
        if (!isCustomSpecColumnKey(key) || hiddenCustomSpecColumns.includes(key)) continue;
        byKey.set(key, {
          key,
          label: sanitizeCustomSpecColumnLabel(storedLabels.get(key) ?? "") || customSpecColumnLabelFromKey(key),
          isCustom: true,
        });
      }
    }
    return Array.from(byKey.values());
  }, [customSpecColumns, deck, hiddenCustomSpecColumns]);
  const customSpecColumnOptions = useMemo<HeroProductSpecColumnOption[]>(() => {
    const byKey = new Map<HeroProductSpecColumnKey, HeroProductSpecColumnOption>();
    for (const column of customSpecColumns) {
      if (isCustomSpecColumnKey(column.key) && !hiddenCustomSpecColumns.includes(column.key)) {
        byKey.set(column.key, { ...column, label: sanitizeCustomSpecColumnLabel(column.label) || customSpecColumnLabelFromKey(column.key), isCustom: true });
      }
    }
    for (const column of discoveredCustomSpecColumns) {
      if (!byKey.has(column.key)) byKey.set(column.key, column);
    }
    return Array.from(byKey.values());
  }, [customSpecColumns, discoveredCustomSpecColumns, hiddenCustomSpecColumns]);
  const specColumnOptions = useMemo<HeroProductSpecColumnOption[]>(() => [
    ...HERO_PRODUCT_SPEC_COLUMN_OPTIONS,
    ...customSpecColumnOptions,
  ], [customSpecColumnOptions]);
  const allSpecColumnKeys = useMemo<HeroProductSpecColumnKey[]>(() => specColumnOptions.map((column) => column.key), [specColumnOptions]);
  const availableFuelOptions = useMemo<MarketScanCountryOption[]>(() => {
    const byValue = new Map<string, MarketScanCountryOption>();
    const sourceOptions = deck?.metadata.availableFuelTypes?.length
      ? deck.metadata.availableFuelTypes
      : FALLBACK_HERO_PRODUCT_FUEL_OPTIONS;
    for (const option of sourceOptions) {
      const value = normalizeHeroFuelType(option.value);
      if (!value) continue;
      byValue.set(value, { value, label: option.label || value });
    }
    for (const value of selectedFuelTypes) {
      const normalized = normalizeHeroFuelType(value);
      if (normalized && !byValue.has(normalized)) byValue.set(normalized, { value: normalized, label: normalized });
    }
    return Array.from(byValue.values());
  }, [deck?.metadata.availableFuelTypes, selectedFuelTypes]);
  const requestedFuelLabel = selectedFuelTypes.join(" / ");
  const selectedFuelLabel = loading ? requestedFuelLabel : deck?.metadata.selectedFuelType ?? requestedFuelLabel;
  const trendCountry = resolvedTrackingCountry ?? deck?.metadata.selectedTrackingCountry ?? null;
  const trendCountryValue = trendCountry?.value || trendCountry?.label || currentTrackingCountry || currentPriceCountry;

  useEffect(() => {
    const cachedDeck = deckCache.current.get(deckRequestKey);
    if (cachedDeck) {
      deckRequestIdRef.current += 1;
      setDeck(cachedDeck);
      setError("");
      setLoading(false);
      return undefined;
    }

    let cancelled = false;
    const requestId = deckRequestIdRef.current + 1;
    deckRequestIdRef.current = requestId;
    setLoading(true);
    setError("");
    api.heroProductDeck(deckRequestPayload)
      .then((response) => {
        if (cancelled || deckRequestIdRef.current !== requestId) return;
        deckCache.current.set(deckRequestKey, response);
        if (deckCache.current.size > HERO_PRODUCT_DECK_CACHE_LIMIT) {
          const oldestKey = deckCache.current.keys().next().value;
          if (typeof oldestKey === "string") deckCache.current.delete(oldestKey);
        }
        setDeck(response);
      })
      .catch((reason: Error) => {
        if (cancelled || deckRequestIdRef.current !== requestId) return;
        if (reason.name !== "AbortError") setError(reason.message);
      })
      .finally(() => {
        if (!cancelled && deckRequestIdRef.current === requestId) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [deckRequestKey, reloadToken]);

  useEffect(() => {
    if (!deck || !resolvedTrackingCountry || loading) return;
    if (activePage !== "topTrend" && activePage !== "heroTrend") return;
    const trendPage = activePage === "heroTrend" ? deck.pages.heroTrend : deck.pages.topTrend;
    const reloadKey = [
      activePage,
      resolvedTrackingCountry.value,
      resolvedTrackingCountry.label,
      deck.metadata.resolvedPeriod,
      salesMode,
      priceCountry,
      countryLimit,
      selectedFuelTypes.join(","),
      topN,
      topModelText,
      heroModelText,
    ].join("|");
    if (hasCountryRankingForTrendPage(trendPage, resolvedTrackingCountry)) {
      if (fallbackRankingReloadKeyRef.current === reloadKey) fallbackRankingReloadKeyRef.current = "";
      return;
    }
    if (fallbackRankingReloadKeyRef.current !== reloadKey) {
      fallbackRankingReloadKeyRef.current = reloadKey;
      refreshCurrentDeck();
    }
  }, [activePage, countryLimit, deck, heroModelText, loading, priceCountry, refreshCurrentDeck, resolvedTrackingCountry, salesMode, selectedFuelTypes, topModelText, topN]);

  useEffect(() => {
    if (!deck || loading) return;
    const nextPriceCountry = priceCountry ? countryValue(deck.metadata.availableCountries, priceCountry) : "";
    const nextTrackingCountry = trackingCountry ? countryValue(deck.metadata.availableCountries, trackingCountry) : "";
    if (nextPriceCountry && nextPriceCountry !== priceCountry) setPriceCountry(nextPriceCountry);
    if (nextTrackingCountry && nextTrackingCountry !== trackingCountry) setTrackingCountry(nextTrackingCountry);
    if (period && !deck.metadata.availablePeriods.some((option) => option.value === period)) {
      setPeriod(deck.metadata.resolvedPeriod);
    }
  }, [deck, loading, period, priceCountry, trackingCountry]);

  useEffect(() => {
    const params = new URLSearchParams();
    params.set("mode", "hero-product");
    if (activePage !== "benchmark") params.set("heroPage", activePage);
    if (priceCountry) params.set("priceCountry", priceCountry);
    if (trackingCountry && trackingCountry !== priceCountry) params.set("trackCountry", trackingCountry);
    if (period) params.set("period", period);
    if (salesMode !== "ytd") params.set("salesMode", salesMode);
    if (!sameFuelTypes(selectedFuelTypes, DEFAULT_HERO_PRODUCT_FUEL_TYPES)) params.set("fuelTypes", selectedFuelTypes.join(","));
    if (topN !== HERO_PRODUCT_MIN_TOP_N) params.set("topN", String(topN));
    if (priceSource !== "msrp") params.set("priceSource", priceSource);
    if (scopeMode !== "all") params.set("scope", scopeMode);
    if (distributionLayout !== "ranked") params.set("distributionLayout", distributionLayout);
    if (countryLimit > 0) params.set("countryLimit", String(countryLimit));
    if (topModelText.trim()) params.set("topModels", topModelText.trim());
    if (heroModelText.trim()) params.set("heroModels", heroModelText.trim());
    if (params.toString() !== searchParams.toString()) {
      setSearchParams(params, { replace: true });
    }
  }, [activePage, countryLimit, distributionLayout, heroModelText, period, priceCountry, priceSource, salesMode, scopeMode, searchParams, selectedFuelTypes, setSearchParams, topModelText, topN, trackingCountry]);

  useEffect(() => {
    writeStoredSlideLayouts("hero-product-analysis", slideLayouts);
  }, [slideLayouts]);

  useEffect(() => {
    writeStoredCustomSpecColumns(customSpecColumns);
  }, [customSpecColumns]);

  const previewWidth = normalizeExportDimension(exportSettings.exportWidth, 1920, 400);
  const previewHeight = normalizeExportDimension(exportSettings.exportHeight, 1080, 300);
  const slidePreview = useFixedCanvasPreview({
    width: previewWidth,
    height: previewHeight,
    exporting: exportingSlide,
  });
  const activeLayout = slideLayouts[activePage] ?? DEFAULT_SLIDE_LAYOUT;
  const slideFrameStyle: CSSProperties = {
    ...slidePreview.frameStyle,
    background: exportSettings.paperBg,
    "--market-scan-slide-pad-x": `${activeLayout.paddingX}px`,
    "--market-scan-slide-pad-y": `${activeLayout.paddingY}px`,
    "--market-scan-slide-frame-gap": `${activeLayout.frameGap}px`,
    "--market-scan-slide-head-gap": `${activeLayout.headGap}px`,
    "--market-scan-slide-body-gap": `${activeLayout.bodyGap}px`,
    "--market-scan-slide-content-gap": `${activeLayout.contentGap}px`,
  } as CSSProperties;
  const editableRows = useMemo(
    () => getRowsForPage(deck, activePage).slice(0, 12),
    [activePage, deck],
  );

  function setActiveLayoutPatch(patch: Partial<SlideLayoutSettings>): void {
    setSlideLayouts((current) => ({
      ...current,
      [activePage]: updateSlideLayout(current[activePage] ?? DEFAULT_SLIDE_LAYOUT, patch),
    }));
  }

  function resetActiveLayout(): void {
    setSlideLayouts((current) => ({
      ...current,
      [activePage]: DEFAULT_SLIDE_LAYOUT,
    }));
  }

  function handleDrawerOpen(open: boolean): void {
    setControlOpen(open);
    if (open) setExportOpen(false);
  }

  function handleExportOpen(open: boolean): void {
    setExportOpen(open);
    if (open) setControlOpen(false);
  }

  function handleDistributionCountryTrace(country: string): void {
    const nextCountry = country.trim();
    if (!nextCountry) return;
    setTrackingCountry(nextCountry);
  }

  function handleDistributionModelTrendOpen(brand: string, model: string): void {
    const nextBrand = brand.trim();
    const nextModel = model.trim();
    if (!nextBrand || !nextModel) return;
    setTrendDrawer({
      open: true,
      brand: nextBrand,
      model: nextModel,
      sourceTable: rankingTrendSourceTableForSalesMode(salesMode),
    });
  }

  function toggleFuelType(value: string): void {
    const normalized = normalizeHeroFuelType(value);
    if (!normalized) return;
    setSelectedFuelTypes((current) => {
      const selected = normalizeHeroFuelTypes(current);
      if (selected.includes(normalized)) {
        const next = selected.filter((item) => item !== normalized);
        return next.length > 0 ? next : selected;
      }
      return normalizeHeroFuelTypes([...selected, normalized]);
    });
  }

  function isolateFuelType(value: string): void {
    const normalized = normalizeHeroFuelType(value);
    if (!normalized) return;
    setSelectedFuelTypes([normalized]);
  }

  function handleFuelTypeClick(value: string, event: ReactMouseEvent<HTMLButtonElement>): void {
    if (event.detail >= 2) {
      isolateFuelType(value);
      return;
    }
    toggleFuelType(value);
  }

  function updateTopN(value: number): void {
    setTopN(Math.max(HERO_PRODUCT_MIN_TOP_N, Math.min(HERO_PRODUCT_MAX_TOP_N, Math.round(value))));
  }

  function toggleSpecColumn(column: HeroProductSpecColumnKey): void {
    setSpecColumns((current) => {
      if (current.includes(column)) {
        const next = current.filter((item) => item !== column);
        return next.length > 0 ? next : current;
      }
      return allSpecColumnKeys.filter((item) => item === column || current.includes(item));
    });
  }

  function handleAddCustomSpecColumn(): void {
    const column = makeCustomSpecColumn(customColumnDraft, allSpecColumnKeys);
    if (!column || !isCustomSpecColumnKey(column.key)) return;
    setCustomSpecColumns((current) => [...current, column]);
    setHiddenCustomSpecColumns((current) => current.filter((key) => key !== column.key));
    setSpecColumns((current) => (current.includes(column.key) ? current : [...current, column.key]));
    setCustomColumnDraft("");
  }

  function handleCustomSpecColumnLabelChange(column: HeroProductSpecColumnOption, label: string): void {
    if (!isCustomSpecColumnKey(column.key)) return;
    const nextLabel = label.slice(0, 32);
    setCustomSpecColumns((current) => {
      const existing = current.find((item) => item.key === column.key);
      if (existing) {
        return current.map((item) => (item.key === column.key ? { ...item, label: nextLabel, isCustom: true } : item));
      }
      return [...current, { key: column.key, label: nextLabel, isCustom: true }];
    });
  }

  function handleRemoveCustomSpecColumn(column: HeroProductSpecColumnOption): void {
    if (!isCustomSpecColumnKey(column.key)) return;
    const customKey = column.key;
    setSpecColumns((current) => current.filter((key) => key !== customKey));
    setCustomSpecColumns((current) => current.filter((item) => item.key !== customKey));
    setHiddenCustomSpecColumns((current) => (current.includes(customKey) ? current : [...current, customKey]));
  }

  async function handleExportSlide(): Promise<void> {
    if (!slideRef.current || !deck) return;
    try {
      setExportError("");
      setExportingSlide(true);
      if ("fonts" in document) await document.fonts.ready;
      await new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve())));
      const { toPng } = await import("html-to-image");
      const dataUrl = await toPng(slideRef.current, {
        cacheBust: true,
        pixelRatio: 2,
        backgroundColor: exportSettings.paperBg || "#ffffff",
        width: previewWidth,
        height: previewHeight,
        canvasWidth: previewWidth,
        canvasHeight: previewHeight,
        style: { width: `${previewWidth}px`, height: `${previewHeight}px` },
      });
      const link = document.createElement("a");
      link.href = dataUrl;
      link.download = [
        "hero-product",
        sanitizeFileNameSegment(selectedFuelLabel),
        sanitizeFileNameSegment(deck.metadata.selectedSegment),
        `top${topN}`,
        deck.metadata.resolvedPeriod,
        activePage,
      ].join("-") + ".png";
      link.click();
    } catch (reason) {
      setExportError(reason instanceof Error ? reason.message : String(reason));
    } finally {
      setExportingSlide(false);
    }
  }

  function handlePriceDraftChange(row: HeroProductPriceEditableRow, value: string): void {
    const key = rowKey(row, priceSource);
    setPriceDrafts((current) => ({ ...current, [key]: value }));
  }

  async function handleSavePriceValue(row: HeroProductPriceEditableRow, valueText: string): Promise<void> {
    if (!deck || !canEdit) return;
    const key = rowKey(row, priceSource);
    const trimmed = valueText.trim();
    const nextValue = trimmed ? Number(trimmed) : null;
    if (trimmed && (!Number.isFinite(nextValue) || Number(nextValue) < 0)) {
      setSaveMessage("Enter a price of zero or more.");
      throw new Error("Enter a price of zero or more.");
    }
    const current = selectedPricePayload(row.price, priceSource);
    try {
      setSavingPriceKey(key);
      setSaveMessage("");
      await api.patchHeroProductPrice({
        country: deck.metadata.selectedPriceCountry.value,
        price_period: deck.metadata.resolvedPeriod,
        price_source: priceSource,
        brand: sourceBrand(row),
        model: sourceModel(row),
        price_value: nextValue,
        currency: current.currency || "EUR",
      });
      setPriceDrafts((currentDrafts) => {
        const next = { ...currentDrafts };
        delete next[key];
        return next;
      });
      setSaveMessage(nextValue === null ? "Price override cleared." : "Price saved. Refresh to see the change.");
      refreshDeck();
    } catch (reason) {
      const message = reason instanceof Error ? reason.message : String(reason);
      setSaveMessage(message);
      throw reason;
    } finally {
      setSavingPriceKey("");
    }
  }

  async function handleSavePrice(row: HeroProductPriceEditableRow): Promise<void> {
    const current = selectedPricePayload(row.price, priceSource);
    const draft = priceDrafts[rowKey(row, priceSource)] ?? (current.value == null ? "" : String(Math.round(current.value)));
    await handleSavePriceValue(row, draft);
  }

  async function handleSaveSpecValue(row: HeroProductPriceEditableRow, fieldName: HeroProductSpecEditableField | HeroProductCustomSpecColumnKey, valueText: string): Promise<void> {
    if (!deck || !canEdit) return;
    const key = `${sourceBrand(row)}:${sourceModel(row)}:${fieldName}`;
    const trimmed = valueText.trim();
    try {
      setSavingSpecKey(key);
      setSaveMessage("");
      await api.patchHeroProductSpec({
        country: deck.metadata.selectedPriceCountry.value,
        price_period: deck.metadata.resolvedPeriod,
        brand: sourceBrand(row),
        model: sourceModel(row),
        field_name: fieldName,
        field_value: trimmed || null,
      });
      setSaveMessage(trimmed ? "Specifications saved. Refresh to see the change." : "Specification override cleared.");
      refreshDeck();
    } catch (reason) {
      const message = reason instanceof Error ? reason.message : String(reason);
      setSaveMessage(message);
      throw reason;
    } finally {
      setSavingSpecKey("");
    }
  }

  const slideTitle = deck?.pages[activePage].title ?? activeTab.label;
  const activeSalesModeLabel = salesModeLabel(salesMode);
  const activePeriodValue = loading && period ? period : deck?.metadata.resolvedPeriod || period;
  const activePeriodLabel = shortPeriodLabel(activePeriodValue);
  const requestedPeriodLabel = `${activeSalesModeLabel}${activePeriodLabel ? ` · ${activePeriodLabel}` : ""}`;
  const narrative = deck
    ? `${deck.metadata.labels.marketScopeLabel} · ${requestedPeriodLabel} · Price market ${deck.metadata.selectedPriceCountry.label}`
    : `Six-slide Hero Product analysis for ${selectedFuelLabel} / SUV A0.`;
  const priceEditor: HeroProductPriceEditorBinding = {
    canEdit,
    priceDrafts,
    savingPriceKey,
    savingSpecKey,
    saveMessage,
    onDraftChange: handlePriceDraftChange,
    onSavePrice: (row) => { void handleSavePrice(row); },
    onSavePriceValue: handleSavePriceValue,
    onSaveSpecValue: handleSaveSpecValue,
  };

  return (
    <div className="market-scan-shell hero-product-shell">
      <div className="market-scan-main">
        <section className="header-card dashboard-hero market-scan-hero hero-product-hero">
          <div className="dashboard-hero-head">
            <div className="dashboard-hero-copy market-scan-hero-copy">
              <span className="page-kicker">Advanced Analysis</span>
              <h1>Hero Product Analysis</h1>
              <p>Compare leading and Chinese SUV A0 {selectedFuelLabel} models across products, trends, prices and markets.</p>
              <div className="market-scan-hero-ribbon">
                <span className="market-scan-hero-chip">Mode Hero Product</span>
                <span className="market-scan-hero-chip">{deck?.metadata.labels.marketScopeLabel ?? "All markets"}</span>
                <span className="market-scan-hero-chip">Top {topN}</span>
                <span className="market-scan-hero-chip">Price {priceSource.toUpperCase()}</span>
                <button type="button" className="btn btn-ghost btn-sm hero-product-mode-btn" onClick={onSwitchToTransfer}>
                  Share Transfer
                </button>
              </div>
            </div>
          </div>
        </section>

        <DeckFloatingDrawer
          open={controlOpen}
          onOpenChange={handleDrawerOpen}
          triggerPrimary="Hero Product controls"
          triggerSecondaryOpen="Collapse"
          triggerSecondaryClosed="Open"
          eyebrow="Controls"
          title="Analysis and pricing"
          ariaLabel="Hero Product controls"
          footer={(
            <>
              <span className="market-scan-toolbar-chip">{selectedFuelLabel}</span>
              <span className="market-scan-toolbar-chip">{deck?.metadata.selectedSegment ?? "SUV A0"}</span>
              <span className="market-scan-toolbar-chip">Top {topN}</span>
              <span className="market-scan-toolbar-chip">Price {priceSource.toUpperCase()}</span>
              <span className={`market-scan-toolbar-chip hero-product-control-state${loading ? " is-updating" : ""}`}>{loading ? "Updating" : "Live"}</span>
              <span className="market-scan-toolbar-chip">{canEdit ? "Editor" : "Read only"}</span>
            </>
          )}
        >
          <div className="deck-panel-grid">
            <div className="hero-product-control-section-head deck-panel-grid__wide">
              <span>Live</span>
              <small>Switch locally</small>
            </div>
            <label className="market-scan-field">
              <span>Track Country</span>
              <select value={controlTrackingCountry} onChange={(event) => setTrackingCountry(event.target.value)}>
                {(deck?.metadata.availableCountries ?? []).map((option) => (
                  <option key={option.value} value={option.value}>{option.label}</option>
                ))}
              </select>
              <small className="hero-product-control-hint">Slides 03 and 05 use cached country rankings.</small>
            </label>
            <div className="market-scan-field">
              <span>Price Source</span>
              <div className="btn-group">
                {PRICE_SOURCES.map((source) => (
                  <button key={source.value} type="button" className={`btn btn-sm ${priceSource === source.value ? "btn-primary" : "btn-ghost"}`} onClick={() => setPriceSource(source.value)}>
                    {source.label}
                  </button>
                ))}
              </div>
            </div>
            <div className="market-scan-field deck-panel-grid__wide">
              <span>Market Layout</span>
              <div className="btn-group">
                {DISTRIBUTION_LAYOUTS.map((layout) => (
                  <button key={layout.value} type="button" className={`btn btn-sm ${distributionLayout === layout.value ? "btn-primary" : "btn-ghost"}`} onClick={() => setDistributionLayout(layout.value)}>
                    {layout.label}
                  </button>
                ))}
              </div>
              <small className="hero-product-control-hint">Models rank separately by default. Align countries on slides 04 and 06 to leave missing markets blank.</small>
            </div>
            <div className="market-scan-field deck-panel-grid__wide hero-product-spec-column-control">
              <div className="hero-product-column-control-head">
                <span>Spec Columns</span>
                <div className="btn-group">
                  <button type="button" className="btn btn-ghost btn-sm" onClick={() => setSpecColumns(DEFAULT_HERO_PRODUCT_SPEC_COLUMNS)}>Default</button>
                  <button type="button" className="btn btn-ghost btn-sm" onClick={() => setSpecColumns(allSpecColumnKeys)}>All columns</button>
                </div>
              </div>
              <div className="hero-product-column-toggle-grid">
                {specColumnOptions.map((column) => (
                  <label key={column.key} className={`hero-product-column-toggle${specColumns.includes(column.key) ? " is-active" : ""}`}>
                    <input
                      type="checkbox"
                      value={column.key}
                      checked={specColumns.includes(column.key)}
                      onChange={() => toggleSpecColumn(column.key)}
                    />
                    <span>{column.label}</span>
                  </label>
                ))}
              </div>
              <div className="hero-product-custom-column-add">
                <input
                  value={customColumnDraft}
                  maxLength={32}
                  placeholder="New column name"
                  onChange={(event) => setCustomColumnDraft(event.target.value)}
                  onKeyDown={(event) => {
                    if (event.key === "Enter") {
                      event.preventDefault();
                      handleAddCustomSpecColumn();
                    }
                  }}
                />
                <button type="button" className="btn btn-secondary btn-sm" onClick={handleAddCustomSpecColumn}>Add column</button>
              </div>
              {customSpecColumnOptions.length > 0 ? (
                <div className="hero-product-custom-column-list" aria-label="Custom spec columns">
                  {customSpecColumnOptions.map((column) => (
                    <div key={column.key} className="hero-product-custom-column-edit">
                      <input
                        value={column.label}
                        maxLength={32}
                        aria-label={`${column.label} Custom column name`}
                        onChange={(event) => handleCustomSpecColumnLabelChange(column, event.target.value)}
                      />
                      <button type="button" className="btn btn-ghost btn-sm" onClick={() => handleRemoveCustomSpecColumn(column)}>Remove</button>
                    </div>
                  ))}
                </div>
              ) : null}
              <small className="hero-product-control-hint">Metrics follow Sales Mode. Edit and save custom columns in the table.</small>
            </div>
            <div className="hero-product-control-section-head deck-panel-grid__wide">
              <span>Recompute</span>
              <small>{loading ? "Refreshing slide" : "Recalculate sales"}</small>
            </div>
            <div className="market-scan-fuel-bank deck-panel-grid__wide hero-product-fuel-bank">
              <span className="market-scan-fuel-bank-label">Powertrain</span>
              <div className="market-scan-fuel-chip-row">
                {availableFuelOptions.map((option) => {
                  const value = normalizeHeroFuelType(option.value);
                  const checked = selectedFuelTypes.includes(value);
                  const color = fuelColor(value);
                  return (
                    <button
                      key={value}
                      type="button"
                      className={`market-scan-fuel-chip${checked ? " is-active" : ""}`}
                      onClick={(event) => handleFuelTypeClick(value, event)}
                      title="Click to select multiple powertrains. Double-click to isolate one."
                      style={{
                        borderColor: checked ? color : undefined,
                        background: checked ? `${color}16` : undefined,
                      }}
                    >
                      <span className="market-scan-fuel-dot" style={{ backgroundColor: color }} aria-hidden="true" />
                      {option.label}
                    </button>
                  );
                })}
              </div>
              <small className="hero-product-control-hint">Click to select, double-click to isolate. Choose at least one powertrain for all six slides.</small>
            </div>
            <div className="market-scan-field deck-panel-grid__wide">
              <span>Top Models</span>
              <div className="hero-product-top-n-control">
                <div className="btn-group">
                  {HERO_PRODUCT_TOP_N_PRESETS.map((preset) => (
                    <button key={preset} type="button" className={`btn btn-sm ${topN === preset ? "btn-primary" : "btn-ghost"}`} onClick={() => updateTopN(preset)}>
                      Top {preset}
                    </button>
                  ))}
                </div>
                <input
                  type="number"
                  min={HERO_PRODUCT_MIN_TOP_N}
                  max={HERO_PRODUCT_MAX_TOP_N}
                  step={1}
                  inputMode="numeric"
                  value={topN}
                  onChange={(event) => updateTopN(Number(event.target.value))}
                />
              </div>
              <small className="hero-product-control-hint">Top N applies to slides 01, 03, 04 and 06. Hero Models overrides the Chinese model list on 05 and 06.</small>
            </div>
            <label className="market-scan-field">
              <span>Price Market</span>
              <select value={controlPriceCountry} onChange={(event) => setPriceCountry(event.target.value)}>
                {(deck?.metadata.availableCountries ?? []).map((option) => (
                  <option key={option.value} value={option.value}>{option.label}</option>
                ))}
              </select>
            </label>
            <label className="market-scan-field">
              <span>Period</span>
              <select value={controlPeriod} onChange={(event) => setPeriod(event.target.value)}>
                {(deck?.metadata.availablePeriods ?? []).map((option) => (
                  <option key={option.value} value={option.value}>{option.label}</option>
                ))}
              </select>
            </label>
            <div className="market-scan-field">
              <span>Sales Mode</span>
              <div className="btn-group">
                {SALES_MODES.map((mode) => (
                  <button key={mode.value} type="button" className={`btn btn-sm ${salesMode === mode.value ? "btn-primary" : "btn-ghost"}`} onClick={() => setSalesMode(mode.value)}>
                    {mode.label}
                  </button>
                ))}
              </div>
            </div>
            <div className="market-scan-field deck-panel-grid__wide">
              <span>Market Scope</span>
              <div className="btn-group">
                <button type="button" className={`btn btn-sm ${scopeMode === "all" ? "btn-primary" : "btn-ghost"}`} onClick={() => setScopeMode("all")}>All markets</button>
                <button type="button" className={`btn btn-sm ${scopeMode === "price" ? "btn-primary" : "btn-ghost"}`} onClick={() => setScopeMode("price")}>Price market only</button>
              </div>
            </div>
            <label className="market-scan-field deck-panel-grid__wide">
              <span>Countries per model</span>
              <input
                type="number"
                min={0}
                max={80}
                step={1}
                inputMode="numeric"
                value={countryLimitText}
                placeholder="All countries"
                onChange={(event) => setCountryLimitText(event.target.value)}
              />
              <small className="hero-product-control-hint">Leave blank or enter 0 for all markets with sales. Enter N for the top N countries per model.</small>
            </label>
            <label className="market-scan-field deck-panel-grid__wide">
              <span>Top Model Override</span>
              <input value={topModelText} onChange={(event) => setTopModelText(event.target.value)} placeholder="Optional: replace slide 04 models" />
            </label>
            <label className="market-scan-field deck-panel-grid__wide">
              <span>Hero Models</span>
              <input value={heroModelText} onChange={(event) => setHeroModelText(event.target.value)} placeholder="Optional: override the top Chinese models on 05 and 06" />
            </label>
            <div className="market-scan-field market-scan-field-actions deck-panel-grid__wide">
              <span>Deck</span>
              <div className="btn-group">
                <button type="button" className="btn btn-secondary btn-sm" onClick={refreshDeck}>Refresh</button>
                <button type="button" className="btn btn-ghost btn-sm" onClick={() => { setTopModelText(""); setHeroModelText(""); setCountryLimitText(""); setScopeMode("all"); setSalesMode("ytd"); setSelectedFuelTypes([...DEFAULT_HERO_PRODUCT_FUEL_TYPES]); setTopN(HERO_PRODUCT_MIN_TOP_N); setPriceSource("msrp"); setDistributionLayout("ranked"); setTrackingCountry(""); setSpecColumns(DEFAULT_HERO_PRODUCT_SPEC_COLUMNS); }}>Reset</button>
              </div>
            </div>
            <div className="hero-product-price-editor deck-panel-grid__wide">
              <div className="hero-product-price-editor-head">
                <strong>Price override</strong>
                <span>{canEdit ? "Editors and admins can save" : "Read only"}</span>
              </div>
              {editableRows.map((row) => {
                return (
                  <div key={rowKey(row, priceSource)} className="hero-product-price-edit-row">
                    <span>{row.model}</span>
                    <InlinePriceEditor row={row} priceSource={priceSource} binding={priceEditor} variant="drawer" />
                  </div>
                );
              })}
              {saveMessage ? <small className="hero-product-save-message">{saveMessage}</small> : null}
            </div>
          </div>
        </DeckFloatingDrawer>

        <DeckSubpageNav
          items={HERO_PAGE_ITEMS}
          activeKey={activePage}
          onSelect={setActivePage}
          ariaLabel="Hero Product pages"
          tabsClassName="market-scan-tab-strip hero-product-tab-strip"
        />

        {exportError ? (
          <section className="market-scan-state-card market-scan-state-card--error">
            <strong>PNG export failed</strong>
            <p>{exportError}</p>
          </section>
        ) : null}

        {!deck && error ? (
          <HeroProductDeckFallback error={error} onRetry={refreshDeck} />
        ) : (
          <div className="market-scan-content" aria-busy={loading}>
            <div className="market-scan-slide-shell-actions" style={deck ? undefined : { visibility: "hidden" }}>
              <div className="market-scan-slide-shell-meta">
                <span className={`market-scan-toolbar-chip slide-edit-shell-chip${slideEditMode ? " is-active" : ""}`}>
                  {slideEditMode ? "Edit Mode" : "Preview"}
                </span>
                <span className="market-scan-slide-shell-note">Exports a fixed 16:9 PNG.</span>
              </div>
              <button type="button" className={`btn btn-sm ${slideEditMode ? "btn-secondary" : "btn-primary"}`} onClick={() => { setSlideEditMode((value) => !value); setExportOpen(true); setControlOpen(false); }}>
                {slideEditMode ? "Preview" : "Edit"}
              </button>
            </div>
            {!deck ? <PageLoadingShell preview={slidePreview} label="Loading Hero Product…" /> : (
            <div ref={slidePreview.shellRef} className="market-scan-slide-shell">
              <div className="market-scan-slide-scale-box" style={slidePreview.scaleBoxStyle}>
                <div
                  ref={slideRef}
                  className={`market-scan-slide-frame hero-product-slide-frame hero-product-slide-frame--${activePage}${exportingSlide ? " is-exporting" : ""}${slideEditMode && !exportingSlide ? " is-editing" : ""}${loading && !exportingSlide ? " is-updating" : ""}`}
                  style={slideFrameStyle}
                >
                  {loading && !exportingSlide ? <span className="hero-product-slide-refresh-status" role="status" aria-live="polite">Refreshing · {requestedPeriodLabel}</span> : null}
                  <header className="market-scan-slide-head hero-product-slide-head">
                    <div className="market-scan-slide-copy">
                      <span className="market-scan-slide-kicker">{activeTab.code} {activeTab.label}</span>
                      <h2>{slideTitle}</h2>
                      <p>{narrative}</p>
                    </div>
                    <div className="market-scan-slide-meta">
                      <span className="market-scan-slide-tag">{deck.metadata.selectedFuelType}</span>
                      <span className="market-scan-slide-tag">{deck.metadata.selectedSegment}</span>
                      <span className="market-scan-slide-tag">Top {topN}</span>
                      <span className="market-scan-slide-tag">{activeSalesModeLabel}</span>
                      <span className="market-scan-slide-tag">{activePeriodLabel || deck.metadata.labels.currentMonthShort}</span>
                      <span className="market-scan-slide-tag">{priceSource.toUpperCase()}</span>
                    </div>
                  </header>
                  <div className="market-scan-slide-body hero-product-slide-body">
                    <div className="market-scan-slide-content hero-product-slide-content">
                      <HeroProductPageContent
                        deck={deck}
                        pageKey={activePage}
                        priceSource={priceSource}
                        priceEditor={priceEditor}
                        salesMode={salesMode}
                        distributionLayout={distributionLayout}
                        specColumns={specColumns}
                        customColumns={customSpecColumnOptions}
                        selectedTrackingCountry={resolvedTrackingCountry ?? deck.metadata.selectedTrackingCountry}
                        fuelLabel={deck.metadata.selectedFuelType}
                        segmentLabel={deck.metadata.selectedSegment}
                        onDistributionCountryTrace={handleDistributionCountryTrace}
                        onDistributionModelTrendOpen={handleDistributionModelTrendOpen}
                      />
                    </div>
                  </div>
                </div>
              </div>
            </div>
            )}
          </div>
        )}
        <DeckExportDrawer
          open={exportOpen}
          onOpenChange={handleExportOpen}
          triggerPrimary="Export slide / Settings"
          triggerSecondaryOpen="Collapse"
          triggerSecondaryClosed="Expand"
          eyebrow="Export"
          title="Export and layout"
          ariaLabel="Hero Product export settings"
          footer={(
            <>
              <span className="market-scan-toolbar-chip">{previewWidth} x {previewHeight}</span>
              <span className="market-scan-toolbar-chip">{deck ? activeTab.label : "Waiting for data"}</span>
            </>
          )}
        >
          <button type="button" className={`btn btn-primary btn-liquid deck-export-primary${exportingSlide ? " is-loading" : ""}`} onClick={() => { void handleExportSlide(); }} disabled={!deck || exportingSlide}>
            <span className="btn-liquid-label">{exportingSlide ? "Exporting PNG…" : deck ? "Export slide as PNG" : "Waiting for slides"}</span>
            {exportingSlide ? <span className="btn-liquid-loader" aria-hidden="true" /> : null}
          </button>
          <div className="deck-export-quick-grid">
            <button type="button" className={`btn btn-sm ${slideEditMode ? "btn-secondary" : "btn-ghost"}`} onClick={() => setSlideEditMode((value) => !value)}>
              {slideEditMode ? "Exit edit mode" : "Edit"}
            </button>
          </div>
          {slideEditMode ? (
            <SlideLayoutEditor value={activeLayout} onChange={setActiveLayoutPatch} onReset={resetActiveLayout} />
          ) : null}
          <ExportPanel value={exportSettings} onChange={setExportSettings} showExportButton={false} collapsible={false} />
        </DeckExportDrawer>
        <RankingTrendPopover
          open={trendDrawer.open}
          brand={trendDrawer.brand}
          model={trendDrawer.model}
          sourceTable={trendDrawer.sourceTable}
          country={trendCountryValue}
          segment={deck?.metadata.selectedSegment ?? "SUV A0"}
          fuelTypes={selectedFuelTypes}
          onClose={() => setTrendDrawer({ open: false, brand: "", sourceTable: rankingTrendSourceTableForSalesMode(salesMode) })}
          onBack={trendDrawer.model ? () => setTrendDrawer((current) => ({ ...current, model: undefined })) : undefined}
          onModelClick={(model) => setTrendDrawer((current) => ({ ...current, model }))}
        />
      </div>
    </div>
  );
}

function HeroProductDeckFallback({ error, onRetry }: { error: string; onRetry: () => void }) {
  return (
    <div className="market-scan-content hero-product-fallback">
      <div className="market-scan-slide-shell">
        <section className="hero-product-fallback-frame is-error">
          <div className="hero-product-fallback-copy">
            <span>Request failed</span>
            <h2>Could not load Hero Product</h2>
            <p>Check the connection to the Hero Product API.</p>
            <code>{error}</code>
            <button type="button" className="btn btn-secondary btn-sm" onClick={onRetry}>
              Retry
            </button>
          </div>
          <div className="hero-product-fallback-grid" aria-hidden="true">
            {Array.from({ length: 6 }).map((_, index) => (
              <div key={index} className="hero-product-fallback-panel">
                <i />
                <i />
                <i />
              </div>
            ))}
          </div>
        </section>
      </div>
    </div>
  );
}

function HeroProductPanel({ eyebrow, title, subtitle, actions, className, children }: { eyebrow?: string; title: string; subtitle?: string; actions?: ReactNode; className?: string; children: ReactNode }) {
  return (
    <section className={`market-scan-panel${className ? ` ${className}` : ""}`}>
      <header className="market-scan-panel-head">
        <div>
          {eyebrow ? <span className="market-scan-panel-eyebrow">{eyebrow}</span> : null}
          <h2>{title}</h2>
          {subtitle ? <p>{subtitle}</p> : null}
        </div>
        {actions ? <div className="market-scan-panel-actions">{actions}</div> : null}
      </header>
      <div className="market-scan-panel-body">{children}</div>
    </section>
  );
}

function HeroProductInsightCallout({ insight }: { insight: HeroProductInsight }) {
  return (
    <section className="market-scan-callout hero-product-insight-callout">
      <div className="market-scan-insight hero-product-insight-content">
        <div className="market-scan-insight-hero hero-product-insight-hero">
          <span className="market-scan-panel-eyebrow">{insight.eyebrow}</span>
          <strong className="market-scan-insight-headline">{insight.headline}</strong>
          <p className="market-scan-insight-summary">{insight.summary}</p>
        </div>
        <div className="market-scan-insight-grid hero-product-insight-grid">
          {insight.cards.map((card) => (
            <article key={card.label} className={`market-scan-insight-card ${toneClassName(card.tone)}`}>
              <span className="market-scan-insight-card-label">{card.label}</span>
              <strong className="market-scan-insight-card-value">{card.value}</strong>
              <span className="market-scan-insight-card-detail">{card.detail}</span>
            </article>
          ))}
        </div>
      </div>
    </section>
  );
}

function HeroProductPageContent({ deck, pageKey, priceSource, priceEditor, salesMode, distributionLayout, specColumns, customColumns, selectedTrackingCountry, fuelLabel, segmentLabel, onDistributionCountryTrace, onDistributionModelTrendOpen }: { deck: HeroProductDeckResponse; pageKey: HeroProductPageKey; priceSource: HeroProductPriceSource; priceEditor: HeroProductPriceEditorBinding; salesMode: HeroProductSalesMode; distributionLayout: HeroProductDistributionLayout; specColumns: HeroProductSpecColumnKey[]; customColumns: HeroProductSpecColumnOption[]; selectedTrackingCountry: MarketScanCountryOption; fuelLabel: string; segmentLabel: string; onDistributionCountryTrace: (country: string) => void; onDistributionModelTrendOpen: (brand: string, model: string) => void }) {
  if (pageKey === "benchmark") {
    return <BenchmarkSlide rows={deck.pages.benchmark.ranking} productRows={deck.pages.benchmark.productRows} priceSource={priceSource} priceEditor={priceEditor} salesMode={salesMode} specColumns={specColumns} customColumns={customColumns} fuelLabel={fuelLabel} segmentLabel={segmentLabel} showChannel={false} />;
  }
  if (pageKey === "benchmarkWithChannel") {
    return <BenchmarkSlide rows={deck.pages.benchmarkWithChannel.ranking} productRows={deck.pages.benchmarkWithChannel.productRows} priceSource={priceSource} priceEditor={priceEditor} salesMode={salesMode} specColumns={specColumns} customColumns={customColumns} fuelLabel={fuelLabel} segmentLabel={segmentLabel} showChannel />;
  }
  if (pageKey === "topTrend") {
    return <TrendSlide page={deck.pages.topTrend} priceSource={priceSource} priceEditor={priceEditor} variant="top" selectedTrackingCountry={selectedTrackingCountry} />;
  }
  if (pageKey === "topDistribution") {
    return <DistributionSlide page={deck.pages.topDistribution} variant="top" salesMode={salesMode} layout={distributionLayout} selectedTrackingCountry={selectedTrackingCountry} onTrackCountry={onDistributionCountryTrace} onModelTrendOpen={onDistributionModelTrendOpen} />;
  }
  if (pageKey === "heroTrend") {
    return <TrendSlide page={deck.pages.heroTrend} priceSource={priceSource} priceEditor={priceEditor} variant="hero" selectedTrackingCountry={selectedTrackingCountry} />;
  }
  return <DistributionSlide page={deck.pages.heroDistribution} variant="hero" salesMode={salesMode} layout={distributionLayout} selectedTrackingCountry={selectedTrackingCountry} onTrackCountry={onDistributionCountryTrace} onModelTrendOpen={onDistributionModelTrendOpen} />;
}

function BenchmarkSlide({ rows, productRows, priceSource, priceEditor, salesMode, specColumns, customColumns, fuelLabel, segmentLabel, showChannel }: { rows: HeroProductModelRow[]; productRows: HeroProductModelRow[]; priceSource: HeroProductPriceSource; priceEditor: HeroProductPriceEditorBinding; salesMode: HeroProductSalesMode; specColumns: HeroProductSpecColumnKey[]; customColumns: HeroProductSpecColumnOption[]; fuelLabel: string; segmentLabel: string; showChannel: boolean }) {
  const insight = buildBenchmarkInsight(rows, productRows, priceSource, showChannel);
  const rankingTitle = `${segmentLabel} ${fuelLabel} TOP${rows.length} Sales`;

  return (
    <div className="hero-product-page-stack hero-product-page-stack--benchmark">
      <HeroProductInsightCallout insight={insight} />
      <div className="market-scan-grid market-scan-grid--two-wide hero-product-benchmark-grid">
        <HeroProductPanel
          eyebrow={showChannel ? "Ranking · Channel" : "Ranking · Volume"}
          title={rankingTitle}
          subtitle={showChannel ? "Compare business, private and 4WD shares." : "Compare powertrains by sales, share, YoY and 4WD mix."}
          className="hero-product-ranking-panel"
        >
          <RankingList rows={rows} />
        </HeroProductPanel>
        <HeroProductPanel
          eyebrow="Product · Spec"
          title="Range, performance, technology and pricing"
          subtitle={`Compare Chinese model specifications using ${priceSource.toUpperCase()} prices.`}
          className="hero-product-spec-panel"
        >
          <ProductSpecTable rows={productRows} priceSource={priceSource} priceEditor={priceEditor} salesMode={salesMode} visibleColumns={specColumns} customColumns={customColumns} />
        </HeroProductPanel>
      </div>
    </div>
  );
}

function RankingList({ rows }: { rows: HeroProductModelRow[] }) {
  if (rows.length === 0) {
    return <div className="market-scan-empty">No ranking data.</div>;
  }
  const densityClass = rows.length >= 28 ? " is-top-30" : rows.length >= 18 ? " is-top-20" : "";

  return (
    <div className={`market-scan-ranking-list market-scan-ranking-list--fuel hero-product-ranking-list hero-product-share-ranking-list${densityClass}`}>
      {rows.map((row) => {
        const fourWd = fourWheelShare(row);
        const business = businessShare(row);
        const hasDrive = driveTotal(row) > 0;
        const hoverTitle = [
          `MS ${formatPercent(row.sharePct)}`,
          `Sales ${formatNumber(row.sales)}`,
          hasDrive ? `4WD ${formatWholePercent(fourWd)}` : null,
          channelMixText(row),
        ].filter((value): value is string => Boolean(value)).join(" · ");

        return (
          <article key={`${row.brand}-${row.model}-${row.rank}`} className="market-scan-ranking-row market-scan-ranking-row--fuel hero-product-ranking-row hero-product-share-ranking-row">
            <div className="market-scan-ranking-row-rank">{String(row.rank).padStart(2, "0")}</div>
            <div className="market-scan-ranking-row-info">
              <div className="market-scan-ranking-row-head">
                <span className="market-scan-ranking-row-name">{row.model}</span>
                <div className="market-scan-ranking-row-nums">
                  <span>{formatNumber(row.sales)}</span>
                  <span className="market-scan-tag">MS {formatPercent(row.sharePct)}</span>
                </div>
              </div>
              <div className="market-scan-ranking-row-bar" title={hoverTitle}>
                <span
                  className="market-scan-ranking-row-bar-fill hero-product-ranking-bar-fill"
                  style={{ width: `${Math.max(1, row.barPct * 100)}%` }}
                >
                  {hasDrive ? <span className="market-scan-4wd-fill hero-product-4wd-fill" style={{ width: `${fourWd * 100}%` }} /> : null}
                  <span
                    className="market-scan-business-marker hero-product-channel-marker"
                    style={{ left: `${Math.max(0, Math.min(100, business * 100))}%` }}
                    title={`Business ${formatWholePercent(business)}`}
                  />
                </span>
              </div>
            </div>
            <div className="market-scan-ranking-row-side">
              <span className={`market-scan-tone-text ${toneClassName(row.yoy.tone)}`}>
                YoY {row.yoy.tone === "positive" ? "▲ " : row.yoy.tone === "negative" ? "▼ " : ""}{row.yoy.display}
              </span>
              {hasDrive ? <DriveShareChip row={row} /> : null}
            </div>
          </article>
        );
      })}
    </div>
  );
}

function ProductSpecTable({ rows, priceSource, priceEditor, salesMode, visibleColumns, customColumns }: { rows: HeroProductModelRow[]; priceSource: HeroProductPriceSource; priceEditor: HeroProductPriceEditorBinding; salesMode: HeroProductSalesMode; visibleColumns: HeroProductSpecColumnKey[]; customColumns: HeroProductSpecColumnOption[] }) {
  const revertingRef = useRef(false);
  const gridRows = useMemo<HeroProductSpecGridRow[]>(() => rows.map((row) => {
    const price = selectedPrice(row, priceSource);
    const hasDrive = driveTotal(row) > 0;
    const hasChannel = Object.values(row.channelMix ?? {}).some((value) => Number(value) > 0)
      || Object.values(row.channelSharePct ?? {}).some((value) => Number.isFinite(value));
    const yoyPrefix = row.yoy.tone === "positive" ? "▲ " : row.yoy.tone === "negative" ? "▼ " : "";
    const gridRow: HeroProductSpecGridRow = {
      rowId: `${sourceBrand(row)}:${sourceModel(row)}`,
      brand: row.brand,
      model: row.model,
      sourceBrand: row.sourceBrand,
      sourceModel: row.sourceModel,
      pricePayload: row.price,
      sales: formatNumber(row.sales),
      sharePct: formatPercent(row.sharePct),
      yoy: `${yoyPrefix}${row.yoy.display}`,
      yoyTone: row.yoy.tone,
      fourWd: hasDrive ? formatWholePercent(fourWheelShare(row)) : "-",
      business: hasChannel ? formatWholePercent(businessShare(row)) : "-",
      rangeKm: specDisplay(row.specs.rangeKm, ""),
      batteryKwh: specDisplay(row.specs.batteryKwh, ""),
      consumptionKwh100km: specDisplay(row.specs.consumptionKwh100km, ""),
      accelerationSec: specDisplay(row.specs.accelerationSec, "s"),
      chargingText: row.specs.chargingText.join(" / ") || specDisplay(row.specs.chargingKw, "kW"),
      price: price.value == null ? "" : String(Math.round(price.value)),
    };
    for (const column of customColumns) {
      if (isCustomSpecColumnKey(column.key)) {
        gridRow[column.key] = row.specs.overrides?.[column.key]?.value ?? "";
      }
    }
    return gridRow;
  }), [customColumns, priceSource, rows]);

  const numericValue = useCallback((value: unknown, mode: "min" | "max"): number | null => {
    const values = String(value ?? "")
      .replace(/[^\d.,/ -]/g, "")
      .split(/[\/,，|]+/)
      .map((part) => Number(part.trim()))
      .filter((value): value is number => Number.isFinite(value));
    if (values.length === 0) return null;
    return mode === "min" ? Math.min(...values) : Math.max(...values);
  }, []);

  const rangeValues = useMemo(() => gridRows.map((row) => numericValue(row.rangeKm, "max")).filter((value): value is number => value !== null), [gridRows, numericValue]);
  const batteryValues = useMemo(() => gridRows.map((row) => numericValue(row.batteryKwh, "max")).filter((value): value is number => value !== null), [gridRows, numericValue]);
  const consumptionValues = useMemo(() => gridRows.map((row) => numericValue(row.consumptionKwh100km, "min")).filter((value): value is number => value !== null), [gridRows, numericValue]);
  const accelerationValues = useMemo(() => gridRows.map((row) => numericValue(row.accelerationSec, "min")).filter((value): value is number => value !== null), [gridRows, numericValue]);
  const priceValues = useMemo(() => gridRows.map((row) => numericValue(row.price, "min")).filter((value): value is number => value !== null), [gridRows, numericValue]);

  const editable = useCallback(() => priceEditor.canEdit, [priceEditor.canEdit]);
  const cellTone = useCallback((field: string, value: unknown): string => {
    if (field === "rangeKm") return specTone(numericValue(value, "max"), rangeValues, true);
    if (field === "batteryKwh") return specTone(numericValue(value, "max"), batteryValues, true);
    if (field === "consumptionKwh100km") return specTone(numericValue(value, "min"), consumptionValues, false);
    if (field === "accelerationSec") return specTone(numericValue(value, "min"), accelerationValues, false);
    if (field === "price") return numericValue(value, "min") == null ? "is-missing" : specTone(numericValue(value, "min"), priceValues, false);
    return "";
  }, [accelerationValues, batteryValues, consumptionValues, numericValue, priceValues, rangeValues]);

  const salesPrefix = salesModeColumnPrefix(salesMode);

  const allColumnDefs = useMemo<Map<HeroProductSpecColumnKey, ColDef<HeroProductSpecGridRow>>>(() => {
    const entries: Array<[HeroProductSpecColumnKey, ColDef<HeroProductSpecGridRow>]> = [
      ["brand", { headerName: "Brand", field: "brand", width: 112, editable, cellClass: "hero-product-ag-brand-cell" }],
      ["model", { headerName: "Model", field: "model", width: 136, editable, cellClass: "hero-product-ag-model-cell" }],
      ["sales", { headerName: `${salesPrefix} Sales`, field: "sales", width: 106, editable: false, cellClass: "hero-product-ag-metric-cell" }],
      ["sharePct", { headerName: `${salesPrefix} Share`, field: "sharePct", width: 102, editable: false, cellClass: "hero-product-ag-metric-cell" }],
      ["yoy", {
        headerName: `${salesPrefix} YoY`,
        field: "yoy",
        width: 106,
        editable: false,
        cellClass: (params) => `hero-product-ag-metric-cell ${toneClassName(params.data?.yoyTone)}`,
      }],
      ["fourWd", { headerName: `${salesPrefix} 4WD`, field: "fourWd", width: 96, editable: false, cellClass: "hero-product-ag-metric-cell" }],
      ["business", { headerName: `${salesPrefix} Business`, field: "business", width: 126, editable: false, cellClass: "hero-product-ag-metric-cell" }],
      ["rangeKm", { headerName: "Range km", field: "rangeKm", width: 118, editable, cellClass: (params) => cellTone("rangeKm", params.value) }],
      ["batteryKwh", { headerName: "Battery kWh", field: "batteryKwh", width: 124, editable, cellClass: (params) => cellTone("batteryKwh", params.value) }],
      ["consumptionKwh100km", { headerName: "Consumption", field: "consumptionKwh100km", width: 110, editable, cellClass: (params) => cellTone("consumptionKwh100km", params.value) }],
      ["accelerationSec", { headerName: "0–100 km/h", field: "accelerationSec", width: 104, editable, cellClass: (params) => cellTone("accelerationSec", params.value) }],
      ["chargingText", { headerName: "Charging", field: "chargingText", width: 126, editable }],
      ["price", { headerName: "Price", field: "price", width: 116, editable, cellClass: (params) => cellTone("price", params.value) }],
    ];
    for (const column of customColumns) {
      if (isCustomSpecColumnKey(column.key)) {
        entries.push([
          column.key,
          {
            headerName: sanitizeCustomSpecColumnLabel(column.label) || customSpecColumnLabelFromKey(column.key),
            field: column.key,
            width: 118,
            editable,
            cellClass: "hero-product-ag-custom-cell",
          },
        ]);
      }
    }
    return new Map(entries);
  }, [cellTone, customColumns, editable, salesPrefix]);

  const columnDefs = useMemo<ColDef<HeroProductSpecGridRow>[]>(() => (
    visibleColumns.map((column) => allColumnDefs.get(column)).filter((column): column is ColDef<HeroProductSpecGridRow> => Boolean(column))
  ), [allColumnDefs, visibleColumns]);

  const defaultColDef = useMemo<ColDef<HeroProductSpecGridRow>>(() => ({
    resizable: true,
    sortable: false,
    filter: false,
    suppressHeaderMenuButton: true,
    singleClickEdit: true,
  }), []);

  const onCellValueChanged = useCallback((event: CellValueChangedEvent<HeroProductSpecGridRow>) => {
    if (revertingRef.current || !event.data) return;
    const field = event.colDef.field;
    if (!isEditableSpecGridField(field)) return;
    const oldValue = String(event.oldValue ?? "");
    const nextValue = String(event.newValue ?? "");
    if (oldValue === nextValue) return;
    const save = field === "price"
      ? priceEditor.onSavePriceValue(editableRowFromSpecGridRow(event.data), cleanPriceInput(nextValue))
      : priceEditor.onSaveSpecValue(editableRowFromSpecGridRow(event.data), field, nextValue);
    void save.catch(() => {
      revertingRef.current = true;
      event.node.setDataValue(field, event.oldValue);
      event.api.refreshCells({ rowNodes: [event.node], columns: [field], force: true });
      revertingRef.current = false;
    });
  }, [priceEditor]);

  return (
    <div className="hero-product-spec-grid-wrap">
      <AgGridReact<HeroProductSpecGridRow>
        key={visibleColumns.join("|")}
        theme={themeAlpine}
        rowData={gridRows}
        columnDefs={columnDefs}
        defaultColDef={defaultColDef}
        getRowId={(params) => params.data.rowId}
        onCellValueChanged={onCellValueChanged}
        stopEditingWhenCellsLoseFocus
        undoRedoCellEditing
        undoRedoCellEditingLimit={20}
        enableCellTextSelection
        rowHeight={48}
        headerHeight={36}
        suppressDragLeaveHidesColumns
      />
      {priceEditor.saveMessage ? <small className="hero-product-inline-save-message">{priceEditor.saveMessage}</small> : null}
    </div>
  );
}

function InlinePriceEditor({ row, priceSource, binding, variant }: { row: HeroProductPriceEditableRow; priceSource: HeroProductPriceSource; binding: HeroProductPriceEditorBinding; variant: "table" | "panel" | "drawer" }) {
  const price = selectedPricePayload(row.price, priceSource);
  const key = rowKey(row, priceSource);
  const draft = binding.priceDrafts[key] ?? (price.value == null ? "" : String(Math.round(price.value)));
  const isSaving = binding.savingPriceKey === key;
  const isMissing = price.value == null || price.status === "missing";
  const disabled = !binding.canEdit || isSaving;
  const status = priceStatusLabel(price.status);

  return (
    <div className={`hero-product-inline-price-editor is-${variant}${isMissing ? " is-missing" : ""}${!binding.canEdit ? " is-readonly" : ""}`}>
      <input
        type="number"
        min={0}
        inputMode="decimal"
        value={draft}
        disabled={disabled}
        placeholder="Missing"
        aria-label={`${row.model} ${priceSource.toUpperCase()} Price`}
        title={binding.canEdit ? "Enter a price and save" : "Editors and admins can edit"}
        onChange={(event) => binding.onDraftChange(row, event.target.value)}
        onKeyDown={(event) => {
          if (event.key === "Enter" && !disabled) {
            event.preventDefault();
            binding.onSavePrice(row);
          }
        }}
      />
      <button type="button" className="btn btn-secondary btn-sm" disabled={disabled} onClick={() => binding.onSavePrice(row)}>
        {isSaving ? "Saving" : "Save"}
      </button>
      <small title={`${price.currency || "EUR"} · ${status}`}>{status}</small>
    </div>
  );
}

function TrendSlide({ page, priceSource, priceEditor, variant, selectedTrackingCountry }: { page: HeroProductDeckResponse["pages"]["topTrend"]; priceSource: HeroProductPriceSource; priceEditor: HeroProductPriceEditorBinding; variant: "top" | "hero"; selectedTrackingCountry: MarketScanCountryOption }) {
  const insight = buildTrendInsight(page, priceSource, variant);
  const channelRows = page.models.slice(0, variant === "hero" ? 6 : page.models.length);
  const countryRanking = countryRankingForTrendPage(page, selectedTrackingCountry);
  const trackingCountryLabel = countryRanking.country.label || countryRanking.country.value;

  return (
    <div className="hero-product-page-stack hero-product-page-stack--trend">
      <HeroProductInsightCallout insight={insight} />
      <div className="market-scan-grid hero-product-trend-grid">
        <HeroProductPanel
          eyebrow={variant === "hero" ? "Trend · Fixed Models" : "Trend · Top Models"}
          title={page.title}
          subtitle={`Compare channel mix above, sales trends on the left and ${trackingCountryLabel} rankings on the right.`}
          className="hero-product-trend-panel"
        >
          <ChannelMixStrip rows={channelRows} />
          <div className="hero-product-trend-visual-grid">
            <div className="hero-product-trend-chart">
              <div className="hero-product-trend-chart-head">
                <span>Volume Trend</span>
                <strong>All markets</strong>
              </div>
              <TrendSvg series={page.series} />
            </div>
            <CountryRankTrace ranking={countryRanking} />
          </div>
        </HeroProductPanel>
        <PricePanel rows={page.priceRows} priceSource={priceSource} priceEditor={priceEditor} />
      </div>
    </div>
  );
}

function TrendSvg({ series }: { series: HeroProductTrendSeries[] }) {
  const periods = series.reduce<HeroProductTrendSeries["points"]>((longest, item) => (
    item.points.length > longest.length ? item.points : longest
  ), []);
  if (periods.length === 0 || series.length === 0) {
    return <div className="market-scan-empty">No trend data.</div>;
  }

  const maxValue = Math.max(1, ...series.flatMap((item) => item.points.map((point) => point.volume)));
  const width = 1000;
  const height = 420;
  const padLeft = 48;
  const padRight = 168;
  const padTop = 36;
  const padBottom = 48;
  const chartHeight = height - padTop - padBottom;
  const x = (index: number) => padLeft + (index / Math.max(1, periods.length - 1)) * (width - padLeft - padRight);
  const y = (value: number) => height - padBottom - (value / maxValue) * chartHeight;
  const buildPath = (points: Array<{ x: number; y: number }>): string => {
    if (points.length === 0) return "";
    if (points.length === 1) return `M${points[0].x},${points[0].y}`;
    return points.slice(1).reduce((path, point, index) => {
      const previous = points[index];
      const midX = (previous.x + point.x) / 2;
      return `${path} C${midX},${previous.y} ${midX},${point.y} ${point.x},${point.y}`;
    }, `M${points[0].x},${points[0].y}`);
  };
  const totalsByIndex = periods.map((_, periodIndex) => series.reduce((sum, item) => sum + Math.max(0, item.points[periodIndex]?.volume ?? 0), 0));
  const topSharePoints = (series[0]?.points ?? []).map((point, index) => {
    const share = totalsByIndex[index] > 0 ? point.volume / totalsByIndex[index] : 0;
    return { x: x(index), y: height - padBottom - clampShare(share) * chartHeight };
  });
  const labelKey = (item: HeroProductTrendSeries) => `${item.brand}-${item.model}`;
  const labelTop = padTop + 8;
  const labelBottom = height - padBottom - 8;
  const minLabelGap = 24;
  const labelRows = series.map((item) => {
    const lastPoint = item.points[item.points.length - 1];
    return lastPoint ? { key: labelKey(item), y: y(lastPoint.volume) + 4 } : null;
  }).filter((item): item is { key: string; y: number } => Boolean(item)).sort((a, b) => a.y - b.y);
  let nextLabelY = labelTop;
  labelRows.forEach((item) => {
    item.y = Math.max(item.y, nextLabelY);
    nextLabelY = item.y + minLabelGap;
  });
  let previousLabelY = labelBottom;
  [...labelRows].reverse().forEach((item) => {
    item.y = Math.min(item.y, previousLabelY);
    previousLabelY = item.y - minLabelGap;
  });
  const labelYBySeries = new Map(labelRows.map((item) => [item.key, item.y]));

  return (
    <svg className="hero-product-trend-svg" viewBox={`0 0 ${width} ${height}`} role="img" aria-label="Sales trend">
      {[0, 0.25, 0.5, 0.75, 1].map((ratio) => (
        <g key={ratio}>
          <line className="hero-product-trend-gridline" x1={padLeft} y1={height - padBottom - ratio * chartHeight} x2={width - padRight} y2={height - padBottom - ratio * chartHeight} />
          <text className="hero-product-trend-axis-label" x={12} y={height - padBottom - ratio * chartHeight + 4}>{formatNumber(maxValue * ratio)}</text>
        </g>
      ))}
      <path className="hero-product-trend-share-line" d={buildPath(topSharePoints)} />
      <text className="hero-product-trend-share-label" x={width - padRight + 36} y={topSharePoints[topSharePoints.length - 1]?.y ?? padTop} textAnchor="start">TOP1 share</text>
      {periods.map((point, index) => (
        <text key={point.period} x={x(index)} y={height - 12} textAnchor="middle">{point.label}</text>
      ))}
      {series.map((item, seriesIndex) => {
        const color = LINE_COLORS[seriesIndex % LINE_COLORS.length];
        const coordinates = item.points.map((point, index) => ({ x: x(index), y: y(point.volume) }));
        const path = buildPath(coordinates);
        const lastPoint = item.points[item.points.length - 1];
        const labelY = labelYBySeries.get(labelKey(item)) ?? (lastPoint ? y(lastPoint.volume) + 4 : padTop);
        return (
          <g key={`${item.brand}-${item.model}`}>
            <path d={path} style={{ stroke: color }} />
            {item.points.map((point, index) => (
              <circle key={point.period} cx={x(index)} cy={y(point.volume)} r={3.2} style={{ fill: color }} />
            ))}
            {lastPoint ? (
              <text x={width - padRight + 10} y={labelY} style={{ fill: color }}>{item.model} {formatNumber(lastPoint.volume)}</text>
            ) : null}
          </g>
        );
      })}
    </svg>
  );
}

function CountryRankTrace({ ranking }: { ranking: HeroProductDeckResponse["pages"]["topTrend"]["countryRanking"] }) {
  const periods = ranking.periods.length > 0
    ? ranking.periods
    : ranking.series.reduce<Array<{ period: string; label: string }>>((longest, item) => (
      item.points.length > longest.length ? item.points.map((point) => ({ period: point.period, label: point.label })) : longest
    ), []);
  if (periods.length === 0 || ranking.series.length === 0) {
    return (
      <div className="hero-product-rank-trace is-empty">
        <span>Rank Trace</span>
        <strong>{ranking.country.label || ranking.country.value}</strong>
        <p>No ranking data for this country.</p>
      </div>
    );
  }

  const rankWindow = Math.max(5, Math.min(40, Math.round(ranking.rankWindow || 20)));
  const outRank = rankWindow + 1;
  const width = 760;
  const height = 420;
  const padLeft = 42;
  const padRight = 190;
  const padTop = 44;
  const padBottom = 50;
  const chartWidth = width - padLeft - padRight;
  const chartHeight = height - padTop - padBottom;
  const x = (index: number) => padLeft + (index / Math.max(1, periods.length - 1)) * chartWidth;
  const y = (rank: number) => padTop + ((rank - 1) / Math.max(1, outRank - 1)) * chartHeight;
  const pointRank = (rank: number | null): number => (
    rank !== null && Number.isFinite(rank) && rank > 0 && rank <= rankWindow ? rank : outRank
  );
  const buildPath = (points: Array<{ x: number; y: number }>): string => {
    if (points.length === 0) return "";
    if (points.length === 1) return `M${points[0].x},${points[0].y}`;
    return points.slice(1).reduce((path, point, index) => {
      const previous = points[index];
      const midX = (previous.x + point.x) / 2;
      return `${path} C${midX},${previous.y} ${midX},${point.y} ${point.x},${point.y}`;
    }, `M${points[0].x},${points[0].y}`);
  };
  const labelKey = (item: (typeof ranking.series)[number]) => `${item.brand}-${item.model}`;
  const labelRows = ranking.series.map((item) => {
    const latestPoint = item.points[item.points.length - 1];
    if (!latestPoint) return null;
    return { key: labelKey(item), y: y(pointRank(latestPoint.rank)) + 4 };
  }).filter((item): item is { key: string; y: number } => Boolean(item)).sort((a, b) => a.y - b.y);
  const minLabelGap = 20;
  let nextLabelY = padTop + 8;
  labelRows.forEach((item) => {
    item.y = Math.max(item.y, nextLabelY);
    nextLabelY = item.y + minLabelGap;
  });
  let previousLabelY = height - padBottom - 2;
  [...labelRows].reverse().forEach((item) => {
    item.y = Math.min(item.y, previousLabelY);
    previousLabelY = item.y - minLabelGap;
  });
  const labelYBySeries = new Map(labelRows.map((item) => [item.key, item.y]));
  const gridRanks = Array.from(new Set([1, 3, 5, 10, 15, rankWindow, outRank].filter((rank) => rank <= outRank)));
  const rankLabel = (rank: number | null): string => (
    rank !== null && rank <= rankWindow ? `#${rank}` : "OUT"
  );

  return (
    <div className="hero-product-rank-trace">
      <div className="hero-product-rank-trace-head">
        <span>Country Rank Trace</span>
        <strong>{ranking.country.label || ranking.country.value}</strong>
      </div>
      <svg className="hero-product-rank-trace-svg" viewBox={`0 0 ${width} ${height}`} role="img" aria-label={`${ranking.country.label || ranking.country.value} rank history`}>
        {gridRanks.map((rank) => (
          <g key={rank} className={rank === outRank ? "is-out" : undefined}>
            <line className="hero-product-rank-gridline" x1={padLeft} y1={y(rank)} x2={width - padRight} y2={y(rank)} />
            <text className="hero-product-rank-axis-label" x={10} y={y(rank) + 4}>{rank === outRank ? "OUT" : `#${rank}`}</text>
          </g>
        ))}
        {periods.map((period, index) => (
          <text key={period.period} className="hero-product-rank-period" x={x(index)} y={height - 14} textAnchor="middle">{period.label}</text>
        ))}
        {ranking.series.map((item, seriesIndex) => {
          const color = LINE_COLORS[seriesIndex % LINE_COLORS.length];
          const coordinates = periods.map((period, index) => {
            const point = item.points.find((candidate) => candidate.period === period.period);
            return { x: x(index), y: y(pointRank(point?.rank ?? null)), point };
          });
          const latestPoint = item.points[item.points.length - 1];
          const labelY = labelYBySeries.get(labelKey(item)) ?? (latestPoint ? y(pointRank(latestPoint.rank)) + 4 : padTop);
          return (
            <g key={`${item.brand}-${item.model}`} className="hero-product-rank-series">
              <path className="hero-product-rank-line" d={buildPath(coordinates)} style={{ stroke: color }} />
              {coordinates.map(({ point, ...coordinate }, index) => {
                const isOut = !point || point.rank === null || point.rank > rankWindow;
                return (
                  <circle
                    key={`${item.model}-${periods[index].period}`}
                    className={`hero-product-rank-dot${isOut ? " is-out" : ""}`}
                    cx={coordinate.x}
                    cy={coordinate.y}
                    r={isOut ? 2.4 : 3.4}
                    style={{ fill: color }}
                  >
                    <title>{`${item.model} · ${periods[index].label} · ${rankLabel(point?.rank ?? null)} · ${formatNumber(point?.sales ?? 0)}`}</title>
                  </circle>
                );
              })}
              {latestPoint ? (
                <text className="hero-product-rank-label" x={width - padRight + 10} y={labelY} style={{ fill: color }}>
                  {item.model} {rankLabel(latestPoint.rank)}
                </text>
              ) : null}
            </g>
          );
        })}
      </svg>
    </div>
  );
}

function PricePanel({ rows, priceSource, priceEditor }: { rows: HeroProductDeckResponse["pages"]["topTrend"]["priceRows"]; priceSource: HeroProductPriceSource; priceEditor: HeroProductPriceEditorBinding }) {
  const revertingRef = useRef(false);
  const gridRows = useMemo<HeroProductPricePanelGridRow[]>(() => rows.map((row) => {
    const price = selectedPricePayload(row.price, priceSource);
    const sourceValue = price.rawValue ?? null;
    const savedValue = price.value ?? null;
    const isMissing = savedValue == null || price.status === "missing";
    return {
      rowId: rowKey(row, priceSource),
      brand: row.brand,
      model: row.model,
      sourceBrand: row.sourceBrand,
      sourceModel: row.sourceModel,
      origin: row.origin,
      pricePayload: row.price,
      raw: formatPriceNumber(sourceValue),
      source: formatPriceNumber(sourceValue ?? savedValue),
      saved: savedValue == null ? "" : String(Math.round(savedValue)),
      status: priceStatusLabel(price.status),
      isMissing,
    };
  }), [priceSource, rows]);

  const columnDefs = useMemo<ColDef<HeroProductPricePanelGridRow>[]>(() => [
    {
      headerName: "RAW",
      field: "model",
      minWidth: 116,
      flex: 1.35,
      cellClass: "hero-product-price-grid-model",
      cellRenderer: (params: { data?: HeroProductPricePanelGridRow; value?: string }) => {
        if (!params.data) return params.value ?? "";
        return (
          <span className="hero-product-price-grid-model-cell">
            <strong>{params.data.model}</strong>
            <small>{englishLabel(params.data.origin ?? "")}</small>
          </span>
        );
      },
    },
    {
      headerName: "SOURCE",
      field: "source",
      minWidth: 92,
      flex: 0.95,
      cellClass: "hero-product-price-grid-source",
      cellRenderer: (params: { value?: string }) => (
        <span className="hero-product-price-grid-value">{params.value || "Missing"}</span>
      ),
    },
    {
      headerName: "SAVED",
      field: "saved",
      minWidth: 100,
      flex: 1,
      editable: () => priceEditor.canEdit,
      cellEditor: "agTextCellEditor",
      cellClass: (params) => {
        const data = params.data;
        return `hero-product-price-grid-saved${data?.isMissing ? " is-missing" : ""}${priceEditor.canEdit ? " is-editable" : " is-readonly"}`;
      },
      cellRenderer: (params: { data?: HeroProductPricePanelGridRow; value?: string }) => (
        <span className="hero-product-price-grid-saved-cell">
          <strong>{params.value || "Missing"}</strong>
          <small>{params.data?.status || "source"}</small>
        </span>
      ),
      tooltipValueGetter: (params) => {
        const status = params.data?.status || "source";
        return `${status} · ${priceSource.toUpperCase()}`;
      },
    },
  ], [priceEditor.canEdit, priceSource]);

  const defaultColDef = useMemo<ColDef<HeroProductPricePanelGridRow>>(() => ({
    resizable: true,
    sortable: false,
    filter: false,
    suppressHeaderMenuButton: true,
    singleClickEdit: true,
  }), []);

  const onCellValueChanged = useCallback((event: CellValueChangedEvent<HeroProductPricePanelGridRow>) => {
    if (revertingRef.current || !event.data || event.colDef.field !== "saved") return;
    const oldValue = String(event.oldValue ?? "");
    const nextValue = String(event.newValue ?? "");
    if (oldValue === nextValue) return;
    void priceEditor
      .onSavePriceValue(editableRowFromPriceGridRow(event.data), cleanPriceInput(nextValue))
      .catch(() => {
        revertingRef.current = true;
        event.node.setDataValue("saved", oldValue);
        event.api.refreshCells({ rowNodes: [event.node], columns: ["saved"], force: true });
        revertingRef.current = false;
      });
  }, [priceEditor]);

  return (
    <HeroProductPanel
      eyebrow="Price"
      title="Price"
      subtitle={`${priceSource.toUpperCase()} prices. Editors can add missing prices.`}
      className="hero-product-price-panel"
    >
      <div className="hero-product-price-grid-wrap">
        <AgGridReact<HeroProductPricePanelGridRow>
          theme={themeAlpine}
          rowData={gridRows}
          columnDefs={columnDefs}
          defaultColDef={defaultColDef}
          getRowId={(params) => params.data.rowId}
          onCellValueChanged={onCellValueChanged}
          domLayout="autoHeight"
          stopEditingWhenCellsLoseFocus
          undoRedoCellEditing
          undoRedoCellEditingLimit={20}
          enableCellTextSelection
          rowHeight={58}
          headerHeight={36}
          suppressDragLeaveHidesColumns
        />
      </div>
      {priceEditor.saveMessage ? <small className="hero-product-inline-save-message">{priceEditor.saveMessage}</small> : null}
    </HeroProductPanel>
  );
}

type HeroProductDistributionCountryRow = HeroProductDeckResponse["pages"]["topDistribution"]["distribution"]["items"][number]["countries"][number] & {
  isAlignedEmpty?: boolean;
};

function emptyDistributionCountry(country: string): HeroProductDistributionCountryRow {
  return {
    country,
    sales: 0,
    isAlignedEmpty: true,
    driveMix: {
      front: 0,
      rear: 0,
      "4x4": 0,
      other: 0,
    },
  };
}

function alignedCountryOrder(items: HeroProductDeckResponse["pages"]["topDistribution"]["distribution"]["items"], fallbackCountries: string[]): string[] {
  const firstColumnCountries = items[0]?.countries.map((country) => country.country).filter(Boolean) ?? [];
  const ordered: string[] = [];
  const seen = new Set<string>();
  function pushCountry(country: string): void {
    const normalized = country.trim();
    if (!normalized || seen.has(normalized)) return;
    ordered.push(normalized);
    seen.add(normalized);
  }
  firstColumnCountries.forEach(pushCountry);
  fallbackCountries.forEach(pushCountry);
  for (const item of items) {
    item.countries.forEach((country) => pushCountry(country.country));
  }
  return ordered;
}

function countryRowsForDistributionItem(
  item: HeroProductDeckResponse["pages"]["topDistribution"]["distribution"]["items"][number],
  layout: HeroProductDistributionLayout,
  countryOrder: string[],
): HeroProductDistributionCountryRow[] {
  if (layout === "ranked") return item.countries;
  const byCountry = new Map(item.countries.map((country) => [country.country, country]));
  return countryOrder.map((country) => byCountry.get(country) ?? emptyDistributionCountry(country));
}

export function DistributionSlide({ page, variant, salesMode, windowLabel, layout, selectedTrackingCountry, onTrackCountry, onModelTrendOpen }: { page: HeroProductDeckResponse["pages"]["topDistribution"]; variant: "top" | "hero"; salesMode?: HeroProductSalesMode; windowLabel?: string; layout: HeroProductDistributionLayout; selectedTrackingCountry: MarketScanCountryOption; onTrackCountry: (country: string) => void; onModelTrendOpen: (brand: string, model: string) => void }) {
  const [dragCountry, setDragCountry] = useState("");
  const dragStateRef = useRef({
    active: false,
    current: "",
    suppressClickCountry: "",
  });
  const insight = buildDistributionInsight(page, variant);
  const visibleItems = page.distribution.items;
  const countryOrder = alignedCountryOrder(visibleItems, page.distribution.countries);
  const maxCountryRows = Math.max(1, ...visibleItems.map((item) => (
    layout === "aligned" ? countryOrder.length : item.countries.length
  )));
  const countryDensityClass = maxCountryRows > 34 ? " is-very-dense" : maxCountryRows > 24 ? " is-dense" : "";
  const columnDensityClass = visibleItems.length >= 28 ? " is-top-30" : visibleItems.length > 10 ? " is-top-20" : "";
  const matrixStyle = {
    "--hero-product-distribution-cols": String(Math.max(1, visibleItems.length)),
  } as CSSProperties;
  const modeLabel = windowLabel ?? salesModeLabel(salesMode ?? "ytd");
  const layoutLabel = layout === "aligned" ? "Align countries" : "Rank by model";
  const trackingCountryLabel = selectedTrackingCountry.label || selectedTrackingCountry.value;
  const activeCountryLabel = dragCountry || trackingCountryLabel;

  function previewCountryDrag(country: string): void {
    const state = dragStateRef.current;
    if (!state.active || state.current === country) return;
    state.current = country;
    setDragCountry(country);
  }

  useEffect(() => {
    function handlePointerMove(event: PointerEvent): void {
      const state = dragStateRef.current;
      if (!state.active) return;
      const target = document.elementFromPoint(event.clientX, event.clientY);
      const country = target?.closest<HTMLElement>(".hero-product-country-row")?.dataset.heroCountry;
      if (country) previewCountryDrag(country);
    }

    function handlePointerUp(): void {
      const state = dragStateRef.current;
      if (!state.active) return;
      state.active = false;
      setDragCountry("");
      if (state.current) {
        state.suppressClickCountry = state.current;
        window.setTimeout(() => {
          if (dragStateRef.current.suppressClickCountry === state.current) {
            dragStateRef.current.suppressClickCountry = "";
          }
        }, 400);
        onTrackCountry(state.current);
      }
    }
    window.addEventListener("pointermove", handlePointerMove);
    window.addEventListener("pointerup", handlePointerUp);
    window.addEventListener("pointercancel", handlePointerUp);
    return () => {
      window.removeEventListener("pointermove", handlePointerMove);
      window.removeEventListener("pointerup", handlePointerUp);
      window.removeEventListener("pointercancel", handlePointerUp);
    };
  }, [onTrackCountry]);

  function beginCountryDrag(country: string): void {
    dragStateRef.current = {
      active: true,
      current: country,
      suppressClickCountry: "",
    };
    setDragCountry(country);
  }

  function commitCountryClick(country: string): void {
    if (dragStateRef.current.suppressClickCountry === country) {
      dragStateRef.current.suppressClickCountry = "";
      return;
    }
    onTrackCountry(country);
  }

  return (
    <div className="hero-product-page-stack hero-product-page-stack--distribution">
      {!windowLabel && <HeroProductInsightCallout insight={insight} />}
      <HeroProductPanel
        eyebrow={variant === "hero" ? "Market · China Models" : "Market · Top Models"}
        title={page.title}
        subtitle={`${modeLabel} · ${layoutLabel}. Double-click a model for its sales trend. Click or drag a country to track it${trackingCountryLabel ? " (now " + trackingCountryLabel + ")" : ""}. ${layout === "aligned" ? "Rows align by country; missing markets stay blank." : "Countries rank by sales for each model."}`}
        className={`hero-product-distribution-panel hero-product-distribution-panel--${variant}${layout === "aligned" ? " is-country-aligned" : ""}${countryDensityClass}${columnDensityClass}`}
      >
        <div className="hero-product-distribution-wrap">
          <div className="hero-product-distribution-legend">
            {visibleItems.some(item => item.countries.some(c => c.driveMix.other > 0)) && <span><i style={{ background: "#b2a5d4" }} />Unspecified</span>}
            {Object.entries(HERO_PRODUCT_DRIVE_META).map(([key, meta]) => (
              <span key={key}><i style={{ background: meta.color }} />{meta.label}</span>
            ))}
          </div>
          <div className="hero-product-distribution-grid" style={matrixStyle}>
        {visibleItems.map((item) => {
          const countryRows = countryRowsForDistributionItem(item, layout, countryOrder);
          const modelMaxCountrySales = Math.max(1, ...countryRows.map((country) => country.sales));
          const trendBrand = item.sourceBrand || item.brand;
          const trendModel = item.sourceModel || item.model;
          return (
            <section key={`${item.brand}-${item.model}`} className="hero-product-distribution-card">
              <header
                className="hero-product-distribution-card-head"
                title={`Double-click for the ${item.model} sales trend`}
                role="button"
                tabIndex={0}
                onDoubleClick={() => onModelTrendOpen(trendBrand, trendModel)}
                onKeyDown={(event) => {
                  if (event.key === "Enter") {
                    event.preventDefault();
                    onModelTrendOpen(trendBrand, trendModel);
                  }
                }}
              >
                <strong title={item.model}>{item.model}</strong><span>Total {formatNumber(item.totalSales)}</span>
              </header>
              <div className="hero-product-country-list">
                {countryRows.map((country) => (
                  <CountryDriveRow
                    key={country.country}
                    country={country}
                    maxSales={modelMaxCountrySales}
                    isTracking={countryMatchesCountry(country.country, activeCountryLabel)}
                    onPointerDown={beginCountryDrag}
                    onPointerEnter={previewCountryDrag}
                    onTrackCountry={commitCountryClick}
                  />
                ))}
              </div>
              <footer className="hero-product-distribution-total">
                <span>Total</span>
                <strong>{formatNumber(item.totalSales)}</strong>
              </footer>
            </section>
          );
        })}
          </div>
        </div>
      </HeroProductPanel>
    </div>
  );
}

function countryMatchesCountry(country: string, selectedCountry: string): boolean {
  const normalizedCountry = normalizeCountryText(country);
  return Boolean(normalizedCountry && normalizedCountry === normalizeCountryText(selectedCountry));
}

function CountryDriveRow({ country, maxSales, isTracking, onPointerDown, onPointerEnter, onTrackCountry }: { country: HeroProductDistributionCountryRow; maxSales: number; isTracking: boolean; onPointerDown: (country: string) => void; onPointerEnter: (country: string) => void; onTrackCountry: (country: string) => void }) {
  const isEmpty = Boolean(country.isAlignedEmpty) || country.sales <= 0;
  const total = Math.max(1, country.sales);
  const frontShare = clampShare(Number(country.driveMix.front ?? 0) / total);
  const rearShare = clampShare(Number(country.driveMix.rear ?? 0) / total);
  const fourShare = clampShare(Number(country.driveMix["4x4"] ?? 0) / total);
  const barWidth = isEmpty ? 0 : Math.max(1, Math.min(100, (country.sales / Math.max(1, maxSales)) * 100));

  function handlePointerDown(event: ReactPointerEvent<HTMLButtonElement>): void {
    event.preventDefault();
    event.stopPropagation();
    onPointerDown(country.country);
  }

  function handlePointerEnter(event: ReactPointerEvent<HTMLButtonElement>): void {
    event.preventDefault();
    event.stopPropagation();
    onPointerEnter(country.country);
  }

  function handleClick(event: ReactMouseEvent<HTMLButtonElement>): void {
    event.preventDefault();
    event.stopPropagation();
    onTrackCountry(country.country);
  }

  return (
    <button
      type="button"
      className={`hero-product-country-row${isEmpty ? " is-empty" : ""}${isTracking ? " is-tracking" : ""}`}
      title={`Track ${country.country} ranking`}
      data-hero-country={country.country}
      onPointerDown={handlePointerDown}
      onPointerEnter={handlePointerEnter}
      onClick={handleClick}
    >
      <span>{country.country}</span>
      <div className="hero-product-country-bar-shell">
        <div className="hero-product-drive-stack" style={{ width: `${barWidth}%` }}>
          <i className="is-front" style={{ width: `${frontShare * 100}%` }} />
          <i className="is-rear" style={{ width: `${rearShare * 100}%` }} />
          <i className="is-4x4" style={{ width: `${fourShare * 100}%` }} />
          {country.driveMix.other > 0 && <i style={{ width: `${country.driveMix.other / total * 100}%`, background: "#b2a5d4" }} />}
        </div>
      </div>
      <strong>{isEmpty ? "-" : formatNumber(country.sales)}</strong>
    </button>
  );
}

function ChannelMixStrip({ rows }: { rows: HeroProductModelRow[] }) {
  const densityClass = rows.length >= 28 ? " is-top-30" : rows.length >= 18 ? " is-top-20" : "";
  const stripStyle = {
    "--hero-product-channel-cols": String(Math.max(1, rows.length)),
  } as CSSProperties;
  return (
    <div className={`hero-product-channel-strip hero-product-channel-strip--pies${densityClass}`} style={stripStyle}>
      <div className="hero-product-channel-legend">
        {HERO_PRODUCT_CHANNEL_ORDER.map((channel) => (
          <span key={channel}><i style={{ background: HERO_PRODUCT_CHANNEL_META[channel].color }} />{HERO_PRODUCT_CHANNEL_META[channel].label}</span>
        ))}
      </div>
      {rows.map((row) => <ChannelMixPie key={`${row.brand}-${row.model}`} row={row} />)}
    </div>
  );
}

function ChannelMixPie({ row }: { row: HeroProductModelRow }) {
  const business = businessShare(row);
  const privateShare = channelShare(row, "Private");
  const other = Math.max(0, 1 - business - privateShare);
  const businessEnd = business * 360;
  const privateEnd = (business + privateShare) * 360;
  const background = `conic-gradient(${HERO_PRODUCT_CHANNEL_META.Business.color} 0deg ${businessEnd}deg, ${HERO_PRODUCT_CHANNEL_META.Private.color} ${businessEnd}deg ${privateEnd}deg, ${HERO_PRODUCT_CHANNEL_META.Other.color} ${privateEnd}deg 360deg)`;

  return (
    <div className="hero-product-channel-pie-card" title={`${row.model} ${channelMixText(row)}`}>
      <strong>{row.model}</strong>
      <div className="hero-product-channel-pie" style={{ background }}>
        {privateShare > 0.06 ? <span className="hero-product-channel-pie-label is-private">{formatWholePercent(privateShare)}</span> : null}
        {business > 0.06 ? <span className="hero-product-channel-pie-label is-business">{formatWholePercent(business)}</span> : null}
        {other > 0.06 ? <span className="hero-product-channel-pie-label is-other">{formatWholePercent(other)}</span> : null}
      </div>
    </div>
  );
}

function ChannelMixBar({ row, compact = false }: { row: HeroProductModelRow; compact?: boolean }) {
  const business = businessShare(row);
  const privateShare = channelShare(row, "Private");
  const other = Math.max(0, 1 - business - privateShare);
  const shares: Array<[(typeof HERO_PRODUCT_CHANNEL_ORDER)[number], number]> = [
    ["Business", business],
    ["Private", privateShare],
    ["Other", other],
  ];

  return (
    <div className={`hero-product-channel-bar-card${compact ? " is-compact" : ""}`} title={`${row.model} ${channelMixText(row)}`}>
      {!compact ? <span className="hero-product-channel-model">{row.model}</span> : null}
      <div className="hero-product-channel-bar">
        {shares.map(([channel, share]) => (
          <i
            key={channel}
            style={{
              width: `${Math.max(share > 0 ? 2 : 0, share * 100)}%`,
              background: HERO_PRODUCT_CHANNEL_META[channel].color,
              color: HERO_PRODUCT_CHANNEL_META[channel].textColor,
            }}
          >
            {!compact && share >= 0.18 ? formatWholePercent(share) : ""}
          </i>
        ))}
        <span className="hero-product-channel-bar-marker" style={{ left: `${Math.max(0, Math.min(100, business * 100))}%` }} />
      </div>
      {!compact ? <strong>{formatWholePercent(privateShare)}</strong> : null}
    </div>
  );
}

function DriveShareChip({ row }: { row: HeroProductModelRow }) {
  const share = fourWheelShare(row);
  return (
    <span className="market-scan-ranking-row-drive-chip hero-product-drive-chip" title={`${row.model} 4WD ${formatWholePercent(share)}`}>
      <span className="hero-product-drive-chip-marker" />
      <span className="market-scan-ranking-row-drive-chip-label">4WD</span>
      <strong className="market-scan-ranking-row-drive-chip-value">{formatWholePercent(share)}</strong>
      <span className="hero-product-drive-chip-track"><i style={{ width: `${share * 100}%` }} /></span>
    </span>
  );
}
