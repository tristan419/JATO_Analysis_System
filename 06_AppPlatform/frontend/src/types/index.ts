export type FilterMap = Record<string, string[]>;

export interface AnalysisQuery {
  filters: FilterMap;
  group_by?: string;
  metric_candidates: string[];
  top_n: number;
  prefer_precomputed: boolean;
}

export interface CrudItem {
  id: string;
  code: string;
  name: string;
  status: string;
  notes: string;
}

export interface CrudListResponse {
  page: number;
  pageSize: number;
  total: number;
  items: CrudItem[];
}

export interface TimeSeriesPoint {
  time: string;
  value: number;
}

export interface OverviewResponse {
  route: string;
  kpis: {
    totalRows: number;
    countryCount: number;
    brandCount: number;
    modelCount: number;
    versionCount: number;
    cumulativeSales?: number;
    avgMsrp?: number;
  };
  monthSeries: TimeSeriesPoint[];
  yearSeries: TimeSeriesPoint[];
}

export interface DataFreshnessItem {
  country: string;
  latestMonth: string;
  monthsInWindow: number;
}

export interface CountryChatTurn {
  role: "user" | "assistant";
  content: string;
  extracted_params?: Record<string, unknown>;
  intent_route?: string;
}

export interface CountryChatOption {
  value: string;
  label: string;
}

export interface CountryChatRankItem {
  label: string;
  value: number;
}

export interface CountryChatInsightCard {
  title: string;
  conclusion: string;
  tone: string;
  relatedChartLink: string;
}

export interface CountryChatMarketEvent {
  sourceCode?: string;
  countryCode?: string | null;
  countryLabel?: string;
  publisher?: string;
  title: string;
  summary?: string | null;
  url: string;
  publishedAt?: string | null;
  tags?: string[];
}

export interface CountryChatNewsDigest {
  countryCode?: string | null;
  countryLabel?: string;
  articleCount: number;
  updatedAt?: string | null;
  headline?: string;
  summary?: string;
  highlights?: string[];
  stale?: boolean;
  summaryProvider?: string | null;
  summaryModel?: string | null;
  syncTimestamp?: string | null;
}

export interface CountryChatChartLink {
  label: string;
  href: string;
}

export interface CountryChatProviderRole {
  capability: string;
  provider: string;
  model?: string | null;
  mode?: string | null;
}

export interface CountryChatModelOption {
  id: string;
  provider: string;
  model?: string | null;
  label: string;
  description?: string | null;
  available: boolean;
}

export interface CountryChatNewsOpsStatus {
  country: string;
  countryCode?: string | null;
  countryLabel?: string;
  configured: boolean;
  feedCount: number;
  databaseEnabled: boolean;
  hasSnapshot: boolean;
  articleCount: number;
  syncTimestamp?: string | null;
  updatedAt?: string | null;
  summaryProvider?: string | null;
  summaryModel?: string | null;
  stale?: boolean | null;
  liveFetchDefaultEnabled: boolean;
  onlineRefreshSupported: boolean;
  geminiConfigured: boolean;
  geminiModel?: string | null;
  chatProvider?: {
    provider?: string | null;
    available?: boolean;
    reason?: string | null;
    model?: string | null;
  };
  providerRoles?: CountryChatProviderRole[];
}

export interface CountryChatNewsRefreshResponse {
  payload: {
    countryCode?: string | null;
    countryLabel?: string;
    marketEvents: CountryChatMarketEvent[];
    newsDigest: CountryChatNewsDigest | null;
  };
  status: CountryChatNewsOpsStatus;
}

export interface CountryChatModelUsage {
  promptTokens: number;
  completionTokens: number;
  totalTokens: number;
  promptCacheHitTokens?: number;
  promptCacheMissTokens?: number;
}

export interface CountryChatAnalysisMeta {
  availableYears?: Array<number | string>;
  selectedYear?: number | null;
  selectedMonth?: number | null;
  yearLockedByQuestion?: boolean;
  defaultLatestYearApplied?: boolean;
  availableModels?: string[];
  selectedModel?: string | null;
  modelTopN?: number;
  modelUsage?: CountryChatModelUsage;
}

export interface CountryChatRenderHint {
  kind: string;
  title: string;
  intent?: string;
}

export interface CountryChatMarketScanScope {
  pageKey: "drilldown" | "suvA" | "suvB" | string;
  resolvedSegment?: string | null;
  resolvedSegmentLabel?: string | null;
  summaryText?: string;
  totalRanking: MarketScanRankingItem[];
  focusModel?: string | null;
  focusModelRank?: number | null;
  focusModelItem?: MarketScanRankingItem | null;
  resolvedPeriod?: string | null;
  selectedFuelTypes?: string[];
  modelPerformance?: CountryChatModelPerformanceFocus | null;
}

export interface CountryChatShareMixItem {
  label: string;
  value: number;
  sharePct: number;
}

export interface CountryChatMarketSignal {
  title: string;
  summary?: string | null;
  publisher?: string | null;
  publishedAt?: string | null;
  reason?: string | null;
}

export interface CountryChatModelPerformanceFocus {
  model: string;
  rank?: number | null;
  volume?: number | null;
  shareDisplay?: string | null;
  yoyDisplay?: string | null;
  leaderModel?: string | null;
  leaderShareDisplay?: string | null;
  leaderVolumeGap?: number | null;
  channelMix?: CountryChatShareMixItem[];
  driveMix?: CountryChatShareMixItem[];
  awdSharePct?: number | null;
  awdShareDisplay?: string | null;
  bodyStyleDistribution?: CountryChatShareMixItem[];
  versionAxis?: "trim" | "version" | string;
  versionDistribution?: CountryChatShareMixItem[];
  bodyStyleNote?: string | null;
  newsSignals?: CountryChatMarketSignal[];
}

export interface CountryChatGroundingLayer {
  kind: string;
  label: string;
  detail: string;
  freshness?: string | null;
}

export interface CountryChatEvidenceTable {
  title: string;
  columns: string[];
  rows: string[][];
}

export interface CountryChatSourceCoverage {
  requiredReady: number;
  requiredTotal: number;
  prefetchedCount: number;
}

export interface CountryChatTrustAssessment {
  confidence: string;
  evidenceSufficiency: string;
  evidenceScore: number;
  routeRationale: string;
  missingFacts: string[];
  sourceCoverage?: CountryChatSourceCoverage;
}

export interface CountryChatGroundingAnswerPath {
  routeTrigger?: string;
  evidenceUsed?: string[];
  steps: string[];
}

export interface CountryChatExecutionPlanSource {
  key: string;
  label?: string;
  required?: boolean;
  status?: string;
  reason?: string;
  toolName?: string;
  query?: Record<string, unknown>;
}

export interface CountryChatExecutionPlanTool {
  name: string;
  arguments?: Record<string, unknown>;
}

export interface CountryChatExecutionPlan {
  route?: string;
  country?: string;
  answerStrategy?: string;
  orchestrationMode?: string;
  sourcePlan?: CountryChatExecutionPlanSource[];
  allowedToolNames?: string[];
  prefetchedToolNames?: string[];
  prefetchTools?: CountryChatExecutionPlanTool[];
}

export interface CountryChatGrounding {
  strategyLabel: string;
  summary: string;
  answerPath?: CountryChatGroundingAnswerPath;
  reasoningNotes?: string[];
  layers: CountryChatGroundingLayer[];
  keyFindings: string[];
  evidenceTables: CountryChatEvidenceTable[];
  trust?: CountryChatTrustAssessment;
}

export interface CountryChatSnapshot {
  country: string;
  route: string;
  kpis: OverviewResponse["kpis"];
  yearSeries: TimeSeriesPoint[];
  monthSeries: TimeSeriesPoint[];
  topBrands: CountryChatRankItem[];
  topModels: CountryChatRankItem[];
  powertrainMix: CountryChatRankItem[];
  marketEvents?: CountryChatMarketEvent[];
  newsDigest?: CountryChatNewsDigest | null;
  insightCards?: CountryChatInsightCard[];
  periodLabel?: string;
  resolvedPeriod?: string;
  overviewSummary?: Record<string, unknown>;
  ytdBrandRanking?: MarketScanRankingGroup | Record<string, unknown>[];
  monthlyBrandRanking?: MarketScanRankingGroup | Record<string, unknown>[];
  originAnalysis?: {
    summaryText?: string;
    matrix?: MarketScanMatrix;
    [key: string]: unknown;
  };
  segmentMatrix?: MarketScanMatrix;
  suvSedanTrend?: { items?: MarketScanBodyShareTrendItem[] } | Record<string, unknown>[];
  drilldown?: Record<string, unknown>;
  suvA?: Record<string, unknown>;
  marketScanScope?: CountryChatMarketScanScope;
  positioningMap?: PositioningMapResponse;
  priceDistribution?: Record<string, unknown>[];
  nevRangeDistribution?: Record<string, unknown>[];
  bevShareBySegment?: Record<string, unknown>[];
  powertrainVsPrice?: Record<string, unknown>[];
  segmentShareByLength?: Record<string, unknown>[];
  powertrainBubble?: Record<string, unknown>[];
  modelVersionBubble?: ModelVersionItem[];
  priceMigration?: Record<string, unknown>[];
  pricePerMeter?: Record<string, unknown>[];
  salesVsPrice?: Record<string, unknown>[];
  nevCapacityVsMsrp?: Record<string, unknown>[];
  seasonalityHeatmap?: Record<string, unknown>[];
  estimatedTco?: Record<string, unknown>[];
  analysisMeta?: CountryChatAnalysisMeta;
  [key: string]: unknown;
}

export interface CountryChatMetadataResponse {
  availableCountries: CountryChatOption[];
  provider: string;
  providerAvailable: boolean;
  providerReason?: string | null;
  defaultModel?: string | null;
  defaultChatModel?: string | null;
  availableChatModels: CountryChatModelOption[];
  suggestedPrompts: string[];
}

export interface CountryChatResponse {
  country: string;
  question: string;
  answer: string;
  intent: string;
  primaryIntent?: string;
  intents?: string[];
  focusedIntents?: string[];
  intentRoute?: string;
  provider: string;
  model?: string | null;
  chatModelId?: string | null;
  providerAvailable: boolean;
  providerReason?: string | null;
  answerMode?: string | null;
  grounding?: CountryChatGrounding | null;
  contextSnapshot: CountryChatSnapshot;
  suggestedPrompts: string[];
  chartLinks?: CountryChatChartLink[];
  renderHints?: CountryChatRenderHint[];
  extractedParams?: Record<string, unknown> | null;
  executionPlan?: CountryChatExecutionPlan | null;
}

export interface CountryChatDeckResponse {
  country: string;
  question: string;
  primaryIntent?: string;
  intents?: string[];
  deckIntents?: string[];
  intentRoute?: string;
  contextSnapshot: CountryChatSnapshot;
  controls?: CountryChatAnalysisMeta;
  extractedParams?: Record<string, unknown> | null;
}

export interface MarketScanDelta {
  value: number | null;
  display: string;
  tone: string;
}

export interface MarketScanCountryOption {
  value: string;
  label: string;
}

export interface MarketScanMetadataLabels {
  pageTitle: string;
  currentMonthShort: string;
  previousMonthShort: string;
  sameMonthLastYearShort: string;
  currentYtd: string;
  priorYtd: string;
  ytdWindow: string;
}

export interface MarketScanMetadata {
  protocolVersion: string;
  requestedPeriod: string | null;
  resolvedPeriod: string;
  selectedTimeRange?: MarketScanPeriodRange | null;
  customRangeActive?: boolean;
  latestPeriod: string;
  priorPeriod: string | null;
  sameMonthLastYearPeriod: string | null;
  selectedCountry: string;
  selectedCountryLabel: string;
  selectedFuelTypes: string[];
  selectedDrilldownSegments: string[];
  selectedBodyTypes: string[];
  availableCountries: MarketScanCountryOption[];
  availablePeriods: MarketScanCountryOption[];
  availableFuelTypes: string[];
  availableSegments: MarketScanCountryOption[];
  availableBodyTypes: MarketScanCountryOption[];
  labels: MarketScanMetadataLabels;
}

export interface MarketScanMetricCell {
  key: string;
  value: number | null;
  display: string;
  tone: string;
}

export interface MarketScanMatrixRow {
  metricKey: string;
  label: string;
  cells: MarketScanMetricCell[];
}

export interface MarketScanMatrix {
  columns: string[];
  rows: MarketScanMatrixRow[];
}

export interface MarketScanOverviewSummary {
  headline: string;
  subheadline: string;
  currentMonthVolume: number;
  currentMonthYoY: MarketScanDelta;
  rolling12Volume: number;
  rolling12YoY: MarketScanDelta;
  ytdVolume: number;
  ytdYoY: MarketScanDelta;
  customRangeVolume?: number;
  customRangeYoY?: MarketScanDelta;
  customRangeLabel?: string;
}

export interface MarketScanOverviewTrendItem {
  period: string;
  label: string;
  totalVolume: number;
  fuelMix: Record<string, number>;
  suvTotalVolume?: number;
  suvFuelMix?: Record<string, number>;
  mom: MarketScanDelta;
  yoy: MarketScanDelta;
}

export interface MarketScanRankingItem {
  rank: number;
  brand?: string;
  model?: string;
  volume: number;
  sharePct: number;
  shareDisplay?: string;
  driveSharePct?: number;
  driveShareDisplay?: string;
  priorVolume?: number;
  priorMonthVolume?: number;
  yoy: MarketScanDelta;
  mom?: MarketScanDelta;
  barPct: number;
  fuelMix?: Record<string, number>;
  driveMix?: Record<string, number>;
  registrationMix?: Record<string, number>;
  modelBreakdown?: Array<{
    model: string;
    volume: number;
    sharePct: number;
    powertrain?: string;
  }>;
}

export interface MarketScanRankingGroup {
  title: string;
  currentLabel?: string;
  priorLabel?: string;
  previousMonthLabel?: string;
  items: MarketScanRankingItem[];
}

export interface MarketScanOverviewPage {
  summary: MarketScanOverviewSummary;
  trend: {
    periods: string[];
    items: MarketScanOverviewTrendItem[];
  };
  ytdBrandRanking: MarketScanRankingGroup;
  rolling12BrandRanking: MarketScanRankingGroup;
  monthlyBrandRanking: MarketScanRankingGroup;
  customRangeBrandRanking?: MarketScanRankingGroup;
}

export interface MarketScanOriginTrendPoint {
  period: string;
  label: string;
  volume: number;
  sharePct: number;
}

export interface MarketScanOriginSeries {
  origin: string;
  points: MarketScanOriginTrendPoint[];
}

export interface MarketScanOriginBrandSeries {
  brand: string;
  points: MarketScanOriginTrendPoint[];
}

export interface MarketScanOriginBrandGroup {
  origin: string;
  series: MarketScanOriginBrandSeries[];
}

export interface MarketScanOriginPage {
  summaryText: string;
  trend: {
    series: MarketScanOriginSeries[];
  };
  brandTrend: {
    groups: MarketScanOriginBrandGroup[];
  };
  matrix: MarketScanMatrix;
  customRangeMatrixRow?: MarketScanMatrixRow | null;
  customRangeYoYMatrixRow?: MarketScanMatrixRow | null;
}

export interface MarketScanBodyShareTrendItem {
  period: string;
  label: string;
  totalVolume: number;
  suvSharePct: number;
  sedanSharePct: number;
}

export interface MarketScanSuvSegmentShareTrendItem {
  period: string;
  label: string;
  totalVolume: number;
  segmentSharePct: Record<string, number>;
}

export interface MarketScanChannelMixItem {
  label: string;
  volume: number;
  channelMix: Record<string, number>;
  channelSharePct: Record<string, number>;
}

export interface MarketScanChannelMixWindow {
  title: string;
  items: MarketScanChannelMixItem[];
  defaultView?: string;
  views?: Record<string, {
    title: string;
    items: MarketScanChannelMixItem[];
  }>;
}

export interface MarketScanChannelMixOption {
  value: string;
  label: string;
}

export interface MarketScanSegmentPage {
  summaryText: string;
  matrix: MarketScanMatrix;
  bodyShareTrend: {
    items: MarketScanBodyShareTrendItem[];
  };
  suvSegmentShareTrend: {
    items: MarketScanSuvSegmentShareTrendItem[];
  };
  channelMix?: {
    options?: MarketScanChannelMixOption[];
    month: MarketScanChannelMixWindow;
    ytd: MarketScanChannelMixWindow;
    rolling12: MarketScanChannelMixWindow;
    customRange?: MarketScanChannelMixWindow | null;
  };
}

export interface MarketScanFuelTrendItem {
  label: string;
  totalVolume: number;
  fuelMix: Record<string, number>;
}

export interface MarketScanFuelPanel {
  fuelType: string;
  monthTitle: string;
  ytdTitle: string;
  rolling12Title: string;
  customRangeTitle?: string | null;
  monthRanking: MarketScanRankingItem[];
  ytdRanking: MarketScanRankingItem[];
  rolling12Ranking: MarketScanRankingItem[];
  customRangeRanking?: MarketScanRankingItem[];
}

export interface MarketScanDrilldownPage {
  segment: string;
  segmentLabel: string;
  title: string;
  summaryText: string;
  monthTotalRanking: {
    title: string;
    items: MarketScanRankingItem[];
  };
  totalRanking: {
    title: string;
    items: MarketScanRankingItem[];
  };
  rolling12TotalRanking: {
    title: string;
    items: MarketScanRankingItem[];
  };
  customRangeTotalRanking?: {
    title: string;
    items: MarketScanRankingItem[];
  } | null;
  monthFuelTrend: {
    items: MarketScanFuelTrendItem[];
  };
  ytdFuelTrend: {
    items: MarketScanFuelTrendItem[];
  };
  rolling12FuelTrend: {
    items: MarketScanFuelTrendItem[];
  };
  customRangeFuelTrend?: {
    items: MarketScanFuelTrendItem[];
  } | null;
  fuelPanels: MarketScanFuelPanel[];
  originFuelPanels?: MarketScanOriginFuelPanelGroup[];
}

export interface MarketScanOriginFuelPanelGroup {
  origin: string;
  originLabel: string;
  fuelPanels: MarketScanFuelPanel[];
}

export interface MarketScanDeckResults {
  overview: MarketScanOverviewPage;
  origin: MarketScanOriginPage;
  segment: MarketScanSegmentPage;
  drilldown: MarketScanDrilldownPage;
  suvAll: MarketScanDrilldownPage;
  suvA: MarketScanDrilldownPage;
  suvB: MarketScanDrilldownPage;
  bodyType: MarketScanDrilldownPage;
}

export type MarketScanPageKey = keyof MarketScanDeckResults;

export interface MarketScanDeckResponse {
  metadata: MarketScanMetadata;
  results: MarketScanDeckResults;
}

export interface MarketScanDeckRequest {
  country?: string | null;
  target_period?: string | null;
  time_range?: MarketScanPeriodRange | null;
  fuel_types?: string[];
  trend_window_months?: number;
  origin_window_months?: number;
  body_window_months?: number;
  ranking_limit?: number;
  drilldown_segments?: string[];
  body_types?: string[];
  view?: string | null;
}

export interface MarketScanPeriodRange {
  start: string;
  end: string;
}

export interface PositioningPricingMetric {
  label: string;
  value: number | string;
  detail: string;
}

export interface PositioningPricingPriceBandItem {
  bandStart: number;
  bandEnd: number;
  bandMid: number;
  bandWidth: number;
  label: string;
  sales: number;
  fuelMix: Record<string, number>;
}

export interface PositioningPricingBubbleItem {
  modelKey: string;
  brand: string;
  model: string;
  powertrain: string;
  segment: string;
  length: number;
  msrp: number;
  msrpMin: number;
  msrpMax: number;
  sales: number;
  variantCount: number;
}

export interface PositioningPricingPage {
  key: PositioningPricingPageKey;
  title: string;
  subtitle: string;
  summaryText: string;
  metrics: PositioningPricingMetric[];
  lengthRange: {
    min: number;
    max: number;
  };
  priceBands: {
    bandSize: number;
    range: {
      min: number;
      max: number;
    };
    items: PositioningPricingPriceBandItem[];
  };
  bubbleChart: {
    items: PositioningPricingBubbleItem[];
    bubbleLimit: number;
  };
}

export interface PositioningPricingPriceOverlay {
  sourceMode?: string | null;
  mode?: string | null;
  candidateRows?: number;
  linkCandidateRows?: number;
  reason?: string | null;
  matchedRows?: number;
  matchedModels?: number;
  linkMatches?: number;
  directMatches?: number;
}

export interface PositioningPricingMetadata {
  protocolVersion: string;
  requestedPeriod: string | null;
  resolvedPeriod: string;
  latestPeriod: string;
  selectedCountry: string;
  selectedCountryLabel: string;
  selectedFuelTypes: string[];
  selectedSalesMode: PositioningPricingSalesMode;
  selectedTimeRange?: MarketScanPeriodRange | null;
  customRangeActive?: boolean;
  selectedTopN: number;
  availableSalesModes: MarketScanCountryOption[];
  availableCountries: MarketScanCountryOption[];
  availablePeriods: MarketScanCountryOption[];
  availableFuelTypes: string[];
  labels: {
    pageTitle: string;
    currentMonthShort: string;
    salesModeLabel: string;
  };
  priceOverlay?: PositioningPricingPriceOverlay | null;
}

export interface PositioningPricingDeckResponse {
  metadata: PositioningPricingMetadata;
  pages: Record<PositioningPricingPageKey, PositioningPricingPage>;
}

export interface PositioningPricingDeckRequest {
  country?: string | null;
  target_period?: string | null;
  time_range?: MarketScanPeriodRange | null;
  fuel_types?: string[];
  sales_mode?: PositioningPricingSalesMode;
  top_n?: number;
  msrp_min?: number | null;
  msrp_max?: number | null;
  msrp_mode?: "min" | "median";
  length_min?: number | null;
  length_max?: number | null;
  price_band_size?: number | null;
}

export type PositioningPricingSalesMode = "month" | "ytd" | "rolling12";
export type PositioningPricingPageKey = "overview" | "suvAll" | "suvA0" | "suvA" | "suvBPlus";

export interface VersionComparisonBubbleItem {
  modelKey: string;
  brand: string;
  model: string;
  version: string;
  trim: string;
  powertrain: string;
  length: number;
  msrp: number;
  msrpMin: number;
  msrpMax: number;
  sales: number;
  variantCount: number;
  segment?: string;
  bodyType?: string;
  driveType?: string;
}

export interface VersionComparisonModelOption {
  value: string;
  modelKey: string;
  label: string;
  brand: string;
  segment: string;
  powertrain: string;
  bodyType: string;
  driveType: string;
  lengthMm: number;
  msrpMedian: number;
  availabilityReason?: string;
  unplottedSales?: number;
}

export type VersionComparisonMode = "same_segment" | "free_comparison";

export interface VersionComparisonFocusRange {
  lengthMin: number;
  lengthMax: number;
  msrpMin: number;
  msrpMax: number;
}

export interface VersionComparisonPage {
  title: string;
  subtitle: string;
  summaryText: string;
  metrics: PositioningPricingMetric[];
  priceBands: {
    bandSize: number;
    range: {
      min: number;
      max: number;
    };
    items: PositioningPricingPriceBandItem[];
  };
  bubbleChart: {
    items: VersionComparisonBubbleItem[];
  };
  focusRange?: VersionComparisonFocusRange | null;
}

export interface VersionComparisonMetadata {
  protocolVersion: string;
  requestedPeriod: string | null;
  resolvedPeriod: string;
  latestPeriod: string;
  selectedCountry: string;
  selectedCountryLabel: string;
  selectedFuelTypes: string[];
  selectedSalesMode: PositioningPricingSalesMode;
  selectedTimeRange?: MarketScanPeriodRange | null;
  customRangeActive?: boolean;
  comparisonMode: VersionComparisonMode;
  selectedSegment: string;
  selectedModels: string[];
  isMixedSegment: boolean;
  availableSalesModes: MarketScanCountryOption[];
  availableCountries: MarketScanCountryOption[];
  availablePeriods: MarketScanCountryOption[];
  availableFuelTypes: string[];
  availableSegments: MarketScanCountryOption[];
  availableModels: VersionComparisonModelOption[];
  globalAvailableModels?: VersionComparisonModelOption[];
  availableBodyTypes: string[];
  availableDriveTypes: string[];
  suggestedLengthMin: number | null;
  suggestedLengthMax: number | null;
  labels: {
    pageTitle: string;
    currentMonthShort: string;
    salesModeLabel: string;
  };
}

export interface VersionComparisonDeckResponse {
  metadata: VersionComparisonMetadata;
  page: VersionComparisonPage;
}

export interface RankingTrendPoint {
  month: string;
  sales: number;
  ytdSales: number;
  marketShare: number;
  msrpMin: number;
  msrpMax: number;
  msrpAvg: number;
}

export interface RankingTrendResponse {
  entityType: "brand" | "model";
  brand: string;
  model?: string | null;
  context: {
    country: string;
    segment?: string | null;
    sourceTable: string;
    filtersApplied: boolean;
  };
  summary: {
    currentMonthSales: number;
    ytdSales: number;
    marketShare: number;
    rankChange: number;
  };
  trend: RankingTrendPoint[];
  comparison?: {
    months: string[];
    series: { name: string; sales: (number | null)[] }[];
  };
  topModels?: { model: string; sales: number; shareWithinBrand: number; growth?: number }[];
  models?: { model: string; sales: number; shareWithinBrand: number; growth?: number }[];
}

export interface VersionComparisonDeckRequest {
  country?: string | null;
  target_period?: string | null;
  time_range?: MarketScanPeriodRange | null;
  fuel_types?: string[];
  sales_mode?: PositioningPricingSalesMode;
  comparison_mode?: VersionComparisonMode;
  segment?: string | null;
  models?: string[];
  refill_models?: boolean;
  msrp_min?: number | null;
  msrp_max?: number | null;
  price_band_size?: number | null;
  body_type?: string | null;
  drive_types?: string[];
  segments?: string[];
  length_min?: number | null;
  length_max?: number | null;
}

export type HeroProductPriceSource = "msrp" | "jato";
export type HeroProductSalesMode = "month" | "ytd" | "rolling12";

export interface HeroProductPriceSourceValue {
  source: HeroProductPriceSource;
  value: number | null;
  rawValue: number | null;
  currency: string;
  status: "available" | "missing" | "manual_override" | string;
  override?: {
    overrideId: string;
    value: number;
    currency: string;
    updatedBy: string;
    updatedAt: string | null;
    note?: string | null;
  } | null;
}

export interface HeroProductPricePayload {
  selectedSource: HeroProductPriceSource;
  selected: HeroProductPriceSourceValue;
  sources: Record<HeroProductPriceSource, HeroProductPriceSourceValue>;
}

export interface HeroProductModelSpecs {
  lengthMm: number | null;
  rangeKm: number[];
  batteryKwh: number[];
  consumptionKwh100km: number[];
  accelerationSec: number[];
  chargingKw: number[];
  chargingText: string[];
  overrides?: Record<string, {
    overrideId: string;
    value: string;
    updatedBy?: string | null;
    updatedAt?: string | null;
    note?: string | null;
  }>;
}

export interface HeroProductModelRow {
  rank: number;
  brand: string;
  model: string;
  sourceBrand?: string;
  sourceModel?: string;
  label: string;
  origin: string;
  sales: number;
  priorSales: number;
  yoy: MarketScanDelta;
  sharePct: number;
  barPct: number;
  channelMix: Record<string, number>;
  channelSharePct: Record<string, number>;
  driveMix: Record<string, number>;
  specs: HeroProductModelSpecs;
  price: HeroProductPricePayload;
}

export interface HeroProductTrendPoint {
  period: string;
  label: string;
  volume: number;
}

export interface HeroProductTrendSeries {
  brand: string;
  model: string;
  sourceBrand?: string;
  sourceModel?: string;
  label: string;
  points: HeroProductTrendPoint[];
}

export interface HeroProductCountryRankPoint {
  period: string;
  label: string;
  rank: number | null;
  sales: number;
  sharePct: number;
  inWindow: boolean;
}

export interface HeroProductCountryRankSeries {
  brand: string;
  model: string;
  sourceBrand?: string;
  sourceModel?: string;
  label: string;
  points: HeroProductCountryRankPoint[];
}

export interface HeroProductCountryRanking {
  country: MarketScanCountryOption;
  rankWindow: number;
  periods: Array<{ period: string; label: string }>;
  series: HeroProductCountryRankSeries[];
}

export interface HeroProductCountryDistributionItem {
  country: string;
  sales: number;
  driveMix: Record<string, number>;
}

export interface HeroProductModelDistribution {
  brand: string;
  model: string;
  sourceBrand?: string;
  sourceModel?: string;
  totalSales: number;
  countries: HeroProductCountryDistributionItem[];
}

export interface HeroProductBenchmarkPage {
  title: string;
  ranking: HeroProductModelRow[];
  productRows: HeroProductModelRow[];
}

export interface HeroProductTrendPage {
  title: string;
  models: HeroProductModelRow[];
  series: HeroProductTrendSeries[];
  countryRanking: HeroProductCountryRanking;
  countryRankings?: Record<string, HeroProductCountryRanking>;
  priceRows: Array<{
    brand: string;
    model: string;
    sourceBrand?: string;
    sourceModel?: string;
    origin: string;
    price: HeroProductPricePayload;
  }>;
}

export interface HeroProductDistributionPage {
  title: string;
  models: HeroProductModelRow[];
  distribution: {
    countries: string[];
    items: HeroProductModelDistribution[];
  };
}

export interface HeroProductDeckResponse {
  metadata: {
    protocolVersion: string;
    requestedPeriod: string | null;
    resolvedPeriod: string;
    latestPeriod: string;
    selectedCountries: MarketScanCountryOption[];
    selectedPriceCountry: MarketScanCountryOption;
    selectedTrackingCountry: MarketScanCountryOption;
    selectedSegment: string;
    selectedFuelType: string;
    selectedFuelTypes: string[];
    selectedSalesMode: HeroProductSalesMode;
    selectedPriceSource: HeroProductPriceSource;
    selectedCountryLimit?: number;
    selectedTimeRange?: MarketScanPeriodRange | null;
    customRangeActive?: boolean;
    availableCountries: MarketScanCountryOption[];
    availablePeriods: MarketScanCountryOption[];
    availablePriceSources: MarketScanCountryOption[];
    availableFuelTypes?: MarketScanCountryOption[];
    labels: {
      pageTitle: string;
      periodLabel: string;
      currentMonthShort: string;
      salesModeLabel: string;
      marketScopeLabel: string;
    };
  };
  summary: {
    totalSales: number;
    modelCount: number;
    topModel: string;
    heroModelCount: number;
  };
  modelOptions: Array<{
    brand: string;
    model: string;
    label: string;
    sales: number;
  }>;
  pages: {
    benchmark: HeroProductBenchmarkPage;
    benchmarkWithChannel: HeroProductBenchmarkPage;
    topTrend: HeroProductTrendPage;
    topDistribution: HeroProductDistributionPage;
    heroTrend: HeroProductTrendPage;
    heroDistribution: HeroProductDistributionPage;
  };
}

export interface HeroProductDeckRequest {
  countries?: string[];
  price_country?: string | null;
  tracking_country?: string | null;
  target_period?: string | null;
  time_range?: MarketScanPeriodRange | null;
  sales_mode?: HeroProductSalesMode;
  segment?: string;
  fuel_type?: string;
  fuel_types?: string[];
  price_source?: HeroProductPriceSource;
  top_n?: number;
  ranking_limit?: number;
  country_limit?: number;
  trend_window_months?: number;
  country_rank_scope?: "selected" | "all";
  top_models?: string[];
  hero_models?: string[];
}

export interface HeroProductPriceOverridePayload {
  country: string;
  price_period?: string | null;
  price_source: HeroProductPriceSource;
  brand: string;
  model: string;
  trim?: string | null;
  powertrain?: string | null;
  price_value: number | null;
  currency?: string;
  note?: string | null;
}

export interface HeroProductSpecOverridePayload {
  country: string;
  price_period?: string | null;
  brand: string;
  model: string;
  field_name: string;
  field_value?: string | null;
  note?: string | null;
}

export interface CustomerInsightShareItem {
  label: string;
  rawLabel: string;
  value: number;
  sharePct: number;
  mentionCount?: number;
}

export type CustomerInsightMode = "benchmark" | "forum_live";

export interface CustomerInsightPersonaFact {
  label: string;
  value: string;
}

export interface CustomerInsightPersona {
  title: string;
  summary: string;
  facts: CustomerInsightPersonaFact[];
  notes: string[];
}

export interface CustomerInsightConclusionCard {
  label: string;
  headline: string;
  detail: string;
}

export interface CustomerInsightEvidenceCard {
  title: string;
  url: string;
  siteName: string;
  siteType: string;
  sourceCode?: string;
  countryCode?: string;
  countryLabel?: string;
  language?: string;
  publishedAt?: string | null;
  collectedAt?: string | null;
  publishTier: string;
  publishDecision?: string;
  sentiment: string;
  qualityScore?: number;
  observationCount?: number;
  signals: string[];
  evidenceSnippets: string[];
  excerpt?: string;
  contentPreview?: string;
  contentTruncated?: boolean;
  observations: CustomerInsightEvidenceObservation[];
}

export interface CustomerInsightEvidenceObservation {
  signalKind: string;
  label: string;
  sentence: string;
  matchedTokens: string[];
  sentiment: string;
}

export interface CustomerInsightForumLiveSection {
  sourceMix: CustomerInsightShareItem[];
  siteTypes: CustomerInsightShareItem[];
  languages: CustomerInsightShareItem[];
  publishTiers: CustomerInsightShareItem[];
  sentiment: CustomerInsightShareItem[];
  ownershipStages: CustomerInsightShareItem[];
  painPoints: CustomerInsightShareItem[];
  productSignals: CustomerInsightShareItem[];
  powertrains: CustomerInsightShareItem[];
  decisionFactors: CustomerInsightShareItem[];
  evidenceCards: CustomerInsightEvidenceCard[];
  observedSections: string[];
  inferredSections: string[];
}

export interface CustomerInsightPage {
  title: string;
  subtitle: string;
  summaryText: string;
  methodologyNote: string;
  conclusionCards: CustomerInsightConclusionCard[];
  metrics: PositioningPricingMetric[];
  profile: {
    sampleSources: CustomerInsightShareItem[];
    attentionChannels: CustomerInsightShareItem[];
    gender: CustomerInsightShareItem[];
    age: CustomerInsightShareItem[];
    household: CustomerInsightShareItem[];
    weeklyCommute: CustomerInsightShareItem[];
  };
  occupation: {
    items: CustomerInsightShareItem[];
  };
  lifestyle: {
    items: CustomerInsightShareItem[];
  };
  powertrain: {
    items: CustomerInsightShareItem[];
  };
  philosophy: {
    items: CustomerInsightShareItem[];
  };
  purchaseUses: {
    items: CustomerInsightShareItem[];
  };
  decisionFactors: {
    items: CustomerInsightShareItem[];
  };
  persona: CustomerInsightPersona;
  forumLive?: CustomerInsightForumLiveSection;
}

export interface CustomerInsightMetadata {
  protocolVersion: string;
  datasetLabel: string;
  sourceFile: string;
  respondentCount: number;
  updatedAt: number;
  mode: CustomerInsightMode;
  modeLabel: string;
  sourceKind: string;
  sampleUnitLabel: string;
  coverageLabel: string;
  countryCodes: string[];
}

export interface CustomerInsightDeckResponse {
  metadata: CustomerInsightMetadata;
  page: CustomerInsightPage;
}

export interface DetailResponse {
  page: number;
  pageSize: number;
  total: number;
  items: Record<string, unknown>[];
}

export interface AdvancedChartResponse {
  group: string;
  chart: string;
  rows: number;
  items: Record<string, string | number>[];
  meta?: Record<string, unknown>;
}

export interface GroupedTimeSeriesItem {
  time: string;
  value: number;
  series: string;
  numerator?: number;
  denominator?: number;
}

export interface GroupedTimeSeriesResponse {
  grain: string;
  rows: number;
  items: GroupedTimeSeriesItem[];
  others_detail?: OthersDetailItem[];
}

export interface OthersDetailItem {
  name: string;
  sales: number;
  share: number;
}

/* ---- Bug 2: Model Version Bubble ---- */
export interface ModelVersionItem {
  Version: string;
  Powertrain: string;
  Trim: string;
  Length: number;
  MSRP: number;
  Sales: number;
}

export interface ModelVersionsResponse {
  rows: number;
  items: ModelVersionItem[];
  unplottedSales?: number;
  missingFields?: string[];
}

/* ---- Bug 3: OJ Positioning Map ---- */
export interface PositioningMapItem {
  Brand: string;
  Model: string;
  Length: number;
  MSRP: number;
  Sales: number;
  Segment: string;
  cluster: number;
}

export interface PositioningPeerCorridor {
  peerCount: number;
  salesTotal: number;
  lengthMin: number;
  lengthMax: number;
  msrpP25: number;
  msrpMedian: number;
  msrpP75: number;
  pricePerMeterMedian?: number | null;
  targetLength?: number | null;
  targetMsrp?: number | null;
  targetPricePerMeter?: number | null;
  targetResidual?: number | null;
  targetResidualPct?: number | null;
  targetPricePerMeterResidualPct?: number | null;
  positionLabel?: string | null;
  stanceCode?: string | null;
  stanceLabel?: string | null;
  stanceDetail?: string | null;
  salesWeighted?: boolean;
}

export interface PositioningMapResponse {
  rows: number;
  items: PositioningMapItem[];
  target: { Length: number; MSRP: number } | null;
  cluster_top3: string[];
  peerCorridor?: PositioningPeerCorridor | null;
}

/* ---- Engineering Config ---- */
export interface ConfigProject {
  id: string;
  projectCode: string;
  brand: string;
  model: string;
  marketCountry: string;
  displayName: string;
  status: string;
  createdAt: string;
  updatedAt: string;
}

export interface ConfigImportBatch {
  id: string;
  projectId: string;
  importStatus: string;
  sourceFilePath: string;
  sheetName: string;
  sourceSchemaVersion: string | null;
  replaceMode: string;
  totalRows: number;
  importedRows: number;
  skippedRows: number;
  errorCount: number;
  notes: string | null;
  createdAt: string;
  finishedAt: string | null;
}

export interface ConfigVariant {
  id: string;
  projectId: string;
  configImportBatchId: string;
  model: string;
  trim: string;
  marketCountry: string;
  isActive: boolean;
  createdAt: string;
  updatedAt: string;
  metaJson: Record<string, unknown> | null;
}

export interface MsrpSource {
  id: string;
  sourceCode: string;
  country: string;
  brand: string;
  sourceUrl: string;
  sourceType: string;
  tier: number;
  extractorName: string;
  extractorVersion: string;
  priceSemantics: string;
  requiresLocation: boolean;
  enabled: boolean;
  notes: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface MatchOverride {
  id: string;
  country: string;
  brand: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string | null;
  officialModel: string;
  officialTrim: string;
  validFromDate: string;
  validToDate: string | null;
  overrideReason: string;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
}

export interface ReviewCandidateMatch {
  candidateType?: string;
  reconciliationStatus?: string;
  recommendedAction?: string;
  thresholdPct?: number;
  spreadPct?: number | null;
  spreadValue?: number | null;
  sourceRank?: number;
  observationId?: string;
  sourceId?: string;
  sourceCode?: string | null;
  sourceType?: string | null;
  sourceMsrpValue?: number;
  sourceCurrency?: string;
  msrpValue?: number;
  observedAtUtc?: string;
  sourceUrl?: string;
  matchStatus?: string;
  matchConfidence?: number;
  sourcePayloadHash?: string | null;
  currentPriceId?: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string | null;
  officialModel: string;
  officialTrim: string;
  officialEdition: string | null;
  officialPowertrain: string | null;
  currentMsrpValue?: number;
  currency?: string;
  score: number;
  reason?: Record<string, unknown> | null;
}

export interface MsrpObservationRecord {
  observationId: string;
  scrapeBatchId: string;
  sourceId: string;
  sourceCode?: string;
  sourceType?: string;
  extractorName?: string;
  extractorVersion?: string;
  country: string;
  brand: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string | null;
  officialModel: string;
  officialTrim: string;
  officialEdition: string | null;
  officialPowertrain: string | null;
  msrpValue: number;
  currency: string;
  sourceMsrpValue: number;
  sourceCurrency: string;
  fxRateToEur: number;
  fxRateAsOfDate: string;
  fxSource: string;
  taxIncluded: boolean;
  priceLabel: string;
  availabilityText: string | null;
  observedAtUtc: string;
  sourceUrl: string;
  sourceSnapshotPath: string | null;
  sourcePayloadHash: string | null;
  extractionVersion: string;
  matchConfidence: number;
  matchStatus: string;
  matchReason: Record<string, unknown> | null;
  sourceContext: Record<string, unknown> | null;
  createdAtUtc: string;
  updatedAtUtc: string;
}

/* ---- Review Cases ---- */
export interface ReviewCase {
  id: string;
  observationId: string;
  reviewStatus: string;
  country: string;
  brand: string;
  sourceCode?: string;
  sourceRegistryUrl?: string;
  sourceType?: string;
  extractorName?: string;
  extractorVersion?: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string | null;
  officialModel: string;
  officialTrim: string;
  officialEdition: string | null;
  officialPowertrain: string | null;
  msrpValue?: number;
  currency?: string;
  sourceMsrpValue?: number;
  sourceCurrency?: string;
  fxRateToEur?: number;
  fxRateAsOfDate?: string;
  fxSource?: string;
  priceLabel?: string;
  observedAtUtc?: string;
  sourceUrl?: string;
  sourceSnapshotPath?: string | null;
  matchConfidence: number;
  matchReason?: Record<string, unknown> | null;
  candidateMatches: ReviewCandidateMatch[] | null;
  currentAssignee: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface ReviewDecision {
  id: string;
  reviewCaseId: string;
  decision: string;
  decidedOfficialModel: string | null;
  decidedOfficialTrim: string | null;
  note: string | null;
  decidedBy: string;
  decidedAt: string;
}

export interface ReviewScopeCountrySummary {
  country: string;
  latestMonth: string;
  windowStartMonth: string;
  windowEndMonth: string;
  candidateCount: number;
  missingCount: number;
  topMissingBrands: string[];
  topMissingModels: string[];
}

export interface ReviewBacklogOpportunity {
  priorityRank: number;
  country: string;
  countryCode: string;
  brand: string;
  brandSlug: string;
  candidateModelCount: number;
  sales12mSum: number;
  topModels: string[];
  sourceCode: string;
  fileName: string;
  relativePath: string;
}

export interface ReviewWorkbench {
  candidateScopeAvailable: boolean;
  backlogAvailable: boolean;
  generatedAtUtc: string | null;
  reportTopN: number;
  countryCount: number;
  candidateCount: number;
  coverageSummary: {
    modelSource: number;
    brandSource: number;
    missingSource: number;
  };
  countryScope: ReviewScopeCountrySummary[];
  backlog: ReviewBacklogOpportunity[];
}

export interface ReviewCaseDetail extends ReviewCase {
  decisions: ReviewDecision[];
  observation: MsrpObservationRecord | null;
  currentPrice: CurrentPrice | null;
}

/* ---- MSRP Current Prices ---- */
export interface CurrentPrice {
  id: string;
  country: string;
  brand: string;
  sourceCode?: string;
  sourceType?: string;
  extractorName?: string;
  extractorVersion?: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string | null;
  officialModel: string;
  officialTrim: string;
  officialEdition: string | null;
  officialPowertrain: string | null;
  effectiveObservationId: string;
  currentMsrpValue: number;
  currency: string;
  sourceMsrpValue?: number;
  sourceCurrency?: string;
  fxRateToEur?: number;
  fxRateAsOfDate?: string;
  fxSource?: string;
  taxIncluded: boolean;
  matchConfidence: number;
  matchStatus: string;
  sourceUrl: string;
  sourceSnapshotPath: string | null;
  lastPriceChangeAtUtc: string | null;
  updatedAtUtc: string;
  msrpValue?: number;
  observedAtUtc?: string;
  materializedAt?: string;
}

export interface PriceHistoryEntry {
  id: string;
  country: string;
  brand: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string | null;
  msrpValue: number;
  currency: string;
  sourceMsrpValue: number;
  sourceCurrency: string;
  validFromUtc: string;
  validToUtc: string | null;
  lastConfirmedAtUtc: string;
  startedByObservationId: string;
  endedByObservationId: string | null;
  lastConfirmedByObservationId: string;
  createdAtUtc: string;
}

export interface MsrpMonitoringSource {
  sourceCode: string | null;
  sourceType: string | null;
  extractorName: string | null;
  extractorVersion: string | null;
  sourceRegistryUrl: string | null;
}

export interface MsrpMonitoringRelatedOfficialEvidence {
  url?: string | null;
  label?: string | null;
  snapshotPath?: string | null;
  payloadHash?: string | null;
}

export interface MsrpMonitoringEvidence {
  sourceUrl: string | null;
  sourceSnapshotPath: string | null;
  matchConfidence: number | null;
  matchStatus: string | null;
  observationSourceUrl: string | null;
  sourcePayloadHash: string | null;
  observedAtUtc: string | null;
  scrapeBatchId?: string | null;
  scrapeBatchCode?: string | null;
  dryrunRunId?: string | null;
  demoBackfilled?: boolean;
  demoScenario?: string | null;
  backfilled?: boolean;
  backfillKind?: string | null;
  backfillSourceLabel?: string | null;
  backfillEffectiveDate?: string | null;
  backfillValidUntil?: string | null;
  backfillEvidenceUrl?: string | null;
  backfillSnapshotPath?: string | null;
  backfillPayloadHash?: string | null;
  backfillCapturedAtUtc?: string | null;
  backfillNotes?: string | null;
  backfillObservationId?: string | null;
  backfillEvidenceRole?: string | null;
  backfillCount?: number | null;
  relatedOfficialEvidence?: MsrpMonitoringRelatedOfficialEvidence[];
}

export interface MsrpBackfillSnapshotPreview {
  exists: boolean;
  previewable: boolean;
  status: "ok" | "missing" | "blocked" | "unsupported" | string;
  path: string;
  fileName: string;
  contentType: string | null;
  sizeBytes: number | null;
  content: string | null;
  truncated: boolean;
  message: string;
}

export type MsrpAuditPriority = "auto_pass" | "sample" | "priority_audit" | "block";

export interface MsrpMonitoringTimelineEvent {
  country: string;
  countryLabel: string;
  brand: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string;
  changedAtUtc: string | null;
  oldMsrpEur: number | null;
  currentMsrpEur: number | null;
  changeAmountEur: number | null;
  changePct: number | null;
  changePctBasis?: "source_msrp" | "eur_normalized" | string | null;
  oldSourceMsrp: number | null;
  currentSourceMsrp: number | null;
  changeAmountSource: number | null;
  sourceCurrency: string;
  previousSourceCurrency: string;
  sourceCurrencyChanged: boolean;
  sourceStatus: string;
  reviewFlag: boolean;
  riskReasons: string[];
  auditPriority: MsrpAuditPriority | string;
  suggestedAction: MsrpAuditPriority | string;
  auditActionLabel: string;
  auditReasons: string[];
  samplingBucket: string;
  lifecycleStatus?: string | null;
  currentPriceId: string;
  priceHistoryId: string;
  currentObservationId: string;
  previousObservationId: string;
  lastConfirmedObservationId: string;
  effectiveObservationId: string;
  source: MsrpMonitoringSource;
  evidence: MsrpMonitoringEvidence;
  outlier?: boolean;
  suspectedFalsePositive?: boolean;
}

export interface MsrpLaunchAlert {
  alertId: string;
  country: string;
  countryLabel: string;
  brand: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string;
  eventType: "new_product_launch_price_baseline" | string;
  launchedAtUtc: string | null;
  currentMsrpEur: number | null;
  currentSourceMsrp: number | null;
  sourceCurrency: string;
  sourceStatus: string;
  reviewFlag: boolean;
  riskReasons: string[];
  auditPriority: MsrpAuditPriority | string;
  suggestedAction: string;
  auditActionLabel: string;
  auditReasons: string[];
  samplingBucket: string;
  currentPriceId: string;
  priceHistoryId: string;
  currentObservationId: string;
  lastConfirmedObservationId: string;
  effectiveObservationId: string;
  source: MsrpMonitoringSource;
  evidence: MsrpMonitoringEvidence;
}

export interface MsrpOfferSignal {
  signalId: string;
  country: string;
  countryLabel: string;
  brand: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string;
  primaryType: "cash_discount" | "finance_offer" | "lease_offer" | "purchase_benefit" | "coverage_gap" | string;
  offerTypes: string[];
  headline: string;
  valueLabel: string;
  cashDiscountSek: number | null;
  cashDiscountLocal?: number | null;
  localCurrency?: string | null;
  interestRatePct: number | null;
  monthlyPaymentSek: number | null;
  monthlyPaymentLocal?: number | null;
  benefitLabels: string[];
  sourceUrl: string;
  sourceLabel: string;
  sourceObservedDate: string;
  offerValidUntil: string | null;
  capturedAtUtc: string;
  notes: string;
  auditPriority: MsrpAuditPriority | string;
  samplingBucket: string;
  matchStatus: "pending_current_price_match" | "source_coverage_gap" | string;
}

export interface MsrpBatchACountryCoverage {
  code: string;
  countryLabel: string;
  currentRows: number;
  priceHistoryRows: number;
  closedPeriodCount: number;
  backfillPeriodCount: number;
  launchCandidateCount: number;
  hasCurrent: boolean;
  hasHistoricalMonitoring: boolean;
  hasHistoricalBackfill: boolean;
  status: "backfilled" | "history_without_backfill" | "current_only" | "not_loaded" | string;
  firstSeenAtUtc: string | null;
  latestCurrentStartedAtUtc: string | null;
}

export interface MsrpBatchACoverage {
  batchCode: string;
  countryCount: number;
  loadedCountryCount: number;
  historicalMonitoringCountryCount: number;
  historicalBackfillCountryCount: number;
  launchCandidateCountryCount: number;
  currentRows: number;
  backfillPeriodCount: number;
  launchCandidateCount: number;
  countries: MsrpBatchACountryCoverage[];
}

export interface MsrpMonitoringSalesPoint {
  period: string;
  label: string;
  sales: number;
}

export interface MsrpMonitoringSalesEffectMarker {
  period: string;
  changedAtUtc: string | null;
  country: string | null;
  countryLabel: string | null;
  jatoTrim: string | null;
  changePct: number | null;
  changeAmountEur: number | null;
  eventType: "price_drop" | "price_increase" | "price_flat" | string;
}

export interface MsrpMonitoringModelSales {
  source: "market_scan" | string;
  countryLabels: string[];
  totalSales: number;
  currentMonthSales: number;
  latestSalesPeriod: string | null;
  latestSalesLabel: string | null;
  effectCoverageStatus: "covered" | "post_sales_pending" | "no_effect_markers" | "no_sales_match" | string;
  coveredEffectMarkerCount: number;
  pendingEffectMarkerCount: number;
  monthlySeries: MsrpMonitoringSalesPoint[];
  effectMarkers: MsrpMonitoringSalesEffectMarker[];
  matchedRowCount: number;
  matchedCountryCount: number;
  warnings: string[];
}

export interface MsrpMonitoringModelEvent {
  eventId: string;
  brand: string;
  jatoModel: string;
  jatoPowertrain: string;
  powertrainColor: string;
  lengthMm: number | null;
  lengthMissing: boolean;
  lengthSource: string | null;
  affectedCountryCount: number;
  countryChangeCount: number;
  timelineEventCount: number;
  trimChangeCount: number;
  medianChangePct: number | null;
  minChangePct: number | null;
  maxChangePct: number | null;
  changePctBasis?: "source_msrp" | "eur_normalized" | "mixed" | string | null;
  medianOldMsrpEur: number | null;
  medianCurrentMsrpEur: number | null;
  oldMsrpEurRange: { min: number | null; max: number | null };
  currentMsrpEurRange: { min: number | null; max: number | null };
  sourceRiskCount: number;
  reviewRequiredCount: number;
  outlierCount: number;
  suspectedFalsePositiveCount: number;
  multiCountrySync: boolean;
  lifecycleStatus?: string | null;
  demo?: boolean;
  backfilled?: boolean;
  backfillEventCount?: number;
  auditPriority: MsrpAuditPriority | string;
  suggestedAction: MsrpAuditPriority | string;
  auditActionLabel: string;
  auditReasons: string[];
  samplingBucket: string;
  confidence: "high" | "medium" | "low" | string;
  riskReasons: Record<string, number>;
  sales: MsrpMonitoringModelSales | null;
  countries: MsrpMonitoringTimelineEvent[];
  timeline: MsrpMonitoringTimelineEvent[];
}

export interface MsrpMonitoringResponse {
  schemaVersion: string;
  mode?: "live" | "sweden_demo" | "sweden_swiss_demo" | string;
  generatedAtUtc: string;
  filters: {
    country: string | null;
    brand: string | null;
    jatoModel: string | null;
    windowDays: number;
    fromDate: string | null;
    thresholdPct: number;
    direction: "drops" | "increases" | "all" | string;
    limit: number;
  };
  summary: {
    eventCount: number;
    timelineEventCount: number;
    affectedCountryCount: number;
    sourceRiskCount: number;
    reviewRequiredCount: number;
    outlierCount: number;
    lengthMissingCount: number;
    campaignBoundaryCount: number;
    auditPriorityCounts: Record<MsrpAuditPriority | string, number>;
    autoPassCount: number;
    sampleCount: number;
    priorityAuditCount: number;
    blockCount: number;
    launchAlertCount?: number;
    offerSignalCount?: number;
    batchALoadedCountryCount?: number;
    batchAHistoricalBackfillCountryCount?: number;
  };
  powertrainColors: Record<string, string>;
  events: MsrpMonitoringModelEvent[];
  launchAlerts?: MsrpLaunchAlert[];
  offerSignals?: MsrpOfferSignal[];
  coverage?: {
    batchA: MsrpBatchACoverage | null;
  };
  warnings: string[];
  demo?: {
    enabled: boolean;
    country: string;
    backfilled: boolean;
    scope?: {
      topN?: number | null;
      segmentFilter?: string | null;
      rankingMethod?: string | null;
      sourceWindow?: string | null;
      sourceLatestMonth?: string | null;
      candidateSource?: string | null;
      countries?: Array<{
        countryCode?: string | null;
        countryLabel?: string | null;
        rankingMethod?: string | null;
        latestMonth?: string | null;
        windowStartMonth?: string | null;
        windowEndMonth?: string | null;
        monthsInWindow?: number | null;
      }>;
    };
    description: string;
  } | null;
}

export interface MsrpFinanceObservation {
  financeObservationId: string;
  observationId: string;
  scrapeBatchId: string;
  country: string;
  brand: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string | null;
  officialModel: string;
  officialTrim: string;
  officialEdition: string | null;
  officialPowertrain: string | null;
  priceSemantics: string;
  financeType: string | null;
  monthlyPayment: number | null;
  monthlyPaymentEur: number | null;
  downPayment: number | null;
  downPaymentEur: number | null;
  downPaymentPct: number | null;
  termMonths: number | null;
  apr: number | null;
  effectiveApr: number | null;
  balloonPayment: number | null;
  balloonPaymentEur: number | null;
  totalCreditCost: number | null;
  totalCreditCostEur: number | null;
  totalAmountPayable: number | null;
  totalAmountPayableEur: number | null;
  annualMileageLimit: number | null;
  offerValidUntil: string | null;
  subsidyAmount: number | null;
  subsidyAmountEur: number | null;
  netPriceAfterSubsidy: number | null;
  netPriceAfterSubsidyEur: number | null;
  currency: string;
  sourceUrl: string;
  observedAtUtc: string;
  financeContext: Record<string, unknown> | null;
  createdAtUtc: string;
  updatedAtUtc: string;
}

export interface MsrpFinanceObservationSummary {
  priceSemanticsCounts: Record<string, number>;
  financeTypeCounts: Record<string, number>;
  monthlyPaymentCount: number;
  monthlyPaymentEurMin: number | null;
  monthlyPaymentEurMax: number | null;
  netPriceAfterSubsidyCount: number;
  netPriceAfterSubsidyEurMin: number | null;
  netPriceAfterSubsidyEurMax: number | null;
  subsidyObservationCount: number;
}

export interface MsrpFinanceObservationsResponse {
  rows: number;
  total: number;
  limit: number;
  offset: number;
  summary: MsrpFinanceObservationSummary;
  items: MsrpFinanceObservation[];
  warning?: string;
}

export type MsrpReconciliationStatus = "conflict" | "single_source" | "aligned" | string;

export interface MsrpReconciliationSourceObservation {
  observationId: string;
  sourceId: string;
  sourceCode: string | null;
  sourceType: string | null;
  sourceMsrpValue: number;
  sourceCurrency: string;
  msrpValue: number;
  currency: string;
  observedAtUtc: string;
  sourceUrl: string;
  matchStatus: string;
  matchConfidence: number;
  sourcePayloadHash: string | null;
}

export interface MsrpReconciliationItem {
  country: string;
  brand: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string | null;
  status: MsrpReconciliationStatus;
  recommendedAction: string;
  sourceCount: number;
  observationCount: number;
  minMsrpValue: number | null;
  maxMsrpValue: number | null;
  avgMsrpValue: number | null;
  spreadValue: number | null;
  spreadPct: number | null;
  thresholdPct: number;
  currentPrice: CurrentPrice | null;
  sourceObservations: MsrpReconciliationSourceObservation[];
}

export interface MsrpReconciliationSummary {
  observationRows: number;
  reconciliationGroupCount: number;
  statusCounts: Record<string, number>;
  limit: number;
}

export interface MsrpReconciliationResponse {
  schemaVersion: string;
  generatedAtUtc: string;
  filters: {
    country: string | null;
    brand: string | null;
    jatoModel: string | null;
  };
  thresholdPct: number;
  summary: MsrpReconciliationSummary;
  items: MsrpReconciliationItem[];
}

export interface MsrpReconciliationQueuedConflict {
  country: string;
  brand: string;
  jatoModel: string;
  jatoTrim: string;
  jatoPowertrain: string | null;
  sourceCount: number;
  spreadPct: number | null;
  spreadValue: number | null;
  reviewObservationId: string;
}

export interface MsrpReconciliationReviewQueueSummary {
  observationRows: number;
  reconciliationGroupCount: number;
  conflictGroupCount: number;
  reviewCasesQueued: number;
  reviewCasesCreated: number;
  reviewCasesReused: number;
  limit: number;
}

export interface MsrpReconciliationReviewQueueResponse {
  schemaVersion: string;
  generatedAtUtc: string;
  filters: {
    country: string | null;
    brand: string | null;
    jatoModel: string | null;
  };
  thresholdPct: number;
  summary: MsrpReconciliationReviewQueueSummary;
  sampleConflicts: MsrpReconciliationQueuedConflict[];
  sampleReviewCases: ReviewCase[];
}

export interface MsrpSalesWindowRow {
  period: string;
  sales: number;
}

export type MsrpPriceSalesEffectivenessLabel =
  | "positive"
  | "neutral"
  | "negative"
  | "insufficient_data"
  | string;

export interface MsrpPriceSalesEffectivenessItem {
  analysisId: string;
  country: string;
  brand: string;
  jatoModel: string;
  jatoTrim: string | null;
  priceEventMonth: string | null;
  priceChangeDirection: string;
  priceChangeValue: number | null;
  priceChangePct: number | null;
  baselineWindowMonths: string[];
  postWindowMonths: string[];
  baselineSales: MsrpSalesWindowRow[];
  postSales: MsrpSalesWindowRow[];
  baselineAvgSales: number | null;
  postAvgSales: number | null;
  salesDelta: number | null;
  salesDeltaPct: number | null;
  effectivenessLabel: MsrpPriceSalesEffectivenessLabel;
  confidenceNote: string;
  generatedAtUtc: string;
  sourcePriceAlert: Record<string, unknown>;
}

export interface MsrpPriceSalesEffectivenessSummary {
  priceEventCount: number;
  analyzedEventCount: number;
  labelCounts: Record<string, number>;
  limit: number;
}

export interface MsrpPriceSalesEffectivenessResponse {
  schemaVersion: string;
  generatedAtUtc: string;
  filters: {
    country: string | null;
    brand: string | null;
    jatoModel: string | null;
  };
  window: {
    baselineWindowMonths: number;
    postWindowMonths: number;
    postLagMonths: number;
    minMonths: number;
  };
  summary: MsrpPriceSalesEffectivenessSummary;
  items: MsrpPriceSalesEffectivenessItem[];
  warnings: string[];
}

export interface JatoMonthlyUpdateUpload {
  originalFilename: string;
  storedPath?: string | null;
  sizeBytes?: number;
  sha256?: string | null;
}

export interface JatoMonthlyUpdatePlan {
  path?: string | null;
  batchId?: string | null;
  compareId?: string | null;
  compareCommand?: string | null;
  refreshCommand?: string | null;
}

export interface JatoMonthlyUpdateArtifacts {
  candidateScope?: string | null;
  jobDir?: string | null;
  logPath?: string | null;
  baselinePath?: string | null;
  stagedPatchPath?: string | null;
  supplementParquetPath?: string | null;
  planPath?: string | null;
  reviewDir?: string | null;
  rawCompareReportPath?: string | null;
  stagingOutputPath?: string | null;
  manifestPath?: string | null;
  partitionOutputPath?: string | null;
  refreshReportPath?: string | null;
  fingerprintPath?: string | null;
  summariesOutputPath?: string | null;
  reviewBundlePath?: string | null;
}

export interface JatoMonthlyUpdatePublication {
  publishedAt?: string | null;
  publishedBy?: string | null;
  backupDir?: string | null;
  activeParquetPath?: string | null;
  activeManifestPath?: string | null;
  activePartitionPath?: string | null;
  activeFingerprintPath?: string | null;
  activeRefreshReportPath?: string | null;
  activeSummariesPath?: string | null;
  summariesState?: string | null;
  rolledBackAt?: string | null;
  rolledBackBy?: string | null;
  rollbackBackupDir?: string | null;
  activeFingerprintBefore?: string | null;
  activeFingerprintAfter?: string | null;
  rollbackActiveFingerprintBefore?: string | null;
  rollbackActiveFingerprintAfter?: string | null;
}

export interface JatoMonthlyUpdatePendingOperation {
  operationId: string;
  type: "publish" | "rollback" | "review_refresh" | "smart_merge_resume";
  status: "queued" | "running" | "success" | "failed";
  phase?: string;
  requestedAt: string;
  requestedBy: string;
  startedAt: string | null;
  finishedAt: string | null;
  error: string | null;
  failureDigest: JatoMonthlyUpdateFailureDigest | null;
  requestId?: string | null;
  expectedCandidateFingerprint?: string | null;
  expectedSourceCandidateFingerprint?: string | null;
  expectedActiveFingerprint?: string | null;
  expectedReportFingerprint?: string | null;
  expectedResolutionFingerprint?: string | null;
  resultCandidateFingerprint?: string | null;
  recoveredAfterWorkerLoss?: boolean;
}

export interface JatoMonthlyUpdateSmartMergeRecovery {
  canResume: boolean;
  sourceCandidateFingerprint: string | null;
  activeBaseFingerprint: string | null;
  reportFingerprint: string | null;
  resolutionFingerprint: string | null;
}

export interface JatoMonthlyUpdateSmartMergeResumeRequest {
  requestId: string;
  expectedSourceCandidateFingerprint: string;
  expectedActiveFingerprint: string;
  expectedReportFingerprint: string;
  expectedResolutionFingerprint: string;
}

export interface JatoMonthlyUpdateReviewIssue {
  blockerType: "review_bundle_stale" | "review_bundle_not_ready";
  reason: string;
  rebuildBlockerReason: string | null;
  message: string;
  canRebuild: boolean;
  candidateFingerprint: string | null;
  activeBaseFingerprint: string | null;
  currentActiveFingerprint: string | null;
  reviewRefresh: JatoMonthlyUpdatePendingOperation | null;
}

export interface JatoMonthlyUpdateRawCompareSummary {
  compareId: string;
  decisionSuggestion: string;
  compareKeyMode: string;
  compareKeyColumns: string[];
  blockerCount: number;
  reviewCount: number;
  infoCount: number;
  advancedCountryCount: number;
  regressedCountryCount: number;
  newCountryCount: number;
  missingCountryCount: number;
  addedCountryCount: number;
  removedCountryCount: number;
}

export interface JatoMonthlyUpdateRefreshSummary {
  jobStatus: string;
  jobElapsedSeconds: number;
  rowCount: number;
  columnCount: number;
  partitionCount: number;
  changedRows: number;
  changedCountryCount: number;
  fingerprintMatched: boolean;
  fingerprintUpdated: boolean;
  conflictGroupCount: number;
  conflictRowCount: number;
}

export interface JatoMonthlyUpdateSmartMergeSummary {
  mergedAt: string;
  regressedCountryCount: number;
  regressedCountries: string[];
  totalRowCount: number;
}

export interface JatoMonthlyUpdateSummaries {
  rawCompare?: JatoMonthlyUpdateRawCompareSummary;
  refresh?: JatoMonthlyUpdateRefreshSummary;
  smartMerge?: JatoMonthlyUpdateSmartMergeSummary;
}

export interface JatoMonthlyUpdateCurrentProcess {
  pid: number;
  label: string;
  command: string;
  startedAt: string;
  lastHeartbeatAt: string;
}

export interface JatoMonthlyUpdateRuntimeCheck {
  checkedAt: string;
  statusAtCheck?: string;
  phaseAtCheck?: string;
  threadAlive?: boolean;
  workerPid?: number | null;
  workerAlive?: boolean;
  processPid?: number | null;
  processAlive?: boolean;
  log?: Record<string, unknown>;
  artifacts?: Array<Record<string, unknown>>;
  resolvedAs?: string;
  resolvedBy?: string;
  resolvedAt?: string;
}

export interface JatoMonthlyUpdateCancellation {
  cancelledAt: string;
  cancelledBy: string;
  phaseAtCancel: string;
  termination?: Record<string, unknown>;
}

export interface JatoMonthlyUpdateReviewApproval {
  decision: "approved" | "rejected";
  reviewedAt: string;
  reviewedBy: string;
  candidateFingerprint: string;
  activeBaseFingerprint?: string | null;
  note?: string | null;
}

export interface JatoMonthlyUpdateJob {
  jobId: string;
  month: string;
  batchId?: string | null;
  jobType?: string | null;
  country?: string | null;
  countryScope?: string[];
  status: string;
  phase: string;
  triggeredBy: string;
  createdAt: string;
  updatedAt: string;
  startedAt: string | null;
  finishedAt: string | null;
  error: string | null;
  ingestionKey?: string | null;
  ingestDigest?: JatoMonthlyUpdateIngestDigest | null;
  failureDigest?: JatoMonthlyUpdateFailureDigest | null;
  duplicateOfJobId?: string | null;
  activeBaseFingerprint?: string | null;
  upload: JatoMonthlyUpdateUpload | null;
  plan: JatoMonthlyUpdatePlan | null;
  artifacts: JatoMonthlyUpdateArtifacts | null;
  summaries: JatoMonthlyUpdateSummaries | null;
  publication?: JatoMonthlyUpdatePublication | null;
  currentProcess?: JatoMonthlyUpdateCurrentProcess | null;
  runtimeCheck?: JatoMonthlyUpdateRuntimeCheck | null;
  cancellation?: JatoMonthlyUpdateCancellation | null;
  reviewApproval?: JatoMonthlyUpdateReviewApproval | null;
  pendingOperation?: JatoMonthlyUpdatePendingOperation | null;
  smartMergeRecovery?: JatoMonthlyUpdateSmartMergeRecovery | null;
  logPath?: string | null;
  logTail?: string | null;
}

export interface JatoMonthlyUpdateReviewFinding {
  severity: string;
  scope: string;
  target: string;
  ruleId: string;
  blockerType?: string | null;
  message: string;
  metrics: Record<string, unknown>;
  suggestedAction: string;
  sourceFeedback?: string | null;
}

export interface JatoMonthlyUpdateConflictSample {
  country: string;
  businessKey: Record<string, unknown>;
  oldValueDigest?: string | null;
  newValueDigest?: string | null;
  changedFields: string[];
}

export interface JatoMonthlyUpdateOverlapChangeSummary {
  country: string;
  compareMonths: string[];
  compareKeyColumns: string[];
  addedRecordCount: number;
  removedRecordCount: number;
  changedRecordCount: number;
  unchangedRecordCount: number;
  changeRate: number;
  sampleAddedKeys: Record<string, unknown>[];
  sampleRemovedKeys: Record<string, unknown>[];
  sampleChangedKeys: Record<string, unknown>[];
}

export interface JatoMonthlyUpdateCountryFreshnessSummary {
  country: string;
  oldLatestMonth?: string | null;
  newLatestMonth?: string | null;
  freshnessStatus: string;
  rowDelta: number;
}

export interface JatoMonthlyUpdateCountryCoverageSummary {
  country: string;
  oldMonths: string[];
  newMonths: string[];
  addedMonths: string[];
  removedMonths: string[];
  overlappingMonths: string[];
  coverageStatus: string;
}

export interface JatoMonthlyUpdateCountryMonthlySalesRow {
  month: string;
  referenceSales?: number | null;
  candidateSales?: number | null;
  deltaSales?: number | null;
  changeStatus: string;
}

export interface JatoMonthlyUpdateCountryMonthlySalesSummary {
  country: string;
  rows: JatoMonthlyUpdateCountryMonthlySalesRow[];
}

export type JatoHistoricalReclassificationDecision = "use_latest" | "keep_active";

export interface JatoHistoricalReclassificationDecisionInput {
  country: string;
  decision: JatoHistoricalReclassificationDecision;
}

export interface JatoHistoricalReclassificationValueSummary {
  value: string;
  sales: number;
  monthCount: number;
}

export interface JatoHistoricalReclassificationDimensionSummary {
  dimension: string;
  mismatchCellCount: number;
  movedSales: number;
  oldValues: JatoHistoricalReclassificationValueSummary[];
  newValues: JatoHistoricalReclassificationValueSummary[];
}

export interface JatoHistoricalReclassificationMonthlyTransfer {
  month: string;
  sales: number;
}

export interface JatoHistoricalReclassificationExactChange {
  dimension: string;
  make: string;
  model: string;
  oldValue: string;
  newValue: string;
  transferredSales: number;
  affectedMonths: string[];
  monthlyTransfers: JatoHistoricalReclassificationMonthlyTransfer[];
  confidence: string;
}

export interface JatoHistoricalReclassificationCountryReport {
  country: string;
  decision?: JatoHistoricalReclassificationDecision | null;
  defaultDecision?: "keep_active" | null;
  allowedDecisions: JatoHistoricalReclassificationDecision[];
  comparedThrough: string | null;
  historicalMonthCount: number;
  jointMismatchCellCount: number;
  jointMovedSales: number;
  monthlyTotalsStable: boolean;
  decisionRequired: boolean;
  dimensionSummaries: JatoHistoricalReclassificationDimensionSummary[];
  exactChanges: JatoHistoricalReclassificationExactChange[];
  exactChangeCount: number;
  complexChangeCount: number;
  truncation: {
    truncated: boolean;
    exactChangeLimit: number;
    valueLimitPerDirection: number;
  };
}

export interface JatoHistoricalReclassificationResolutionValidation {
  country: string;
  decision: "keep_active";
  status: "pass" | "fail";
  currentStabilityStatus: string | null;
  reason: string | null;
}

export interface JatoHistoricalReclassificationReport {
  status: "not_required" | "decision_required" | "resolved";
  countries: JatoHistoricalReclassificationCountryReport[];
  resolutionValidation: JatoHistoricalReclassificationResolutionValidation[];
}

export interface JatoMonthlyUpdateReviewBundle {
  jobId: string;
  reviewDir?: string | null;
  compareId: string;
  decisionSuggestion: string;
  compareKeyColumns: string[];
  checklistMarkdown?: string | null;
  reviewFindings: JatoMonthlyUpdateReviewFinding[];
  sampledCountries: string[];
  conflictSampleCount: number;
  conflictSamples: JatoMonthlyUpdateConflictSample[];
  overlapChangeSummary: JatoMonthlyUpdateOverlapChangeSummary[];
  countryFreshnessSummary: JatoMonthlyUpdateCountryFreshnessSummary[];
  countryCoverageSummary: JatoMonthlyUpdateCountryCoverageSummary[];
  countrySalesReferenceLabel: string;
  countryMonthlySalesSummary: JatoMonthlyUpdateCountryMonthlySalesSummary[];
  countryMonthlySalesError?: string | null;
  timeAxisCheck: Record<string, unknown>;
  countryScopeSummary: Record<string, unknown>;
  refreshSummary?: JatoMonthlyUpdateRefreshSummary | null;
  candidateFingerprint?: string | null;
  approval?: JatoMonthlyUpdateReviewApproval | null;
  historicalReclassificationReport: JatoHistoricalReclassificationReport;
}

export interface JatoMonthlyUpdateCleanupResult {
  cleanedAt: string;
  triggeredBy: string;
  cleanupTier: "safe" | "cautious";
  activeBaselinePath: string | null;
  activePatchMonth: string | null;
  freedBytes: number;
  archivedBaselineCount: number;
  archivedBaselines: string[];
  archivedPatchDirCount: number;
  archivedPatchDirs: string[];
  removedUploadSessionDirCount: number;
  removedUploadSessionDirs: string[];
  removedJobUploadDirCount: number;
  removedJobUploadDirs: string[];
  deletedReviewDirCount: number;
  deletedReviewDirs: string[];
  deletedStagingDirCount: number;
  deletedStagingDirs: string[];
  deletedRefreshBackupDirCount: number;
  deletedRefreshBackupDirs: string[];
  deletedArchivedBaselineCount: number;
  deletedArchivedBaselines: string[];
  deletedArchivedPatchDirCount: number;
  deletedArchivedPatchDirs: string[];
}

export interface JatoMonthlyUpdateStorageMetric {
  key: string;
  label: string;
  bytes: number;
  fileCount: number;
  dirCount: number;
  paths: string[];
  cleanupTier: "safe" | "cautious" | "protected";
}

export interface JatoMonthlyUpdateMaintenanceStatus {
  checkedAt: string;
  activeBaselinePath: string | null;
  activeBaselineSource: string | null;
  latestPatchBatch: string | null;
  jobCount: number;
  uploadSessionCount: number;
  baselinePromotion: JatoMonthlyUpdateBaselinePromotionResult | null;
  trackedStorageBytes: number;
  storageMetrics: JatoMonthlyUpdateStorageMetric[];
}

export interface JatoMonthlyUpdateActivityUpload {
  uploadId: string;
  filename: string;
  status: JatoMonthlyUpdateUploadStatus;
  activity: "running" | "stalled" | "unknown" | "failed" | "finished" | "waiting";
  updatedAt: string | null;
  elapsedSeconds: number | null;
  jobId: string | null;
  message: string | null;
  canAbandon: boolean;
  canRetry: boolean;
}

export interface JatoMonthlyUpdateActivityRecheck {
  checkedAt: string;
  checkedBy: string;
  busy: boolean | null;
  busyJobs: string[];
  busyUploads: string[];
  baselineStatus: string;
  repairedUploads: string[];
  uploads: JatoMonthlyUpdateActivityUpload[];
  message: string | null;
}

export interface JatoMonthlyUpdateBaselinePromotionResult {
  operationId: string;
  status: "queued" | "running" | "success" | "failed";
  requestedAt: string | null;
  requestedBy: string | null;
  startedAt: string | null;
  finishedAt: string | null;
  error: string | null;
  failureDigest: JatoMonthlyUpdateFailureDigest | null;
  sourceActiveFingerprint: string | null;
  promotedAt: string | null;
  triggeredBy: string | null;
  sourceParquetPath: string | null;
  baselinePath: string | null;
  detectedLatestMonth: string | null;
  countryCount: number;
  rowCount: number;
  archivedBaselineCount: number;
  archivedBaselines: string[];
}

export type JatoMonthlyUpdateUploadStatus =
  | "pending"
  | "uploading"
  | "assembling"
  | "digesting"
  | "ready"
  | "invalid"
  | "consumed"
  | "abandoned"
  | "expired";

export type JatoMonthlyUpdateUploadRoute =
  | "swiss_regions"
  | "single_country"
  | "partial_country"
  | "full_batch";

export interface SwissRegionsPreview {
  id: string;
  filename: string;
  added: string[];
  replaced: string[];
}

export interface JatoMonthlyUpdateIngestIssue {
  code: string;
  message: string;
  countries: string[];
  fields: string[];
  sourceFeedback: string | null;
}

export type JatoCountryPlan = Record<string, JatoHistoricalReclassificationDecision | "skip">;

export interface JatoMonthlyUpdateIngestDigest {
  countrySources?: Record<string, string | null>;
  countryPlan?: JatoCountryPlan;
  schemaVersion: number;
  status: "ready" | "invalid";
  fileSha256: string;
  sizeBytes: number;
  sheetName: string | null;
  route: JatoMonthlyUpdateUploadRoute | null;
  candidateScope: string | null;
  countries: string[];
  countryLatestMonths: Record<string, string | null>;
  activeLatestMonths: Record<string, string | null>;
  latestMonth: string | null;
  dataRowCount: number;
  advancedCountries: string[];
  unchangedCountries: string[];
  regressedCountries: string[];
  activeDatasetVersion: string | null;
  blockers: JatoMonthlyUpdateIngestIssue[];
  warnings: JatoMonthlyUpdateIngestIssue[];
}

export interface JatoMonthlyUpdateFailureDigest {
  code: string;
  category: string;
  phase: string;
  retryable: boolean;
  message: string;
  sourceFeedback: string | null;
  technicalDetail: unknown;
  nextAction: string;
}

export interface JatoMonthlyUpdateUploadSession {
  uploadId: string;
  filename: string;
  sizeBytes: number;
  chunkSize: number;
  totalChunks: number;
  receivedChunkCount: number;
  receivedChunks: number[];
  chunkDigests: Record<string, string>;
  uploadedBytes: number;
  status: JatoMonthlyUpdateUploadStatus;
  createdAt: string | null;
  updatedAt: string | null;
  completedAt: string | null;
  assembledPath: string | null;
  resumeKey: string | null;
  fileSha256: string | null;
  triggeredBy: string | null;
  ingestDigest: JatoMonthlyUpdateIngestDigest | null;
  failureDigest: JatoMonthlyUpdateFailureDigest | null;
  consumedJobId: string | null;
  digestPid: number | null;
  digestLaunchedAt: string | null;
  digestAttempts: number;
}

export interface JatoMonthlyUpdateUploadProgress {
  uploadId?: string | null;
  stage: "initiating" | "verifying" | "resuming" | "uploading" | "retrying" | "assembling" | "digesting" | "invalid" | "choosing" | "creating_job" | "queued";
  uploadedBytes: number;
  totalBytes: number;
  uploadedChunks: number;
  totalChunks: number;
  chunkSize: number;
  detail?: string | null;
  ingestDigest?: JatoMonthlyUpdateIngestDigest | null;
  failureDigest?: JatoMonthlyUpdateFailureDigest | null;
}

export interface PublishCountryRegression {
  country: string;
  activeLatestMonth: string | null;
  candidateLatestMonth: string | null;
}

export interface PublishSalesDoublingSampleMonth {
  month: string;
  referenceSales: number | null;
  candidateSales: number | null;
  ratio: number;
}

export interface PublishSalesDoublingAnomaly {
  country: string;
  suspiciousMonthCount: number;
  sampleMonths: PublishSalesDoublingSampleMonth[];
  rolling12Ratio: number | null;
}

export interface PublishBlocker {
  blockerType:
    | "country_regression"
    | "sales_doubling"
    | "historical_sales_changed"
    | "historical_configuration_changed"
    | "historical_configuration_guard_unavailable"
    | "ambiguous_logical_country"
    | "stale_candidate"
    | "candidate_bundle_invalid"
    | "rollback_target_stale";
  message: string;
  sourceFeedback?: string | null;
  regressions?: PublishCountryRegression[];
  anomalies?: PublishSalesDoublingAnomaly[];
}

export interface DataManagementDatabaseStatus {
  enabled: boolean;
  connected: boolean;
  detail?: string | null;
}

export interface DataManagementMetric {
  label: string;
  value: string | number;
  tone?: string;
}

export interface DataManagementRecentItem {
  label: string;
  value: string | number;
  updatedAt?: string | null;
}

export interface DataManagementDomain {
  key: string;
  label: string;
  status: string;
  storage: string;
  updatedAt?: string | null;
  summary: string;
  metrics: DataManagementMetric[];
  recentItems: DataManagementRecentItem[];
}

export interface DataManagementFileItem {
  key: string;
  label: string;
  kind: string;
  path: string;
  exists: boolean;
  isDir: boolean;
  sizeBytes?: number | null;
  fileCount?: number | null;
  updatedAt?: string | null;
}

export interface DataManagementTableItem {
  key: string;
  label: string;
  domain: string;
  schema: string;
  table: string;
  rowCount: number;
  lastEventAt?: string | null;
  status: string;
}

export interface DataManagementActivityDay {
  date: string;
  count: number;
  level: number;
}

export interface DataManagementActivitySourceCount {
  label: string;
  count: number;
}

export interface DataManagementActivity {
  days: DataManagementActivityDay[];
  maxCount: number;
  totalCount: number;
  rangeStart: string;
  rangeEnd: string;
  sourceCounts: DataManagementActivitySourceCount[];
  databaseConnected: boolean;
}

export interface DataManagementAirflowService {
  service: string;
  state: string;
  status: string;
  health?: string | null;
  containerName?: string | null;
  publishedPorts: string[];
}

export interface DataManagementAirflowActions {
  canStart: boolean;
  canStop: boolean;
  canOpenUi: boolean;
}

export interface DataManagementAirflowStatus {
  available: boolean;
  mode: string;
  detail: string;
  uiUrl: string;
  running: boolean;
  runningServices: number;
  totalServices: number;
  updatedAt: string;
  services: DataManagementAirflowService[];
  actions: DataManagementAirflowActions;
}

export interface DataManagementAirflowActionResponse {
  action: string;
  detail: string;
  status: DataManagementAirflowStatus;
}

export interface DataManagementVocSyncResponse {
  root: string;
  countryCount: number;
  sourceRunCount: number;
  documentCount: number;
  errorCount: number;
}

export interface DataManagementOverviewResponse {
  generatedAt: string;
  database: DataManagementDatabaseStatus;
  domains: DataManagementDomain[];
  airflow: DataManagementAirflowStatus;
  fileInventory: DataManagementFileItem[];
  databaseTables: DataManagementTableItem[];
  activity: DataManagementActivity;
}

/* ---- RV Finance Dashboard ---- */
export interface RvFinanceVehicle {
  vehicle: string;
  msrp: number;
  down_pct: number;
  rv_pct: number;
  apr_pct: number;
  term: number;
}

export interface RvFinanceResult extends RvFinanceVehicle {
  down: number;
  principal: number;
  balloon: number;
  pv_rv: number;
  net_financed: number;
  monthly: number;
  total_payments: number;
}

export interface RvWaterfallStep {
  label: string;
  value: number;
  type?: string;
}

export interface RvSensitivityPoint {
  param: string;
  scenario: string;
  param_value: number;
  monthly: number;
  delta: number;
}

export interface RvSensitivitySummaryRow {
  param: string;
  low: number;
  base: number;
  high: number;
}

export interface RvContourMatrix {
  apr_values: number[];
  rv_values: number[];
  z: number[][];
}

export interface RvFinanceResponse {
  results: RvFinanceResult[];
  waterfall: RvWaterfallStep[];
  sensitivity: RvSensitivityPoint[];
  contour: RvContourMatrix;
  currency?: string;
  rate?: number;
  presets?: Record<string, Partial<RvFinanceVehicle>>;
}

/* ---- COC Match ---- */

export interface CocMatchFailureResult {
  stage: string;
  stageLabel: string;
  message: string;
  suggestion: string;
  retryable?: boolean;
  actionLabel?: string;
  excelFilename: string;
  archiveFilename: string;
  fileExt: string;
  country: string;
  month: string;
  failedAt: string;
}

export interface CocMatchJob {
  jobId: string;
  status: string;
  phase?: string | null;
  country: string;
  month: string;
  fileExt: string;
  excelFilename: string;
  archiveFilename: string;
  totalRows?: number;
  matchedCount?: number;
  missingCount?: number;
  extraFileCount?: number;
  pdfDownloadCount?: number;
  differenceType?: string | null;
  hasBidirectionalMismatch?: boolean;
  coverageRate?: number;
  previousRun?: { month: string; matched: number; total: number } | null;
  diffSummary?: { gained: number; lost: number; newEntries: number } | null;
  inputWarning?: string | null;
  triggeredBy: string;
  error?: string | null;
  failureResult?: CocMatchFailureResult | null;
  createdAt: string;
  startedAt?: string | null;
  finishedAt?: string | null;
}

export interface CocFillRecord {
  materialGroup: string;
  wvtaNo: string;
  cocNo: string;
  brand?: string | null;
  model?: string | null;
  powertrain?: string | null;
  version?: string | null;
  salesName?: string | null;
  validFrom?: string | null;
  validTo?: string | null;
  comments?: string | null;
  pageNumber: number;
  tableRowNumber: number;
}

export interface CocFillDecision {
  materialGroup: string;
  sheetName: string;
  rowNumber: number;
  status: "filled" | "skipped_existing" | "not_found" | "ambiguous" | "invalid_source" | string;
  candidateCount: number;
  reason: string;
  confidence: number;
  selectedRecord?: CocFillRecord | null;
  candidateRecords?: CocFillRecord[];
  writtenWvta?: string | null;
  writtenCoc?: string | null;
}

export interface CocFillPreviewGroup {
  sheetName: string;
  totalRows: number;
  filledCount: number;
  notFoundCount: number;
  ambiguousCount: number;
  skippedExistingCount: number;
  invalidSourceCount: number;
  statusCounts?: Record<string, number>;
  decisions: CocFillDecision[];
  previewLimit?: number;
  truncated?: boolean;
}

export interface CocFillJob {
  jobId: string;
  jobType: "fill" | string;
  status: string;
  phase: string;
  excelFilename: string;
  pdfFilename: string;
  overwriteExisting: boolean;
  conflictStrategy: string;
  includeResultSheet?: boolean;
  sheetNames?: string[];
  totalRows?: number | null;
  uniqueMaterialCount?: number | null;
  pdfRecordCount?: number | null;
  filledCount?: number | null;
  notFoundCount?: number | null;
  ambiguousCount?: number | null;
  skippedExistingCount?: number | null;
  invalidSourceCount?: number | null;
  sheetCount?: number | null;
  statusCounts?: Record<string, number>;
  decisions?: CocFillDecision[];
  previewGroups?: CocFillPreviewGroup[];
  outputFilename?: string | null;
  triggeredBy: string;
  error?: string | null;
  createdAt: string;
  startedAt?: string | null;
  finishedAt?: string | null;
}
