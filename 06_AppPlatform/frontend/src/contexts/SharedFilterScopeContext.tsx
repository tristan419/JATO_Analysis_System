import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from "react";
import { useLocation, useNavigate } from "react-router-dom";

import { dashboardApi } from "../api/dashboard";
import { useAuth } from "./AuthContext";
import {
  DIM,
  FILTER_KEYS,
  FILTER_ORDER,
  buildSearchFromSelections,
  createEmptySelections,
  getDefaultPowertrainValues,
  hasSelections,
  readSelectionsFromSearch,
  resolve,
  type FilterKey,
  type FilterSelections,
} from "../dashboardFilters";
import type { OverviewResponse, TimeSeriesPoint } from "../types";
import { englishLabel } from "../utils/englishLabel";
import { getJatoCountryByCode } from "../utils/jatoCountries";
import { getCachedPageValue, setCachedPageValue } from "../utils/pageCache";
import {
  FILTER_OPTIONS_CACHE_TTL_MS,
  buildFilterOptionsCacheKey,
  fetchOnDemandCascadedOptions,
  parseDashboardSearch,
  isAbortError,
  type FilterOptionsPayload,
} from "../utils/filterOptions";

const SHARED_FILTER_SCOPE_CACHE_KEY = "shared-filter-scope";
const FILTER_SNAPSHOT_UNAVAILABLE_CACHE_KEY = "filter-snapshot-unavailable-until";
const PAGE_CACHE_TTL_MS = 30 * 60 * 1000;
export const FILTER_SNAPSHOT_FALLBACK_TIMEOUT_MS = 3_000;
export const FILTER_SNAPSHOT_INTL_FALLBACK_TIMEOUT_MS = 3_500;
export const FILTER_SNAPSHOT_UNAVAILABLE_TTL_MS = 60 * 1000;

export type ResolvedFilterColumns = Record<FilterKey, string | null>;

export const TOP_LEVEL_FILTER_KEYS = [
  "country",
  "body_type",
  "segment",
  "powertrain",
] as const satisfies readonly FilterKey[];
type TopLevelFilterKey = (typeof TOP_LEVEL_FILTER_KEYS)[number];

interface SharedFilterScopeCache {
  primaryCountry?: string;
  search: string;
  columns: string[];
  selections: FilterSelections;
  optionsMap: Partial<Record<FilterKey, string[]>>;
  overview: OverviewResponse | null;
  filteredRowCount: number | null;
  yearSeries: TimeSeriesPoint[];
  monthSeries: TimeSeriesPoint[];
  filtersReady: boolean;
  heroCollapsed: boolean;
  sidebarCollapsed: boolean;
}

export interface SharedFilterScopeValue {
  columns: string[];
  selections: FilterSelections;
  optionsMap: Partial<Record<FilterKey, string[]>>;
  overview: OverviewResponse | null;
  filteredRowCount: number | null;
  yearSeries: TimeSeriesPoint[];
  monthSeries: TimeSeriesPoint[];
  filtersReady: boolean;
  loading: boolean;
  optionsSyncPending: boolean;
  error: string;
  activeFilters: typeof FILTER_ORDER;
  activeFilterSummary: string;
  dashboardSearch: string;
  specificationHref: string;
  dashboardHref: string;
  heroCollapsed: boolean;
  sidebarCollapsed: boolean;
  setHeroCollapsed: React.Dispatch<React.SetStateAction<boolean>>;
  setSidebarCollapsed: React.Dispatch<React.SetStateAction<boolean>>;
  buildFilterPayload: () => Record<string, string[]>;
  filterPayloadStr: string;
  applySelections: (next: FilterSelections, dimKey: FilterKey) => Promise<void>;
  applyQuickSearch: (query: string) => Promise<void>;
  onFilterChange: (dimKey: FilterKey, newVals: string[]) => Promise<void>;
  resetFilters: () => void;
}

const SharedFilterScopeContext = createContext<SharedFilterScopeValue | null>(null);

export function shouldSyncDashboardSearchToLocation(pathname: string): boolean {
  return (
    pathname === "/"
    || pathname === "/dashboard"
    || pathname === "/specification"
    || pathname === "/data/spec-detail"
  );
}

export function createSharedSelections(
  source?: Record<string, string[]>,
): FilterSelections {
  const base = createEmptySelections();
  return {
    country: [...(source?.country ?? base.country)],
    body_type: [...(source?.body_type ?? base.body_type)],
    segment: [...(source?.segment ?? base.segment)],
    powertrain: [...(source?.powertrain ?? base.powertrain)],
    origin: [...(source?.origin ?? base.origin)],
    make: [...(source?.make ?? base.make)],
    model: [...(source?.model ?? base.model)],
    version: [...(source?.version ?? base.version)],
  };
}

export function resolveFilterColumns(columns: string[]): ResolvedFilterColumns {
  return FILTER_KEYS.reduce<ResolvedFilterColumns>(
    (resolved, key) => {
      resolved[key] = resolve(columns, DIM[key]);
      return resolved;
    },
    {
      country: null,
      body_type: null,
      segment: null,
      powertrain: null,
      origin: null,
      make: null,
      model: null,
      version: null,
    },
  );
}

export function buildFilterPayloadFromResolved(
  resolved: ResolvedFilterColumns,
  selections: FilterSelections,
): Record<string, string[]> {
  const payload: Record<string, string[]> = {};
  for (const { key } of FILTER_ORDER) {
    const column = resolved[key];
    const values = selections[key];
    if (column && values.length > 0) payload[column] = values;
  }
  return payload;
}

export function sanitizeTopLevelSelections(
  selections: FilterSelections,
  topLevelOptions: Partial<Record<FilterKey, string[]>>,
): FilterSelections {
  const next = createSharedSelections(selections);
  for (const key of TOP_LEVEL_FILTER_KEYS) {
    const available = topLevelOptions[key] ?? [];
    next[key] = next[key].filter((value) => available.includes(value));
  }
  return next;
}

function selectionCoversAllOptions(values: string[], options: string[]): boolean {
  if (values.length === 0) return true;
  if (options.length === 0) return false;
  const selected = new Set(values);
  if (selected.size !== options.length) return false;
  return options.every((option) => selected.has(option));
}

export function getInitialCascadeStartIndex(
  selections: FilterSelections,
  topLevelOptions: Partial<Record<FilterKey, string[]>>,
): number {
  const powertrainIndex = FILTER_ORDER.findIndex(({ key }) => key === "powertrain");
  if (powertrainIndex < 0) return 0;

  for (let index = 0; index < powertrainIndex; index += 1) {
    const key = FILTER_ORDER[index].key;
    if (!selectionCoversAllOptions(selections[key], topLevelOptions[key] ?? [])) {
      return powertrainIndex;
    }
  }

  return powertrainIndex + 1;
}

export function shouldDeferInitialCascadeOptions(
  selections: FilterSelections,
  startIndex: number,
): boolean {
  if (startIndex <= 0 || startIndex >= FILTER_ORDER.length) return false;
  return FILTER_ORDER.slice(startIndex).every(({ key }) => selections[key].length === 0);
}

function summarizeScopeValues(values: string[]): string {
  if (values.length === 0) return "-";
  if (values.length <= 2) return values.join(" · ");
  return `${values.slice(0, 2).join(" · ")} +${values.length - 2}`;
}

interface InitialFilterMetadata {
  columns: string[];
  resolvedColumns: ResolvedFilterColumns;
  topLevelOptions: Partial<Record<FilterKey, string[]>>;
}

function createSnapshotAbortController(parentSignal?: AbortSignal): {
  cleanup: () => void;
  controller: AbortController;
} {
  const controller = new AbortController();
  const timeout = window.setTimeout(() => {
    controller.abort();
  }, filterSnapshotFallbackTimeoutMs(window.location.hostname));
  const abortFromParent = () => controller.abort();
  parentSignal?.addEventListener("abort", abortFromParent, { once: true });
  return {
    cleanup: () => {
      window.clearTimeout(timeout);
      parentSignal?.removeEventListener("abort", abortFromParent);
    },
    controller,
  };
}

export function filterSnapshotFallbackTimeoutMs(hostname: string): number {
  return hostname === "intl.ojeur.cloud" || hostname.endsWith(".pages.dev")
    ? FILTER_SNAPSHOT_INTL_FALLBACK_TIMEOUT_MS
    : FILTER_SNAPSHOT_FALLBACK_TIMEOUT_MS;
}

export function isFilterSnapshotRecentlyUnavailable(now = Date.now()): boolean {
  try {
    const unavailableUntil = Number(sessionStorage.getItem(FILTER_SNAPSHOT_UNAVAILABLE_CACHE_KEY) ?? "");
    if (!Number.isFinite(unavailableUntil) || unavailableUntil <= now) {
      sessionStorage.removeItem(FILTER_SNAPSHOT_UNAVAILABLE_CACHE_KEY);
      return false;
    }
    return true;
  } catch {
    return false;
  }
}

export function markFilterSnapshotUnavailable(now = Date.now()): void {
  try {
    sessionStorage.setItem(
      FILTER_SNAPSHOT_UNAVAILABLE_CACHE_KEY,
      String(now + FILTER_SNAPSHOT_UNAVAILABLE_TTL_MS),
    );
  } catch {}
}

function clearFilterSnapshotUnavailable(): void {
  try {
    sessionStorage.removeItem(FILTER_SNAPSHOT_UNAVAILABLE_CACHE_KEY);
  } catch {}
}

export async function loadInitialFilterMetadata(
  loadFilterOptionsBatch: (
    payloads: FilterOptionsPayload[],
    signal?: AbortSignal,
  ) => Promise<string[][]>,
  signal?: AbortSignal,
): Promise<InitialFilterMetadata> {
  if (!isFilterSnapshotRecentlyUnavailable()) {
    try {
      const snapshotAbort = createSnapshotAbortController(signal);
      const snapshot = await dashboardApi.filterMetadataSnapshot({
        signal: snapshotAbort.controller.signal,
        priority: "high",
      }).finally(snapshotAbort.cleanup);
      if (signal?.aborted) {
        throw new DOMException("Aborted", "AbortError");
      }
      const columns = Array.isArray(snapshot.columns) ? snapshot.columns : [];
      if (columns.length > 0) {
        clearFilterSnapshotUnavailable();
        const resolvedColumns = resolveFilterColumns(columns);
        const snapshotOptionsByColumn = snapshot.options ?? {};
        const topLevelOptions: Partial<Record<FilterKey, string[]>> = {};
        const missedRequests: { key: TopLevelFilterKey; column: string }[] = [];
        for (const key of TOP_LEVEL_FILTER_KEYS) {
          const column = resolvedColumns[key];
          if (!column) continue;
          const snapshotOptions = snapshotOptionsByColumn[column];
          if (Array.isArray(snapshotOptions)) {
            topLevelOptions[key] = snapshotOptions;
          } else {
            missedRequests.push({ key, column });
          }
        }
        if (missedRequests.length > 0) {
          const missedOptionSets = await loadFilterOptionsBatch(
            missedRequests.map((item) => ({
              column: item.column,
              filters: {},
            })),
            signal,
          );
          missedRequests.forEach((item, index) => {
            topLevelOptions[item.key] = missedOptionSets[index] ?? [];
          });
        }
        return { columns, resolvedColumns, topLevelOptions };
      }
      markFilterSnapshotUnavailable();
    } catch (err) {
      if (isAbortError(err) && signal?.aborted) throw err;
      markFilterSnapshotUnavailable();
    }
  }

  const { items } = await dashboardApi.columns({ signal });
  const resolvedColumns = resolveFilterColumns(items);
  const topLevelOptions: Partial<Record<FilterKey, string[]>> = {};
  const topLevelRequests: { key: TopLevelFilterKey; column: string }[] = [];
  for (const key of TOP_LEVEL_FILTER_KEYS) {
    const column = resolvedColumns[key];
    if (column) {
      topLevelRequests.push({ key, column });
    }
  }
  const topLevelOptionSets = await loadFilterOptionsBatch(
    topLevelRequests.map((item) => ({
      column: item.column,
      filters: {},
    })),
    signal,
  );
  topLevelRequests.forEach((item, index) => {
    topLevelOptions[item.key] = topLevelOptionSets[index] ?? [];
  });
  return { columns: items, resolvedColumns, topLevelOptions };
}

function dashboardCountry(profile: ReturnType<typeof getJatoCountryByCode>, countries: string[]): string | undefined {
  return profile ? [profile.marketScanCountry, profile.countryName, profile.countryCode]
    .find(name => countries.includes(name)) : undefined;
}

export function SharedFilterScopeProvider({ children }: { children: ReactNode }) {
  const location = useLocation();
  const navigate = useNavigate();
  const { user } = useAuth();
  const profile = getJatoCountryByCode(user?.primaryCountry);
  const dashboard = location.pathname === "/" || location.pathname === "/dashboard";
  const currentSearch = location.search;
  const bootSearchRef = useRef(currentSearch);
  // Reading our own first cache write would cancel the still-pending option request.
  const [cachedScope] = useState<SharedFilterScopeCache | null>(() => {
    const cached = getCachedPageValue<SharedFilterScopeCache>(
      SHARED_FILTER_SCOPE_CACHE_KEY,
    );
    if (!cached?.overview || cached.primaryCountry !== profile?.countryCode) return null;
    if (currentSearch) return cached.search === currentSearch ? cached : null;
    const preferred = dashboard && dashboardCountry(profile, cached.optionsMap.country ?? []);
    const selected = cached.selections.country;
    return preferred && (selected.length !== 1 || selected[0] !== preferred) ? null : cached;
  });

  const [columns, setColumns] = useState<string[]>(() => cachedScope?.columns ?? []);
  const [selections, setSelections] = useState<FilterSelections>(() =>
    createSharedSelections(cachedScope?.selections),
  );
  const [optionsMap, setOptionsMap] = useState<
    Partial<Record<FilterKey, string[]>>
  >(() => cachedScope?.optionsMap ?? {});
  const [overview, setOverview] = useState<OverviewResponse | null>(
    () => cachedScope?.overview ?? null,
  );
  const [filteredRowCount, setFilteredRowCount] = useState<number | null>(
    () => cachedScope?.filteredRowCount ?? null,
  );
  const [yearSeries, setYearSeries] = useState<TimeSeriesPoint[]>(
    () => cachedScope?.yearSeries ?? [],
  );
  const [monthSeries, setMonthSeries] = useState<TimeSeriesPoint[]>(
    () => cachedScope?.monthSeries ?? [],
  );
  const [filtersReady, setFiltersReady] = useState(
    () => cachedScope?.filtersReady ?? false,
  );
  const [loading, setLoading] = useState(() => !cachedScope);
  const [optionsSyncPending, setOptionsSyncPending] = useState(false);
  const [error, setError] = useState("");
  const [heroCollapsed, setHeroCollapsed] = useState(
    () => cachedScope?.heroCollapsed ?? false,
  );
  const [sidebarCollapsed, setSidebarCollapsed] = useState(
    () => cachedScope?.sidebarCollapsed ?? window.innerWidth <= 768,
  );
  const bootDone = useRef(false);
  const bootCompleted = useRef(Boolean(cachedScope));
  const bootAttemptRef = useRef(0);
  const optionsCacheRef = useRef(
    new Map<string, { expiresAt: number; options: string[] }>(),
  );
  const syncOptionsAbortRef = useRef<AbortController | null>(null);
  const deferredOptionsAbortRef = useRef<AbortController | null>(null);
  const overviewAbortRef = useRef<AbortController | null>(null);
  const prevPayloadRef = useRef("");

  const res = useMemo<ResolvedFilterColumns>(
    () => resolveFilterColumns(columns),
    [columns],
  );
  const buildFilterPayload = useCallback(
    () => buildFilterPayloadFromResolved(res, selections),
    [res, selections],
  );
  const filterPayloadStr = useMemo(
    () => JSON.stringify(buildFilterPayload()),
    [buildFilterPayload],
  );
  const dashboardSearch = useMemo(
    () => buildSearchFromSelections(selections),
    [selections],
  );
  const activeFilters = useMemo(
    () => FILTER_ORDER.filter(({ key }) => (selections[key] ?? []).length > 0),
    [selections],
  );
  const activeFilterSummary = useMemo(() => {
    if (activeFilters.length === 0) return "Default powertrain lens";
    return activeFilters
      .map(({ key, label }) => `${label}: ${summarizeScopeValues((selections[key] ?? []).map(englishLabel))}`)
      .join(" · ");
  }, [activeFilters, selections]);

  const loadFilterOptionsBatch = useCallback(
    async (
      payloads: FilterOptionsPayload[],
      signal?: AbortSignal,
    ): Promise<string[][]> => {
      const now = Date.now();
      const resultByKey = new Map<string, string[]>();
      const missedPayloads: FilterOptionsPayload[] = [];

      for (const payload of payloads) {
        const cacheKey = buildFilterOptionsCacheKey(payload);
        const cached = optionsCacheRef.current.get(cacheKey);
        if (cached && cached.expiresAt > now) {
          resultByKey.set(cacheKey, cached.options);
          continue;
        }
        missedPayloads.push(payload);
      }

      if (missedPayloads.length > 0) {
        const response = await dashboardApi.filterOptionsBatch(missedPayloads, {
          signal,
          priority: signal && signal === deferredOptionsAbortRef.current?.signal ? "low" : "auto",
        });
        response.items.forEach((item, index) => {
          const payload = missedPayloads[index];
          if (!payload) return;
          const cacheKey = buildFilterOptionsCacheKey(payload);
          const options = item?.options ?? [];
          optionsCacheRef.current.set(cacheKey, {
            expiresAt: Date.now() + FILTER_OPTIONS_CACHE_TTL_MS,
            options,
          });
          resultByKey.set(cacheKey, options);
        });
      }

      return payloads.map((payload) => (
        resultByKey.get(buildFilterOptionsCacheKey(payload)) ?? []
      ));
    },
    [],
  );

  const loadFilterOptions = useCallback(
    async (
      payload: FilterOptionsPayload,
      signal?: AbortSignal,
    ): Promise<string[]> => {
      const [options] = await loadFilterOptionsBatch([payload], signal);
      return options ?? [];
    },
    [loadFilterOptionsBatch],
  );

  const loadOverview = useCallback(async (signal?: AbortSignal) => {
    setLoading(true);
    setError("");
    try {
      const overviewResponse = await dashboardApi.overview({
        filters: buildFilterPayload(),
        prefer_precomputed: true,
        top_n: 120,
      }, { signal, priority: "high" });
      if (signal?.aborted) return;
      setOverview(overviewResponse);
      setYearSeries(overviewResponse.yearSeries ?? []);
      setMonthSeries(overviewResponse.monthSeries ?? []);
      setFilteredRowCount(overviewResponse.kpis.totalRows);
    } catch (err) {
      if (!isAbortError(err)) setError((err as Error).message);
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }, [buildFilterPayload]);

  useEffect(() => {
    if (bootDone.current) return;
    bootDone.current = true;
    if (cachedScope) {
      bootCompleted.current = true;
      prevPayloadRef.current = JSON.stringify(
        buildFilterPayloadFromResolved(
          resolveFilterColumns(cachedScope.columns),
          cachedScope.selections,
        ),
      );
      return;
    }

    bootCompleted.current = false;
    const bootId = ++bootAttemptRef.current;
    let cancelled = false;
    const bootController = new AbortController();

    (async () => {
      setLoading(true);
      setError("");
      try {
        const {
          columns: items,
          resolvedColumns,
          topLevelOptions,
        } = await loadInitialFilterMetadata(
          loadFilterOptionsBatch,
          bootController.signal,
        );
        if (cancelled || bootId !== bootAttemptRef.current) return;

        const initialFromSearch = sanitizeTopLevelSelections(
          readSelectionsFromSearch(bootSearchRef.current),
          topLevelOptions,
        );
        const countries = topLevelOptions.country ?? [];
        const preferred = dashboard && dashboardCountry(profile, countries);
        const initialSelections = hasSelections(initialFromSearch)
          ? initialFromSearch
          : createSharedSelections({
              country: preferred ? [preferred] : countries,
              powertrain: getDefaultPowertrainValues(
                topLevelOptions.powertrain ?? [],
              ),
            });

        const cascadeStartIndex = getInitialCascadeStartIndex(initialSelections, topLevelOptions);
        if (shouldDeferInitialCascadeOptions(initialSelections, cascadeStartIndex)) {
          setColumns(items);
          setSelections(initialSelections);
          setOptionsMap(topLevelOptions);
          setFiltersReady(true);
          bootCompleted.current = true;
          setLoading(false);

          const deferredController = new AbortController();
          deferredOptionsAbortRef.current = deferredController;
          void fetchOnDemandCascadedOptions(
            resolvedColumns,
            initialSelections,
            cascadeStartIndex,
            loadFilterOptions,
            deferredController.signal,
            loadFilterOptionsBatch,
          ).then(({ optionsMap: cascadedOptions }) => {
            if (
              cancelled
              || bootId !== bootAttemptRef.current
              || deferredOptionsAbortRef.current !== deferredController
            ) return;
            setOptionsMap((previous) => ({ ...previous, ...cascadedOptions }));
          }).catch((err: unknown) => {
            if (!isAbortError(err)) setError((err as Error).message);
          }).finally(() => {
            if (deferredOptionsAbortRef.current === deferredController) {
              deferredOptionsAbortRef.current = null;
            }
          });
          return;
        }

        const {
          optionsMap: cascadedOptions,
          selections: syncedSelections,
        } = await fetchOnDemandCascadedOptions(
          resolvedColumns,
          initialSelections,
          cascadeStartIndex,
          loadFilterOptions,
          bootController.signal,
          loadFilterOptionsBatch,
        );
        if (cancelled || bootId !== bootAttemptRef.current) return;

        setColumns(items);
        setSelections(syncedSelections);
        setOptionsMap({ ...topLevelOptions, ...cascadedOptions });
        setFiltersReady(true);
        bootCompleted.current = true;
        setLoading(false);
      } catch (err) {
        if (!cancelled && !isAbortError(err)) setError((err as Error).message);
      } finally {
        if (!cancelled) setLoading(false);
      }
    })();

    return () => {
      cancelled = true;
      bootController.abort();
      deferredOptionsAbortRef.current?.abort();
      if (!bootCompleted.current) {
        bootDone.current = false;
      }
    };
  }, [cachedScope, loadFilterOptions, loadFilterOptionsBatch, profile, dashboard]);

  useEffect(() => {
    return () => {
        syncOptionsAbortRef.current?.abort();
        deferredOptionsAbortRef.current?.abort();
        overviewAbortRef.current?.abort();
    };
  }, []);

  useEffect(() => {
    if (!filtersReady || columns.length === 0) return;
    if (!shouldSyncDashboardSearchToLocation(location.pathname)) return;
    const nextSearch = dashboardSearch;
    if (nextSearch === location.search) return;
    navigate(`${location.pathname}${nextSearch}`, { replace: true });
  }, [columns.length, dashboardSearch, filtersReady, location.pathname, location.search, navigate]);

  useEffect(() => {
    if (!filtersReady || columns.length === 0 || optionsSyncPending) return;
    if (prevPayloadRef.current === filterPayloadStr) return;
    prevPayloadRef.current = filterPayloadStr;
    overviewAbortRef.current?.abort();
    const controller = new AbortController();
    overviewAbortRef.current = controller;
    void loadOverview(controller.signal).finally(() => {
      if (overviewAbortRef.current === controller) {
        overviewAbortRef.current = null;
      }
    });
  }, [columns.length, filterPayloadStr, filtersReady, loadOverview, optionsSyncPending]);

  const scopeCacheSnapshot = useMemo<SharedFilterScopeCache>(
    () => ({
      primaryCountry: profile?.countryCode,
      search: dashboardSearch,
      columns,
      selections,
      optionsMap,
      overview,
      filteredRowCount,
      yearSeries,
      monthSeries,
      filtersReady,
      heroCollapsed,
      sidebarCollapsed,
    }),
    [
      columns,
      dashboardSearch,
      profile,
      filteredRowCount,
      filtersReady,
      heroCollapsed,
      monthSeries,
      optionsMap,
      overview,
      selections,
      sidebarCollapsed,
      yearSeries,
    ],
  );
  useEffect(() => {
    // Restoring this snapshot skips both requests. Never pair new selections with
    // the previous overview, or persist a partially loaded list of options.
    if (!filtersReady || !overview || error || loading || optionsSyncPending) return;
    if (overviewAbortRef.current || deferredOptionsAbortRef.current) return;
    setCachedPageValue(
      SHARED_FILTER_SCOPE_CACHE_KEY,
      scopeCacheSnapshot,
      PAGE_CACHE_TTL_MS,
    );
  }, [error, filtersReady, loading, optionsSyncPending, overview, scopeCacheSnapshot]);

  const applySelections = useCallback(
    async (input: FilterSelections | string, dimKey: FilterKey) => {
      const index = FILTER_ORDER.findIndex((filter) => filter.key === dimKey);
      if (index === -1) return;

      const cascadeStartIndex = index < 3 ? 3 : index;
      // An unfinished search can fail validation. Keep the current overview
      // running until a valid filter change replaces it in the overview effect.
      if (typeof input !== "string") {
        overviewAbortRef.current?.abort();
        overviewAbortRef.current = null;
      }
      deferredOptionsAbortRef.current?.abort();
      deferredOptionsAbortRef.current = null;
      syncOptionsAbortRef.current?.abort();
      const controller = new AbortController();
      syncOptionsAbortRef.current = controller;

      setOptionsSyncPending(true);
      if (typeof input !== "string") setSelections(input);
      setError("");
      try {
        let next: FilterSelections;
        if (typeof input === "string") {
          const options = { ...optionsMap };
          const keys = (["powertrain", "make", "model"] as const).filter(key => res[key]);
          const lists = await loadFilterOptionsBatch(keys.map(key => ({ column: res[key]!, filters: {} })), controller.signal);
          if (controller.signal.aborted) return;
          keys.forEach((key, i) => { options[key] = lists[i]; });
          next = parseDashboardSearch(input, options);
        } else next = input;
        const {
          optionsMap: cascadedOptions,
          selections: syncedSelections,
        } = await fetchOnDemandCascadedOptions(
          res,
          next,
          cascadeStartIndex,
          loadFilterOptions,
          controller.signal,
          loadFilterOptionsBatch,
        );
        if (syncOptionsAbortRef.current !== controller) return;

        // A globally valid term with no local results must not widen the query.
        if (typeof input === "string") {
          for (const { key } of FILTER_ORDER) {
            if (next[key].length && cascadedOptions[key]) {
              cascadedOptions[key] = [...new Set([...next[key], ...cascadedOptions[key]])];
            }
          }
        }
        setSelections(typeof input === "string" ? next : syncedSelections);
        setOptionsMap((previous) => ({ ...previous, ...cascadedOptions }));
        setFiltersReady(true);
      } catch (err) {
        if (typeof input === "string" && !isAbortError(err)) throw err;
        if (!isAbortError(err)) setError((err as Error).message);
      } finally {
        if (syncOptionsAbortRef.current === controller) {
          syncOptionsAbortRef.current = null;
          setOptionsSyncPending(false);
        }
      }
    },
    [loadFilterOptions, loadFilterOptionsBatch, res, optionsMap],
  );

  const onFilterChange = useCallback(
    async (dimKey: FilterKey, newVals: string[]) => {
      const nextSelections: FilterSelections = {
        ...selections,
        [dimKey]: newVals,
      };
      await applySelections(nextSelections, dimKey);
    },
    [applySelections, selections],
  );

  const resetFilters = useCallback(() => {
    const defaults = getDefaultPowertrainValues(optionsMap.powertrain ?? []);
    const countries = optionsMap.country ?? [];
    const preferred = dashboard && dashboardCountry(profile, countries);
    const nextSelections = createSharedSelections({
      country: preferred ? [preferred] : countries,
      powertrain: defaults,
    });
    void applySelections(nextSelections, "powertrain");
  }, [applySelections, optionsMap.country, optionsMap.powertrain, dashboard, profile]);

  const value = useMemo<SharedFilterScopeValue>(
    () => ({
      columns,
      selections,
      optionsMap,
      overview,
      filteredRowCount,
      yearSeries,
      monthSeries,
      filtersReady,
      loading,
      optionsSyncPending,
      error,
      activeFilters,
      activeFilterSummary,
      dashboardSearch,
      specificationHref: `/specification${dashboardSearch}`,
      dashboardHref: dashboardSearch ? `/${dashboardSearch}` : "/",
      heroCollapsed,
      sidebarCollapsed,
      setHeroCollapsed,
      setSidebarCollapsed,
      buildFilterPayload,
      filterPayloadStr,
      applySelections,
      applyQuickSearch: query => applySelections(query, "powertrain"),
      onFilterChange,
      resetFilters,
    }),
    [
      activeFilterSummary,
      activeFilters,
      applySelections,
      buildFilterPayload,
      columns,
      dashboardSearch,
      error,
      filterPayloadStr,
      filteredRowCount,
      filtersReady,
      heroCollapsed,
      loading,
      monthSeries,
      onFilterChange,
      optionsMap,
      optionsSyncPending,
      overview,
      resetFilters,
      selections,
      sidebarCollapsed,
      yearSeries,
    ],
  );

  return (
    <SharedFilterScopeContext.Provider value={value}>
      {children}
    </SharedFilterScopeContext.Provider>
  );
}

export function useSharedFilterScope(): SharedFilterScopeValue {
  const context = useContext(SharedFilterScopeContext);
  if (!context) {
    throw new Error("useSharedFilterScope must be used within SharedFilterScopeProvider");
  }
  return context;
}

export function useSharedFilterScopeOptional(): SharedFilterScopeValue | null {
  return useContext(SharedFilterScopeContext);
}
