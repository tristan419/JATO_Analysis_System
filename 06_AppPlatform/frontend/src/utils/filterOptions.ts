import { createEmptySelections, FILTER_ORDER, type FilterKey, type FilterSelections } from "../dashboardFilters";
import { englishLabel } from "./englishLabel";
import { getJatoCountryByCode } from "./jatoCountries";
import { compactSearchText } from "./searchMatching";

export function parseDashboardSearch(query: string, options: Partial<FilterSelections>): FilterSelections {
  const selections = createEmptySelections();
  const tokens = query.split(/[,，;；\n]+/).map(token => token.trim()).filter(Boolean);
  if (!tokens.length) throw new Error("Enter at least one filter.");
  const matches = new Map<string, { key: FilterKey; value: string }>();
  // Prefer countries, segments, powertrains and brands over similarly named models.
  for (const key of ["country", "segment", "powertrain", "make", "model"] as const) {
    for (const value of options[key] ?? []) {
      for (const label of [value, englishLabel(value)]) {
        const normalized = compactSearchText(label);
        if (normalized && !matches.has(normalized)) matches.set(normalized, { key, value });
      }
    }
  }
  const unknown: string[] = [];
  for (const token of tokens) {
    const country = getJatoCountryByCode(token);
    const market = country && matches.get(compactSearchText(country.countryName));
    const match = market?.key === "country" ? market : matches.get(compactSearchText(token));
    if (!match) unknown.push(token);
    else if (!selections[match.key].includes(match.value)) selections[match.key].push(match.value);
  }
  if (unknown.length) throw new Error("Unknown filters: " + unknown.join(", "));
  return selections;
}

export interface FilterOptionsPayload {
  column: string;
  filters: Record<string, string[]>;
}

export const FILTER_OPTIONS_CACHE_TTL_MS = 30_000;

export function buildFilterOptionsCacheKey(payload: FilterOptionsPayload): string {
  const normalizedFilters = Object.entries(payload.filters)
    .filter(([column, values]) => Boolean(column) && values.length > 0)
    .map(([column, values]) => [
      column,
      Array.from(new Set(values.map((value) => value.trim()).filter(Boolean))).sort(),
    ] as const)
    .sort(([left], [right]) => left.localeCompare(right));

  return JSON.stringify({ column: payload.column, filters: normalizedFilters });
}

export function isAbortError(error: unknown): boolean {
  if (error instanceof DOMException) {
    return error.name === "AbortError";
  }

  if (error instanceof Error) {
    return error.name === "AbortError" || /\babort(?:ed)?\b/i.test(error.message);
  }

  if (typeof error === "object" && error !== null) {
    const name = "name" in error ? String(error.name ?? "") : "";
    const message = "message" in error ? String(error.message ?? "") : "";
    return name === "AbortError" || /\babort(?:ed)?\b/i.test(message);
  }

  if (typeof error === "string") {
    return /\babort(?:ed)?\b/i.test(error);
  }

  return false;
}

export function cloneFilterSelections(source: FilterSelections): FilterSelections {
  return FILTER_ORDER.reduce<FilterSelections>((next, { key }) => {
    next[key] = [...source[key]];
    return next;
  }, {
    country: [],
    body_type: [],
    segment: [],
    powertrain: [],
    origin: [],
    make: [],
    model: [],
    version: [],
  });
}

type FetchFilterOptions = (
  payload: FilterOptionsPayload,
  signal?: AbortSignal,
) => Promise<string[]>;

type FetchFilterOptionsBatch = (
  payloads: FilterOptionsPayload[],
  signal?: AbortSignal,
) => Promise<string[][]>;

// Direct brand/model selections may skip optional prerequisites, including on URL restore.
function continueToModel(key: FilterKey, selections: FilterSelections): boolean {
  if (selections[key].length) return false;
  if (key === "make") return selections.model.length > 0;
  return (key === "origin" || key === "powertrain") && !!(selections.make.length || selections.model.length);
}

function clearCascadedSelectionsAfter(
  selections: FilterSelections,
  optionsMap: Partial<Record<FilterKey, string[]>>,
  index: number,
): void {
  for (let remainder = index + 1; remainder < FILTER_ORDER.length; remainder += 1) {
    const remainderKey = FILTER_ORDER[remainder].key;
    selections[remainderKey] = [];
    optionsMap[remainderKey] = [];
  }
}

async function fetchSequentialCascadedOptions(
  resolved: Record<FilterKey, string | null>,
  sourceSelections: FilterSelections,
  startIndex: number,
  fetchOptions: FetchFilterOptions,
  signal?: AbortSignal,
): Promise<{
  optionsMap: Partial<Record<FilterKey, string[]>>;
  selections: FilterSelections;
}> {
  const selections = cloneFilterSelections(sourceSelections);
  const optionsMap: Partial<Record<FilterKey, string[]>> = {};

  const prefixFilters: Record<string, string[]> = {};
  for (let index = 0; index < startIndex; index += 1) {
    const key = FILTER_ORDER[index].key;
    const column = resolved[key];
    if (column && selections[key].length > 0) {
      prefixFilters[column] = selections[key];
    }
  }

  for (let index = startIndex; index < FILTER_ORDER.length; index += 1) {
    const key = FILTER_ORDER[index].key;
    const column = resolved[key];
    if (!column) {
      selections[key] = [];
      optionsMap[key] = [];
      continue;
    }

    const options = await fetchOptions({ column, filters: prefixFilters }, signal);
    optionsMap[key] = options;

    const validSelections = selections[key].filter((value) => options.includes(value));
    selections[key] = validSelections;

    if (continueToModel(key, sourceSelections)) continue;
    if (validSelections.length === 0) {
      clearCascadedSelectionsAfter(selections, optionsMap, index);
      break;
    }

    prefixFilters[column] = validSelections;
  }

  return { optionsMap, selections };
}

export async function fetchOnDemandCascadedOptions(
  resolved: Record<FilterKey, string | null>,
  sourceSelections: FilterSelections,
  startIndex: number,
  fetchOptions: FetchFilterOptions,
  signal?: AbortSignal,
  fetchOptionsBatch?: FetchFilterOptionsBatch,
): Promise<{
  optionsMap: Partial<Record<FilterKey, string[]>>;
  selections: FilterSelections;
}> {
  const selections = cloneFilterSelections(sourceSelections);
  const optionsMap: Partial<Record<FilterKey, string[]>> = {};

  if (startIndex >= FILTER_ORDER.length) {
    return { optionsMap, selections };
  }

  if (!fetchOptionsBatch) {
    return fetchSequentialCascadedOptions(
      resolved,
      sourceSelections,
      startIndex,
      fetchOptions,
      signal,
    );
  }

  const prefixFilters: Record<string, string[]> = {};
  for (let index = 0; index < startIndex; index += 1) {
    const key = FILTER_ORDER[index].key;
    const column = resolved[key];
    if (column && selections[key].length > 0) {
      prefixFilters[column] = selections[key];
    }
  }

  const requests: {
    column: string;
    index: number;
    key: FilterKey;
    payload: FilterOptionsPayload;
  }[] = [];

  for (let index = startIndex; index < FILTER_ORDER.length; index += 1) {
    const key = FILTER_ORDER[index].key;
    const column = resolved[key];
    if (!column) {
      selections[key] = [];
      optionsMap[key] = [];
      continue;
    }

    requests.push({
      column,
      index,
      key,
      payload: { column, filters: { ...prefixFilters } },
    });

    if (continueToModel(key, sourceSelections)) continue;
    if (selections[key].length === 0) {
      break;
    }

    prefixFilters[column] = selections[key];
  }

  if (requests.length === 0) {
    return { optionsMap, selections };
  }

  const optionSets = await fetchOptionsBatch(
    requests.map((request) => request.payload),
    signal,
  );

  for (let index = 0; index < requests.length; index += 1) {
    const request = requests[index];
    if (!request) continue;
    const options = optionSets[index] ?? [];
    const { key } = request;
    optionsMap[key] = options;

    const validSelections = selections[key].filter((value) => options.includes(value));
    selections[key] = validSelections;

    if (continueToModel(key, sourceSelections)) continue;
    if (validSelections.length === 0) {
      clearCascadedSelectionsAfter(selections, optionsMap, request.index);
      break;
    }
  }

  return { optionsMap, selections };
}
