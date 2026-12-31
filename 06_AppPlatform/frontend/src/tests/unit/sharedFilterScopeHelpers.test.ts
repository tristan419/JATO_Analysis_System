// @vitest-environment jsdom

import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { createElement } from "react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";

import type * as SharedFilterScopeContextModule from "../../contexts/SharedFilterScopeContext";
import { fetchOnDemandCascadedOptions, parseDashboardSearch, type FilterOptionsPayload } from "../../utils/filterOptions";
import { filterOverlappingLabels } from "../../utils/bubbleSizing";
import { clearCachedPageValue } from "../../utils/pageCache";

const apiMock = vi.hoisted(() => ({
  columns: vi.fn(),
  filterMetadataSnapshot: vi.fn(),
  filterOptionsBatch: vi.fn(),
  overview: vi.fn(),
}));

vi.mock("../../api/dashboard", () => ({
  dashboardApi: apiMock,
}));

const profile = vi.hoisted(() => ({ primaryCountry: null as string | null }));
vi.mock("../../contexts/AuthContext", () => ({
  useAuth: () => ({ user: profile }),
}));

let FILTER_SNAPSHOT_FALLBACK_TIMEOUT_MS: typeof SharedFilterScopeContextModule.FILTER_SNAPSHOT_FALLBACK_TIMEOUT_MS;
let FILTER_SNAPSHOT_INTL_FALLBACK_TIMEOUT_MS: typeof SharedFilterScopeContextModule.FILTER_SNAPSHOT_INTL_FALLBACK_TIMEOUT_MS;
let SharedFilterScopeProvider: typeof SharedFilterScopeContextModule.SharedFilterScopeProvider;
let createSharedSelections: typeof SharedFilterScopeContextModule.createSharedSelections;
let filterSnapshotFallbackTimeoutMs: typeof SharedFilterScopeContextModule.filterSnapshotFallbackTimeoutMs;
let getInitialCascadeStartIndex: typeof SharedFilterScopeContextModule.getInitialCascadeStartIndex;
let isFilterSnapshotRecentlyUnavailable: typeof SharedFilterScopeContextModule.isFilterSnapshotRecentlyUnavailable;
let loadInitialFilterMetadata: typeof SharedFilterScopeContextModule.loadInitialFilterMetadata;
let shouldDeferInitialCascadeOptions: typeof SharedFilterScopeContextModule.shouldDeferInitialCascadeOptions;
let shouldSyncDashboardSearchToLocation: typeof SharedFilterScopeContextModule.shouldSyncDashboardSearchToLocation;
let useSharedFilterScope: typeof SharedFilterScopeContextModule.useSharedFilterScope;

beforeAll(async () => {
  const module = await import("../../contexts/SharedFilterScopeContext");
  ({
    FILTER_SNAPSHOT_FALLBACK_TIMEOUT_MS,
    FILTER_SNAPSHOT_INTL_FALLBACK_TIMEOUT_MS,
    SharedFilterScopeProvider,
    createSharedSelections,
    filterSnapshotFallbackTimeoutMs,
    getInitialCascadeStartIndex,
    isFilterSnapshotRecentlyUnavailable,
    loadInitialFilterMetadata,
    shouldDeferInitialCascadeOptions,
    shouldSyncDashboardSearchToLocation,
    useSharedFilterScope,
  } = module);
});

function SharedScopeProbe() {
  const location = useLocation();
  const scope = useSharedFilterScope();
  return createElement(
    "div",
    null,
    createElement("span", { "data-testid": "search" }, location.search),
    createElement("span", { "data-testid": "summary" }, scope.activeFilterSummary),
    createElement("span", { "data-testid": "ready" }, String(scope.filtersReady)),
    createElement("span", { "data-testid": "makes" }, scope.optionsMap.make?.join(",")),
    createElement("span", { "data-testid": "rows" }, scope.overview?.kpis.totalRows),
    createElement(
      "button",
      {
        onClick: () => {
          void scope.onFilterChange("country", ["德国"]);
        },
        type: "button",
      },
      "Germany",
    ),
  );
}

async function flushEffects(): Promise<void> {
  await act(async () => {
    for (let index = 0; index < 8; index += 1) {
      await Promise.resolve();
    }
  });
}

describe("shouldSyncDashboardSearchToLocation", () => {
  it("allows URL sync on dashboard routes that share the global filters", () => {
    expect(shouldSyncDashboardSearchToLocation("/")).toBe(true);
    expect(shouldSyncDashboardSearchToLocation("/dashboard")).toBe(true);
    expect(shouldSyncDashboardSearchToLocation("/specification")).toBe(true);
    expect(shouldSyncDashboardSearchToLocation("/data/spec-detail")).toBe(true);
  });

  it("prevents URL sync on self-managed routes like market scan and country copilot", () => {
    expect(shouldSyncDashboardSearchToLocation("/market-scan")).toBe(false);
    expect(shouldSyncDashboardSearchToLocation("/copilot")).toBe(false);
  });
});

describe("getInitialCascadeStartIndex", () => {
  it("skips the powertrain request when earlier filters use the full snapshot scope", () => {
    expect(getInitialCascadeStartIndex(createSharedSelections({
      country: ["丹麦", "德国"],
      powertrain: ["ICE", "BEV"],
    }), {
      country: ["丹麦", "德国"],
      body_type: ["SUV"],
      segment: ["C"],
      powertrain: ["ICE", "BEV"],
    })).toBe(4);
  });

  it("keeps powertrain validation when a URL narrows earlier filters", () => {
    expect(getInitialCascadeStartIndex(createSharedSelections({
      country: ["丹麦"],
      powertrain: ["ICE"],
    }), {
      country: ["丹麦", "德国"],
      powertrain: ["ICE", "BEV"],
    })).toBe(3);
  });
});

describe("shouldDeferInitialCascadeOptions", () => {
  it("defers lower-level option hydration when no lower selections need validation", () => {
    expect(shouldDeferInitialCascadeOptions(createSharedSelections({
      country: ["丹麦", "德国"],
      powertrain: ["ICE", "BEV"],
    }), 4)).toBe(true);
  });

  it("keeps foreground cascade when a lower-level URL selection needs validation", () => {
    expect(shouldDeferInitialCascadeOptions(createSharedSelections({
      country: ["丹麦"],
      powertrain: ["BEV"],
      make: ["Tesla"],
    }), 4)).toBe(false);
  });
});

it("keeps exact market, segment, fuel and brand groups and rejects unknown terms", () => {
  const options = {
    country: ["瑞典"], segment: ["SUV A0", "SUV A00", "Car A0", "SUV B", "Car B"],
    powertrain: ["PHEV", "BEV", "HEV"], make: ["VOLVO", "GEELY"], model: ["EX30"],
  };
  expect(parseDashboardSearch("sweden，suvA0，carA0，suvB，bev，hev，geely，volvo, Volvo", options))
    .toEqual(createSharedSelections({
      country: ["瑞典"], segment: ["SUV A0", "Car A0", "SUV B"],
      powertrain: ["BEV", "HEV"], make: ["GEELY", "VOLVO"],
    }));
  expect(() => parseDashboardSearch("sweden, fooo", options)).toThrow("fooo");
});

it("resolves country codes only for available markets and keeps the dataset keys", () => {
  const options = { country: ["瑞士", "瑞典", "Denmark"], powertrain: ["BEV"], make: ["VOLVO"], model: ["SE", "UT"] };
  expect(parseDashboardSearch("ch，CH, Switzerland, 瑞士, sE, dk, bev, Volvo, UT", options))
    .toEqual(createSharedSelections({
      country: ["瑞士", "瑞典", "Denmark"], powertrain: ["BEV"], make: ["VOLVO"], model: ["UT"],
    }));
  expect(() => parseDashboardSearch("de, chh", options)).toThrow("Unknown filters: de, chh");
  expect(parseDashboardSearch("SE", { model: ["SE"] }).model).toEqual(["SE"]);
});

it("keeps the higher priority version label and breaks ties by sales", () => {
  const point = { x: 4233, y: 42900, priority: 2 };
  expect(filterOverlappingLabels([
    { ...point, key: "Twin", sales: 1 }, { ...point, key: "Ultra", sales: 41 },
    { ...point, key: "Core", y: 34900, sales: 121 },
  ], 1, 8000)).toEqual(new Set(["Twin"]));
});

describe("fetchOnDemandCascadedOptions", () => {
  const resolved = {
    country: "国家",
    body_type: "Body type",
    segment: "细分市场",
    powertrain: "动总规整",
    origin: "车系",
    make: "Make",
    model: "Model",
    version: "Version name",
  };

  it("keeps brands and direct models when origin or powertrain is not specified", async () => {
    const options: Record<string, string[]> = { Make: ["VOLVO", "AION"], Model: ["UT", "EX30"] };
    for (const make of [[], ["VOLVO", "AION"]]) {
      const selection = createSharedSelections({ make, model: ["UT", "EX30"] });
      const result = await fetchOnDemandCascadedOptions(resolved, selection, 3, vi.fn(), undefined,
        async items => items.map(item => options[item.column] ?? []));
      expect(result.selections).toEqual(selection);
    }
  });

  it("uses one batch request for the active cascade chain", async () => {
    const fetchOptions = vi.fn();
    const fetchOptionsBatch = vi.fn(async (items: FilterOptionsPayload[]) => (
      items.map((item) => (
        item.column === "动总规整" ? ["BEV", "ICE"]
          : item.column === "车系" ? ["欧洲"]
            : item.column === "Make" ? ["Tesla"]
              : item.column === "Model" ? ["Model Y"]
                : item.column === "Version name" ? ["Long Range"]
                  : []
      ))
    ));

    const result = await fetchOnDemandCascadedOptions(
      resolved,
      createSharedSelections({
        country: ["丹麦"],
        powertrain: ["BEV"],
        origin: ["欧洲"],
        make: ["Tesla"],
        model: ["Model Y"],
      }),
      3,
      fetchOptions,
      undefined,
      fetchOptionsBatch,
    );

    expect(fetchOptions).not.toHaveBeenCalled();
    expect(fetchOptionsBatch).toHaveBeenCalledTimes(1);
    expect(fetchOptionsBatch.mock.calls[0]?.[0]).toEqual([
      { column: "动总规整", filters: { 国家: ["丹麦"] } },
      { column: "车系", filters: { 国家: ["丹麦"], 动总规整: ["BEV"] } },
      { column: "Make", filters: { 国家: ["丹麦"], 动总规整: ["BEV"], 车系: ["欧洲"] } },
      { column: "Model", filters: { 国家: ["丹麦"], 动总规整: ["BEV"], 车系: ["欧洲"], Make: ["Tesla"] } },
      { column: "Version name", filters: { 国家: ["丹麦"], 动总规整: ["BEV"], 车系: ["欧洲"], Make: ["Tesla"], Model: ["Model Y"] } },
    ]);
    expect(result.selections.powertrain).toEqual(["BEV"]);
    expect(result.selections.origin).toEqual(["欧洲"]);
    expect(result.selections.make).toEqual(["Tesla"]);
    expect(result.optionsMap.version).toEqual(["Long Range"]);
  });

  it("clears downstream selections when an upstream value is no longer valid", async () => {
    const fetchOptions = vi.fn();
    const fetchOptionsBatch = vi.fn(async (items: FilterOptionsPayload[]) => (
      items.map((item) => (
        item.column === "动总规整" ? ["BEV"]
          : item.column === "车系" ? ["欧洲"]
            : item.column === "Make" ? ["Tesla"]
              : []
      ))
    ));

    const result = await fetchOnDemandCascadedOptions(
      resolved,
      createSharedSelections({
        country: ["丹麦"],
        powertrain: ["MISSING"],
        origin: ["欧洲"],
        make: ["Tesla"],
      }),
      3,
      fetchOptions,
      undefined,
      fetchOptionsBatch,
    );

    expect(fetchOptions).not.toHaveBeenCalled();
    expect(fetchOptionsBatch).toHaveBeenCalledTimes(1);
    expect(result.selections.powertrain).toEqual([]);
    expect(result.selections.origin).toEqual([]);
    expect(result.selections.make).toEqual([]);
    expect(result.optionsMap.origin).toEqual([]);
  });
});

describe("filterSnapshotFallbackTimeoutMs", () => {
  it("uses a longer snapshot timeout on intl edge hosts", () => {
    expect(filterSnapshotFallbackTimeoutMs("www.ojeur.cloud")).toBe(FILTER_SNAPSHOT_FALLBACK_TIMEOUT_MS);
    expect(filterSnapshotFallbackTimeoutMs("intl.ojeur.cloud")).toBe(FILTER_SNAPSHOT_INTL_FALLBACK_TIMEOUT_MS);
    expect(filterSnapshotFallbackTimeoutMs("preview.jato-intl-frontend.pages.dev")).toBe(FILTER_SNAPSHOT_INTL_FALLBACK_TIMEOUT_MS);
  });
});

describe("SharedFilterScopeProvider boot", () => {
  beforeEach(() => {
    profile.primaryCountry = null;
    localStorage.clear();
    sessionStorage.clear();
    clearCachedPageValue("shared-filter-scope");
    apiMock.filterMetadataSnapshot.mockResolvedValue({
      columns: ["国家", "Body type", "细分市场", "动总规整", "Make", "Model", "Version name"],
      options: {
        国家: ["丹麦"],
        "Body type": ["SUV"],
        细分市场: ["C"],
        动总规整: ["ICE", "BEV"],
      },
    });
    apiMock.filterOptionsBatch.mockImplementation((items: { column: string }[]) => {
      return Promise.resolve({
        items: items.map((item) => ({
          column: item.column,
          options: item.column === "动总规整" ? ["ICE", "BEV"] : [],
        })),
      });
    });
    apiMock.columns.mockResolvedValue({
      items: ["国家", "Body type", "细分市场", "动总规整", "Make", "Model", "Version name"],
    });
    apiMock.overview.mockResolvedValue({
      kpis: {
        totalRows: 12,
        brandCount: 2,
        modelCount: 3,
        versionCount: 4,
        cumulativeSales: 1200,
      },
      yearSeries: [{ time: "2025", value: 1200 }],
      monthSeries: [{ time: "2025-01", value: 100 }],
    });
  });

  afterEach(() => {
    cleanup();
    sessionStorage.clear();
    vi.useRealTimers();
    vi.clearAllMocks();
  });

  it.each([
    ["/", "CH", ["瑞士"]],
    ["/dashboard", "CH", ["瑞士"]],
    ["/dashboard", "DE", ["德国"]],
    ["/dashboard?country=德国", "CH", ["德国"]],
    ["/dashboard", "SE", ["瑞士", "德国"]],
    ["/dashboard", null, ["瑞士", "德国"]],
    ["/specification", "CH", ["瑞士", "德国"]],
  ] as const)("resolves the first overview at %s for %s", async (entry, country, expected) => {
    profile.primaryCountry = country;
    apiMock.filterMetadataSnapshot.mockResolvedValueOnce({
      columns: ["国家", "动总规整", "Make"],
      options: { 国家: ["瑞士", "德国"], 动总规整: ["ICE", "BEV"] },
    });
    render(createElement(MemoryRouter, { initialEntries: [entry] },
      createElement(SharedFilterScopeProvider, { children: createElement(SharedScopeProbe) })));
    await waitFor(() => expect(apiMock.overview).toHaveBeenCalledTimes(1));
    expect(apiMock.overview.mock.calls[0][0].filters.国家).toEqual(expected);
  });

  it("opens a fresh Dashboard on the primary market even after viewing a different market", async () => {
    profile.primaryCountry = "DE";
    apiMock.filterMetadataSnapshot.mockResolvedValue({
      columns: ["国家", "动总规整", "Make"],
      options: { 国家: ["瑞士", "德国"], 动总规整: ["ICE", "BEV"] },
    });
    const open = (entry: string) => render(createElement(MemoryRouter, { initialEntries: [entry] },
      createElement(SharedFilterScopeProvider, { children: createElement(SharedScopeProbe) })));
    const first = open("/dashboard?country=瑞士");
    await flushEffects();
    expect(apiMock.overview.mock.calls[0][0].filters.国家).toEqual(["瑞士"]);
    first.unmount();
    open("/dashboard");
    await flushEffects();
    expect(apiMock.overview.mock.calls.at(-1)?.[0].filters.国家).toEqual(["德国"]);
  });

  it("keeps the overview request after boot syncs filters into the URL", async () => {
    let finishOptions!: () => void;
    apiMock.filterOptionsBatch.mockImplementationOnce(() => new Promise(resolve => {
      finishOptions = () => resolve({ items: [{ column: "Make", options: ["Volvo"] }] });
    }));
    render(
      createElement(
        MemoryRouter,
        { initialEntries: ["/dashboard"] },
        createElement(
          Routes,
          null,
          createElement(Route, {
            path: "/dashboard",
            element: createElement(
              SharedFilterScopeProvider,
              null,
              createElement(SharedScopeProbe),
            ),
          }),
        ),
      ),
    );

    await flushEffects();

    expect(apiMock.filterMetadataSnapshot).toHaveBeenCalledTimes(1);
    expect(screen.getByTestId("ready").textContent).toBe("true");
    expect(screen.getByTestId("search").textContent).toContain("country=");
    expect(screen.getByTestId("summary").textContent).toContain("Country: Denmark");

    await waitFor(() => expect(apiMock.overview).toHaveBeenCalledTimes(1));
    expect(apiMock.filterOptionsBatch).toHaveBeenCalledTimes(1);
    expect(apiMock.filterOptionsBatch.mock.calls[0]?.[0]).toEqual([
      expect.objectContaining({ column: "Make" }),
    ]);
    expect(apiMock.filterOptionsBatch.mock.calls[0]?.[1].signal.aborted).toBe(false);
    expect(apiMock.filterOptionsBatch.mock.calls[0]?.[1].priority).toBe("low");
    await act(async () => finishOptions());
    expect(screen.getByTestId("makes").textContent).toBe("Volvo");
    expect(apiMock.overview).toHaveBeenCalledWith({
      filters: {
        国家: ["丹麦"],
        动总规整: ["ICE", "BEV"],
      },
      prefer_precomputed: true,
      top_n: 120,
    }, expect.objectContaining({ signal: expect.any(AbortSignal), priority: "high" }));
  });

  it.each(["overview", "options"])("retries an interrupted %s on return, then reuses the complete view", async (pending) => {
    const open = () => render(createElement(
      MemoryRouter,
      { initialEntries: ["/dashboard"] },
      createElement(SharedFilterScopeProvider, { children: createElement(SharedScopeProbe) }),
    ));
    const request = pending === "overview" ? apiMock.overview : apiMock.filterOptionsBatch;
    request.mockImplementationOnce(() => new Promise(() => {}));
    const first = open();
    await flushEffects();
    expect(request).toHaveBeenCalledTimes(1);
    first.unmount();

    const second = open();
    await flushEffects();
    expect(screen.getByTestId("rows").textContent).toBe("12");
    expect(request).toHaveBeenCalledTimes(2);
    second.unmount();

    open();
    await flushEffects();
    expect(screen.getByTestId("rows").textContent).toBe("12");
    expect(request).toHaveBeenCalledTimes(2);
  });

  it("aborts the in-flight overview request before syncing a new filter selection", async () => {
    apiMock.filterMetadataSnapshot.mockResolvedValue({
      columns: ["国家", "Body type", "细分市场", "动总规整", "Make", "Model", "Version name"],
      options: {
        国家: ["丹麦", "德国"],
        "Body type": ["SUV"],
        细分市场: ["C"],
        动总规整: ["ICE", "BEV"],
      },
    });
    apiMock.filterOptionsBatch.mockImplementationOnce((_items: FilterOptionsPayload[], init: RequestInit) =>
      new Promise((_resolve, reject) => {
        init.signal?.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")), { once: true });
      }));
    const overviewSignals: AbortSignal[] = [];
    apiMock.overview.mockImplementation((_payload: unknown, init?: RequestInit) => {
      if (init?.signal) overviewSignals.push(init.signal);
      return new Promise((_resolve, reject) => {
        init?.signal?.addEventListener("abort", () => {
          reject(new DOMException("Aborted", "AbortError"));
        }, { once: true });
      });
    });

    render(
      createElement(
        MemoryRouter,
        { initialEntries: ["/dashboard"] },
        createElement(
          Routes,
          null,
          createElement(Route, {
            path: "/dashboard",
            element: createElement(
              SharedFilterScopeProvider,
              null,
              createElement(SharedScopeProbe),
            ),
          }),
        ),
      ),
    );

    await waitFor(() => expect(apiMock.overview).toHaveBeenCalledTimes(1));
    expect(overviewSignals[0]?.aborted).toBe(false);
    const optionsSignal = apiMock.filterOptionsBatch.mock.calls[0]?.[1].signal;
    expect(optionsSignal.aborted).toBe(false);

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Germany" }));
      await Promise.resolve();
    });

    expect(overviewSignals[0]?.aborted).toBe(true);
    expect(optionsSignal.aborted).toBe(true);
  });

  it("falls back to columns when the filter snapshot is too slow", async () => {
    vi.useFakeTimers();
    apiMock.filterMetadataSnapshot.mockImplementation((init?: RequestInit) => (
      new Promise((_resolve, reject) => {
        init?.signal?.addEventListener("abort", () => {
          reject(new DOMException("Aborted", "AbortError"));
        }, { once: true });
      })
    ));
    const loadBatch = vi.fn(async (items: FilterOptionsPayload[]) => (
      items.map((item) => (
        item.column === "国家" ? ["丹麦"]
          : item.column === "Body type" ? ["SUV"]
            : item.column === "细分市场" ? ["C"]
              : item.column === "动总规整" ? ["ICE", "BEV"]
                : []
      ))
    ));

    const metadataPromise = loadInitialFilterMetadata(loadBatch);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(FILTER_SNAPSHOT_FALLBACK_TIMEOUT_MS + 1);
    });

    await expect(metadataPromise).resolves.toMatchObject({
      columns: ["国家", "Body type", "细分市场", "动总规整", "Make", "Model", "Version name"],
      topLevelOptions: {
        country: ["丹麦"],
        body_type: ["SUV"],
        segment: ["C"],
        powertrain: ["ICE", "BEV"],
      },
    });
    expect(apiMock.columns).toHaveBeenCalledTimes(1);
    expect(loadBatch).toHaveBeenCalledTimes(1);
    expect(isFilterSnapshotRecentlyUnavailable()).toBe(true);

    apiMock.filterMetadataSnapshot.mockClear();
    apiMock.columns.mockClear();
    loadBatch.mockClear();

    await expect(loadInitialFilterMetadata(loadBatch)).resolves.toMatchObject({
      columns: ["国家", "Body type", "细分市场", "动总规整", "Make", "Model", "Version name"],
    });
    expect(apiMock.filterMetadataSnapshot).not.toHaveBeenCalled();
    expect(apiMock.columns).toHaveBeenCalledTimes(1);
    expect(loadBatch).toHaveBeenCalledTimes(1);
    vi.useRealTimers();
  });
});
