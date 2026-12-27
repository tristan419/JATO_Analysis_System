import { describe, expect, it } from "vitest";
import { DEFAULT_EXPORT } from "../../components/ExportPanelHelpers";

import {
  applyGroupedTimeSeriesLabels,
  compareMonthlySales,
  comparisonRange,
  formatDashboardSummaryMetric,
  getDashboardLensSummary,
  isTimeSeriesShareGroupDimension,
  isDashboardBootstrapping,
} from "../../pages/dashboardHelpers";
import type { OverviewResponse } from "../../types";

const loadedOverview: OverviewResponse = {
  route: "raw",
  kpis: {
    totalRows: 1,
    countryCount: 1,
    brandCount: 1,
    modelCount: 1,
    versionCount: 1,
  },
  monthSeries: [],
  yearSeries: [],
};

describe("Dashboard 03 period comparison", () => {
  const months = [2025, 2026].flatMap(year => Array.from({ length: 12 }, (_, i) => ({
    time: year + "-" + String(i + 1).padStart(2, "0"), value: (year - 2024) * (i + 1),
  })));
  const range = { start: "2026-07", end: "2026-10" };

  it("aligns July–October with the same four months, excluding the rest of both years", () => {
    const data = compareMonthlySales(months, range, false, false);
    expect(data.periods[1].labels).toEqual(["2025-07", "2025-08", "2025-09", "2025-10"]);
    expect(data.periods[0]).toMatchObject({ values: [14, 16, 18, 20], value: 68 });
    expect(data.periods[1]).toMatchObject({ values: [7, 8, 9, 10], value: 34 });
    expect(data.delta).toBe(100);
    expect(comparisonRange(months, range, false)).toEqual(range);
  });

  it("uses the selected market's cutoff and starts each YTD in January", () => {
    expect(comparisonRange(months, null, true, "2026 Nov")).toEqual({ start: "2026-01", end: "2026-11" });
    const ytd = comparisonRange(months, range, true)!;
    expect(ytd).toEqual({ start: "2026-01", end: "2026-10" });
    const data = compareMonthlySales(months, ytd, true, false);
    expect(data.periods[0].values.slice(0, 3)).toEqual([2, 6, 12]);
    expect(data.periods.map(p => p.value)).toEqual([110, 55]);
  });

  it("aligns three intervals and retains the latest annual change if only the oldest is incomplete", () => {
    const history = months.slice(0, 12).map(p => ({ time: p.time.replace("2025", "2024"), value: 3 }));
    const complete = compareMonthlySales([...history, ...months], range, false, false, 3);
    expect(complete.periods.map(p => p.value)).toEqual([68, 34, 12]);
    const ytd = compareMonthlySales(months, comparisonRange(months, range, true)!, true, false, 3);
    expect(ytd.periods.map(p => p.value)).toEqual([110, 55, null]);
    expect(ytd.delta).toBe(100);
  });

  it("compares weighted shares in points and does not invent missing or zero baselines", () => {
    const points = months.map(p => ({
      ...p, series: "4x4", numerator: p.value, denominator: p.time.endsWith("01") ? 10 : 90,
    }));
    const result = compareMonthlySales(points, { start: "2026-01", end: "2026-02" }, true, true);
    expect(result.periods[0].values).toEqual([20, 6]);
    expect(result.delta).toBe(3);
    const missing = compareMonthlySales(months.filter(p => p.time !== "2025-08"), range, false, false);
    expect(missing.periods[1].values).toEqual([7, null, 9, 10]);
    expect(missing.delta).toBeNull();
    expect(compareMonthlySales(months.map(p => ({...p, value: 0})), range, false, false).delta).toBeNull();
  });
});

describe("dashboardHelpers bootstrapping helpers", () => {
  it("detects cold dashboard bootstrap only before filters are ready", () => {
    expect(isDashboardBootstrapping(false, true, null)).toBe(true);
    expect(isDashboardBootstrapping(true, true, null)).toBe(false);
    expect(isDashboardBootstrapping(false, false, null)).toBe(false);
    expect(isDashboardBootstrapping(false, true, loadedOverview)).toBe(false);
  });

  it("renders placeholders for summary metrics during bootstrap", () => {
    expect(formatDashboardSummaryMetric(0, true)).toBe("...");
    expect(formatDashboardSummaryMetric(12345, false)).toBe("12,345");
    expect(formatDashboardSummaryMetric(undefined, false)).toBe("0");
  });

  it("uses a loading summary for the implicit default lens during bootstrap", () => {
    expect(getDashboardLensSummary("Default powertrain lens", 0, true)).toBe(
      "Loading default powertrain lens...",
    );
    expect(getDashboardLensSummary("国家: Germany", 1, true)).toBe("国家: Germany");
    expect(getDashboardLensSummary("Default powertrain lens", 0, false)).toBe(
      "Default powertrain lens",
    );
  });

  it("identifies grouped share-only dimensions", () => {
    expect(isTimeSeriesShareGroupDimension("四驱占比")).toBe(true);
    expect(isTimeSeriesShareGroupDimension("Business/Private 占比")).toBe(true);
    expect(isTimeSeriesShareGroupDimension("Make")).toBe(false);
  });

  it("uses the reported percentage for labels and hover regardless of visible splits", () => {
    const traces = [43.6636, 65, 99].map(value => ({ type: "bar" as const, x: ["2023"], y: [value] }));
    const settings = { ...DEFAULT_EXPORT, decimalPlaces: 1, dataLabelMode: "percent" as const };
    for (const visible of [traces, traces.slice(0, 1)]) {
      const [first] = applyGroupedTimeSeriesLabels(visible, settings, true);
      expect(first).toMatchObject({ y: [43.6636], text: ["43.7%"], hovertemplate: "%{x}: %{y:.1f}%<extra>%{fullData.name}</extra>" });
    }
    expect(applyGroupedTimeSeriesLabels(traces, settings, false)[0]).toMatchObject({ text: ["21.0%"] });
  });
});
