// @vitest-environment jsdom

import { fireEvent, render } from "@testing-library/react";
import { renderToStaticMarkup } from "react-dom/server";
import { MemoryRouter } from "react-router-dom";
import { describe, expect, it, vi } from "vitest";

import { SlideFitSummary } from "../../components/SlideFitSummary";
import { SlideLayoutEditor } from "../../components/SlideLayoutEditor";
import { DEFAULT_SLIDE_LAYOUT } from "../../utils/slideLayout";
import { DEFAULT_EXPORT } from "../../components/ExportPanelHelpers";
import { DrilldownSection } from "../../pages/MarketScanPage";
import { MarketModelRankingPage } from "../../pages/MarketModelRankingPage";
import { MarketBrandRankingPage } from "../../pages/MarketBrandRankingPage";
import { RankingTrendPopover } from "../../components/RankingTrendDrawer";
import { api } from "../../api/client";
import type { MarketScanDrilldownPage } from "../../types";

vi.mock("../../contexts/AuthContext", () => ({ useAuth: () => ({ user: null }) }));

vi.mock("../../components/LazyPlotlyChart", () => ({
  LazyPlotlyChart: ({ data, onClick }: {
    data: unknown;
    onClick?: (event: { points: { y: string }[] }) => void;
  }) => (
    <div onClick={() => onClick?.({ points: [{ y: "Range model" }] })}>{JSON.stringify(data)}</div>
  ),
  preloadPlotlyChartRuntime: async () => undefined,
}));

it.each([MarketBrandRankingPage, MarketModelRankingPage])("starts %s with a segment, not the ranking dimension", Page => {
  const request = vi.spyOn(api, "marketScanDeck").mockImplementation(() => new Promise(() => {}));
  try {
    for (const [path, segment] of [["/", "SUV A0"], ["/?drilldownSegments=SUV%20B", "SUV B"]]) {
      request.mockClear();
      const view = render(<MemoryRouter initialEntries={[path]}><Page /></MemoryRouter>);
      expect(request).toHaveBeenCalledTimes(1);
      expect(request.mock.calls[0][0]).toMatchObject({ view: "drilldown", drilldown_segments: [segment] });
      view.unmount();
    }
  } finally {
    request.mockRestore();
  }
});

it("overlays and clears same-ranking lines without querying again", async () => {
  const request = vi.spyOn(api, "rankingTrend").mockResolvedValue({
    entityType: "model", brand: "", model: "Elroq",
    context: { country: "CH", sourceTable: "monthly_model_ranking", filtersApplied: true },
    summary: { currentMonthSales: 340, ytdSales: 761, marketShare: 0.052, rankChange: 0 },
    trend: [],
    comparison: {
      months: ["2026-02", "2026-03"],
      series: [
        { name: "Elroq", sales: [100, 340] }, { name: "Enyaq", sales: [0, 289] },
        { name: "iX3", sales: [null, 180] },
      ],
    },
  });
  const view = render(<RankingTrendPopover open model="Elroq" country="CH" panelFuel="BEV"
    sourceTable="monthly_model_ranking" peers={["Elroq", "Enyaq", "iX3"]} onClose={vi.fn()} />);
  try {
    const chart = () => view.container.querySelector(".ranking-popover-chart")?.textContent;
    fireEvent.click(await view.findByRole("button", { name: /Enyaq/ }));
    fireEvent.click(view.getByRole("button", { name: /iX3/ }));
    expect(chart()).toContain('"y":[0,289]');
    expect(chart()).toContain('"y":[null,180]');
    const rows = () => [...view.container.querySelectorAll(".ranking-pace tbody tr")].map(row =>
      [...row.querySelectorAll("td")].map(cell => cell.textContent));
    expect(rows()).toEqual([
      ["2026-02", "2 / 2", "220"],
      ["2026-03", "1 / 2", "289"],
      ["2026-03", "1 / 1", "180"],
    ]);
    fireEvent.click(view.getByRole("button", { name: /Enyaq/ }));
    expect(chart()).not.toContain("Enyaq");
    expect(JSON.parse(chart() ?? "[]")).toContainEqual(expect.objectContaining({
      name: "iX3", line: expect.objectContaining({ color: "#f59e0b" }), marker: expect.objectContaining({ color: "#f59e0b" }),
    }));
    expect(view.getByRole("button", { name: /iX3/ }).style.color).toBe("rgb(245, 158, 11)");
    expect(view.container.querySelector<HTMLElement>(".ranking-pace tbody tr:last-child th span")?.style.color).toBe("rgb(245, 158, 11)");
    fireEvent.click(view.getByText("Clear comparison"));
    expect(rows()).toHaveLength(1);
    expect(chart()).toContain("Elroq");
    expect(chart()).not.toContain("iX3");
    expect(request).toHaveBeenCalledTimes(1);
  } finally {
    view.unmount();
    request.mockRestore();
  }
});

describe("DrilldownSection active window", () => {
  const page: MarketScanDrilldownPage = {
    segment: "SUV", segmentLabel: "SUV", title: "SUV", summaryText: "",
    monthTotalRanking: { title: "Monthly", items: [] },
    totalRanking: { title: "YTD", items: [] },
    rolling12TotalRanking: { title: "Rolling", items: [] },
    monthFuelTrend: { items: [] }, ytdFuelTrend: { items: [] },
    rolling12FuelTrend: { items: [] },
    customRangeTotalRanking: { title: "Custom Range Ranking", items: [{
      rank: 1, model: "Range model", volume: 100, sharePct: 1,
      shareDisplay: "100%", barPct: 1,
      yoy: { value: null, display: "—", tone: "neutral" },
    }] },
    customRangeFuelTrend: { items: [{ label: "26.08", totalVolume: 100, fuelMix: { BEV: 100 } }] },
    fuelPanels: [],
  };
  function markup(activePage: MarketScanDrilldownPage, customRangeActive: boolean) {
    return renderToStaticMarkup(<DrilldownSection
      page={activePage} fuelOrder={["BEV"]} salesMode="month"
      customRangeActive={customRangeActive} showDataLabels={false} exportSettings={DEFAULT_EXPORT}
    />);
  }
  it("renders populated custom range even when latest monthly ranking is empty", () => {
    const result = markup(page, true);
    expect(result).toContain("Custom Range Ranking");
    expect(result).toContain("Range model");
    expect(result).toContain("Custom Range Monthly Fuel Trend");
  });
  it.each(["ytd", "rolling12"] as const)("renders %s without a monthly ranking", (salesMode) => {
    const activePage = {
      ...page,
      totalRanking: page.customRangeTotalRanking!,
      rolling12TotalRanking: page.customRangeTotalRanking!,
    };
    expect(renderToStaticMarkup(<DrilldownSection
      page={activePage} fuelOrder={["BEV"]} salesMode={salesMode}
      showDataLabels={false} exportSettings={DEFAULT_EXPORT}
    />)).toContain("Range model");
  });
  it("shows an explicit empty state for an empty active monthly window", () => {
    expect(markup(page, false)).toContain("No ranking data for this period and selection");
    expect(markup(page, false)).not.toContain("Range model");
  });
  it("opens the plotted model or the focused fuel row with its original scope", () => {
    const onModelClick = vi.fn();
    const panel = {
      fuelType: "BEV", monthTitle: "Month", ytdTitle: "YTD", rolling12Title: "R12",
      monthRanking: [], ytdRanking: [], rolling12Ranking: [],
      customRangeRanking: page.customRangeTotalRanking!.items,
    };
    const { container, getAllByRole, unmount } = render(<DrilldownSection
      page={{ ...page, fuelPanels: [panel], originFuelPanels: [
        { origin: "China", originLabel: "中系", fuelPanels: [panel] },
      ] }}
      fuelOrder={["BEV"]} salesMode="month" customRangeActive showDataLabels
      exportSettings={DEFAULT_EXPORT} onModelClick={onModelClick}
    />);
    const [regular, china] = getAllByRole("button", { name: /Range model/ });
    fireEvent.mouseOver(regular);
    expect(onModelClick).not.toHaveBeenCalled();
    expect(regular.querySelector(".market-scan-ranking-row-bar")?.getAttribute("title")).toContain("Business");
    fireEvent.click(container.querySelector(".market-scan-ranking-chart-shell > div")!);
    fireEvent.click(regular);
    fireEvent.keyDown(china, { key: "Enter" });
    fireEvent.keyDown(regular, { key: " " });
    expect(onModelClick.mock.calls).toEqual([
      ["Range model", ["Range model"]], ["Range model", ["Range model"], "BEV"],
      ["Range model", ["Range model"], "BEV", "中系"], ["Range model", ["Range model"], "BEV"],
    ]);
    unmount();
  });
  it("uses custom range data for ordinary and China fuel panels", () => {
    const panel = {
      fuelType: "BEV", monthTitle: "BEV monthly", ytdTitle: "BEV YTD",
      rolling12Title: "BEV rolling", customRangeTitle: "BEV range 26.02–26.08",
      monthRanking: [{ ...page.customRangeTotalRanking!.items[0], model: "Monthly only" }],
      ytdRanking: [], rolling12Ranking: [],
      customRangeRanking: [{ ...page.customRangeTotalRanking!.items[0], model: "Range fuel" }],
    };
    const result = markup({ ...page, fuelPanels: [panel], originFuelPanels: [{
      origin: "China", originLabel: "中系", fuelPanels: [panel],
    }] }, true);
    expect(result.match(/BEV range 26.02–26.08/g)?.length).toBe(2);
    expect(result).toContain("Range fuel");
    expect(result).not.toContain("Monthly only");
  });
});

describe("SlideLayoutEditor", () => {
  it("renders all slide layout controls with current values", () => {
    const markup = renderToStaticMarkup(
      <SlideLayoutEditor
        value={{
          ...DEFAULT_SLIDE_LAYOUT,
          paddingX: 40,
          bodyGap: 18,
        }}
        onChange={() => undefined}
        onReset={() => undefined}
      />,
    );

    expect(markup).toContain("Layout Edit");
    expect(markup).toContain("Reset layout");
    expect(markup).toContain("Horizontal padding");
    expect(markup).toContain("Vertical padding");
    expect(markup).toContain("Block gap");
    expect(markup).toContain("40px");
    expect(markup.match(/type=\"range\"/g)?.length ?? 0).toBe(6);
  });
});

describe("SlideFitSummary", () => {
  it("caps action chips at three while keeping the status styling", () => {
    const markup = renderToStaticMarkup(
      <SlideFitSummary
        assessment={{
          status: "split",
          score: 98,
          summary: "当前页已超出推荐密度，建议至少拆成 2 页。",
          splitSlides: 2,
          issues: [],
          recommendedActions: [
            "动作一",
            "动作二",
            "动作三",
            "动作四",
          ],
        }}
      />,
    );

    expect(markup).toContain("slide-fit-summary--split");
    expect(markup).toContain("Need Split");
    expect(markup).toContain("动作一");
    expect(markup).toContain("动作二");
    expect(markup).toContain("动作三");
    expect(markup).not.toContain("动作四");
  });

  it("omits the action container when there are no recommendations", () => {
    const markup = renderToStaticMarkup(
      <SlideFitSummary
        assessment={{
          status: "safe",
          score: 0,
          summary: "当前页密度适合固定 1920×1080 导出。",
          splitSlides: 1,
          issues: [],
          recommendedActions: [],
        }}
      />,
    );

    expect(markup).toContain("slide-fit-summary--safe");
    expect(markup).not.toContain("slide-fit-actions");
  });
});
