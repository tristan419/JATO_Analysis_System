// @vitest-environment jsdom

import { act, cleanup, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { LazyPlotlyChart, preloadPlotlyChartRuntime } from "../../components/LazyPlotlyChart";

vi.mock("../../components/PlotlyChart", () => ({
  PlotlyChart: () => <div data-testid="plotly-chart" />,
}));

let observerCallback: IntersectionObserverCallback | null = null;
let observerOptions: IntersectionObserverInit | undefined;

class MockIntersectionObserver implements IntersectionObserver {
  readonly root: Element | Document | null = null;
  readonly rootMargin: string;
  readonly thresholds: readonly number[] = [];

  constructor(callback: IntersectionObserverCallback, options?: IntersectionObserverInit) {
    observerCallback = callback;
    observerOptions = options;
    this.rootMargin = options?.rootMargin ?? "0px";
  }

  disconnect = vi.fn();
  observe = vi.fn();
  takeRecords = vi.fn((): IntersectionObserverEntry[] => []);
  unobserve = vi.fn();
}

async function revealChart(target: Element): Promise<void> {
  const rect = target.getBoundingClientRect();
  await act(async () => {
    observerCallback?.([{
      target, isIntersecting: true, intersectionRatio: 1, time: performance.now(),
      boundingClientRect: rect, intersectionRect: rect, rootBounds: null,
    }], new MockIntersectionObserver(() => undefined));
  });
}

describe("LazyPlotlyChart", () => {
  beforeEach(() => {
    observerCallback = null;
    observerOptions = undefined;
    vi.stubGlobal("IntersectionObserver", MockIntersectionObserver);
  });

  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
  });

  it("waits for viewport proximity before loading Plotly", async () => {
    const { container } = render(<LazyPlotlyChart data={[]} height={320} />);

    expect(screen.queryByTestId("plotly-chart")).toBeNull();
    expect(screen.queryByRole("status")).toBeNull();
    expect(document.querySelector(".chart-loading-grid")?.getAttribute("style")).toContain("height: 320px");
    expect(observerOptions?.rootMargin).toBe("160px 0px");

    await revealChart(container);

    expect(await screen.findByTestId("plotly-chart")).toBeTruthy();
    expect(document.querySelector(".chart-loading-grid")).toBeNull();
  });

  it("paints a preloaded chart on visibility without a second loading interval", async () => {
    await preloadPlotlyChartRuntime();
    vi.useFakeTimers();
    try {
      const { container } = render(<LazyPlotlyChart data={[]} height={320} />);
      expect(screen.queryByTestId("plotly-chart")).toBeNull();
      await revealChart(container);
      expect(screen.getByTestId("plotly-chart")).toBeTruthy();
      expect(screen.queryByRole("status")).toBeNull();
    } finally {
      vi.useRealTimers();
    }
  });

  it("can defer Plotly loading after the chart reaches the viewport", async () => {
    vi.useFakeTimers();
    try {
      const { container } = render(<LazyPlotlyChart data={[]} height={320} deferMs={3500} />);
      await revealChart(container);

      expect(screen.queryByTestId("plotly-chart")).toBeNull();

      await act(async () => {
        expect(screen.getByRole("status").textContent).toBe("Loading chart…");
        vi.advanceTimersByTime(3499);
      });
      expect(screen.queryByTestId("plotly-chart")).toBeNull();

      await act(async () => {
        vi.advanceTimersByTime(1);
        await Promise.resolve();
      });

      expect(screen.getByTestId("plotly-chart")).toBeTruthy();
    } finally {
      vi.useRealTimers();
    }
  });
});
