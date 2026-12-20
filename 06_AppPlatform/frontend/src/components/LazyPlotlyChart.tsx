import { useEffect, useRef, useState, type ReactElement } from "react";

import { LoadingSurface } from "./LoadingSurface";
import type { PlotlyChartProps } from "./PlotlyChart";

type ChartModule = typeof import("./PlotlyChart");
let plotlyChartModulePromise: Promise<ChartModule> | null = null;

function loadPlotlyChartModule(): Promise<ChartModule> {
  if (!plotlyChartModulePromise) {
    plotlyChartModulePromise = import("./PlotlyChart").catch((error) => {
      plotlyChartModulePromise = null;
      throw error;
    });
  }
  return plotlyChartModulePromise;
}

export function preloadPlotlyChartRuntime(): Promise<void> {
  return loadPlotlyChartModule().then(() => undefined);
}

const CHART_VIEWPORT_ROOT_MARGIN = "160px 0px";
const CHART_VISIBILITY_FALLBACK_DELAY_MS = 6_000;

type VisibilityWindow = Window & typeof globalThis & {
  IntersectionObserver?: typeof IntersectionObserver;
};

export interface LazyPlotlyChartProps extends PlotlyChartProps {
  deferMs?: number;
}

function normalizeDeferMs(value: number | undefined): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) return 0;
  return Math.floor(value);
}

function ChartFallback({ height, active = true }: { height: number; active?: boolean }) {
  return (
    <div className="chart-loading-grid" style={{ height }}>
      {active && <LoadingSurface mode="inline" label="Loading chart…" />}
    </div>
  );
}

function resolvePlaceholderHeight(props: PlotlyChartProps): number {
  if (typeof props.height === "number") return props.height;
  if (typeof props.style?.height === "number") return props.style.height;
  if (typeof props.layout?.height === "number") return props.layout.height;
  return 450;
}

export function LazyPlotlyChart({ deferMs, ...props }: LazyPlotlyChartProps): ReactElement {
  const normalizedDeferMs = normalizeDeferMs(deferMs);
  const [isEligibleToLoad, setIsEligibleToLoad] = useState(false);
  const [chart, setChart] = useState<ChartModule | Error | null>(null);
  const placeholderRef = useRef<HTMLDivElement | null>(null);
  const height = resolvePlaceholderHeight(props);

  useEffect(() => {
    if (isEligibleToLoad) return undefined;
    const element = placeholderRef.current;
    if (!element) return undefined;
    const visibilityWindow = window as VisibilityWindow;
    if (typeof visibilityWindow.IntersectionObserver !== "function") {
      const handle = window.setTimeout(() => setIsEligibleToLoad(true), CHART_VISIBILITY_FALLBACK_DELAY_MS);
      return () => window.clearTimeout(handle);
    }
    const observer = new visibilityWindow.IntersectionObserver((entries) => {
      if (entries.some((entry) => entry.isIntersecting)) {
        setIsEligibleToLoad(true);
        observer.disconnect();
      }
    }, {
      rootMargin: CHART_VIEWPORT_ROOT_MARGIN,
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, [isEligibleToLoad]);

  useEffect(() => {
    if (!isEligibleToLoad || chart) return;
    // Consume the same preloaded module without suspending again on the first visible chart.
    let current = true;
    const load = (): void => {
      void loadPlotlyChartModule().then(
        module => { if (current) setChart(module); },
        (error: unknown) => { if (current) setChart(error instanceof Error ? error : new Error(String(error))); },
      );
    };
    const handle = normalizedDeferMs ? window.setTimeout(load, normalizedDeferMs) : undefined;
    if (!normalizedDeferMs) load();
    return () => {
      current = false;
      window.clearTimeout(handle);
    };
  }, [isEligibleToLoad, normalizedDeferMs, chart]);

  if (chart instanceof Error) throw chart;
  if (!chart) {
    return (
      <div ref={placeholderRef}>
        <ChartFallback height={height} active={isEligibleToLoad} />
      </div>
    );
  }

  return <chart.PlotlyChart {...props} />;
}

export type { PlotlyChartProps } from "./PlotlyChart";
