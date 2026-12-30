import { lazy, Suspense, useEffect, useRef, useState, type ReactElement } from "react";
import type { Data } from "plotly.js";
import { dashboardApi } from "../api/dashboard";
import { LazyPlotlyChart } from "../components/LazyPlotlyChart";
import { ChartExcelButton, chartMatrix, type SeriesColumn } from "../components/ChartExcelButton";
import { compareTimeLabels } from "../utils/timeFormatting";
import type { TimeRange } from "../components/TimeAxis";
import type { GroupedTimeSeriesItem, HeroProductDistributionPage, ModelVersionItem, ModelVersionsResponse } from "../types";
import { englishLabel } from "../utils/englishLabel";
import { compareMonthlySales } from "./dashboardHelpers";
import "./ModelDrillDialog.css";

const DistributionSlide = lazy(() => import("./HeroProductAnalysisView").then(m => ({ default: m.DistributionSlide })));
const views = { trends: "Version trends", prices: "Version prices", markets: "Top markets" };
type View = keyof typeof views;
type Results =
  | { view: "trends"; items: GroupedTimeSeriesItem[] }
  | { view: "prices"; prices: ModelVersionsResponse }
  | { view: "markets"; distribution: HeroProductDistributionPage["distribution"] };

interface Props {
  model: string;
  models: string[];
  filters: Record<string, string[]>;
  range?: TimeRange;
  grain: "month" | "year" | "yoy" | "yoy3";
  ytd: boolean;
  renderPrices: (items: ModelVersionItem[], drill: boolean) => ReactElement;
  pending: boolean;
  onModel: (model: string) => void;
  onClose: () => void;
}

export function ModelDrillDialog({ model, models, filters, range, grain, ytd, pending, renderPrices, onModel, onClose }: Props): ReactElement {
  const panel = useRef<HTMLDivElement>(null);
  const focus = model;
  const [view, setView] = useState<View>();
  const [data, setData] = useState<Results>();
  const [error, setError] = useState("");
  const [country, setCountry] = useState("");
  const [aligned, setAligned] = useState(false);
  const windowLabel = range ? range.start + " – " + range.end : "Full timeline";
  const countries = filters["国家"]?.map(englishLabel) ?? [];
  const scope = view === "markets" || !countries.length ? "All markets" : countries.length > 2 ? countries.length + " markets" : countries.join(" · ");

  function close(): void {
    const node = panel.current;
    if (!node || !document.querySelector(".eva-backdrop") || window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
      onClose();
      return;
    }
    if (node.inert) return;
    node.inert = true;
    const exit = node.animate([{ opacity: 1 }, { opacity: 0, transform: "translateY(10px) scale(.975)" }],
      { duration: 150, easing: "ease-in", fill: "forwards" });
    exit.onfinish = () => { if (node.isConnected) onClose(); };
  }

  useEffect(() => {
    panel.current?.focus({ preventScroll: true });
    panel.current?.scrollIntoView({ block: "nearest" });
  }, []);
  useEffect(() => {
    if (!view || pending) return;
    setData(undefined);
    setError("");
    const controller = new AbortController();
    const init = { signal: controller.signal };
    const params = { filters: { ...filters, Model: [focus] }, time_range: range, top_n: 9999 };
    async function load(): Promise<Results> {
      if (view === "prices") {
        return { view, prices: await dashboardApi.modelVersions({ ...params, model_name: focus }, init) };
      }
      if (view === "markets") {
        const markets: Record<string, string[]> = { ...filters, Model: [model, ...models.filter(name => name !== model)] };
        delete markets["国家"];
        const distribution = await dashboardApi.advancedChart<HeroProductDistributionPage["distribution"]>({
          ...params, filters: markets, group: "market_structure", chart: "model_markets",
        }, init);
        return { view, distribution };
      }
      const result = await dashboardApi.groupedTimeSeries({
        ...params, grain, group_by: "Version name", include_others: false,
      }, init);
      return { view: "trends", items: result.items };
    }
    load().then(result => { if (!controller.signal.aborted) setData(result); })
      .catch((e: unknown) => { if (!controller.signal.aborted) setError(e instanceof Error ? e.message : "Unable to load details."); });
    return () => controller.abort();
  }, [view, focus, filters, models, model, range, grain, pending]);

  function select(next: View, name = focus): void {
    if (view === next && name === focus && !error) return;
    setError("");
    setData(undefined);
    if (name !== model) onModel(name);
    setView(next);
  }

  function details(result: Results): ReactElement {
    if (result.view === "markets") {
      const { distribution } = result;
      if (!distribution.items.length) return <p>No sales for these models in this period.</p>;
      const hasUnknown = distribution.items.some(item => item.countries.some(c => c.driveMix.other > 0));
      const seriesName = (item: typeof distribution.items[number]): string =>
        distribution.items.some(other => other.model === item.model && other.brand !== item.brand)
          ? item.brand + " " + item.model : item.model;
      return <Suspense fallback={<p>Loading markets…</p>}>
        <ChartExcelButton filename="03-markets" table={() => ({
          ...chartMatrix("Market", distribution.countries, distribution.items.map(item => ({
            name: seriesName(item),
            labels: item.countries.map(c => c.country), values: item.countries.map(c => c.sales),
          }))),
          breakdown: {
            headers: ["Model · Market", "2WD", "4WD", ...(hasUnknown ? ["Unspecified"] : [])],
            rows: distribution.items.flatMap(item => item.countries.map(({ country, driveMix }) => [
              seriesName(item) + " · " + country,
              (driveMix.front ?? 0) + (driveMix.rear ?? 0), driveMix["4x4"] ?? 0,
              ...(hasUnknown ? [driveMix.other ?? 0] : []),
            ])),
          },
        })} />
        <label><input type="checkbox" checked={aligned} onChange={e => setAligned(e.target.checked)} /> Align countries</label>
        <DistributionSlide variant="top" page={{ title: "Models by market", distribution, models: [] }}
          layout={aligned ? "aligned" : "ranked"} windowLabel={windowLabel}
          selectedTrackingCountry={{ value: country, label: country }} onTrackCountry={setCountry}
          onModelTrendOpen={(_brand, name) => select("trends", name)} />
      </Suspense>;
    }
    if (result.view === "prices") {
      const { items, unplottedSales, missingFields } = result.prices;
      return <>
        {items.length > 0 && <ChartExcelButton filename="03-version-prices" table={() => ({
          headers: ["Version", "Length (mm)", "MSRP", "Sales"],
          rows: items.map(v => [v.Version, v.Length, v.MSRP, v.Sales]),
        })} />}
        {unplottedSales ? <p role="status">{unplottedSales.toLocaleString("en-US")} units not plotted: missing {missingFields?.join(" / ")}. View trends for all sales.</p> : null}
        {items.length ? renderPrices(items, true) : !unplottedSales && <p>No sales for this period.</p>}
      </>;
    }
    const versions = new Map<string, GroupedTimeSeriesItem[]>();
    for (const item of result.items) {
      if (!versions.has(item.series)) versions.set(item.series, []);
      versions.get(item.series)!.push(item);
    }
    const traces: Data[] = [];
    const series: SeriesColumn[] = [];
    for (const [name, points] of versions) {
      const comparison = range && (grain === "yoy" || grain === "yoy3")
        ? compareMonthlySales(points, range, ytd, false, grain === "yoy3" ? 3 : 2) : null;
      const periods = comparison?.periods ?? [{ labels: points.map(p => p.time), values: points.map(p => p.value) }];
      if (!periods.some(p => p.values.some(v => v))) continue;
      periods.forEach(({ labels, values }, i) => {
        const title = name + (comparison ? " · " + labels[0].slice(0, 4) : "");
        series.push({ name: title, labels: periods[0].labels, values });
        traces.push({
          type: "scatter", mode: "text+lines+markers", name: title,
          x: periods[0].labels, y: values, customdata: labels, marker: { symbol: ["circle", "diamond", "square"][i] },
          text: values.map(v => v ? v.toLocaleString("en-US") : ""), textposition: "top center",
          hovertemplate: "%{customdata} · %{y:,.0f}<extra>%{fullData.name}</extra>",
        });
      });
    }
    if (!traces.length) return <p>No sales in this period.</p>;
    return <>
      <ChartExcelButton filename="03-version-trends" table={() => chartMatrix("Period",
        [...new Set(series.flatMap(col => col.labels))].sort(compareTimeLabels), series)} />
      {Array.from(versions.keys()).some(label => label.includes("Unspecified version")) &&
        <p>Unspecified version: registrations without a reported trim are counted together.</p>}
      <LazyPlotlyChart data={traces} height={420} layout={{
        showlegend: true, legend: { orientation: "h" }, xaxis: { type: "category", automargin: true },
        yaxis: { title: { text: ytd ? "Cumulative sales" : "Sales" }, rangemode: "tozero" },
      }} />
    </>;
  }

  return <div ref={panel} className={"model-drill" + (view ? " is-open" : "")}
    role="region" tabIndex={-1} aria-label={focus + " model details"}
    onClick={e => {
      if (e.target instanceof Element && !e.target.closest("button, a, input, select, label, [role=button], .js-plotly-plot")) close();
    }}
    onKeyDown={e => { if (e.key === "Escape") close(); }}>
    <section>
      <header>
        <div><span className="panel-kicker">03 / {scope} · {windowLabel}</span>
          <h3>{view === "markets" ? "Sales by market" : focus}</h3></div>
        <button className="btn btn-secondary btn-sm" onClick={close}>Back to models</button>
      </header>
      <nav>{(Object.keys(views) as View[]).map(key =>
        <button key={key} aria-pressed={view === key} onClick={() => select(key)}>
          {views[key]}
          {!view && <small>{{ trends: "Sales over time", prices: "Length × MSRP · size = sales", markets: "All markets · by model" }[key]}</small>}
        </button>)}</nav>
      {pending ? <p role="status">Updating selection…</p> : error ? <p role="alert">{error}</p> : data ? <div key={data.view} className="drill-result">{details(data)}</div> : view && <p role="status">Loading {views[view]}…</p>}
    </section>
  </div>;
}
