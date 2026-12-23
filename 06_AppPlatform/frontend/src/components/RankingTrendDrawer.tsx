import { useEffect, useState, useMemo } from "react";
import type { RankingTrendResponse } from "../types";
import { api } from "../api/client";
import { englishLabel } from "../utils/englishLabel";
import { LazyPlotlyChart as PlotlyChart } from "./LazyPlotlyChart";
import { LoadingSurface } from "./LoadingSurface";
import { SERIES_COLORS } from "../utils/colors";

type SortMode = "sales" | "growth";

export interface RankingTrendTarget {
  brand?: string;
  model?: string;
  sourceTable: string;
  country: string;
  segment?: string;
  fuelTypes?: string[];
  bodyType?: string;
  origin?: string;
  panelFuel?: string;
  targetPeriod?: string;
  peers?: string[];
}

interface Props extends RankingTrendTarget {
  open: boolean;
  onClose: () => void;
  onBack?: () => void;
  onModelClick?: (model: string, peers: string[]) => void;
}

function formatSales(n: number): string {
  return n >= 1000 ? `${(n / 1000).toFixed(1)}k` : String(Math.round(n));
}

function formatGrowth(n: number): string {
  if (n === 0) return "0%";
  return `${n > 0 ? "+" : ""}${n.toFixed(1)}%`;
}

export function RankingTrendPopover({
  open, brand, model, sourceTable, country, segment,
  bodyType, origin, panelFuel, targetPeriod, peers,
  fuelTypes, onClose, onBack, onModelClick,
}: Props) {
  const [data, setData] = useState<RankingTrendResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [selected, setSelected] = useState<string[]>([]);
  const [error, setError] = useState("");
  const [sortBy, setSortBy] = useState<SortMode>("sales");

  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => { if (e.key === "Escape") onClose(); };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [open, onClose]);

  useEffect(() => {
    if (!open || (!brand && !model)) return;
    const controller = new AbortController();
    setLoading(true);
    setError("");
    const params: Record<string, string> = { country, source_table: sourceTable, sort_by: sortBy };
    if (brand) params.brand = brand;
    if (model) params.model = model;
    if (segment) params.segment = segment;
    if (bodyType) params.body_type = bodyType;
    if (origin) params.origin = origin;
    if (panelFuel) params.panel_fuel = panelFuel;
    if (targetPeriod) params.target_period = targetPeriod;
    if (fuelTypes?.length) params.fuel_types = fuelTypes.join(",");
    const { signal } = controller;
    api.rankingTrend(params, peers?.slice(0, 100), signal)
      .then((result) => { if (!signal.aborted) setData(result); })
      .catch((e: Error) => { if (!signal.aborted) setError(e.message); })
      .finally(() => { if (!signal.aborted) setLoading(false); });
    return () => controller.abort();
  }, [open, brand, model, sourceTable, country, segment, bodyType, origin, panelFuel, targetPeriod, fuelTypes, sortBy, peers]);

  // Use models[] (all) if available, fall back to topModels[] (legacy)
  const allModels = useMemo(() => data?.models ?? data?.topModels ?? [], [data]);

  if (!open) return null;

  const trend = data?.trend ?? [];
  const summary = data?.summary;
  const comparison = data?.comparison;
  const base = model || brand;
  const lines = comparison?.series.filter(({ name }) => name === base || selected.includes(name)) ?? [];
  const chartData = comparison && lines.length ? lines.map(({ name, sales }, index) => ({
    type: "scatter" as const,
    mode: "lines+markers" as const,
    x: comparison.months.map((month) => `${month}-01`),
    y: sales,
    name,
    connectgaps: false,
    line: { color: SERIES_COLORS[index % SERIES_COLORS.length], width: 2 },
    marker: { size: 4 },
    hovertemplate: "%{y:,.0f} units",
  })) : trend.length > 0 ? [{
    type: "scatter" as const,
    mode: "lines+markers" as const,
    x: trend.map((t) => `${t.month}-01`),
    y: trend.map((t) => t.sales),
    name: "Sales",
    line: { color: "#1c69d4", width: 2 },
    marker: { size: 5, color: "#1c69d4" },
  }] : [];

  return (
    <div className="ranking-popover-backdrop" onClick={onClose}>
      <div className={`ranking-popover${peers ? " ranking-popover--compare" : ""}${peers && !model ? " is-brand" : ""}`} onClick={(e) => e.stopPropagation()}>
        <header className="ranking-popover-head">
          <div className="ranking-popover-head-left">
            {onBack ? (
              <button type="button" className="ranking-popover-back" onClick={onBack} title="Back">←</button>
            ) : null}
            <div>
              <span className="ranking-popover-title">
                {[brand, model].filter(Boolean).join(" ")}
              </span>
              <span className="ranking-popover-subtitle">
                {[data?.context.country ?? country, segment === "__ALL_SUV__" ? "All SUVs" : segment, bodyType, origin, panelFuel, targetPeriod].filter(Boolean).map(value => englishLabel(value ?? "")).join(" · ")}{" · "}
                {sourceTable === "ytd_brand_ranking" ? "YTD" : "Monthly"}
              </span>
            </div>
          </div>
          <button type="button" className="ranking-popover-close" onClick={onClose}>×</button>
        </header>

        <div className="ranking-popover-body" aria-busy={loading}>
          {loading ? (
            <LoadingSurface mode="inline" kicker="Trend" label="Loading trend" />
          ) : error ? (
            <div className="market-scan-state-card market-scan-state-card--error">
              <strong>Could not load trend</strong><p>{error}</p>
            </div>
          ) : (
            <>
              {summary ? (
                <div className="ranking-popover-summary">
                  <span>This month <strong>{formatSales(summary.currentMonthSales)}</strong></span>
                  <span>YTD <strong>{formatSales(summary.ytdSales)}</strong></span>
                  <span>Share <strong>{(summary.marketShare * 100).toFixed(1)}%</strong></span>
                </div>
              ) : null}

              {chartData.length > 0 ? (
                <div className="ranking-popover-chart">
                  <PlotlyChart
                    data={chartData}
                    layout={{
                      margin: peers ? { l: 44, r: 14, t: 10, b: 36 } : { l: 40, r: 8, t: 4, b: 36 },
                      xaxis: { type: "date", tickformat: "%y.%m", tickangle: -45, nticks: 8 },
                      yaxis: { title: { text: "" } },
                      height: peers ? 254 : 200,
                      ...(peers ? {
                        hovermode: "x unified" as const,
                        hoverlabel: { bgcolor: "#fff", bordercolor: "#cbd5e1", namelength: -1 },
                        showlegend: false,
                      } : {}),
                      paper_bgcolor: "transparent",
                      plot_bgcolor: "transparent",
                    }}
                    config={{ displayModeBar: false, responsive: true }}
                  />
                </div>
              ) : trend.length === 0 && !loading ? (
                <div className="market-scan-empty">No trend data</div>
              ) : null}

              {model && comparison && lines.length > 0 && (
                <div className="ranking-pace">
                  <table>
                    <caption>12 months ending {comparison.months.at(-1)}. First sales use all available history and may differ from the official launch date.</caption>
                    <thead><tr>
                      <th>Models</th><th>First sales</th><th>Active / reported months</th><th>Avg. units per active month</th>
                    </tr></thead>
                    <tbody>{lines.map(({ name, sales }, index) => {
                      const first = sales.findIndex(value => value !== null && value > 0);
                      const reported = sales.slice(-12).filter((value): value is number => value !== null);
                      const positive = reported.filter(value => value > 0);
                      const average = positive.length
                        ? Math.round(positive.reduce((sum, value) => sum + value, 0) / positive.length)
                        : null;
                      return <tr key={name}>
                        <th scope="row"><span aria-hidden="true" style={{ color: SERIES_COLORS[index % SERIES_COLORS.length] }}>● </span>{name}</th>
                        <td>{comparison.months[first] ?? "—"}</td>
                        <td>{reported.length ? `${positive.length} / ${reported.length}` : "—"}</td>
                        <td>{average?.toLocaleString() ?? "—"}</td>
                      </tr>;
                    })}</tbody>
                  </table>
                </div>
              )}

              {comparison && comparison.series.length > 1 ? (
                <div className="ranking-compare">
                  <div className="ranking-popover-models-head">
                    <strong>Compare {model ? "models" : "brands"} · Monthly sales</strong>
                    <span>{lines.length} selected · {comparison.months.at(-1)} (units)</span>
                    {selected.length > 0 && <button type="button" onClick={() => setSelected([])}>Clear comparison</button>}
                  </div>
                  <div className="ranking-compare-options">
                    {comparison.series.map(({ name, sales }) => {
                      const index = lines.findIndex((line) => line.name === name);
                      const latest = sales.at(-1);
                      return (
                        <button key={name} type="button" aria-pressed={index >= 0} disabled={name === base}
                          style={index >= 0 ? { color: SERIES_COLORS[index % SERIES_COLORS.length] } : undefined}
                          onClick={() => setSelected((current) => current.includes(name)
                            ? current.filter((item) => item !== name) : [...current, name])}>
                          <span aria-hidden="true">{index >= 0 ? "●" : "+"}</span>
                          <span>{name}</span> <strong>{latest == null ? "—" : latest.toLocaleString()}</strong>
                        </button>
                      );
                    })}
                  </div>
                </div>
              ) : null}

              {allModels.length > 0 && !model ? (
                <div className="ranking-popover-models">
                  <div className="ranking-popover-models-head">
                    <span className="ranking-popover-section-label">
                      Models ({allModels.length})
                    </span>
                    <div className="ranking-popover-sort">
                      <button
                        type="button"
                        className={`ranking-popover-sort-chip${sortBy === "sales" ? " is-active" : ""}`}
                        onClick={() => setSortBy("sales")}
                      >
                        Sales
                      </button>
                      <button
                        type="button"
                        className={`ranking-popover-sort-chip${sortBy === "growth" ? " is-active" : ""}`}
                        onClick={() => setSortBy("growth")}
                      >
                        Growth
                      </button>
                    </div>
                  </div>
                  <div className="ranking-popover-models-list">
                    {allModels.map((m) => (
                      <button key={m.model} type="button"
                        className="ranking-popover-model-chip"
                        onClick={() => onModelClick?.(m.model, allModels.map((item) => item.model))}>
                        <span className="ranking-popover-model-chip-name">{m.model}</span>
                        <span className="ranking-popover-model-chip-stats">
                          <span className="ranking-popover-model-chip-sales">
                            {formatSales(m.sales)} · {(m.shareWithinBrand * 100).toFixed(0)}%
                          </span>
                          {sortBy === "growth" && (
                            <span className={`ranking-popover-model-chip-growth${(m.growth ?? 0) > 0 ? " is-positive" : (m.growth ?? 0) < 0 ? " is-negative" : ""}`}>
                              {formatGrowth(m.growth ?? 0)}
                            </span>
                          )}
                        </span>
                      </button>
                    ))}
                  </div>
                </div>
              ) : null}
            </>
          )}
        </div>
      </div>
    </div>
  );
}
