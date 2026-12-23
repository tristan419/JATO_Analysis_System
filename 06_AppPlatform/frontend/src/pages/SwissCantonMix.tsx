import { useEffect, useId, useState, type ReactElement } from "react";
import { request } from "../api/core";
import { SERIES_COLORS, seriesColor } from "../utils/colors";
import { shiftPeriod } from "../utils/marketScanInsights";
import { englishLabel } from "../utils/englishLabel";
import type { Month } from "./SwissRegionsPage";

const dimensions = { powertrain: "Powertrain", segment: "Segment" };
type Dimension = keyof typeof dimensions;
type Mix = Partial<Record<Dimension | "model", Record<string, Month>>>;
type Row = { key: string; label: string; color: string; total: number; values: number[]; prior: (number | undefined)[] };
type Pulse = { label: string; actual: number; delta: number; baseline: number; alert: boolean };

function deviation(row: Row, index: number): Pulse | undefined {
  const previous = [...row.prior, ...row.values].slice(index, index + 3);
  if (!previous.every(v => v != null)) return undefined;
  const baseline = previous.reduce((sum, n) => sum + n, 0) / 3;
  const actual = row.values[index];
  const delta = actual - baseline;
  return { label: row.label, actual, delta, baseline, alert: Math.abs(delta) >= Math.max(5, baseline / 2) };
}

function signalText(pulse: Pulse): string {
  const { label, baseline, actual, delta } = pulse;
  const change = baseline ? (delta > 0 ? "+" : "") + Math.round(delta * 100 / baseline) + "%" : "New";
  return `${label} ${change} · ${actual.toLocaleString("en-US")} vs ${baseline.toLocaleString("en-US", { maximumFractionDigits: 1 })} avg`;
}

function signalColor(pulse: Pulse | undefined): string {
  return pulse?.alert ? pulse.delta > 0 ? "#007761" : "#c23839" : "#8192a9";
}

type Scope = {
  canton: string; filters: Partial<Record<string, string[]>>;
  countsFor: (month: Month) => Record<string, number>;
};

type Comparison = {
  vehicle: string; names: Record<string, string>; select: (canton: string) => void;
};
type Spike = { label: string; cantons: { code: string; now: number; avg: number }[] };
const fmt = (value: number): string => value.toLocaleString("en-US", { maximumFractionDigits: 1 });
const gain = (now: number, avg: number): string => avg ? "+" + Math.round((now / avg - 1) * 100) + "%" : "New";
function priority(cantons: Spike["cantons"]): string {
  return cantons[0].avg < 2 ? "Verify early registrations" : cantons.length > 1 ? "Review stock" : "Check local demand";
}

function MarketRadar({ period, group, names, lead, status }: {
  period: string; group: string; names: Comparison["names"]; lead?: Spike; status: string;
}): ReactElement {
  const id = useId();
  const [side, setSide] = useState<"above" | "below">();
  useEffect(() => {
    if (!side) return;
    const dismiss = (e: KeyboardEvent): void => { if (e.key === "Escape") setSide(undefined); };
    window.addEventListener("keydown", dismiss);
    return () => window.removeEventListener("keydown", dismiss);
  }, [side]);
  const show = (target: HTMLElement): void => {
    const panel = target.closest(".swiss-summary")?.getBoundingClientRect();
    setSide(panel && target.getBoundingClientRect().top > panel.top + panel.height / 2 ? "above" : "below");
  };
  const cantons = lead?.cantons ?? [];
  const top = cantons.slice(0, 3);
  const places = new Intl.ListFormat("en").format(top.map(({ code }) => names[code] ?? code));
  const avg = cantons.reduce((sum, c) => sum + c.avg, 0);
  const now = cantons.reduce((sum, c) => sum + c.now, 0);
  return <summary className="swiss-radar" aria-describedby={side && lead ? id : undefined}
    onMouseEnter={e => show(e.currentTarget)} onMouseLeave={() => setSide(undefined)}
    onFocus={e => show(e.currentTarget)} onBlur={() => setSide(undefined)}
    onClick={() => setSide(undefined)}>
    <span>Market Radar</span> · CH · {group === "segment" ? "Segment" : "Version"} · {period}
    <span className="swiss-radar-call" aria-live="polite">{lead
      ? <><strong>{englishLabel(lead.label)}</strong> surged in {cantons.length} {cantons.length === 1 ? "canton" : "cantons"}. {priority(cantons)} in {places}.</>
      : status}</span>
    {side && lead && <span id={id} role="tooltip" className="swiss-radar-proof" data-side={side}>
      <strong>Registrations in flagged cantons only</strong>
      <span>{shiftPeriod(period, -3)} – {shiftPeriod(period, -1)} monthly avg → {period}</span>
      <span>Combined: {fmt(avg)} → {fmt(now)} (+{fmt(now - avg)})</span>
      <strong>Largest gains</strong>
      {top.map(c => <span className="swiss-radar-line" key={c.code}>
        <span>{names[c.code] ?? c.code}</span><span>{fmt(c.avg)} → {fmt(c.now)}</span>
        <span>+{fmt(c.now - c.avg)}</span><strong>{gain(c.now, c.avg)}</strong>
      </span>)}
      <span>Threshold per canton: +5 registrations and ≥50% growth, or ≥5 after three zero months (New).</span>
      <span>Ranked by number of flagged cantons, then total gain.</span>
    </span>}
  </summary>;
}

export function RegionalSpikes({ period, filters, vehicle, names, select, pinned }: Comparison & {
  period: string; filters: Scope["filters"]; pinned?: boolean;
}): ReactElement {
  const [group, setGroup] = useState("segment");
  const body = JSON.stringify(filters);
  const path = `/market-scan/swiss-regions/query?spike_period=${period}&spike_group=${group}&spike_vehicle=${vehicle}`;
  const [result, setResult] = useState<{ key: string; spikes: Spike[] | null; error?: boolean }>();
  useEffect(() => {
    const controller = new AbortController();
    const key = path + body;
    const timer = window.setTimeout(() => {
      void request<{ spikes: Spike[] | null }>(path, { method: "POST", body, signal: controller.signal }).then(({ spikes }) => {
        if (!controller.signal.aborted) setResult({ key, spikes });
      }).catch(() => {
        if (!controller.signal.aborted) setResult({ key, spikes: null, error: true });
      });
    }, pinned ? 0 : 200);
    return () => { window.clearTimeout(timer); controller.abort(); };
  }, [pinned, path, body]);
  const current = result?.key === path + body ? result : undefined;
  const status = !current ? "Checking cantons…" : current.error ? "Comparison unavailable."
    : !current.spikes ? "Incomplete history for this breakdown." : "No qualifying spikes.";
  const hit = ({ code, now, avg }: Spike["cantons"][number]): ReactElement =>
    <button type="button" key={code} onClick={() => select(code)}>
      <span>{names[code] ?? code}</span><span>{fmt(avg)} → {fmt(now)}</span>
      <b>{gain(now, avg)}</b>
    </button>;
  return <details className="swiss-spikes" open={pinned}>
    <MarketRadar period={period} group={group} names={names} lead={current?.spikes?.[0]} status={status} />
    <div className="swiss-switch" role="group" aria-label="Compare across cantons">
      {["segment", "version"].map(key => <button type="button" key={key} aria-label={"Compare by " + key} aria-pressed={group === key}
        onClick={() => setGroup(key)}>{key === "segment" ? "Segment" : "Version"}</button>)}
    </div>
    <small>Regional spikes · Swiss top 8 · Prior 3-month avg → month · +5 or more and ≥50% growth, or new.</small>
    {current?.spikes?.map(({ label, cantons }) => <section key={label}>
          <strong>{englishLabel(label)}</strong>
          <small>{cantons.length} {cantons.length === 1 ? "canton" : "cantons"} · {priority(cantons)} in{" "}
            {names[cantons[0].code] ?? cantons[0].code} (+{fmt(cantons[0].now - cantons[0].avg)})</small>
          {cantons.slice(0, 3).map(hit)}
          {cantons.length > 3 && <details><summary>{cantons.length - 3} more cantons</summary>
            {cantons.slice(3).map(hit)}</details>}
        </section>)}
  </details>;
}

function useMix(canton: string, filters: Scope["filters"], models = false): Mix | null | undefined {
  const path = "/market-scan/swiss-regions/query?mix_canton=" + canton + (models ? "&mix_models=true" : "");
  const body = JSON.stringify(filters);
  const [result, setResult] = useState<{ path: string; body: string; mix: Mix | null }>();
  useEffect(() => {
    const controller = new AbortController();
    const load = (): void => {
      void request<{ mix: Mix }>(path, { method: "POST", body, signal: controller.signal }).then(({ mix }) => {
        if (!controller.signal.aborted) setResult({ path, body, mix: mix ?? null });
      }).catch(() => {
        if (!controller.signal.aborted) setResult({ path, body, mix: null });
      });
    };
    const timer = models ? window.setTimeout(load, 150) : undefined;
    if (!models) load();
    return () => { window.clearTimeout(timer); controller.abort(); };
  }, [path, body, models]);
  return result?.path === path && result.body === body ? result.mix : undefined;
}

function ModelDrivers({ canton, filters, countsFor, dimension, row, period, index, close }: Scope & {
  dimension: Dimension; row: Row; period: string; index: number; close?: () => void;
}): ReactElement {
  const mix = useMix(canton, { ...filters, [dimension]: [row.key] }, true);
  const pulse = deviation(row, index);
  const compare = pulse && (close || pulse.delta !== 0);
  const dates = (compare ? [-3, -2, -1, 0] : [0]).map(offset => shiftPeriod(period, offset));
  const groups = dates.map(p => countsFor(mix?.model?.[p] ?? {}));
  const expected = [...row.prior, ...row.values].slice(index, index + 4).slice(-dates.length);
  const matches = dates.every((p, i) => mix?.model?.[p] &&
    Object.values(groups[i]).reduce((sum, n) => sum + n, 0) === expected[i]);
  const direction = pulse && pulse.delta < 0 ? -1 : 1;
  const models = Array.from(new Set(groups.flatMap(group => Object.keys(group))), label => {
    const now = groups[groups.length - 1][label] ?? 0;
    const avg = groups.slice(0, -1).reduce((sum, group) => sum + (group[label] ?? 0), 0) / 3;
    return { label, now, avg, delta: now - avg };
  }).filter(item => close ? item.now || item.avg : direction * item.delta > 0)
    .sort((a, b) => close ? Math.abs(b.delta) - Math.abs(a.delta) : direction * (b.delta - a.delta));
  return <div role={close ? "region" : "tooltip"} aria-label={close ? "Model changes" : undefined} className="swiss-drivers">
    {close && <button type="button" onClick={close} aria-label="Close breakdown">×</button>}
    <strong>{period} · {compare ? signalText(pulse) : row.label + " · " + fmt(row.values[index])}</strong>
    {mix === undefined ? <span>Loading models…</span>
      : !matches ? <span>Model breakdown unavailable</span>
      : <>
        <span>{close ? compare ? "All models · prior 3-mo avg → month" : "Models this month" : !compare ? "Top models" : (direction > 0 ? "Top gains" : "Top declines") + " · prior 3-mo avg → month"}</span>
        {(close ? models : models.slice(0, 3)).map(({ label, now, avg, delta }) => <div key={label}>
          <span>{label}</span><span>{compare && fmt(avg) + " → "}{fmt(now)}</span>
          {compare && <b>{delta > 0 ? "+" : ""}{fmt(delta)}</b>}
        </div>)}
      </>}
  </div>;
}

function MonthlyTrend({ rows, periods, comparison, ...scope }: Scope & { comparison: Comparison;
  dimension: Dimension; rows: Row[]; periods: string[];
}): ReactElement {
  const [focus, setFocus] = useState("");
  const [cumulative, setCumulative] = useState(false);
  const [hover, setHover] = useState<{ index: number; key?: string }>();
  const [pin, setPin] = useState<{ index: number; key: string; period: string }>();
  const selected = rows.find(row => row.label === focus);
  const series = (selected ? [selected] : rows.slice(0, 5)).map(row => {
    let sum = 0;
    return { ...row, plot: row.values.map(v => cumulative ? sum += v : v),
      pulses: row.values.map((_, i) => deviation(row, i)) };
  });
  const max = Math.max(1, ...series.flatMap(row => row.plot));
  const last = periods.length - 1;
  const x = (i: number): number => last ? 48 + i * 272 / last : 184;
  const y = (v: number): number => 128 - v * 112 / max;
  const ticks = new Set([0, Math.floor(max / 2), max]);
  const pulses = periods.map((_, i) => series.map(row => row.pulses[i]).filter(p => p != null)
    .sort((a, b) => Number(b.alert) - Number(a.alert) || Math.abs(b.delta) - Math.abs(a.delta))[0]);
  const peak = Math.max(1, ...pulses.map(p => Math.abs(p?.delta ?? 0)));
  const half = Math.min(8, 114 / Math.max(last, 1));
  const strongest = pulses.reduce((best, p, i) => p?.alert && (best < 0 || Math.abs(p.delta) > Math.abs(pulses[best].delta)) ? i : best, -1);
  const pinned = pin && periods[pin.index] === pin.period && series.find(r => r.key === pin.key);
  const active = pinned ? pin.index : hover && hover.index <= last ? hover.index : strongest;
  const hovered = pinned || (hover && periods[hover.index] && (series.find(row => hover.key ? row.key === hover.key
    : row.label === pulses[active]?.label) ?? series[0]));
  const chosen = hovered ? hovered.pulses[active] : pulses[active];
  return <div className="swiss-mix-chart">
    {hovered && <ModelDrivers {...scope} row={hovered} period={periods[active]} index={active}
      close={pinned ? () => { setPin(undefined); setHover(undefined); } : undefined} />}
    <div className="swiss-mix-controls">
      <div role="group" aria-label="Trend basis" className="swiss-switch">
        <button type="button" aria-pressed={!cumulative} onClick={() => setCumulative(false)}>Monthly</button>
        <button type="button" aria-pressed={cumulative} onClick={() => setCumulative(true)}>Cumulative</button>
      </div>
      <select aria-label="Trend series" value={selected?.label ?? ""} onChange={e => { setPin(undefined); setFocus(e.target.value); }}>
        <option value="">{rows.length > 5 ? "Top 5" : "All categories"}</option>
        {rows.map(row => <option key={row.label}>{row.label}</option>)}
      </select>
    </div>
    <svg viewBox="0 0 344 211" role="group" onMouseLeave={() => setHover(undefined)}
      aria-label={cumulative ? "Cumulative registrations by month" : "Monthly registrations"}>
      {Array.from(ticks, v => <g key={v}>
        <line x1="48" x2="320" y1={y(v)} y2={y(v)} stroke="#dbe5ef" />
        <text x="42" y={y(v) + 4} textAnchor="end">{v.toLocaleString("en-US")}</text>
      </g>)}
      {series.map(row => <g key={row.label}>
        <polyline fill="none" stroke={row.color} strokeWidth="2.2" strokeLinejoin="round"
          points={row.plot.map((v, i) => x(i) + "," + y(v)).join(" ")} />
        {row.plot.map((v, i) => <circle key={i} cx={x(i)} cy={y(v)} r={hovered === row && active === i ? 5 : row.pulses[i]?.alert ? 4 : last > 18 ? 1.8 : 2.6}
          fill={row.color} stroke={row.pulses[i]?.alert ? signalColor(row.pulses[i]) : "none"} strokeWidth="1.8">
          <title>{row.label} · {periods[i]} · {v.toLocaleString("en-US")}</title>
        </circle>)}
      </g>)}
      <line x1="38" x2="330" y1="162" y2="162" stroke="#bbc9db" />
      <text x="0" y="166">Δ 3m</text>
      {active >= 0 && <line x1={x(active)} x2={x(active)} y1="8" y2="189" stroke="#8192a9" strokeDasharray="3 3" />}
      {periods.map((p, i) => {
        const pulse = pulses[i];
        const choose = (): void => {
          const key = hover?.index === i ? hover.key : undefined;
          const row = series.find(r => key ? r.key === key : r.label === pulse?.label) ?? series[0];
          setPin({ index: i, key: row.key, period: p });
        };
        const width = last ? 272 / last : 272;
        return <g key={p}>
          {pulse && <path d={`M${x(i) - half},162 L${x(i)},${162 - pulse.delta * 24 / peak} L${x(i) + half},162`}
            fill="none" stroke={signalColor(pulse)}
            strokeWidth={pulse.alert ? 2.5 : 1.4} strokeLinejoin="round" />}
          {(i === 0 || i === last || (last > 2 && i === Math.floor(last / 2))) &&
            <text x={x(i)} y="203" textAnchor="middle">{p}</text>}
          <rect x={x(i) - width / 2} y="4" width={width} height="185" fill="transparent"
            tabIndex={0} role="button" aria-label={"Explore " + p} aria-pressed={pin?.index === i}
            onClick={choose} onKeyDown={e => {
              if (e.key === "Enter" || e.key === " ") { e.preventDefault(); choose(); }
              if (e.key === "Escape") setPin(undefined);
            }}
            onMouseEnter={() => setHover({ index: i })}
            onMouseMove={e => {
              const rect = e.currentTarget.getBoundingClientRect();
              const pos = 4 + (e.clientY - rect.top) * 185 / rect.height;
              const nearest = pos > 140 ? undefined : series.reduce((a, b) =>
                Math.abs(y(a.plot[i]) - pos) < Math.abs(y(b.plot[i]) - pos) ? a : b);
              if (hover?.index !== i || hover.key !== nearest?.key) setHover({ index: i, key: nearest?.key });
            }} />
        </g>;
      })}
    </svg>
    <small style={{ color: chosen?.alert ? signalColor(chosen) : undefined }}
      title="Largest flagged monthly change vs prior 3-month average. Threshold: ±50% and at least 5 registrations.">
      {chosen?.alert ? periods[active] + " · " + signalText(chosen)
        : hovered && periods[active] ? periods[active] + " · " + hovered.label + " " + hovered.plot[active]
        : pulses.some(Boolean) ? "No unusual monthly change" : "Not enough history for a 3-month comparison"}
    </small>
    <RegionalSpikes {...comparison} key={pinned ? "pinned" : "latest"} period={periods[pinned ? active : last]}
      filters={pinned ? { ...scope.filters, [scope.dimension]: [pinned.key] } : scope.filters} pinned={!!pinned} />
  </div>;
}

export function SwissCantonMix({ canton, name, filters, periods, total, countsFor, defaultDimension, comparison }: Scope & { comparison: Comparison;
  name: string; periods: string[]; total: number | undefined;
  defaultDimension: Dimension;
}): ReactElement {
  const [dimension, setDimension] = useState<Dimension>(defaultDimension);
  const [expanded, setExpanded] = useState(false);
  const current = useMix(canton, filters);
  const months = current?.[dimension];
  const counts = periods.map(period => countsFor(months?.[period] ?? {}));
  const history = [3, 2, 1].map(n => countsFor(months?.[shiftPeriod(periods[0], -n)] ?? {}));
  const labels = new Set(counts.flatMap(month => Object.keys(month)));
  const rows: Row[] = Array.from(labels, label => {
    const values = counts.map(month => month[label] ?? 0);
    const prior = history.map(month => Object.keys(month).length ? month[label] ?? 0 : undefined);
    const total = values.reduce((sum, n) => sum + n, 0);
    return { key: label, label: englishLabel(label), total, values, prior, color: "" };
  }).filter(row => row.total > 0).sort((a, b) => b.total - a.total || a.label.localeCompare(b.label));
  rows.forEach((row, i) => { row.color = seriesColor(row.label, i, SERIES_COLORS, dimension === "powertrain"); });
  const incomplete = total == null || counts.some(month => !Object.keys(month).length)
    || rows.reduce((sum, row) => sum + row.total, 0) !== total;
  return <section className="swiss-mix" aria-label="Canton registration mix">
    <strong>{name} · {total?.toLocaleString("en-US") ?? "—"} registrations</strong>
    <div className="swiss-switch" role="group" aria-label="Group registrations by">
      {(["powertrain", "segment"] as const).map(key =>
        <button type="button" key={key} aria-pressed={dimension === key}
          onClick={() => { setDimension(key); setExpanded(false); }}>{dimensions[key]}</button>)}
    </div>
    {current === undefined ? <small role="status">Loading breakdown…</small>
      : !current ? <small role="alert">Breakdown unavailable.</small>
      : incomplete ? <small role="status">Incomplete {dimensions[dimension].toLowerCase()} data for this period.</small>
      : !total ? <small>No registrations in this period.</small>
      : <>
        {(expanded ? rows : rows.slice(0, 5)).map(row => <div key={row.label} className="swiss-mix-row">
          <span>{row.label}</span>
          <span className="swiss-mix-track">
            <i style={{ width: (100 * row.total / rows[0].total) + "%", backgroundColor: row.color }} />
          </span>
          <b>{row.total.toLocaleString("en-US")}</b>
          <span>{(100 * row.total / total).toFixed(1)}%</span>
        </div>)}
        {rows.length > 5 && <button type="button" className="swiss-mix-more" aria-expanded={expanded}
          onClick={() => setExpanded(!expanded)}>{expanded ? "Show fewer" : "Show all " + rows.length}</button>}
        <MonthlyTrend comparison={comparison} key={JSON.stringify([dimension, canton, filters, comparison.vehicle])} dimension={dimension} rows={rows} periods={periods}
          canton={canton} filters={filters} countsFor={countsFor} />
      </>}
  </section>;
}
