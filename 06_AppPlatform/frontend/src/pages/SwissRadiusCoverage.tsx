import { useMemo, type ReactElement } from "react";
import cantonWeights from "../assets/swiss-canton-weights-2025.json";
import residents from "../assets/swiss-residents-2025.json";
import income from "../assets/swiss-income.json";
import { contextPoints, districts, malls, samples } from "./swissContext";
import { RadiusControl } from "./SwissPopulation";
import { salesSites } from "./swissSales";
import type { Point } from "./swissBusinesses";

// Straight-line planning scenario, not measured travel behaviour. Each cell
// receives the strongest site's weight, never the sum of overlapping radii.
export function proximity(sites: Point[], km: number, weighted = false) {
  const rad = Math.PI / 180;
  const limit = Math.sin(km / 12742) ** 2;
  const inner = Math.sin(km / 25484) ** 2;
  return ([x, y]: number[]) => {
    let nearest = Infinity;
    for (const { lon, lat } of sites) {
      if (Math.abs(y - lat) > km / 110) continue;
      const d = Math.sin((y - lat) * rad / 2) ** 2
        + Math.cos(y * rad) * Math.cos(lat * rad) * Math.sin((x - lon) * rad / 2) ** 2;
      if (d > limit) continue;
      if (!weighted || d <= inner) return 1;
      nearest = Math.min(nearest, d);
    }
    return nearest === Infinity ? 0 : Math.max(0, 2 * (1 - 12742 * Math.asin(Math.sqrt(nearest)) / km));
  };
}

export function cantonReach(sites: Point[], km: number, planned: Point[] = [], weighted = false) {
  const hit = proximity(sites, km, weighted);
  const baseline = proximity(planned, km, weighted);
  return Object.entries(cantonWeights).map(([code, cells]) => {
    let total = 0, covered = 0, gap = 0;
    for (const cell of cells) {
      total += cell[2];
      const weight = hit(cell);
      if (!weight) continue;
      covered += cell[2] * weight;
      if (planned.length) gap += cell[2] * Math.max(0, weight - baseline(cell));
    }
    return { code, share: covered / total, gap: gap / total };
  });
}

const inhabitants: Record<string, number> = residents;
const medians: Record<string, number> = income.values;
const number = (n: number): string => Math.round(n).toLocaleString("en-US");

export function sampleReach(points: typeof contextPoints.retail, sites: Point[], km: number) {
  const hit = proximity(sites, km);
  const byCode: Record<string, { total: number; reached: number }> = {};
  for (const { code, position } of points) {
    const row = byCode[code] ??= { total: 0, reached: 0 };
    row.total++;
    if (hit(position)) row.reached++;
  }
  return (codes: string[]): string => {
    let total = 0, reached = 0;
    for (const code of codes) {
      total += byCode[code]?.total ?? 0;
      reached += byCode[code]?.reached ?? 0;
    }
    return total ? `${number(reached)} / ${number(total)} · ${(100 * reached / total).toFixed(1)}%` : "No sample";
  };
}

// Allocate each populated cell once across the O&J sites in range. Keep the
// full Swiss load on each site even when reporting one canton at a time.
export function catchmentLoads(sites: Point[], km: number, weighted = false) {
  const reach = sites.map(site => proximity([site], km, weighted));
  const loads = sites.map((): Record<string, number> => ({}));
  for (const [code, cells] of Object.entries(cantonWeights)) {
    const scale = inhabitants[code] / cells.reduce((sum, cell) => sum + cell[2], 0);
    for (const cell of cells) {
      const weights = reach.map(hit => hit(cell));
      const peak = Math.max(0, ...weights);
      if (!peak) continue;
      const share = cell[2] * scale * peak / weights.reduce((sum, w) => sum + w, 0);
      weights.forEach((w, i) => {
        if (w) loads[i][code] = (loads[i][code] ?? 0) + share * w;
      });
    }
  }
  return loads;
}

function middle(values: number[]) {
  if (!values.length) return 0;
  const sorted = values.sort((a, b) => a - b);
  return (sorted[Math.floor((sorted.length - 1) / 2)] + sorted[Math.floor(sorted.length / 2)]) / 2;
}

export function storeCapacity(loads: Record<string, number>[], codes: string[], perStore: number) {
  let reachable = 0, served = 0;
  for (const load of loads) {
    const total = Object.values(load).reduce((sum, n) => sum + n, 0);
    if (!total) continue;
    const local = codes.reduce((sum, code) => sum + (load[code] ?? 0), 0);
    reachable += local;
    served += local * Math.min(1, perStore / total);
  }
  return { reachable, served };
}

function covered(rows: ReturnType<typeof cantonReach>, units: (code: string) => number | undefined) {
  let total = 0, reach = 0;
  for (const { code, share } of rows) {
    const count = units(code);
    if (count == null) return undefined;
    total += count;
    reach += count * share;
  }
  return total ? { rate: 100 * reach / total, percent: (100 * reach / total).toFixed(1) + "%", amount: Math.round(reach).toLocaleString("en-US") + " / " + total.toLocaleString("en-US") } : undefined;
}

type Brand = { make: string; name: string };
const noPlan: Point[] = [];

export default function SwissRadiusCoverage({ weighted, setWeighted, model, brands, planned = noPlan, units, region, excludeAI, select, km, setKm, setExcludeAI, names }: {
  model?: string; names: Record<string, string>; setExcludeAI: (value: boolean) => void;
  weighted: boolean; setWeighted: (value: boolean) => void;
  km: number; setKm: (km: number) => void;
  brands: Brand[]; planned?: Point[]; region?: string; excludeAI: boolean;
  units: (code: string, make?: string, bev?: boolean) => number | undefined;
  select: (make: string, code: string) => void;
}): ReactElement {
  const networks = useMemo(() => {
    const groups: (Brand & { sites: Point[] })[] = brands.map(({ make, name }) => ({ make, name, sites: salesSites([make], "", "", false) }));
    if (planned.length) groups.unshift({ make: "", name: "O&J plan", sites: planned });
    return groups.map(({ make, name, sites }) => {
      const rows = cantonReach(sites, km, make ? planned : [], weighted);
      const reachedResidents = rows.reduce((sum, row) => sum + inhabitants[row.code] * row.share, 0);
      return { make, name, sites, count: sites.length, rows, perStore: sites.length ? reachedResidents / sites.length : 0,
        charging: sampleReach(contextPoints.charging, sites, km),
        malls: sampleReach(malls, sites, km), streets: sampleReach(districts, sites, km) };
    });
  }, [brands, planned, km, weighted]);
  const scores = networks.map(network => {
    const { make } = network;
    const rows = network.rows.filter(({ code }) => (!region || code === region) && (!excludeAI || code !== "AI"));
    const codes = rows.map(row => row.code);
    const people = covered(rows, code => inhabitants[code]);
    const pop = people && people.amount + " · " + people.percent;
    const brand = make ? covered(rows, code => units(code, make)) : undefined;
    const gaps = brand && planned.length ? rows.map(({ code, gap }) => ({
      make, name: network.name, code, value: gap * (units(code, make) ?? 0), people: gap * inhabitants[code],
    })) : [];
    const target = rows.reduce((sum, row) => sum + inhabitants[row.code] * row.share, 0);
    return { ...network, rows, target, gaps, brand, pop, charging: network.charging(codes), retail: network.malls(codes), streets: network.streets(codes),
      market: covered(rows, units), bev: covered(rows, code => units(code, undefined, true)) };
  });
  const plan = scores.find(item => !item.make);
  const loads = useMemo(() => catchmentLoads(planned, km, weighted), [planned, km, weighted]);
  const peers = scores.filter(s => s.make && s.count > 0);
  const perStore = middle(peers.map(s => s.perStore).filter(n => n > 0));
  const codes = plan?.rows.map(row => row.code) ?? [];
  const residentsHere = codes.reduce((sum, code) => sum + inhabitants[code], 0);
  const target = middle(peers.map(s => s.target));
  const { reachable, served } = storeCapacity(loads, codes, perStore);
  const gapStores = perStore ? Math.max(0, (target - served) / perStore) : 0;
  const rate = (people: number) => (100 * people / residentsHere).toFixed(1) + "%";
  const ranked = scores.flatMap(item => item.gaps).filter(g => g.value >= 0.5)
    .sort((a, b) => b.value - a.value || b.people - a.people);
  const top = ranked[0];
  const comparison = scores.find(item => item.make === top?.make);
  const incomeCode = region || top?.code || "CH";
  const median = medians[incomeCode];
  const official = samples.charging.official;
  const locations: Record<string, number> = official.locations;
  const market = region || "CH";
  const second = ranked.find(g => g.code !== top?.code);
  const opportunities = useMemo(() => {
    if (!plan || !comparison || !top) return [];
    const oj = proximity(plan.sites, km, weighted), rival = proximity(comparison.sites, km, weighted);
    return contextPoints.retail.filter(p => p.code === top.code && rival(p.position) > oj(p.position)).map(p => {
      const [lon, lat] = p.position;
      const near = proximity([{ lon, lat }], 3);
      return { ...p, nearby: contextPoints.charging.filter(s => near(s.position)).length };
    }).sort((a, b) => b.nearby - a.nearby);
  }, [plan?.sites, comparison?.sites, km, top?.code, weighted]);
  const best = opportunities[0];
  const localTarget = top ? middle(peers.map(p => (p.rows.find(r => r.code === top.code)?.share ?? 0) * inhabitants[top.code])) : 0;
  const shortfall = top ? localTarget - storeCapacity(loads, [top.code], perStore).served : 0;
  const priority = !peers.some(p => p.brand) || !perStore || !residentsHere ? "unknown"
    : top && top.code !== "AI" && shortfall >= perStore ? "high"
    : top || gapStores >= 0.05 ? "watch" : "met";
  const primary = plan && comparison && peers.length > 3 ? [plan, comparison] : scores;
  const more = scores.filter(item => !primary.includes(item));
  const renderNetwork = ({ make, name, count, pop, market, brand, bev, charging, retail, streets }: typeof scores[number]) => {
    const oj = plan && brand && covered(plan.rows, code => units(code, make));
    const delta = oj && brand ? brand.rate - oj.rate : undefined;
    return <details key={name} className="swiss-radius-row">
      <summary>{name} · {count} {count === 1 ? "site" : "sites"} <b>{market?.percent ?? "—"}</b></summary>
      <span>Market registrations · {market?.amount ?? "—"}</span>
      {make && <span>{model || name} registrations · {brand ? brand.percent + " · " + brand.amount : "—"}</span>}
      {oj && delta != null && <span>O&amp;J reach of the same demand · {oj.percent} · Rival gap {delta > 0 ? "+" : ""}{delta.toFixed(1)} pp</span>}
      <span>BEV cars · {bev ? bev.percent + " · " + bev.amount : "—"}</span>
      <span>Population · {pop ?? "—"}</span>
      <small>Mapped samples within {km} km</small>
      <span>Charging stations · {charging}</span>
      <span>Shopping centres · {retail}</span>
      <span>Retail streets · {streets}</span>
    </details>;
  };
  return <>
    {plan && residentsHere > 0 && <details className="swiss-advice" aria-label="Network recommendation" data-priority={priority}>
      <summary><b>{{ high: "Priority", watch: "Watch", met: "On target", unknown: "Insufficient data" }[priority]}</b>
        {top?.code === "AI" ? `AI · ${top.name} · Verify fleet registrations` : top ? `${top.code} · ${top.name}${model ? " " + model : ""} · Gap: ~${number(top.value)} registrations` :
          priority === "unknown" ? "No comparable registrations" : priority === "watch" ? "Review capacity" : "No material gap"}
        <i>Details</i>
      </summary>
      {top && <>
        <strong>Review {names[top.code]} against {top.name}</strong>
        <span>Estimated access gap: {number(top.people)} residents and {number(top.value)} {model || top.name} registrations. Not a sales forecast.</span>
        {top.code === "AI" && <small>Check for fleet registrations in Appenzell Innerrhoden.</small>}
        {top.code === "AI" && !region && <button type="button" onClick={() => setExcludeAI(true)}>Recalculate without AI ↗</button>}
        {best && top.code !== "AI" && <span>Scout <a target="_blank" rel="noreferrer" href={"https://www.google.com/maps/search/?api=1&query=" + best.position[1] + "," + best.position[0]}>{best.label} ↗</a>
          {" · "}{best.nearby} mapped charging stations within 3 km</span>}
        <button type="button" onClick={() => select(top.make, top.code)}>View {top.name} · {top.code} ↗</button>
        {second && <button type="button" onClick={() => select(second.make, second.code)}>
          Next: {second.code} · {second.name} · ~{number(second.value)} registrations ↗
        </button>}
      </>}
    </details>}
    {excludeAI && <button type="button" onClick={() => setExcludeAI(false)}>AI excluded · Restore</button>}
    <div role="group" aria-label="Reach method" className="swiss-switch swiss-method">
      <button type="button" aria-pressed={weighted} onClick={() => setWeighted(true)}>Distance weighted</button>
      <button type="button" aria-pressed={!weighted} onClick={() => setWeighted(false)}>Within radius</button>
    </div>
    <details>
      <summary>Radius · {km} km</summary>
      <RadiusControl km={km} setKm={setKm} />
    </details>
    {primary.map(renderNetwork)}
    {!!more.length && <details>
      <summary>{more.length} more networks</summary>
      {more.map(renderNetwork)}
    </details>}
    {plan && residentsHere > 0 && perStore > 0 && <details className="swiss-capacity" aria-label="Site capacity">
      <summary>Capacity · {gapStores >= 0.05 ? "Below benchmark" : "On target"}</summary>
      <span>{region ? names[region] : excludeAI ? "Switzerland excluding AI" : "Switzerland"} · {number(residentsHere)} residents</span>
      <span>{peers.length === 1 ? peers[0].name : "Peer median"} · {number(perStore)} residents / site</span>
      <span>Target {rate(target)} · {(target / perStore).toFixed(1)} site equivalents</span>
      <span>O&amp;J reach {rate(reachable)} · Capacity adjusted {rate(served)}</span>
      {gapStores >= 0.05 && <span>Estimated gap · {gapStores.toFixed(1)} site equivalents</span>}
      <small>Shared demand is split between sites in proportion to access. Capacity is capped at peer reach per site, not an opening quota.</small>
    </details>}
    <details>
      <summary>Market context &amp; method</summary>
      {median != null && !(excludeAI && incomeCode === "AI") && <span>
        {incomeCode} · Median net income <b>CHF {number(median)}</b> per tax unit
        {incomeCode !== "CH" && ` · CH CHF ${number(medians.CH)}`}
      </span>}
      {locations[market] != null && !(excludeAI && (!region || region === "AI")) && <span>
        {market} · {official.month} · {number(locations[market])} public charging locations (monthly average)
      </span>}
      <small>{weighted ? `Full weight to ${km / 2} km, falling linearly to zero at ${km} km.` : `Full weight within ${km} km.`} Nearest site only. Straight-line estimate, not drive time.</small>
      <small>Registrations follow the population distribution within each canton (2 km grid). Market totals ignore brand, model and trim filters. The period applies to registrations only.</small>
      <small>Ranks positive competitor advantages by estimated registrations. Priority requires a local shortfall of at least one site equivalent. O&amp;J sites are planned.</small>
      <small><a href="https://statistik.admin.ch/fr/asset/36681834" target="_blank" rel="noreferrer">FSO · STATPOP 2025</a> · <a href={income.url} target="_blank" rel="noreferrer">Income · {income.year}</a></small>
      <small><a href={official.url} target="_blank" rel="noreferrer">BFE · {official.month}</a> · Mapped charging sample · {samples.charging.asOf}</small>
      <small><a href={samples.retail.url} target="_blank" rel="noreferrer">Retail sample · {samples.retail.asOf}</a></small>
    </details>
  </>;
}
