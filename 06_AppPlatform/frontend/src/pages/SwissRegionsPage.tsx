import { lazy, Suspense, useEffect, useLayoutEffect, useMemo, useRef, useState, type ReactElement } from "react";
import inside from "point-in-polygon";
import { Link } from "react-router-dom";
import { request } from "../api/core";
import geo from "../assets/swiss-cantons.json";
import { isMatched, network } from "./swissSales";
import { CollapsibleFilterSidebar } from "../components/CollapsibleFilterSidebar";
import { SearchSelectFilter } from "../components/SearchSelectFilter";
import { FILTER_ORDER, type FilterKey } from "../dashboardFilters";
import { LoadingSurface } from "../components/LoadingSurface";
import { PageLoadingShell } from "../components/PageFeedback";
import { useAuth } from "../contexts/AuthContext";
import { isAdminRole } from "../utils/pageNavigation";
import { englishLabel } from "../utils/englishLabel";
import { SwissMarketShare } from "./SwissMarketShare";
import { RegionalSpikes, SwissCantonMix } from "./SwissCantonMix";
import type { MapNote } from "./SwissMapNotes";
import type { ReachMethod } from "./swissDriveTime";
import type { ReachControl, ReachMap } from "./SwissRadiusCoverage";
import { shiftPeriod } from "../utils/marketScanInsights";
import "./SwissRegionsPage.css";

const SwissBusinessMap = lazy(() => import("./SwissBusinessMap"));
const SwissRadiusCoverage = lazy(() => import("./SwissRadiusCoverage"));

const vehicles = [["cars", "Passenger cars"], ["deck", "SwissDeck"], ["bev", "BEV cars"], ["lcv", "LCVs"], ["all", "All vehicles"]] as const;
type Vehicle = typeof vehicles[number][0];
type Counts = Record<string, number>;
export type Month = Partial<Record<Exclude<Vehicle, "all">, Counts>>;
type Dimension = Exclude<FilterKey, "country"> | "registration";
type Selections = Partial<Record<Dimension, string[]>>;
export type MapFilters = {
  filters: Selections; selected: string; planSearch: string; matchedOnly: boolean;
  vehicle: Vehicle; start: string; period: string;
};
type PlannedDealer = {
  name: string; address: string; lat: number; lon: number; plannedMonth: string; approximate: boolean;
};
type Dataset = {
  months: Record<string, Month>; updatedAt?: string; options?: Selections; unavailable?: string[];
  plannedDealers?: PlannedDealer[];
  mapNotes?: MapNote[];
};
const dimensionLabels: Record<Dimension, string> = {
  body_type: "Body style", segment: "Segment", powertrain: "Powertrain", origin: "Brand origin",
  make: "Brand", model: "Model", version: "Version", registration: "Registration type",
};
const dimensions = FILTER_ORDER.filter(
  (field): field is { key: Exclude<FilterKey, "country">; label: string } => field.key !== "country",
).map<Dimension>(({ key }) => key).concat("registration").map(key => ({ key, label: dimensionLabels[key] }));

const names: Record<string, string> = {
  AG: "Aargau", AI: "Appenzell Innerrhoden", AR: "Appenzell Ausserrhoden", BE: "Bern",
  BL: "Basel-Landschaft", BS: "Basel-Stadt", FR: "Fribourg", GE: "Genève", GL: "Glarus",
  GR: "Graubünden", JU: "Jura", LU: "Luzern", NE: "Neuchâtel", NW: "Nidwalden",
  OW: "Obwalden", SG: "St. Gallen", SH: "Schaffhausen", SO: "Solothurn", SZ: "Schwyz",
  TG: "Thurgau", TI: "Ticino", UR: "Uri", VD: "Vaud", VS: "Valais", ZG: "Zug", ZH: "Zürich",
};

function format(value?: number): string {
  return value?.toLocaleString("en-US") ?? "—";
}

function countsFor(month: Month, vehicle: Vehicle): Counts {
  if (vehicle !== "all") return month[vehicle] ?? {};
  const counts: Counts = { ...month.cars };
  for (const [code, count] of Object.entries(month.lcv ?? {})) counts[code] = (counts[code] ?? 0) + count;
  return counts;
}

function incompleteTotal(month: Month, code: string): boolean {
  return month.cars?.[code] == null || month.lcv?.[code] == null;
}

// No selected canton means all mapped cantons, never FL or unknown regions.
const cantonCodes = geo.features.map(feature => feature.properties.code);

const modes = { rolling12: "Rolling 12", ytd: "YTD", month: "Month" };
type Mode = keyof typeof modes | { start: string };

function modeLabel(mode: Mode): string {
  return typeof mode === "string" ? modes[mode] : "Custom range";
}

function priorMode(mode: Mode): Mode {
  return typeof mode === "string" ? mode : { start: shiftPeriod(mode.start, -12) };
}

function startOf(period: string, mode: Mode): string {
  if (typeof mode !== "string") return mode.start;
  if (!period || mode === "month") return period;
  return mode === "rolling12" ? shiftPeriod(period, -11) : period.slice(0, 4) + "-01";
}

// Require a real value for every calendar month. An explicit zero is not a gap.
function periodMonth(months: Dataset["months"], period: string, mode: Mode): Month {
  const last = months[period];
  if (!last) return {};
  const start = startOf(period, mode);
  if (start === period) return last;
  const result: Month = {};
  for (const key of ["cars", "bev", "lcv", "deck"] as const) {
    if (!last[key]) continue;
    const sums = { ...last[key] };
    for (let p = shiftPeriod(period, -1); p >= start; p = shiftPeriod(p, -1)) {
      const counts = months[p]?.[key];
      for (const code of Object.keys(sums)) {
        if (counts?.[code] == null) delete sums[code];
        else sums[code] += counts[code];
      }
    }
    if (Object.keys(sums).length) result[key] = sums;
  }
  return result;
}

function registrationTotal(month: Month, vehicle: Vehicle, scope: string | string[] | null): number | undefined {
  const codes = typeof scope === "string" ? [scope] : scope ?? cantonCodes;
  const counts = countsFor(month, vehicle);
  let total = 0;
  for (const canton of codes) {
    if (counts[canton] == null || (vehicle === "all" && incompleteTotal(month, canton))) return undefined;
    total += counts[canton];
  }
  return total;
}

type BrandVolumes = Record<string, Dataset["months"]>;

const productivityModes = { launch: "Monthly since launch", window: "Monthly in period", total: "Period total" };
type ProductivityMode = keyof typeof productivityModes;

function siteProductivity(months: Dataset["months"], vehicle: Vehicle, codes: string[], period: string,
  mode: Mode, basis: ProductivityMode, area?: { units: number; stores: number; code?: string }) {
  if (!area?.stores) return { value: "—" };
  const { stores, code } = area;
  const unitsAt = (key: string, local = false) =>
    registrationTotal(months[key] ?? {}, vehicle, local && code ? code : codes);
  const perSite = (units: number) => (units / stores).toLocaleString("en-US", { maximumFractionDigits: 2 });
  const recent = [0, 1, 2, 3, 4, 5].map(n => unitsAt(shiftPeriod(period, -n), true));
  function mean(from: number) {
    const values = recent.slice(from, from + 3);
    return values.every(value => value != null) ? values.reduce((a, b) => a + b, 0) / 3 : undefined;
  }
  function growth(label: string, current?: number, previous?: number) {
    if (current == null || previous == null || current < previous * 1.5 || current - previous < Math.max(5, stores)) return;
    const change = previous ? "+" + Math.round(100 * (current / previous - 1)) + "%" : "new activity";
    return label + " " + change + " · " + perSite(current) + "/site vs " + perSite(previous) + " prior 3-mo avg";
  }
  const spike = [growth("Latest month", recent[0], mean(1)), growth("3-mo avg", mean(0), mean(3))].filter(Boolean).join("; ");
  if (basis === "total") return { value: perSite(area.units), spike };
  const keys = Object.keys(months).filter(key => /^\d{4}-(0[1-9]|1[0-2])$/.test(key) && key <= period).sort();
  const start = basis === "window" ? startOf(period, mode) : keys.find(key => (unitsAt(key) ?? 0) > 0);
  if (!start) return { value: "—", spike };
  let units = 0, count = 0;
  for (let key = start; key <= period; key = shiftPeriod(key, 1)) {
    const value = unitsAt(key, true);
    if (value == null) return { value: "—", note: "Missing " + key, spike };
    units += value;
    count++;
  }
  const note = start + (basis === "launch" && unitsAt(shiftPeriod(start, -1)) == null ? " (first observed)" : "")
    + " · " + count + (count === 1 ? " month" : " months");
  return { value: perSite(units / count), note, spike };
}

function sharedSites(makes: string[], matchedOnly: boolean) {
  return network.addresses.map(site => site.listings.filter(row => !matchedOnly || isMatched(row)).map(row => row.make).filter(make => makes.includes(make)))
    .filter(group => group.length > 1);
}

function SharedAddresses({ points, shared }: { points: number; shared: ReturnType<typeof sharedSites> }): ReactElement {
  const addresses = points - shared.reduce((sum, group) => sum + group.length - 1, 0);
  const pairs = network.brands.flatMap(({ make, name }, i) => network.brands.slice(i + 1).flatMap(other => {
    const count = shared.filter(group => group.includes(make) && group.includes(other.make)).length;
    return count ? [{ label: name + " × " + other.name, count }] : [];
  })).sort((a, b) => b.count - a.count);
  return <div>
    <strong>{points} brand sites · {addresses} addresses · {shared.length} shared</strong>
    {pairs.length > 0 && <details>
      <summary>{pairs[0].label} · {pairs[0].count} shared addresses</summary>
      {pairs.map(pair => <span key={pair.label}>{pair.label} · {pair.count}</span>)}
      <small>An address can appear in multiple pairs.</small>
    </details>}
  </div>;
}

function NetworkSnapshot({ canton, matchedOnly }: { canton: string | null; matchedOnly: boolean }): ReactElement {
  const brands = (matchedOnly ? network.matchedBrands : network.brands).filter(b => !b.partial);
  const rows = brands.map(({ name, sites, residents20km }) => ({
    name, total: Object.values(sites).reduce((sum, value) => sum + value, 0),
    local: canton ? (sites as Partial<Counts>)[canton] ?? 0 : null, covered: 100 * residents20km / network.population,
  })).sort((a, b) => b.covered - a.covered);
  return <details className="swiss-match">
    <summary>National network snapshot · 20 km</summary>
    <SharedAddresses points={rows.reduce((sum, row) => sum + row.total, 0)} shared={sharedSites(brands.map(b => b.make), matchedOnly)} />
    {rows.map(row => <span key={row.name}>{row.name} · {row.total} sites · Population {row.covered.toFixed(1)}%{canton && ` · ${names[canton]} ${row.local} sites`}</span>)}
    <small>STATPOP 2025 · Residents within 20 km, counted once.</small>
    <a href={network.source} target="_blank" rel="noreferrer">Source ↗</a>
  </details>;
}

function BrandComparison({ matchedOnly, filters, available, period, mode, vehicle, select, region, planned, radius, heatmap }: {
  heatmap?: ReachControl;
  matchedOnly: boolean;
  radius: { method?: ReachMethod; setMethod: (value: ReachMethod) => void; km: number; setKm: (km: number) => void; excludeAI: boolean; setExcludeAI: (exclude: boolean) => void; auto: boolean };
  mode: Mode;
  planned?: PlannedDealer[];
  region?: string;
  filters: Selections; available: string[]; period: string; vehicle: Vehicle; select: (make: string, code: string) => void;
}): ReactElement {
  const brands = useMemo(() => (matchedOnly ? network.matchedBrands : network.brands).filter(({ make, partial }) =>
    !partial && (filters.make?.length ? filters.make : available).includes(make)), [filters.make, available, matchedOnly]);
  const [result, setResult] = useState<{ filters: Selections; byMake?: BrandVolumes; market?: Dataset["months"] }>();
  const [basis, setBasis] = useState<ProductivityMode>("launch");
  const [expanded, setRadiusOpen] = useState<boolean>();
  const radiusOpen = expanded ?? (radius.auto && Boolean(planned?.length));
  const { excludeAI, setExcludeAI } = radius;
  useEffect(() => {
    if (!brands.length) return;
    const controller = new AbortController();
    void request<{ byMake: BrandVolumes; market: Dataset["months"] }>("/market-scan/swiss-regions/query?by_make=true", {
      method: "POST", signal: controller.signal,
      body: JSON.stringify({ ...filters, make: brands.map(b => b.make) }),
    }).then(({ byMake, market }) => {
      if (!controller.signal.aborted) setResult({ filters, byMake, market });
    }).catch(() => {
      if (!controller.signal.aborted) setResult({ filters });
    });
    return () => controller.abort();
  }, [brands, filters]);
  if (!brands.length) return <p role="status">{network.brands.some(b => b.partial && filters.make?.includes(b.make))
    ? "Partial network · Excluded from reach and rankings." : "No verified network for this selection."}</p>;
  if (result?.filters !== filters) return <span role="status">Comparing sites and registrations…</span>;
  if (!result.byMake) return <p role="alert">Comparison unavailable. The map is still available.</p>;
  const { byMake } = result;
  const model = filters.model?.length === 1 ? filters.model[0] : undefined;
  const codes = cantonCodes.filter(code => !excludeAI || code !== "AI");
  const market = periodMonth(result.market ?? {}, period, mode);
  const volumesByMake = Object.fromEntries(Object.entries(result.byMake).map(([make, months]) =>
    [make, periodMonth(months, period, mode)]));
  const rows = brands.flatMap(({ make, name, sites, residents20km }) => {
    const volumes = volumesByMake[make];
    if (!volumes) return [];
    const locations: Partial<Counts> = sites;
    const cantons = codes.flatMap(code => {
      const units = registrationTotal(volumes, vehicle, code);
      return units == null ? [] : [{ code, units, stores: locations[code] ?? 0 }];
    });
    const total = cantons.reduce((sum, c) => sum + c.units, 0);
    const stores = cantons.reduce((sum, c) => sum + c.stores, 0);
    if (!total || !stores || cantons.length !== codes.length) return [];
    const covered = cantons.filter(c => c.stores > 0);
    const reach = 100 * covered.reduce((sum, c) => sum + c.units, 0) / total;
    const gaps = cantons.map(c => ({ ...c, gap: 100 * (c.units / total - c.stores / stores) }))
      .sort((a, b) => b.gap - a.gap);
    const match = 100 - gaps.reduce((sum, c) => sum + Math.abs(c.gap), 0) / 2;
    const local = gaps.find(c => c.code === region);
    const national = siteProductivity(byMake[make], vehicle, codes, period, mode, basis, { units: total, stores });
    const productivity = region ? siteProductivity(byMake[make], vehicle, codes, period, mode, basis, local) : national;
    return [{ name, make, match, reach, stores, total, residents20km, local, national, productivity, presence: covered.length, gaps: gaps.filter(c => c.gap >= 0.05).slice(0, 3) }];
  }).sort((a, b) => b.match - a.match);
  const first = rows[0];
  const units = rows.reduce((sum, row) => sum + row.total, 0);
  const points = rows.reduce((sum, row) => sum + row.stores, 0);
  const shared = sharedSites(rows.map(row => row.make), matchedOnly);
  const showOverlap = !excludeAI && rows.length > 1;
  const omitted = (filters.make?.length ? filters.make : brands.map(b => b.make))
    .filter(make => !rows.some(row => row.make === make));
  const priority = rows.flatMap(row => {
    const gap = region ? row.local : row.gaps[0];
    return gap && gap.gap >= 0.05 ? [{ ...gap, name: row.name, make: row.make }] : [];
  }).sort((a, b) => b.gap - a.gap)[0];
  const coverage = result.market && <details className="swiss-match" open={radiusOpen} onToggle={e => setRadiusOpen(e.currentTarget.open)}>
    <summary><strong>{typeof radius.method === "object" ? `Population within ${radius.method.minutes} min by car` :
      radius.method ? "Estimated registration reach" : "Population reach · 20 min by car"} · {region || "CH"}</strong></summary>
    {(radiusOpen || heatmap?.make !== undefined) && <Suspense fallback={<span role="status">Loading population grid…</span>}>
      <SwissRadiusCoverage matchedOnly={matchedOnly} method={radius.method} setMethod={radius.setMethod} model={model} names={names} setExcludeAI={setExcludeAI} km={radius.km} setKm={radius.setKm} brands={brands} planned={planned} region={region} excludeAI={excludeAI}
        heatmap={heatmap} select={select} units={(code, make, bev) => registrationTotal(
          (make ? volumesByMake[make] : market) ?? {}, bev ? "bev" : vehicle, code)} />
    </Suspense>}
  </details>;
  return <>
  {!model && coverage}
  {rows.length > 0 && <div className="swiss-productivity">
    <div role="group" aria-label="Sales per site basis" className="swiss-switch">
      {(Object.keys(productivityModes) as ProductivityMode[]).map(key =>
        <button type="button" key={key} aria-pressed={basis === key} onClick={() => setBasis(key)}>{productivityModes[key]}</button>)}
    </div>
  </div>}
  {region !== undefined && rows.length > 0 && <section className="swiss-verdict" aria-label="Competitor performance">
    <strong>{region ? names[region] : "Switzerland"} · {period} {modeLabel(mode)}</strong>

    {(!planned?.length || !result.market) && (priority ? <button onClick={() => select(priority.make, priority.code)}>
      Review {names[priority.code]} · {priority.name} registration share exceeds site share by {priority.gap.toFixed(1)} pp ↗
    </button> : <span>{region && excludeAI && region === "AI" ? "AI excluded" : "No material site shortfall."}</span>)}
    <table>
      <thead><tr><th>Brand</th><th>Sites</th><th>Registrations</th><th>{basis === "total" ? "Per site" : "Per site / mo"}</th></tr></thead>
      <tbody>{rows.map(row => {
        const area = region ? row.local : { stores: row.stores, units: row.total };
        return <tr key={row.make}><th>{row.name}{model && " · " + model}{row.productivity.spike && <small className="swiss-spike">Spike</small>}</th><td>{format(area?.stores)}</td>
          <td>{format(area?.units)}</td><td>{row.productivity.value}</td></tr>;
      })}</tbody>
    </table>
    {rows.map(row => row.productivity.spike && <span key={row.make} className="swiss-spike">
      {row.name}{model && " · " + model} · {period} · {row.productivity.spike}
    </span>)}
    <details><summary>Sales per site · Details</summary>
      {rows.map(row => row.productivity.note && <small key={row.make}>{row.name} · {row.productivity.note}</small>)}
      <small>{basis === "launch" ? "From the first recorded Swiss registration, including zero months." :
        basis === "window" ? "Average across all selected months, including zeros." : "Total in the selected period."} Registrations per current site, not reported dealer sales.</small>
      <small>Spike: latest month or three-month average vs prior three months. At least +50%, +1 per site and +5 overall. Missing months are excluded.</small>
    </details>
  </section>}
  {model && coverage}
  <details className="swiss-match">
    <summary>
      <strong>Network fit{excludeAI && " · Excluding AI"}</strong>
      {first ? <span>{first.name}{rows.length > 1 ? " · Best fit" : ""} · {first.match.toFixed(1)}%</span>
        : <span>No comparable registrations for this period.</span>}
    </summary>
    <label><input type="checkbox" checked={excludeAI} onChange={e => setExcludeAI(e.target.checked)} /> Exclude AI from comparison</label>
    {showOverlap && <SharedAddresses points={points} shared={shared} />}
    {rows.map(({ name, make, stores, total, presence, match, reach, gaps, residents20km, national }) =>
      <div key={make}>
        <b>{name} · Fit {match.toFixed(1)}%</b>
        <span>{stores} sites / {presence} cantons · {reach.toFixed(1)}% of {format(total)} registrations in cantons with a site</span>
        <span>National per site · {productivityModes[basis]} {national.value}{national.note && " · " + national.note}{!excludeAI && ` · Population within 20 km ${(100 * residents20km / network.population).toFixed(1)}%`}</span>
        {rows.length > 1 && <span>Site share {(100 * stores / points).toFixed(1)}% · Registration share {(100 * total / units).toFixed(1)}%</span>}
        {showOverlap && <span>Shared addresses {shared.filter(group => group.includes(make)).length} / {stores} sites</span>}
        {gaps.length > 0 && <small>Registration share exceeds site share</small>}
        {gaps.map(c => <button key={c.code} type="button" onClick={() => select(make, c.code)}>
          {names[c.code]} · {format(c.units)} registrations / {c.stores} sites · +{c.gap.toFixed(1)} pp ↗
        </button>)}
      </div>)}
    {omitted.length > 0 && <small>Unranked: {omitted.join(", ")}</small>}
    <small>Fit sums the smaller of site share and registration share in each canton. It measures distribution, not proximity.</small>
    {brands.map(b => <a key={b.make} href={b.url} target="_blank" rel="noreferrer">{b.name} · {b.asOf ?? network.asOf} ↗</a>)}
  </details></>;
}

function compareLastYear(months: Dataset["months"], period: string, vehicle: Vehicle, code: string | null, mode: Mode): string {
  const baseline = shiftPeriod(period, -12);
  const now = registrationTotal(periodMonth(months, period, mode), vehicle, code);
  const then = registrationTotal(periodMonth(months, baseline, priorMode(mode)), vehicle, code);
  const label = modeLabel(mode) + ": ";
  if (now == null) return mode !== "month" ? label + "Missing months" : "YoY unavailable: incomplete data";
  const prefix = mode !== "month" ? `${label}${format(now)} · Prior year` : baseline;
  if (then == null) return mode !== "month" ? prefix + " unavailable" : "YoY unavailable: incomplete data";
  const delta = now - then, sign = delta > 0 ? "+" : "";
  const rate = then > 0 ? `YoY ${sign}${(100 * delta / then).toFixed(1)}%` : "Zero prior-year base";
  return `${prefix}: ${format(then)} · ${sign}${format(delta)} · ${rate}`;
}

function swissBevBenchmark(current: Month, ytd: boolean, share: number): string {
  const label = ytd ? "Swiss period share" : "Swiss monthly share";
  const cars = registrationTotal(current, "cars", null);
  const electric = registrationTotal(current, "bev", null);
  if (!cars || electric == null) return `${label} unavailable`;
  const national = 100 * electric / cars;
  const gap = share - national;
  const comparison = gap === 0 ? "In line"
    : `${Math.abs(gap) < 0.05 ? "<0.1" : Math.abs(gap).toFixed(1)} pp ${gap > 0 ? "above" : "below"}`;
  return `${label} ${national.toFixed(1)}% · ${comparison}`;
}

function bevMix(months: Dataset["months"], period: string, code: string | null, mode: Mode): ReactElement {
  const current = periodMonth(months, period, mode);
  const ytd = mode !== "month";
  const label = modeLabel(mode) + " BEV share: ";
  const cars = registrationTotal(current, "cars", code);
  const electric = registrationTotal(current, "bev", code);
  const scope = ytd ? "Period" : "Monthly";
  if (cars == null || electric == null) {
    return <span>{ytd ? label + "Missing months" : "Monthly BEV share unavailable"}</span>;
  }
  if (!cars) return <span>{scope} BEV share unavailable: no passenger cars</span>;
  const share = 100 * electric / cars;
  const baseline = periodMonth(months, shiftPeriod(period, -12), priorMode(mode));
  const priorCars = registrationTotal(baseline, "cars", code);
  const priorElectric = registrationTotal(baseline, "bev", code);
  let change: string;
  if (priorCars == null || priorElectric == null) change = ": prior year unavailable";
  else if (!priorCars) change = ": no prior-year passenger cars";
  else {
    const prior = 100 * priorElectric / priorCars;
    const delta = Number((share - prior).toFixed(1));
    change = ` ${delta > 0 ? "+" : ""}${delta.toFixed(1)} pp · Prior year ${prior.toFixed(1)}%`;
  }
  return <div>
    <span>{ytd ? label : code ? "Canton BEV share " : "National BEV share "}{share.toFixed(1)}% ({format(electric)} / {format(cars)})</span>
    {code && <><br /><span>{swissBevBenchmark(current, ytd, share)}</span></>}
    <br /><span>{scope} YoY{change}</span>
  </div>;
}

function cantonAt(point: [number, number]): string | undefined {
  const matches = geo.features.filter(feature => {
    const shape = feature.geometry as GeoJSON.Polygon | GeoJSON.MultiPolygon;
    const polygons = shape.type === "Polygon" ? [shape.coordinates] : shape.coordinates;
    return polygons.some(([outer, ...holes]) => inside(point, outer) && !holes.some(hole => inside(point, hole)));
  });
  return matches.length === 1 ? matches[0].properties.code : undefined;
}

export default function SwissRegionsPage(): ReactElement {
  const { user, token } = useAuth();
  const admin = isAdminRole(user?.role);
  if (!admin && user?.primaryCountry !== "CH" && !user?.secondaryCountries.includes("CH")) {
    return <p className="alert">
      Swiss market (CH) access required.{" "}
      {token ? "Please contact your administrator." :
        <Link className="btn btn-primary" to="/login?redirect=%2Fmarket%2Fswiss-regions">Sign in to SwissDeck</Link>}
    </p>;
  }
  return <SwissMap key={user?.username} canPlan={admin || user?.role === "editor"} />;
}

function SwissMap({ canPlan }: { canPlan: boolean }): ReactElement {
  const [report, setReport] = useState<Dataset | null>(null);
  const [loadError, setLoadError] = useState<string>("");
  const [collapsed, setCollapsed] = useState(true);
  const [filters, setFilters] = useState<Selections>({});
  const [result, setResult] = useState<{ filters: Selections; data?: Dataset; error?: string }>();
  const [month, setMonth] = useState<string>("");
  const [vehicle, setVehicle] = useState<Vehicle>("cars");
  const [chosenMode, setMode] = useState<Mode>();
  const [matchedOnly, setMatchedOnly] = useState(false);
  const [km, setKm] = useState(28);
  const [method, setMethod] = useState<ReachMethod>();
  const [heatMake, setHeatMake] = useState<string>();
  const [heat, setHeat] = useState<ReachMap>();
  const [excludeAI, setExcludeAI] = useState(false);
  const [rankGrowth, setRankGrowth] = useState(false);
  const [selected, setSelected] = useState<string>("");
  const [locations, setLocations] = useState<string>("");
  const [view, setView] = useState<"network" | "shops" | "cantons">("network");
  const [planSearch, setPlanSearch] = useState("");
  const [layers, setLayers] = useState({
    rivals: true, planned: false, shade: false, population: false, charging: false, retail: false,
  });
  const hasPlan = Boolean(report?.plannedDealers?.length);
  const planning = view === "network" && layers.planned && hasPlan;
  const overlay = planning && layers.rivals;
  const registrations = view !== "shops";
  const [showDemand, setShowDemand] = useState(false);
  const needsReport = registrations || showDemand;
  const active = dimensions.filter(({ key }) => filters[key]?.length);
  const filtering = registrations && active.length > 0;
  const response = result?.filters === filters ? result : undefined;
  const data = filtering ? response?.data : report;
  const error = filtering ? response?.error : loadError;

  useEffect(() => {
    if (!filtering || response) return;
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      void request<Dataset>("/market-scan/swiss-regions/query", {
        method: "POST", body: JSON.stringify(filters), signal: controller.signal,
      }).then(next => {
        if (!controller.signal.aborted) setResult({ filters, data: next });
      }).catch(() => {
        if (!controller.signal.aborted) setResult({ filters, error: "Could not apply filters." });
      });
    }, 180);
    return () => { window.clearTimeout(timer); controller.abort(); };
  }, [filtering, filters, response]);

  useEffect(() => {
    if (!needsReport || report) return;
    setLoadError("");
    const controller = new AbortController();
    request<Dataset>("/market-scan/swiss-regions", { signal: controller.signal }).then(next => {
      if (!controller.signal.aborted) setReport(next);
    }).catch(() => {
      if (!controller.signal.aborted) setLoadError("Could not load the canton report. Reload the page.");
    });
    return () => controller.abort();
  }, [needsReport, report]);

  const periods = Object.keys(report?.months ?? {}).sort();
  const latest = periods.at(-1) ?? "";
  const period = month || latest;
  const mode = chosenMode ?? (periods.length >= 12 ? "rolling12" : "month");
  const start = startOf(period, mode);
  function changeRange(from: string, to: string): void {
    if (!periods.includes(from) || !periods.includes(to) || from > to) return;
    setMode(from === to ? "month" : { start: from });
    setMonth(to);
  }
  const startIndex = Math.max(0, periods.indexOf(start));
  const endIndex = periods.indexOf(period);
  const step = 100 / Math.max(1, periods.length - 1);
  const missing: string[] = [];
  for (let p = start; p && p <= period; p = shiftPeriod(p, 1)) {
    if (!report?.months[p]) missing.push(p);
  }
  const summary = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => {
    if (view === "network" && selected && summary.current) summary.current.scrollTop = 0;
  }, [selected, view]);
  const selectedRow = useRef<HTMLButtonElement>(null);
  useLayoutEffect(() => {
    const row = selectedRow.current;
    const list = row?.parentElement;
    if (!row || !list) return;
    // Scroll only the ranking, never its enclosing sidebar or the map page.
    const reveal = (): void => {
      const bounds = list.getBoundingClientRect();
      const { top, bottom } = row.getBoundingClientRect();
      if (top < bounds.top) list.scrollTop += Math.floor(top - bounds.top);
      else if (bottom > bounds.bottom) list.scrollTop += Math.ceil(bottom - bounds.bottom);
    };
    reveal();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(reveal);
    observer.observe(list);
    return () => observer.disconnect();
  }, [registrations, selected, period, start, vehicle]);

  const current = periodMonth(data?.months ?? {}, period, mode);
  const previous = rankGrowth ? periodMonth(data?.months ?? {}, shiftPeriod(period, -12), priorMode(mode)) : null;
  const counts = countsFor(current, vehicle);
  const ranking = geo.features.map(({ properties: { code } }) => ({ code, count: counts[code] }))
    .sort((a, b) => (b.count ?? -1) - (a.count ?? -1));
  const max = ranking[0].count;
  const total = Object.values(counts).reduce((sum, value) => sum + value, 0);
  const mapped = ranking.filter(item => item.count != null);
  const mappedTotal = mapped.reduce((sum, { count }) => sum + count, 0);
  const partial = vehicle === "all" && mapped.some(({ code }) => incompleteTotal(current, code));
  const { dealers, invalid } = useMemo(() => {
    if (planning) {
      const query = !overlay ? planSearch.trim().toLowerCase() : "";
      const sites = (report?.plannedDealers ?? []).flatMap(site => {
        const canton = cantonAt([site.lon, site.lat]);
        if ((selected && selected !== canton) || !(site.name + " " + site.address).toLowerCase().includes(query)) return [];
        return [{ ...site, canton, service: "Planned " + site.plannedMonth + (site.approximate ? " · Approximate" : "") }];
      });
      return { dealers: sites, invalid: 0 };
    }
    const lines = locations.split(/\r?\n/).filter(line => line.trim());
    const dealers = lines.flatMap(line => {
      const [name, latitude, longitude, ...address] = line.split(/[,，\t]/).map(part => part.trim());
      const lat = Number(latitude), lon = Number(longitude);
      if (!name || !(lat >= 45.8 && lat <= 47.9 && lon >= 5.9 && lon <= 10.5)) return [];
      return [{ name, lat, lon, address: address.join(", "), canton: cantonAt([lon, lat]) }];
    });
    return { dealers, invalid: lines.length - dealers.length };
  }, [locations, planning, overlay, report?.plannedDealers, selected, planSearch]);
  const pinned = new Set(dealers.flatMap(({ canton }) => canton ? [canton] : []));
  const unmatched = dealers.filter(dealer => !dealer.canton).length;
  const pinnedTotal = mapped.filter(item => pinned.has(item.code)).reduce((sum, item) => sum + item.count, 0);
  const allCantons = !partial && mapped.length === ranking.length;
  const complete = allCantons && !unmatched && !invalid;
  const trendCanton = selected || null;
  const canCompare = complete && mappedTotal > 0;
  const offerYtd = mode === "month" && period && !period.endsWith("-01");
  const rankScope = pinned.size ? "Unpinned cantons" : "All cantons";
  const showRanking = complete && pinned.size < ranking.length;
  const gapRows = data && showRanking
    ? mapped.flatMap(({ code, count }) => {
        const prior = previous ? registrationTotal(previous, vehicle, code) : null;
        if (prior === undefined) return [];
        return [{ code, count, prior, rankValue: prior === null ? count : count - prior }];
      })
    : [];
  const gapTotal = gapRows.reduce((sum, item) => sum + item.count, 0);
  const gaps = showRanking && gapRows.length === ranking.length
    ? gapRows.filter(item => !pinned.has(item.code) && item.rankValue > 0)
        .sort((a, b) => b.rankValue - a.rankValue || b.count - a.count).slice(0, 3)
    : [];
  const showLeaders = showRanking && (offerYtd || rankGrowth || gaps.length > 0);
  const selectedCount = counts[selected];
  const periodLabel = period ? `${vehicles.find(([key]) => key === vehicle)?.[1]} · ${start === period ? period : start + " – " + period}${partial ? " · Partial data" : ""}` : "";
  const scope = vehicle === "bev" ? " BEV" : "";

  const model = filters.model?.length === 1 ? filters.model[0] : undefined;
  const networkMakes = model && !filters.make?.length ? data?.options?.make : filters.make;
  const navigation = <nav className="swiss-views" aria-label="Map views">
    {view !== "network" && <button onClick={() => setView("network")}>Network map</button>}
    {view !== "cantons" && <button onClick={() => setView("cantons")}>Canton registrations</button>}
    {view !== "shops" && <button onClick={() => setView("shops")}>Nearby businesses</button>}
  </nav>;
  return <section className="crud-shell swiss-page" aria-label="Swiss network planning" lang="en">
    <div className="swiss-workspace">
      {registrations && report?.options && <CollapsibleFilterSidebar
        collapsed={collapsed} onToggle={() => setCollapsed(!collapsed)}
        kicker="CH / Filters" title="Registration filters" summary={active.length ? `${active.length} active` : "Switzerland"}
        expandedLabel="Expand registration filters" collapsedLabel="Collapse registration filters"
        expandedTitle="Expand filters" collapsedTitle="Collapse filters">
        <button className="btn btn-sm btn-secondary" onClick={() => setFilters({})}>Reset filters</button>
        {!collapsed && filtering && <div className="swiss-applied">
          {active.map(({ key, label }) => <button key={key} type="button"
            onClick={() => setFilters({ ...filters, [key]: [] })}>
            {label} · {filters[key]?.slice(0, 2).map(value => englishLabel(value)).join(" / ")}{(filters[key]?.length ?? 0) > 2 && "…"} ×
          </button>)}
        </div>}
        {!collapsed && dimensions.map(({ key, label }) => {
          if (!report.options?.[key]?.length) return null;
          const selectedValues = filters[key] ?? [];
          const choices = (response?.data?.options ?? report.options)[key] ?? [];
          return <SearchSelectFilter key={key} label={label}
            options={selectedValues.length ? [...new Set([...selectedValues, ...choices])] : choices}
            selected={selectedValues} showSuvShortcut={key === "segment"}
            onChange={values => {
              if (key === "powertrain" && values.length && vehicle === "bev") setVehicle("cars");
              setFilters({ ...filters, [key]: values });
            }} />;
        })}
      </CollapsibleFilterSidebar>}
    <Suspense fallback={<PageLoadingShell label="Loading Swiss map…" />}>
      <SwissBusinessMap navigation={navigation} dealers={dealers}
        testSites={!planning ? { locations, setLocations, invalid, cantonAt } : undefined} notes={report?.mapNotes}
        changeNotes={mapNotes => setReport(current => current && { ...current, mapNotes })} layer={registrations ? {
        counts, selected, name: names[selected], cantons: names, periodLabel, select: setSelected, showShops: () => setView("shops"),
        network: view === "network" ? {
          matchedOnly, setMatchedOnly, makes: networkMakes, setMakes: make => setFilters(model
            ? { ...filters, make, model: [], version: [] } : { ...filters, make }),
          models: networkMakes?.length === 1 && (filters.model?.length ?? 0) <= 1 ? data?.options?.model : undefined,
          model, setModel: value => setFilters({ ...filters, make: networkMakes, model: value ? [value] : [], version: [] }),
          plan: planning && !overlay ? { search: planSearch, setSearch: setPlanSearch } : undefined,
          layers, heat, hasPlan, canPlan: hasPlan || (canPlan && report !== null),
          snapshot: { filters, selected, planSearch, matchedOnly, vehicle, start, period },
          restore: saved => {
            setHeatMake(undefined);
            setLayers(saved.layers); setFilters(saved.filters); setSelected(saved.selected);
            setPlanSearch(saved.planSearch); setMatchedOnly(saved.matchedOnly);
            setVehicle(saved.vehicle); changeRange(saved.start, saved.period);
          },
          toggle: key => {
            if (key === "shade") setHeatMake(undefined);
            setLayers(previous => ({ ...previous, [key]: !previous[key] }));
          },
        } : undefined,
      } : null}
        validPins={!invalid && !unmatched}
        cantonLink={({ lon, lat }) => {
          const code = cantonAt([lon, lat]);
          if (!code) return null;
          const bev = current.bev?.[code];
          return <>
            <button type="button" onClick={() => {
              setSelected(code);
              setView("cantons");
            }}>View {names[code]} registrations</button>
            <button type="button" aria-expanded={showDemand} onClick={() => setShowDemand(!showDemand)}>Local BEV demand</button>
            {showDemand && <section className="swiss-demand" aria-label="Canton BEV demand" aria-live="polite">
              {error ? <span role="alert">{error}</span>
                : !data ? "Loading canton report…"
                : !period ? "No canton reports published."
                : <>
                  <strong>{names[code]} · {period}{mode !== "month" && " " + modeLabel(mode)} · BEV registrations {bev == null ? "unavailable" : format(bev)}</strong>
                  {bev != null && <>
                    <span>{compareLastYear(data.months, period, "bev", code, mode)}</span>
                    {bevMix(data.months, period, code, mode)}
                    {offerYtd && <span>{compareLastYear(data.months, period, "bev", code, "ytd")}</span>}
                  </>}
                  <small>Canton registrations, not dealer sales.</small>
                </>}
            </section>}
          </>;
        }}>
        <>
        {error ? <p role="alert">{error}{filtering && <button onClick={() => setResult(undefined)}>Retry</button>}</p> : !data ? <LoadingSurface mode="inline" label="Loading Swiss report…" /> : <>
          <div className="swiss-summary" ref={summary}>
            {view === "network" && selected && <section className="swiss-canton-focus" aria-label="Selected canton" aria-live="polite">
              <button type="button" aria-label="Clear selected canton" onClick={() => setSelected("")}>×</button>
              <small>{selected} · {periodLabel || "No reporting period"}</small>
              <h2>{names[selected]} · {format(selectedCount)}</h2>
              <span>{selectedCount == null ? "Registrations unavailable" : "Registrations"}</span>
              {heat && <strong>{heat.label} · {heat.detail(selected)}</strong>}
            </section>}
            <div className="swiss-controls">
              {period && <div className="swiss-time" role="group" aria-label="Vehicle registrations">
                <div className="swiss-switch">
                  {(["rolling12", "ytd", "month"] as const).map(key =>
                    <button type="button" key={key} aria-pressed={mode === key} onClick={() => setMode(key)}>{modes[key]}</button>)}
                </div>
                <div><strong>{start === period ? period : start + " — " + period}</strong>
                  <button type="button" disabled={period === latest} onClick={() => setMonth("")}>Latest month</button>
                </div>
                <div className="time-axis-dual-slider">
                  <div className="dual-slider-track"><div className="dual-slider-highlight"
                    style={{ left: startIndex * step + "%", width: (endIndex - startIndex) * step + "%" }} /></div>
                  <input className="dual-slider-input dual-slider-start" type="range" min={0} max={periods.length - 1}
                    aria-label="Registration start" aria-valuetext={start} value={startIndex}
                    onChange={e => changeRange(periods[Math.min(e.target.valueAsNumber, endIndex)], period)} />
                  <input className="dual-slider-input dual-slider-end" type="range" min={0} max={periods.length - 1}
                    aria-label="Registration end" aria-valuetext={period} value={endIndex}
                    onChange={e => changeRange(periods[Math.min(e.target.valueAsNumber, startIndex)], periods[e.target.valueAsNumber])} />
                </div>
                <div>
                  <select aria-label="First registration month" value={start} onChange={e => changeRange(e.target.value, period)}>
                    {!periods.includes(start) && <option disabled value={start}>{start}</option>}
                    {periods.slice(0, endIndex + 1).map(key => <option key={key}>{key}</option>)}
                  </select>
                  <span>to</span>
                  <select aria-label="Registration month" value={period}
                    onChange={e => {
                      const value = e.target.value;
                      if (typeof mode !== "string") changeRange(value < start ? value : start, value);
                      else if (periods.includes(value)) setMonth(value);
                    }}>
                    {periods.map(key => <option key={key}>{key}</option>)}
                  </select>
                </div>
                {missing.length > 0 && <small role="status">Missing {missing.join(", ")}. Period total unavailable.</small>}
              </div>}
              {vehicles.map(([key, label]) => key === "bev" && filters.powertrain?.length ? null : <button key={key} aria-pressed={key === vehicle}
                className={key === vehicle ? "btn btn-primary" : "btn btn-secondary"} onClick={() => setVehicle(key)}>{label}</button>)}
            </div>
            {selected && period && (report?.options?.powertrain?.length || report?.options?.segment?.length) ? (
              <SwissCantonMix comparison={{ vehicle, names, select: setSelected }} canton={selected} name={names[selected]} filters={filters}
                defaultDimension={report.options.powertrain?.length ? "powertrain" : "segment"}
                periods={periods.slice(startIndex, endIndex + 1)} total={registrationTotal(current, vehicle, selected)}
                countsFor={month => countsFor(month, vehicle)} />
            ) : null}
            {!selected && period && report?.options?.segment?.length ? <RegionalSpikes period={period}
              vehicle={vehicle} names={names} select={setSelected} filters={filters} /> : null}
            {vehicle === "deck" && <small>SwissDeck: cars, SUVs, MPVs and pickups.</small>}
            {period && vehicle === "deck" && periods.some(p => p >= start && p <= period && !report?.months[p]?.deck)
              ? <p role="status">Missing vehicle categories. Reimport the canton report in JATO Monthly Update.</p>
              : period && report?.options?.make?.length && vehicle !== "lcv" ?
              <BrandComparison matchedOnly={matchedOnly} radius={{ km, setKm, method, setMethod, excludeAI, setExcludeAI, auto: view === "network" }}
                heatmap={view === "network" ? { make: heatMake, paint: setHeat, select: make => {
                  setHeatMake(make);
                  if (make !== undefined) setLayers(previous => ({ ...previous, shade: false, planned: !make || previous.planned }));
                } } : undefined}
                region={view === "cantons" ? undefined : selected} planned={report.plannedDealers} filters={filters} available={networkMakes?.length ? networkMakes : report.options.make} mode={mode} period={period} vehicle={vehicle} select={(make, code) => {
                setSelected(code);
                if (view === "network" && report.plannedDealers?.length) {
                  setHeatMake(undefined);
                  setLayers({ ...layers, planned: true, rivals: true, shade: true });
                }
                if (filters.make?.length !== 1 || filters.make[0] !== make) setFilters({ ...filters, make: [make] });
              }} /> : !period || !report?.options?.make?.length ? <NetworkSnapshot matchedOnly={matchedOnly} canton={selected} /> : null}
            <details className="swiss-tools">
              <summary>Registration totals</summary>
              <div className="swiss-data">
                <div>Report total<strong>{format(Object.keys(counts).length ? total : undefined)}</strong></div>
                <div>Swiss cantons ({mapped.length}/26)<strong>{format(mapped.length ? mappedTotal : undefined)}</strong></div>
                <div>Liechtenstein<strong>{format(counts.FL)}</strong></div>
                <div>Unknown<strong>{format(counts.unknown)}</strong></div>
              </div>
            </details>
            {period && !missing.length && filters.model?.length && (vehicle === "cars" || vehicle === "bev") ?
              <SwissMarketShare start={start} period={period} canton={selected} filters={filters} bev={vehicle === "bev"} /> : null}
            {!period && <p role="status">No canton reports published.</p>}
            {view === "network" && report && (!period || (layers.planned && !hasPlan)) &&
              <button type="button" onClick={() => { setReport(null); setResult(undefined); }}>Refresh map data</button>}
            {filtering && data.unavailable?.some(p => p >= start && p <= period)
              ? <p role="status">Incomplete filter data. Reimport the full report.</p>
              : filtering && !Object.keys(counts).length && <p role="status">No complete records for these filters.</p>}
            {period && vehicle === "bev" && !current.bev && <p role="status">BEV data unavailable for this {mode === "month" ? "month" : "period"}.</p>}
            {partial && <p role="status">Partial total: missing car or LCV data.</p>}
            {(dealers.length > 0 || showLeaders) && <section className="swiss-detail" aria-label={dealers.length ? "Sites and registrations" : "Canton rankings"}>
              {dealers.length > 0 && <>
                <strong>Cantons with pins · {pinned.size}/26</strong>
                {unmatched > 0 && <p>{unmatched} unmatched. Excluded from totals.</p>}
                {canCompare ? <p>{format(pinnedTotal)}{scope} registrations · {(100 * pinnedTotal / mappedTotal).toFixed(1)}% of Swiss{scope} registrations</p>
                  : <p>Canton share unavailable.</p>}
              </>}
              {showLeaders && <details className="swiss-tools">
                <summary>
                  {modeLabel(mode)} · {rankScope} · {rankGrowth ? "YoY increase" : "Registrations"}{gaps.length ? ` · Top ${gaps.length}` : ""}
                </summary>
                <div className="swiss-gap-controls">
                  <label>
                    <input type="checkbox" checked={rankGrowth} onChange={e => setRankGrowth(e.target.checked)} />
                    Rank by YoY increase
                  </label>
                </div>
                {!gaps.length && <p role="status">{gapRows.length !== ranking.length
                  ? rankGrowth ? "Missing current or prior-year data." : "Incomplete canton data."
                  : rankScope + (rankGrowth ? ": no YoY increase." : ": no registrations.")}</p>}
                <div>{gaps.map(({ code, count, prior, rankValue }, index) => (
                  <button type="button" key={code} aria-pressed={selected === code}
                    onClick={() => setSelected(code)}>
                    {index + 1}. {names[code]} · {prior === null
                      ? `${format(count)} · ${(100 * count / gapTotal).toFixed(1)}%`
                      : `${format(prior)} → ${format(count)} · +${format(rankValue)}`}
                  </button>
                ))}</div>
              </details>}
              {dealers.length > 0 && <div className="swiss-legend">Canton share, not local reach.</div>}
            </section>}
            {period && !heat && <div className="swiss-legend">0 <i /> {format(max)} · Grey: no data</div>}
            {view !== "network" ? <h2>{selected ? `${names[selected]} · ${format(selectedCount)}` : "Registrations by canton"}</h2>
              : !selected && period && <h2>Registrations by canton</h2>}
            {!selected && allCantons && <strong>Switzerland · {modeLabel(mode)} {format(mappedTotal)}</strong>}
            {!selected && !allCantons && mapped.length > 0 &&
              <div className="swiss-legend">National trend unavailable: incomplete canton data.</div>}
            {selected && canCompare && <div className="swiss-legend" role="status">
              {pinned.has(selected) ? "Canton already included."
                : pinned.size ? `With this canton: ${(100 * (pinnedTotal + selectedCount) / mappedTotal).toFixed(1)}% (+${(100 * selectedCount / mappedTotal).toFixed(1)} pp) of Swiss${scope} registrations.`
                  : `Canton share of Swiss${scope} registrations: ${(100 * selectedCount / mappedTotal).toFixed(1)}%.`}
            </div>}
            {period && (selected || allCantons) && <details className="swiss-tools">
              <summary>Registration trends</summary>
              <div className="swiss-legend">
                <span>{compareLastYear(data.months, period, vehicle, trendCanton, mode)}</span>
                {offerYtd && <span>{compareLastYear(data.months, period, vehicle, trendCanton, "ytd")}</span>}
                {vehicle === "bev" && (!selected || selectedCount != null) && <>
                  {bevMix(data.months, period, trendCanton, mode)}
                  {offerYtd && bevMix(data.months, period, trendCanton, "ytd")}
                </>}
              </div>
            </details>}
          </div>
          {(period || view !== "network") && <div className="swiss-ranking">{ranking.map(({ code, count }) => <button key={code} aria-pressed={code === selected} aria-label={`${names[code]} · ${format(count)}${pinned.has(code) ? " · Pinned" : ""}`}
            ref={code === selected ? selectedRow : null} onClick={() => setSelected(selected === code ? "" : code)}>
            <b>{code}</b><span>{names[code]}{pinned.has(code) && " · Pinned"}</span><strong>{format(count)}</strong>
          </button>)}</div>}
        </>}
        {registrations && <small className="swiss-attribution">JATO · Swiss registrations
          {data?.updatedAt && ` · ${new Date(data.updatedAt).toLocaleDateString("en-GB")} `}
          <a href={geo.source}>© swisstopo · geoBoundaries (2022)</a></small>}
        </>
      </SwissBusinessMap>
    </Suspense>
    </div>
  </section>;
}
