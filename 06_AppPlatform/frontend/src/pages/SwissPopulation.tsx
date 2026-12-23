import { useEffect, useMemo, useState, type ReactElement } from "react";
import type { Business, Point } from "./swissBusinesses";

// FSO STATPOP 2025, BBTOT. Aggregate the published LV95 hectares into 1 km cells.
// Preserve all counts >3. Allocate the municipal total minus those counts (151,497)
// by each km cell's share of the 74,825 masked hectares (1–3 shown as 3), largest remainder.
// https://data.geo.admin.ch/browser/index.html#/collections/ch.bfs.statistik-bevoelkerung_haushalte/items/statistik-bevoelkerung_haushalte_2025
type Grid = Record<string, number[]>;

// swisstopo WGS84 → LV95 approximation, metres to kilometres (grid origin = SW corner).
export function gridPoint({ lat, lon }: Point): { x: number; y: number } {
  const p = (lat * 3600 - 169028.66) / 10000;
  const l = (lon * 3600 - 26782.5) / 10000;
  return {
    x: (2600072.37 + 211455.93 * l - 10938.51 * l * p - 0.36 * l * p ** 2 - 44.54 * l ** 3) / 1000,
    y: (1200147.07 + 308807.95 * p + 3745.25 * l ** 2 + 76.63 * p ** 2 - 194.56 * l ** 2 * p + 119.79 * p ** 3) / 1000,
  };
}

export function populationReach(grid: Grid, dealers: Point[], km: number, comparison: Point[] = []): {
  reached: number; total: number; extra: number; overlap: number;
} {
  const pins = dealers.map(gridPoint);
  const sites = comparison.map(gridPoint);
  let extra = 0;
  let overlap = 0;
  let reached = 0;
  let total = 0;
  for (const [north, row] of Object.entries(grid)) {
    const y = Number(north) + 0.5;
    const nearby = pins.filter(pin => Math.abs(pin.y - y) <= km);
    const compared = sites.filter(site => Math.abs(site.y - y) <= km);
    for (let i = 0; i < row.length; i += 2) {
      const x = row[i] + 0.5;
      const people = row[i + 1];
      total += people;
      const covered = nearby.some(pin => (pin.x - x) ** 2 + (pin.y - y) ** 2 <= km ** 2);
      if (covered) reached += people;
      if (compared.some(site => (site.x - x) ** 2 + (site.y - y) ** 2 <= km ** 2)) {
        if (covered) overlap += people;
        else extra += people;
      }
    }
  }
  return { reached, total, extra, overlap };
}

export type Candidate = { place: Business; included: boolean };

export function RadiusControl({ km, setKm }: { km: number; setKm: (value: number) => void }): ReactElement {
  return <div role="group" aria-label="Radius" className="swiss-radius">
    {[10, 15, 20, 25, 28, 30, 40, 50].map(r => <button key={r} type="button" aria-pressed={km === r}
      onClick={() => setKm(r)}>{r} km</button>)}
    <label>Custom <input type="number" min="1" max="400" step="any" key={km} defaultValue={km}
      onBlur={event => {
        const input = event.currentTarget;
        if (input.validity.valid && input.value) setKm(input.valueAsNumber);
        else input.value = String(km);
      }} onKeyDown={event => { if (event.key === "Enter") event.currentTarget.blur(); }} /> km</label>
  </div>;
}

function compareSites(grid: Grid, dealers: Point[], candidates: Candidate[], km: number) {
  const selected = candidates.filter(c => c.included).map(c => c.place);
  const reach = populationReach(grid, dealers, km, selected);
  const rows = candidates.map(candidate => {
    const others = selected.filter(site => site !== candidate.place);
    const { extra, overlap } = populationReach(grid, [...dealers, ...others], km, [candidate.place]);
    return { candidate, extra, overlap };
  });
  const next = rows.filter(row => !row.candidate.included).sort((a, b) => b.extra - a.extra)[0];
  return { ...reach, rows, next, count: selected.length };
}

export function SwissPopulation({ dealers, trial, brand, candidates, onChange, locate }: {
  dealers: Point[]; trial: Business | null; brand?: { label: string; places: Point[] };
  candidates: Candidate[]; onChange: (items: Candidate[]) => void; locate?: (site: Business) => void;
}): ReactElement {
  const [km, setKm] = useState(20);
  const [grid, setGrid] = useState<Grid | null>(null);
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    void import("../assets/swiss-population-2025.json")
      .then(data => setGrid(data.default))
      .catch(() => setFailed(true));
  }, []);
  const reach = useMemo(() => grid && populationReach(grid, dealers, km, trial ? [trial] : brand?.places),
    [grid, dealers, km, trial, brand]);
  const combined = reach ? reach.reached + (trial ? reach.extra : 0) : 0;
  const sampleTotal = reach ? reach.extra + reach.overlap : 0;
  const plan = useMemo(() => grid && candidates.length ? compareSites(grid, dealers, candidates, km) : null,
    [grid, dealers, candidates, km]);
  const showBaseline = Boolean(dealers.length || trial);
  const people = (n: number): string => n.toLocaleString("en-US") + " people";
  return <section className="swiss-detail swiss-reach" aria-label="Population reach">
    <strong>{trial ? "Trial · " + trial.name : dealers.length ? "Residents within radius" : "Candidate reach"}</strong>
    <RadiusControl km={km} setKm={setKm} />
    <p aria-live="polite">{reach && reach.total > 0
      ? showBaseline && <>
        {trial && <>{dealers.length ? "Combined " : "This site "}</>}
        <strong>{people(combined)} · {(100 * combined / reach.total).toFixed(2)}%</strong>
        {trial && dealers.length > 0 && <><br />New {people(reach.extra)} · Overlap {people(reach.overlap)}</>}
      </>
      : failed || reach ? "Population unavailable. Refresh to retry." : "Loading population…"}</p>
    {brand && reach && reach.total > 0 && <details className="swiss-tools" aria-label="Brand sample reach">
      <summary>{brand.label} · Sample only: {people(reach.extra)}</summary>
      <p>{brand.places.length} sales listings · {people(sampleTotal)}
        <br />Overlap {people(reach.overlap)}
        {sampleTotal > 0 && <> · {(100 * reach.overlap / sampleTotal).toFixed(1)}%</>}</p>
      <small>OSM sites found within 3 km of the search point, not a national network.</small>
    </details>}
    {plan && plan.total > 0 && <details className="swiss-plan" open>
      <summary>Candidate sites · {plan.count}/{plan.rows.length} · {km} km</summary>
      <p aria-live="polite">
        {dealers.length ? "Combined" : "Selected"} <b>{people(plan.reached + plan.extra)} · {((plan.reached + plan.extra) * 100 / plan.total).toFixed(2)}%</b>
        <br />{dealers.length ? "New " + people(plan.extra) + " · Overlap " + people(plan.overlap) : "Candidates only."}
        <br />Outside radius {people(plan.total - plan.reached - plan.extra)}
      </p>
      {plan.next && <p>{plan.next.extra
        ? "Best addition: " + plan.next.candidate.place.name + " · +" + people(plan.next.extra)
        : "No incremental reach."}</p>}
      <ul>{plan.rows.map(({ candidate, extra, overlap }) => {
        const { place, included } = candidate;
        return <li key={place.source}>
          <label><input type="checkbox" checked={included} onChange={() => onChange(candidates.map(c =>
            c === candidate ? { ...c, included: !included } : c))} /> {place.name}</label>
          <span>{place.address}</span>
          <b>{included ? "Unique" : "New"} {people(extra)} · Overlap {people(overlap)}</b>
          {locate && <button type="button" onClick={() => locate(place)}>Locate</button>}
          <button type="button" onClick={() => onChange(candidates.filter(c => c !== candidate))}>Remove</button>
        </li>;
      })}</ul>
    </details>}
    <details className="swiss-tools">
      <summary>Within radius · Method</summary>
      <p>Swiss residents: {reach?.total.toLocaleString("en-US") ?? "—"}. Count each 1 km cell once by its centre. Candidate gains exclude other selected sites.</p>
      <a href="https://statistik.admin.ch/en/asset/36856441" target="_blank" rel="noopener noreferrer">FSO · STATPOP 2025</a>
    </details>
  </section>;
}
