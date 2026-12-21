import { useEffect, useMemo, useState, type ReactElement } from "react";
import type { Business, Point } from "./swissBusinesses";

// Eurostat GISCO Census 2021 V3, CENSUS_GRID_N_CH_2021.csv (CC BY 4.0).
// STAT=T only. SW northing (km) → alternating SW easting (km), residents.
// Omit 22,066 zero cells; all 42,381 source cells have a reported total.
type Grid = Record<string, number[]>;

// EPSG:9820, GRS80 / LAEA Europe (3035) in km. WGS84 ≈ ETRS89 at 1 km resolution.
const rad = Math.PI / 180;
const e = 0.081819191;
function q(latitude: number): number {
  const s = Math.sin(latitude * rad);
  return (1 - e * e) * (s / (1 - (e * s) ** 2) + Math.atanh(e * s) / e);
}
const pole = q(90);
const origin = Math.asin(q(52) / pole);
const radius = 6378.137 * Math.sqrt(pole / 2);
const scale = 6378.137 * Math.cos(52 * rad) /
  (Math.sqrt(1 - (e * Math.sin(52 * rad)) ** 2) * radius * Math.cos(origin));

export function gridPoint({ lat, lon }: Point): { x: number; y: number } {
  const beta = Math.asin(q(lat) / pole);
  const dl = (lon - 10) * rad;
  const east = Math.cos(beta) * Math.cos(dl);
  const b = radius * Math.sqrt(2 / (1 + Math.sin(origin) * Math.sin(beta) + Math.cos(origin) * east));
  return {
    x: 4321 + b * scale * Math.cos(beta) * Math.sin(dl),
    y: 3210 + b / scale * (Math.cos(origin) * Math.sin(beta) - Math.sin(origin) * east),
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
    void import("../assets/swiss-population-2021.json")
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
  const people = (n: number): string => n.toLocaleString("en-US") + " 人";
  return <section className="swiss-detail swiss-reach" aria-label="门店人口覆盖">
    <strong>{trial ? "选址试算 · " + trial.name : dealers.length ? "本页网点 · 瑞士人口覆盖估算" : "候选选址 · 人口覆盖估算"}</strong>
    <div role="group" aria-label="直线半径">
      {[10, 20, 30].map(r => <button key={r} type="button" aria-pressed={km === r}
        onClick={() => setKm(r)}>{r} km</button>)}
    </div>
    <p aria-live="polite">{reach && reach.total > 0
      ? showBaseline && <>
        {trial && <>{dealers.length ? "合并后 " : "仅此地点 "}</>}
        <strong>{combined.toLocaleString("en-US")} 人 · {(100 * combined / reach.total).toFixed(2)}%</strong>
        {trial && dealers.length > 0 && <><br />新增 {reach.extra.toLocaleString("en-US")} 人 · 重叠 {reach.overlap.toLocaleString("en-US")} 人</>}
      </>
      : failed || reach ? "人口网格暂不可用，请刷新重试。" : "加载瑞士人口网格…"}</p>
    {brand && reach && reach.total > 0 && <details className="swiss-tools" aria-label="品牌样本人口对比">
      <summary>{brand.label} · 仅样本覆盖 {reach.extra.toLocaleString("en-US")} 人</summary>
      <p>{brand.label} · {brand.places.length} 条销售记录 · 样本覆盖 {sampleTotal.toLocaleString("en-US")} 人
        <br />双方重叠 {reach.overlap.toLocaleString("en-US")} 人
        {sampleTotal > 0 && <> · 占样本 {(100 * reach.overlap / sampleTotal).toFixed(1)}%</>}</p>
      <small>仅取本次 3 km 搜索中 OSM 标注的销售点。按相同 {km} km 半径去重，扣除本页网点已覆盖人口。非品牌全国覆盖率。</small>
    </details>}
    {plan && plan.total > 0 && <details className="swiss-plan" open>
      <summary>选址对比 · 已选 {plan.count}/{plan.rows.length} · {km} km</summary>
      <p aria-live="polite">
        {dealers.length ? "合并后" : "候选组合"} <b>{people(plan.reached + plan.extra)} · {((plan.reached + plan.extra) * 100 / plan.total).toFixed(2)}%</b>
        <br />{dealers.length ? "较本页网点新增 " + people(plan.extra) + " · 重叠 " + people(plan.overlap) : "未提供基线，仅比较候选点。"}
        <br />尚未覆盖 {people(plan.total - plan.reached - plan.extra)}
      </p>
      {plan.next && <p>{plan.next.extra
        ? "未勾选中，" + plan.next.candidate.place.name + " 可再覆盖 " + people(plan.next.extra) + "，增量最高。"
        : "未勾选地点均无新增覆盖。"}</p>}
      <ul>{plan.rows.map(({ candidate, extra, overlap }) => {
        const { place, included } = candidate;
        return <li key={place.source}>
          <label><input type="checkbox" checked={included} onChange={() => onChange(candidates.map(c =>
            c === candidate ? { ...c, included: !included } : c))} /> {place.name}</label>
          <span>{place.address}</span>
          <b>{included ? "独有" : "可新增"} {people(extra)} · 重叠 {people(overlap)}</b>
          {locate && <button type="button" onClick={() => locate(place)}>定位</button>}
          <button type="button" onClick={() => onChange(candidates.filter(c => c !== candidate))}>移除</button>
        </li>;
      })}</ul>
      <small>紫色为候选点。相对本页网点及其他已选点计算，组合按人口网格去重。仅本页试算，不代表授权门店或实际客流。</small>
    </details>}
    <details className="swiss-tools">
      <summary>2021 年 · 直线半径，重叠不重复计入</summary>
      <p>{trial ? "该地点仅供试算，不加入门店名单。" : "仅统计手动标点。"}以瑞士 1 km 网格中心估算，除以全国网格人口 {reach?.total.toLocaleString("en-US") ?? "—"}。
        不代表车程、客流或当前人口。</p>
      <a href="https://ec.europa.eu/eurostat/web/gisco/geodata/population-distribution" target="_blank" rel="noopener noreferrer">© Eurostat · GISCO Census 2021 V3 · 瑞士提取</a>
      {" · "}<a href="https://creativecommons.org/licenses/by/4.0/" target="_blank" rel="noopener noreferrer">CC BY 4.0</a>
    </details>
  </section>;
}
