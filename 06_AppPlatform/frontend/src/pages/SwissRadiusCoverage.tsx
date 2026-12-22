import { useMemo, useState, type ReactElement } from "react";
import cantonWeights from "../assets/swiss-canton-weights-2025.json";
import population from "../assets/swiss-population-2025.json";
import { populationReach, RadiusControl } from "./SwissPopulation";
import { salesSites } from "./swissSales";
import type { Point } from "./swissBusinesses";

// SwissDeck channel analysis: FSO STATPOP 2025, 2 km centroids split by canton.
// Masked cells are weights only. Absolute population uses the calibrated 1 km grid.
function inside(sites: Point[], km: number) {
  const rad = Math.PI / 180;
  const limit = Math.sin(km / 12742) ** 2;
  return ([x, y]: number[]) => sites.some(({ lon, lat }) =>
    Math.abs(y - lat) <= km / 110 && Math.sin((y - lat) * rad / 2) ** 2
    + Math.cos(y * rad) * Math.cos(lat * rad) * Math.sin((x - lon) * rad / 2) ** 2 <= limit);
}

export function cantonReach(sites: Point[], km: number, planned: Point[] = []) {
  const hit = inside(sites, km);
  const baseline = inside(planned, km);
  return Object.entries(cantonWeights).map(([code, cells]) => {
    let total = 0, covered = 0, gap = 0;
    for (const cell of cells) {
      total += cell[2];
      if (!hit(cell)) continue;
      covered += cell[2];
      if (planned.length && !baseline(cell)) gap += cell[2];
    }
    return { code, share: covered / total, gap: gap / total };
  });
}

function covered(rows: ReturnType<typeof cantonReach>, units: (code: string) => number | undefined) {
  let total = 0, reach = 0;
  for (const { code, share } of rows) {
    const count = units(code);
    if (count == null) return undefined;
    total += count;
    reach += count * share;
  }
  return total ? { rate: 100 * reach / total, percent: (100 * reach / total).toFixed(2) + "%", amount: Math.round(reach).toLocaleString("en-US") + " / " + total.toLocaleString("en-US") } : undefined;
}

type Brand = { make: string; name: string };
const noPlan: Point[] = [];

export default function SwissRadiusCoverage({ brands, planned = noPlan, units, region, excludeAI, select }: {
  brands: Brand[]; planned?: Point[]; region?: string; excludeAI: boolean;
  units: (code: string, make?: string, bev?: boolean) => number | undefined;
  select: (make: string, code: string) => void;
}): ReactElement {
  const [km, setKm] = useState(28);
  const networks = useMemo(() => {
    const groups: (Brand & { sites: Point[] })[] = brands.map(({ make, name }) => ({ make, name, sites: salesSites([make], "", "", false) }));
    if (planned.length) groups.unshift({ make: "", name: "O&J 规划", sites: planned });
    return groups.map(({ make, name, sites }) => {
      const { total, reached } = populationReach(population, sites, km);
      return { make, name, count: sites.length, pop: (100 * reached / total).toFixed(2), rows: cantonReach(sites, km, make ? planned : []) };
    });
  }, [brands, planned, km]);
  const scores = networks.map(network => {
    const { make } = network;
    const rows = network.rows.filter(({ code }) => (!region || code === region) && (!excludeAI || code !== "AI"));
    const brand = make ? covered(rows, code => units(code, make)) : undefined;
    const gaps = brand && planned.length ? rows.map(({ code, gap }) => ({
      make, name: network.name, code, value: gap * (units(code, make) ?? 0),
    })) : [];
    return { ...network, gaps, brand, market: covered(rows, units), bev: covered(rows, code => units(code, undefined, true)) };
  });
  const plan = scores.find(item => !item.make);
  const top = scores.flatMap(item => item.gaps).sort((a, b) => b.value - a.value)[0];
  return <>
    <RadiusControl km={km} setKm={setKm} />
    <small>{region || "瑞士"}{excludeAI && " · 不含 AI 州"} · {km} km · 市场分母排除品牌、车型及版本筛选</small>
    {plan && scores.map(item => {
      if (!item.make || !item.brand) return null;
      const oj = covered(plan.rows.filter(({ code }) => (!region || code === region) && (!excludeAI || code !== "AI")),
        code => units(code, item.make));
      if (!oj) return null;
      const delta = item.brand.rate - oj.rate;
      return <span key={item.make}>{item.name} 上牌覆盖：本品牌 {item.brand.percent} · O&amp;J 规划 {oj.percent}
        （差 {delta > 0 ? "+" : ""}{delta.toFixed(2)} 个百分点）</span>;
    })}
    {top && top.value >= 0.5 && <button type="button" onClick={() => select(top.make, top.code)}>
      优先复核 {top.code} · {top.name} 覆盖、O&amp;J 规划未覆盖的该品牌上牌约 {Math.round(top.value)} 辆 ↗
    </button>}
    {scores.map(({ make, name, count, pop, market, brand, bev }) => <details key={name} className="swiss-radius-row" open={scores.length === 1}>
      <summary>{name} · {count} 点 <b>{market?.percent ?? "—"}</b></summary>
      <span>覆盖市场 / 市场上牌 · {market?.amount ?? "—"}</span>
      {make && <span>该品牌上牌 · {brand ? brand.percent + " · " + brand.amount : "—"}</span>}
      <span>BEV 乘用车 · {bev ? bev.percent + " · " + bev.amount : "—"}</span>
      <span>瑞士全国常住人口 · {pop}%</span>
    </details>)}
    <small>按全国销售点跨州去重。州内上牌按 2025 年 STATPOP 2 km 人口权重估算，人口覆盖用校准后的 1 km 网格。缺数或分母为零显示 —。规划点含近似位置，不代表已开业、实销或车程。</small>
  </>;
}
