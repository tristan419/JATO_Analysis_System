import { useMemo, type ReactElement } from "react";
import cantonWeights from "../assets/swiss-canton-weights-2025.json";
import population from "../assets/swiss-population-2025.json";
import residents from "../assets/swiss-residents-2025.json";
import income from "../assets/swiss-income.json";
import { contextPoints, districts, malls, samples } from "./swissContext";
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

const inhabitants: Record<string, number> = residents;
const medians: Record<string, number> = income.values;
const number = (n: number): string => Math.round(n).toLocaleString("en-US");

export function sampleReach(points: typeof contextPoints.retail, sites: Point[], km: number) {
  const hit = inside(sites, km);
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
    return total ? `${number(reached)} / ${number(total)} · ${(100 * reached / total).toFixed(1)}%` : "无样本";
  };
}

// Allocate each populated cell once across the O&J sites in range. Keep the
// full Swiss load on each site even when reporting one canton at a time.
export function catchmentLoads(sites: Point[], km: number) {
  const reach = sites.map(site => inside([site], km));
  const loads = sites.map((): Record<string, number> => ({}));
  for (const [code, cells] of Object.entries(cantonWeights)) {
    const scale = inhabitants[code] / cells.reduce((sum, cell) => sum + cell[2], 0);
    for (const cell of cells) {
      const matches: number[] = [];
      reach.forEach((hit, i) => { if (hit(cell)) matches.push(i); });
      for (const i of matches) loads[i][code] = (loads[i][code] ?? 0) + cell[2] * scale / matches.length;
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
  return total ? { rate: 100 * reach / total, percent: (100 * reach / total).toFixed(2) + "%", amount: Math.round(reach).toLocaleString("en-US") + " / " + total.toLocaleString("en-US") } : undefined;
}

type Brand = { make: string; name: string };
const noPlan: Point[] = [];

export default function SwissRadiusCoverage({ model, brands, planned = noPlan, units, region, excludeAI, select, km, setKm, setExcludeAI, names }: {
  model?: string; names: Record<string, string>; setExcludeAI: (value: boolean) => void;
  km: number; setKm: (km: number) => void;
  brands: Brand[]; planned?: Point[]; region?: string; excludeAI: boolean;
  units: (code: string, make?: string, bev?: boolean) => number | undefined;
  select: (make: string, code: string) => void;
}): ReactElement {
  const networks = useMemo(() => {
    const groups: (Brand & { sites: Point[] })[] = brands.map(({ make, name }) => ({ make, name, sites: salesSites([make], "", "", false) }));
    if (planned.length) groups.unshift({ make: "", name: "O&J 规划", sites: planned });
    return groups.map(({ make, name, sites }) => {
      const { total, reached } = populationReach(population, sites, km);
      const rows = cantonReach(sites, km, make ? planned : []);
      const reachedResidents = rows.reduce((sum, row) => sum + inhabitants[row.code] * row.share, 0);
      return { make, name, sites, count: sites.length, rows, perStore: sites.length ? reachedResidents / sites.length : 0,
        population: number(reached) + " / " + number(total) + " · " + (100 * reached / total).toFixed(2) + "%",
        charging: sampleReach(contextPoints.charging, sites, km),
        malls: sampleReach(malls, sites, km), streets: sampleReach(districts, sites, km) };
    });
  }, [brands, planned, km]);
  const scores = networks.map(network => {
    const { make } = network;
    const rows = network.rows.filter(({ code }) => (!region || code === region) && (!excludeAI || code !== "AI"));
    const codes = rows.map(row => row.code);
    const people = covered(rows, code => inhabitants[code]);
    const pop = !region && !excludeAI ? network.population : people && people.amount + " · " + people.percent;
    const brand = make ? covered(rows, code => units(code, make)) : undefined;
    const gaps = brand && planned.length ? rows.map(({ code, gap }) => ({
      make, name: network.name, code, value: gap * (units(code, make) ?? 0), people: gap * inhabitants[code],
    })) : [];
    const target = rows.reduce((sum, row) => sum + inhabitants[row.code] * row.share, 0);
    return { ...network, rows, target, gaps, brand, pop, charging: network.charging(codes), retail: network.malls(codes), streets: network.streets(codes),
      market: covered(rows, units), bev: covered(rows, code => units(code, undefined, true)) };
  });
  const plan = scores.find(item => !item.make);
  const loads = useMemo(() => catchmentLoads(planned, km), [planned, km]);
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
    const oj = inside(plan.sites, km), rival = inside(comparison.sites, km);
    return contextPoints.retail.filter(p => p.code === top.code && !oj(p.position) && rival(p.position)).map(p => {
      const [lon, lat] = p.position;
      const near = inside([{ lon, lat }], 3);
      return { ...p, nearby: contextPoints.charging.filter(s => near(s.position)).length };
    }).sort((a, b) => b.nearby - a.nearby);
  }, [plan?.sites, comparison?.sites, km, top?.code]);
  const best = opportunities[0];
  const localTarget = top ? middle(peers.map(p => (p.rows.find(r => r.code === top.code)?.share ?? 0) * inhabitants[top.code])) : 0;
  const shortfall = top ? localTarget - storeCapacity(loads, [top.code], perStore).served : 0;
  const priority = !peers.some(p => p.brand) || !perStore || !residentsHere ? "unknown"
    : top && top.code !== "AI" && shortfall >= perStore ? "high"
    : top || gapStores >= 0.05 ? "watch" : "met";
  return <>
    {plan && residentsHere > 0 && <details className="swiss-advice" aria-label="开网建议" data-priority={priority}>
      <summary><b>{{ high: "优先核查", watch: "跟踪", met: "已达标", unknown: "数据不足" }[priority]}</b>
        {top ? `${top.code} · ${top.name}${model ? " " + model : ""} · 约 ${number(top.value)} 辆` :
          priority === "unknown" ? "缺少可比上牌" : priority === "watch" ? "复核服务承载" : "未见明显空白"}
        <i>Details</i>
      </summary>
      {top && <>
      <strong>优先复核 {top.code} · 对标 {top.name} · {names[top.code]}</strong>
      <span>按 {km} km 直线半径，竞品覆盖而 O&amp;J 规划未覆盖的区域，约有 {number(top.people)} 名居民、{number(top.value)} 辆{model ? " " + model + " " : "该品牌"}上牌。不是新增销量。</span>
      {top.code === "AI" && <small>本州存在集中登记的可能，先核查上牌地与实际用车地是否一致。</small>}
      {top.code === "AI" && !region && <button type="button" onClick={() => setExcludeAI(true)}>排除 AI 州复算 ↗</button>}
      {best ? <span>缺口内有 {opportunities.length} 个购物中心样本。可先踏勘
        <a target="_blank" rel="noreferrer" href={"https://www.google.com/maps/search/?api=1&query=" + best.position[1] + "," + best.position[0]}> {best.label} ↗</a>
        {best.nearby ? `，周边 3 km 有 ${best.nearby} 个公共充电站样本。` : "，周边 3 km 未采到公共站，请实地核查。"}
      </span> : <span>缺口内未采到购物中心，建议先核查当地经销商与服务半径。</span>}
      <button type="button" onClick={() => select(top.make, top.code)}>查看 {top.name} · {top.code} ↗</button>
      {second && <button type="button" onClick={() => select(second.make, second.code)}>
        备选 {second.code} · {second.name} · 约 {number(second.value)} 辆 ↗
      </button>}
      </>}
      {!top && <small>{priority === "unknown" ? "所选范围缺少可比上牌，不给出选址排名。" : "当前半径下未发现可量化的竞品独有上牌缺口。"}</small>}
      <small>红：区域缺口至少 1 店当量且有竞品独有上牌。黄：有缺口或上牌需复核，含 AI 州集中登记风险。绿：两项均接近目标。缺数据不评级。</small>
    </details>}
    {excludeAI && <button type="button" onClick={() => setExcludeAI(false)}>已排除 AI 州 · 恢复对比</button>}
    {plan && residentsHere > 0 && perStore > 0 && <section className="swiss-capacity" aria-label="网点容量试算">
      <strong>{region ? names[region] : excludeAI ? "瑞士（不含 AI）" : "瑞士"} · {number(residentsHere)} 人</strong>
      <span>对标 {peers.length === 1 ? peers[0].name : peers.length + " 个品牌中位数"} · {number(perStore)} 人 / 店</span>
      <span>目标 {rate(target)} · 需 {number(target)} 人的服务量，约 <b>{(target / perStore).toFixed(1)} 店当量</b></span>
      <span>O&amp;J 可达 {rate(reachable)} · 承载估算 <b>{rate(served)}</b>（2 km 网格）</span>
      <span>{gapStores >= 0.05 ? `还差约 ${number(target - served)} 人，折合 ${gapStores.toFixed(1)} 家店的服务量。` :
        "服务量已接近或达到目标，仍需看局部空白。"}</span>
      <details><summary>估算口径</summary>
        <small>{km} km 直线半径 · 对标品牌全国去重覆盖人口 ÷ 销售网点数作为单店承载参照。目标取对标品牌在本区的可达人口，多品牌分别取中位数。</small>
        <small>按 2 km 人口网格均摊重叠及跨州服务量，超过单店参照的部分不计入承载覆盖。为规划模拟，非实测产能，缺口不等于应新开店数。</small>
      </details>
    </section>}
    {median != null && !(excludeAI && incomeCode === "AI") && <span>
      {incomeCode} · 年净收入中位数 <b>CHF {number(median)}</b>
      {incomeCode !== "CH" && ` · 全国 CHF ${number(medians.CH)}`}
      <small>{income.year} 年纳税单位口径，非商圈居民工资。</small>
    </span>}
    <RadiusControl km={km} setKm={setKm} />
    <small>{region || "瑞士"}{excludeAI && " · 不含 AI 州"} · {km} km · 市场分母排除品牌、车型及版本筛选</small>
    {plan && scores.map(item => {
      if (!item.make || !item.brand) return null;
      const oj = covered(plan.rows,
        code => units(code, item.make));
      if (!oj) return null;
      const delta = item.brand.rate - oj.rate;
      return <span key={item.make}>{item.name}{model && " · " + model} 上牌覆盖：本品牌 {item.brand.percent} · O&amp;J 规划 {oj.percent}
        （差 {delta > 0 ? "+" : ""}{delta.toFixed(2)} 个百分点）</span>;
    })}
    {locations[market] != null && !(excludeAI && (!region || region === "AI")) && <small>
      {market} · {official.month} 月均公共充电站址 {number(locations[market])} 处（BFE）。半径覆盖仅按地图样本计算。
    </small>}
    {scores.map(({ make, name, count, pop, market, brand, bev, charging, retail, streets }) => <details key={name} className="swiss-radius-row" open={scores.length <= 2 || !make}>
      <summary>{name} · {count} 点 <b>{market?.percent ?? "—"}</b></summary>
      <span>覆盖市场 / 市场上牌 · {market?.amount ?? "—"}</span>
      {make && <span>{model ?? "该品牌"}上牌 · {brand ? brand.percent + " · " + brand.amount : "—"}</span>}
      <span>BEV 乘用车 · {bev ? bev.percent + " · " + bev.amount : "—"}</span>
      <span>覆盖常住人口 · {pop ?? "—"}{!region && !excludeAI && " · 1 km 网格"}</span>
      <span>公共充电站样本 · {charging}</span>
      <span>购物中心商圈样本 · {retail}</span>
      <span>商业街区样本 · {streets}</span>
    </details>)}
    <details>
      <summary>口径与来源 · 各数据期不同</summary>
      <small>建议按竞品独有区域的预计品牌上牌量排序，同量时优先人口多的区域。商圈按 3 km 内充电样本数提示踏勘顺序，不预测销量或客流。规划点含近似位置，非在营、非车程。</small>
      <small>全国网点跨州去重，州筛选限定需求地。上牌按州内人口权重分配；全国人口用 1 km 网格，分州用 2 km 权重和
        <a href="https://statistik.admin.ch/fr/asset/36681834" target="_blank" rel="noreferrer"> STATPOP 2025 州人口</a>。时间轴仅影响上牌。</small>
      <small><a href="https://statistik.admin.ch/de/news/2026-0155" target="_blank" rel="noreferrer">瑞士联邦统计局 · 2026 年第三季度</a> 全国常住人口 9,175,991 人。季度汇总无对应人口网格，不替换覆盖率分母。</small>
      <small><a href={income.url} target="_blank" rel="noreferrer">{income.source}</a> · {income.definition}</small>
      <small><a href={official.url} target="_blank" rel="noreferrer">{official.source}</a> · {official.month} 月均站址，非充电枪数。全国及各州分别取整，不与地图样本相加。</small>
      <small><a href={samples.retail.url} target="_blank" rel="noreferrer">{samples.retail.source}</a> · {samples.retail.asOf} · {samples.retail.definition}</small>
      <small>{samples.charging.asOf} · {samples.charging.definition}</small>
    </details>
  </>;
}
