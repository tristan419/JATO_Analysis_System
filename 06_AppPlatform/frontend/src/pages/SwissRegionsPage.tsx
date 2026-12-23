import { lazy, Suspense, useEffect, useLayoutEffect, useMemo, useRef, useState, type ReactElement } from "react";
import inside from "point-in-polygon";
import { Link } from "react-router-dom";
import { request } from "../api/core";
import geo from "../assets/swiss-cantons.json";
import { network } from "./swissSales";
import { CollapsibleFilterSidebar } from "../components/CollapsibleFilterSidebar";
import { SearchSelectFilter } from "../components/SearchSelectFilter";
import { FILTER_ORDER, type FilterKey } from "../dashboardFilters";
import { LoadingSurface } from "../components/LoadingSurface";
import { PageLoadingShell } from "../components/PageFeedback";
import { useAuth } from "../contexts/AuthContext";
import { isAdminRole } from "../utils/pageNavigation";
import { SwissMarketShare } from "./SwissMarketShare";
import type { MapNote } from "./SwissMapNotes";
import { shiftPeriod } from "../utils/marketScanInsights";
import "./SwissRegionsPage.css";

const SwissBusinessMap = lazy(() => import("./SwissBusinessMap"));
const SwissRadiusCoverage = lazy(() => import("./SwissRadiusCoverage"));

const vehicles = [["cars", "乘用车"], ["deck", "SwissDeck"], ["bev", "BEV 乘用车"], ["lcv", "轻型商用车"], ["all", "全部车辆"]] as const;
type Vehicle = typeof vehicles[number][0];
type Counts = Record<string, number>;
type Month = Partial<Record<Exclude<Vehicle, "all">, Counts>>;
type Dimension = Exclude<FilterKey, "country"> | "registration";
type Selections = Partial<Record<Dimension, string[]>>;
type PlannedDealer = {
  name: string; address: string; lat: number; lon: number; plannedMonth: string; approximate: boolean;
};
type Dataset = {
  months: Record<string, Month>; updatedAt?: string; options?: Selections; unavailable?: string[];
  plannedDealers?: PlannedDealer[];
  mapNotes?: MapNote[];
};
const dimensions: { key: Dimension; label: string }[] = [
  ...FILTER_ORDER.filter((field): field is { key: Exclude<FilterKey, "country">; label: string } => field.key !== "country"),
  { key: "registration", label: "注册类型" },
];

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

const modes = { rolling12: "Rolling 12", ytd: "年内累计", month: "当月" };
type Mode = keyof typeof modes | { start: string };

function modeLabel(mode: Mode): string {
  return typeof mode === "string" ? modes[mode] : "自选区间";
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

const productivityModes = { launch: "上市月均", window: "区间月均", total: "区间累计" };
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
    const change = previous ? "突增 +" + Math.round(100 * (current / previous - 1)) + "%" : "起量";
    return label + change + " · 单店 " + perSite(current) + "，此前三个月均 " + perSite(previous);
  }
  const spike = [growth("单月", recent[0], mean(1)), growth("近三月均", mean(0), mean(3))].filter(Boolean).join("；");
  if (basis === "total") return { value: perSite(area.units), spike };
  const keys = Object.keys(months).filter(key => /^\d{4}-(0[1-9]|1[0-2])$/.test(key) && key <= period).sort();
  const start = basis === "window" ? startOf(period, mode) : keys.find(key => (unitsAt(key) ?? 0) > 0);
  if (!start) return { value: "—", spike };
  let units = 0, count = 0;
  for (let key = start; key <= period; key = shiftPeriod(key, 1)) {
    const value = unitsAt(key, true);
    if (value == null) return { value: "—", note: "缺少 " + key, spike };
    units += value;
    count++;
  }
  const note = start + (basis === "launch" && unitsAt(shiftPeriod(start, -1)) == null ? " 可见起点" : " 起") + " · " + count + " 个月";
  return { value: perSite(units / count), note, spike };
}

function sharedSites(makes: string[]) {
  return network.addresses.map(site => site.listings.map(row => row.make).filter(make => makes.includes(make)))
    .filter(group => group.length > 1);
}

function SharedAddresses({ points, shared }: { points: number; shared: ReturnType<typeof sharedSites> }): ReactElement {
  const addresses = points - shared.reduce((sum, group) => sum + group.length - 1, 0);
  const pairs = network.brands.flatMap(({ make, name }, i) => network.brands.slice(i + 1).flatMap(other => {
    const count = shared.filter(group => group.includes(make) && group.includes(other.make)).length;
    return count ? [{ label: name + " × " + other.name, count }] : [];
  })).sort((a, b) => b.count - a.count);
  return <div>
    <strong>组内 {points} 个品牌网点 · {addresses} 个独立地址 · {shared.length} 处多品牌共址</strong>
    {pairs.length > 0 && <details>
      <summary>{pairs[0].label} 共址最多（{pairs[0].count} 处）</summary>
      {pairs.map(pair => <span key={pair.label}>{pair.label} · {pair.count} 处</span>)}
      <small>同址三品牌会出现在三个组合中，组合数不能相加。</small>
    </details>}
    <small>{network.sharedAddressBasis}</small>
  </div>;
}

function NetworkSnapshot({ canton }: { canton: string | null }): ReactElement {
  const rows = network.brands.filter(b => !b.partial).map(({ name, sites, residents20km }) => ({
    name, total: Object.values(sites).reduce((sum, value) => sum + value, 0),
    local: canton ? (sites as Partial<Counts>)[canton] ?? 0 : null, covered: 100 * residents20km / network.population,
  })).sort((a, b) => b.covered - a.covered);
  return <details className="swiss-match">
    <summary>竞品销售网点 · 全国快照（分品牌更新）</summary>
    <SharedAddresses points={rows.reduce((sum, row) => sum + row.total, 0)} shared={sharedSites(network.brands.filter(b => !b.partial).map(b => b.make))} />
    {rows.map(row => <span key={row.name}>{row.name} · 全国 {row.total} 店 · 人口覆盖 {row.covered.toFixed(1)}%{canton && ` · ${names[canton]} ${row.local} 店`}</span>)}
    <small title={network.populationSource}>瑞士联邦统计局 STATPOP 2025 · 全国 20 km 直线去重人口估算，非车程；无月报时不推算单店销量。</small>
    <a href={network.source} target="_blank" rel="noreferrer" title={network.basis}>查看快照来源 ↗</a>
  </details>;
}

function BrandComparison({ filters, available, period, mode, vehicle, select, region, planned, radius }: {
  radius: { km: number; setKm: (km: number) => void; excludeAI: boolean; setExcludeAI: (exclude: boolean) => void; auto: boolean };
  mode: Mode;
  planned?: PlannedDealer[];
  region?: string;
  filters: Selections; available: string[]; period: string; vehicle: Vehicle; select: (make: string, code: string) => void;
}): ReactElement {
  const brands = useMemo(() => network.brands.filter(({ make, partial }) =>
    !partial && (filters.make?.length ? filters.make : available).includes(make)), [filters.make, available]);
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
    ? "仅核实部分销售地址，不计算全国匹配度、覆盖率或选址排名。" : "所选品牌暂无已核实的销售网络，不按零家计算。"}</p>;
  if (result?.filters !== filters) return <span role="status">正在比较品牌网点与上牌…</span>;
  if (!result.byMake) return <p role="alert">暂时无法比较品牌网点，地图仍可使用。</p>;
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
  const first = rows[0], last = rows[rows.length - 1];
  const units = rows.reduce((sum, row) => sum + row.total, 0);
  const points = rows.reduce((sum, row) => sum + row.stores, 0);
  const shared = sharedSites(rows.map(row => row.make));
  const showOverlap = !excludeAI && rows.length > 1;
  const omitted = (filters.make?.length ? filters.make : brands.map(b => b.make))
    .filter(make => !rows.some(row => row.make === make));
  const priority = rows.flatMap(row => {
    const gap = region ? row.local : row.gaps[0];
    return gap && gap.gap >= 0.05 ? [{ ...gap, name: row.name, make: row.make }] : [];
  }).sort((a, b) => b.gap - a.gap)[0];
  const coverage = result.market && <details className="swiss-match" open={radiusOpen} onToggle={e => setRadiusOpen(e.currentTarget.open)}>
    <summary><strong>半径覆盖试算 · {period} {modeLabel(mode)}</strong>
      <span>{planned?.length ? "开网建议 · 人口、上牌、充电与商圈" : "按销售点估算可触达的上牌量"}</span></summary>
    {radiusOpen && <Suspense fallback={<span role="status">正在加载人口权重…</span>}>
      <SwissRadiusCoverage model={model} names={names} setExcludeAI={setExcludeAI} km={radius.km} setKm={radius.setKm} brands={brands} planned={planned} region={region} excludeAI={excludeAI}
        select={select} units={(code, make, bev) => registrationTotal(
          (make ? volumesByMake[make] : market) ?? {}, bev ? "bev" : vehicle, code)} />
    </Suspense>}
  </details>;
  return <>
  {!model && coverage}
  {rows.length > 0 && <div className="swiss-productivity">
    <div role="group" aria-label="单店销能口径" className="swiss-switch">
      {(Object.keys(productivityModes) as ProductivityMode[]).map(key =>
        <button type="button" key={key} aria-pressed={basis === key} onClick={() => setBasis(key)}>{productivityModes[key]}</button>)}
    </div>
    <small>{basis === "launch" ? "从所选产品在瑞士首次观测到上牌起算至截止月，含零销量月，非官方上市日。" :
      basis === "window" ? "按时间轴所选全部月份平均，含零销量月。" : "按时间轴所选区间累计。"}按当前网点数估算，非门店实销。</small>
  </div>}
  {region !== undefined && rows.length > 0 && <section className="swiss-verdict" aria-label="竞品网络结论">
    <strong>{region ? names[region] : "全国"} · {period} {modeLabel(mode)}</strong>
    {model && <small>仅计 {model} 上牌 ÷ 品牌销售网点，非各店实际成交。</small>}
    {rows.length === 1 && <span>{first.name} · {codes.length} 州分布匹配度 {first.match.toFixed(1)}%
      {first.local && ` · 本州上牌 ${(100 * first.local.units / first.total).toFixed(1)}% / 网点 ${(100 * first.local.stores / first.stores).toFixed(1)}%`}</span>}
    {(!planned?.length || !result.market) && (priority ? <button onClick={() => select(priority.make, priority.code)}>
      优先复核 {names[priority.code]} · {priority.name} 的上牌占比高于网点占比 {priority.gap.toFixed(1)} 个百分点 ↗
    </button> : <span>{region && excludeAI && region === "AI" ? "本次对比已排除 AI 州" : "未见上牌占比明显高于网点占比的区域。"}</span>)}
    <table>
      <thead><tr><th>品牌</th><th>网点</th><th>区间上牌</th><th>{basis === "total" ? "辆 / 店" : "辆 / 店 / 月"}</th></tr></thead>
      <tbody>{rows.map(row => {
        const area = region ? row.local : { stores: row.stores, units: row.total };
        return <tr key={row.make}><th>{row.name}{model && " · " + model}{row.productivity.spike && <small className="swiss-spike">异动</small>}</th><td>{format(area?.stores)}</td>
          <td>{format(area?.units)}</td><td>{row.productivity.value}
            {row.productivity.note && <small>{row.productivity.note}</small>}</td></tr>;
      })}</tbody>
    </table>
    {rows.map(row => row.productivity.spike && <span key={row.make} className="swiss-spike">
      {row.name}{model && " · " + model} · {period} · {row.productivity.spike}
    </span>)}
    <details><summary>单店突增判定</summary>
      <small>截止月、近 3 个月月均分别与各自此前 3 个月均值比较。增长 ≥50%，每店多 ≥1 辆且合计多 ≥5 辆；零基数标起量，缺月不提示。</small>
    </details>
  </section>}
  {model && coverage}
  <details className="swiss-match">
    <summary>
      <strong>品牌网络匹配 · {period} {modeLabel(mode)}{excludeAI && " · 不含 AI 州"}</strong>
      {rows.length > 1 && first.match.toFixed(1) !== last.match.toFixed(1)
        ? <span>{first.name} 分布最接近（{first.match.toFixed(1)}%）；{last.name} 偏差最大（{last.match.toFixed(1)}%）。</span>
        : first ? <span>{first.name} 匹配 {first.match.toFixed(1)}% · 有店州覆盖 {first.reach.toFixed(1)}% 上牌</span>
          : <span>{mode !== "month" ? "累计数据不足或无上牌，可切换当月。" : "当月数据不足或无上牌，暂不排名。"}</span>}
    </summary>
    <label><input type="checkbox" checked={excludeAI} onChange={e => setExcludeAI(e.target.checked)} /> 排除 AI 州复核（仅影响本对比）</label>
    {showOverlap && <SharedAddresses points={points} shared={shared} />}
    {rows.map(({ name, make, stores, total, presence, match, reach, gaps, residents20km, national }) =>
      <div key={make}>
        <b>{name} · 匹配 {match.toFixed(1)}%</b>
        <span>{stores} 店 / {presence} 州 · 覆盖 {reach.toFixed(1)}% 上牌（共 {format(total)} 辆）</span>
        <span>全国单店{productivityModes[basis]} {national.value} 辆{national.note && " · " + national.note}{!excludeAI && ` · 20 km 人口覆盖 ${(100 * residents20km / network.population).toFixed(1)}%`}</span>
        {rows.length > 1 && <span>组内网点 {(100 * stores / points).toFixed(1)}% · 上牌 {(100 * total / units).toFixed(1)}%</span>}
        {showOverlap && <span>与组内其他品牌共址 {shared.filter(group => group.includes(make)).length} / {stores} 店</span>}
        {gaps.length > 0 && <small>优先复核 · 上牌占比高于网点占比</small>}
        {gaps.map(c => <button key={c.code} type="button" onClick={() => select(make, c.code)}>
          {names[c.code]} · {format(c.units)} 辆 / {c.stores} 店 · +{c.gap.toFixed(1)} 个百分点 ↗
        </button>)}
      </div>)}
    {omitted.length > 0 && <small>网点未核实、数据不足或无上牌，未排名：{omitted.join("、")}</small>}
    <small>匹配度为各州品牌上牌占比与门店占比取小后相加。覆盖指有销售店州的上牌占比。单店按当前网点快照估算，非门店实销。组内仅含参与排名的品牌。点击州查看该品牌同期上牌。</small>
    {!excludeAI && <small title={network.populationSource}>人口按瑞士联邦统计局 STATPOP 2025 常住人口校准，1 km 网格、20 km 直线范围去重估算，非车程覆盖。</small>}
    <small>{network.basis}</small>
    {brands.map(b => <a key={b.make} href={b.url} target="_blank" rel="noreferrer">{b.name} · {b.asOf ?? network.asOf} ↗</a>)}
  </details></>;
}

function compareLastYear(months: Dataset["months"], period: string, vehicle: Vehicle, code: string | null, mode: Mode): string {
  const baseline = shiftPeriod(period, -12);
  const now = registrationTotal(periodMonth(months, period, mode), vehicle, code);
  const then = registrationTotal(periodMonth(months, baseline, priorMode(mode)), vehicle, code);
  const label = typeof mode !== "string" ? "自选区间：" : mode === "rolling12" ? "Rolling 12：" : `1–${Number(period.slice(-2))} 月累计：`;
  if (now == null) return mode !== "month" ? label + "缺月，暂不计算" : "同比：当月或去年同期数据不完整";
  const prefix = mode !== "month" ? `${label}${format(now)} 辆 · 去年同期` : baseline;
  if (then == null) return mode !== "month" ? prefix + "数据不完整" : "同比：当月或去年同期数据不完整";
  const delta = now - then, sign = delta > 0 ? "+" : "";
  const rate = then > 0 ? `同比 ${sign}${(100 * delta / then).toFixed(1)}%` : "去年为零，不计算增幅";
  return `${prefix}：${format(then)} 辆 · ${sign}${format(delta)} 辆 · ${rate}`;
}

function swissBevBenchmark(current: Month, ytd: boolean, share: number): string {
  const label = `${ytd ? "累计" : "本月"}瑞士 26 州`;
  const cars = registrationTotal(current, "cars", null);
  const electric = registrationTotal(current, "bev", null);
  if (!cars || electric == null) return `${label}数据不完整，暂不对比`;
  const national = 100 * electric / cars;
  const gap = share - national;
  const comparison = gap === 0 ? "持平"
    : `${gap > 0 ? "高" : "低"} ${Math.abs(gap) < 0.05 ? "不足 0.1" : Math.abs(gap).toFixed(1)} 个百分点`;
  return `${label} ${national.toFixed(1)}% · 本州${comparison}`;
}

function bevMix(months: Dataset["months"], period: string, code: string | null, mode: Mode): ReactElement {
  const current = periodMonth(months, period, mode);
  const ytd = mode !== "month";
  const label = typeof mode !== "string" ? "自选区间：" : mode === "rolling12" ? "近 12 个月：" : "年初至今：";
  const cars = registrationTotal(current, "cars", code);
  const electric = registrationTotal(current, "bev", code);
  const scope = ytd ? "累计" : "本月";
  if (cars == null || electric == null) {
    return <span>{ytd ? label + "缺月，暂不计算" : "本月数据不完整，不计算 BEV 占比"}</span>;
  }
  if (!cars) return <span>{scope}乘用车为零，不计算 BEV 占比</span>;
  const share = 100 * electric / cars;
  const baseline = periodMonth(months, shiftPeriod(period, -12), priorMode(mode));
  const priorCars = registrationTotal(baseline, "cars", code);
  const priorElectric = registrationTotal(baseline, "bev", code);
  let change: string;
  if (priorCars == null || priorElectric == null) change = "：去年同期数据不完整";
  else if (!priorCars) change = "：去年同期乘用车为零，不可比";
  else {
    const prior = 100 * priorElectric / priorCars;
    const delta = Number((share - prior).toFixed(1));
    change = ` ${delta > 0 ? "+" : ""}${delta.toFixed(1)} 个百分点 · 去年同期 ${prior.toFixed(1)}%`;
  }
  return <div>
    <span>{ytd ? label : code ? "本州乘用车中 BEV 占 " : "全国乘用车中 BEV 占 "}{share.toFixed(1)}%（{format(electric)} / {format(cars)}）</span>
    {code && <><br /><span>{swissBevBenchmark(current, ytd, share)}</span></>}
    <br /><span>{scope}同比{change}</span>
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
      Swiss market (CH) access required. 此页面需要瑞士（CH）市场权限。{" "}
      {token ? "Please contact your administrator." :
        <Link className="btn btn-primary" to="/login?redirect=%2Fmarket%2Fswiss-regions">Sign in to SwissDeck</Link>}
    </p>;
  }
  return <SwissMap key={user?.username} admin={admin} />;
}

function SwissMap({ admin }: { admin: boolean }): ReactElement {
  const [report, setReport] = useState<Dataset | null>(null);
  const [loadError, setLoadError] = useState<string>("");
  const [collapsed, setCollapsed] = useState(true);
  const [filters, setFilters] = useState<Selections>({});
  const [result, setResult] = useState<{ filters: Selections; data?: Dataset; error?: string }>();
  const [month, setMonth] = useState<string>("");
  const [vehicle, setVehicle] = useState<Vehicle>("cars");
  const [chosenMode, setMode] = useState<Mode>();
  const [km, setKm] = useState(28);
  const [excludeAI, setExcludeAI] = useState(false);
  const [rankGrowth, setRankGrowth] = useState(false);
  const [selected, setSelected] = useState<string>("");
  const [locations, setLocations] = useState<string>("");
  const [view, setView] = useState<"network" | "shops" | "cantons">("network");
  const [planSearch, setPlanSearch] = useState("");
  const [layers, setLayers] = useState({
    rivals: true, planned: false, shade: false, population: false, charging: false, retail: false,
  });
  const planning = view === "network" && layers.planned;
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
        if (!controller.signal.aborted) setResult({ filters, error: "筛选失败，请重试或重置筛选。" });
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
    }).catch(reason => {
      if (!controller.signal.aborted) setLoadError(reason instanceof Error ? reason.message : "无法读取月报");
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
        return [{ ...site, canton, service: "计划 " + site.plannedMonth + (site.approximate ? " · 近似位置" : "") }];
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
  const rankScope = pinned.size ? "未标点州" : "瑞士各州";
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
  const scope = vehicle === "bev" ? " BEV 乘用车" : "";

  const model = filters.model?.length === 1 ? filters.model[0] : undefined;
  const networkMakes = model && !filters.make?.length ? data?.options?.make : filters.make;
  const navigation = <nav className="swiss-views" aria-label="地图视图">
    {view !== "network" && <button onClick={() => setView("network")}>返回网点地图</button>}
    {view !== "cantons" && <button onClick={() => setView("cantons")}>州级上牌</button>}
    {view !== "shops" && <button onClick={() => setView("shops")}>商家地图</button>}
  </nav>;
  return <section className="crud-shell swiss-page" aria-label="瑞士开网地图">
    <div className="swiss-workspace">
      {registrations && report?.options && <CollapsibleFilterSidebar
        collapsed={collapsed} onToggle={() => setCollapsed(!collapsed)}
        kicker="CH / Filter Stack" title="上牌筛选" summary={active.length ? `已选 ${active.length} 项` : "瑞士 · 全部"}
        expandedLabel="展开上牌筛选" collapsedLabel="收起上牌筛选"
        expandedTitle="Expand filters" collapsedTitle="Collapse filters">
        <div className="filter-sidebar-hint">品牌联动竞品网点，其他条件仅影响上牌数据。</div>
        <button className="btn btn-sm btn-secondary" onClick={() => setFilters({})}>重置筛选</button>
        {!collapsed && filtering && <div className="swiss-applied">
          {active.map(({ key, label }) => <button key={key} type="button"
            onClick={() => setFilters({ ...filters, [key]: [] })}>
            {label} · {filters[key]?.slice(0, 2).join(" / ")}{(filters[key]?.length ?? 0) > 2 && "…"} ×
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
      <SwissBusinessMap navigation={navigation} dealers={dealers} notes={report?.mapNotes}
        changeNotes={mapNotes => setReport(current => current && { ...current, mapNotes })} layer={registrations ? {
        counts, selected, name: names[selected], select: setSelected, showShops: () => setView("shops"),
        network: view === "network" ? {
          cantons: names, makes: networkMakes, setMakes: make => setFilters(model
            ? { ...filters, make, model: [], version: [] } : { ...filters, make }),
          models: networkMakes?.length === 1 && (filters.model?.length ?? 0) <= 1 ? data?.options?.model : undefined,
          model, setModel: value => setFilters({ ...filters, make: networkMakes, model: value ? [value] : [], version: [] }),
          plan: planning && !overlay ? { search: planSearch, setSearch: setPlanSearch } : undefined,
          layers, hasPlan: Boolean(report?.plannedDealers?.length),
          toggle: key => setLayers(previous => ({ ...previous, [key]: !previous[key] })),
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
            }}>查看 {names[code]} 州上牌</button>
            <button type="button" aria-expanded={showDemand} onClick={() => setShowDemand(!showDemand)}>本州 BEV 需求</button>
            {showDemand && <section className="swiss-demand" aria-label="所在州 BEV 需求" aria-live="polite">
              {error ? <span role="alert">{error} · 收起后重新展开可重试。</span>
                : !data ? "正在读取分州月报…"
                : !period ? "尚未发布瑞士分州月报。"
                : <>
                  <strong>{names[code]} · {period}{mode !== "month" && " " + modeLabel(mode)} · BEV 上牌{bev == null ? "无记录" : ` ${format(bev)} 辆`}</strong>
                  {bev != null && <>
                    <span>{compareLastYear(data.months, period, "bev", code, mode)}</span>
                    {bevMix(data.months, period, code, mode)}
                    {offerYtd && <span>{compareLastYear(data.months, period, "bev", code, "ytd")}</span>}
                  </>}
                  <small>JATO 分州月报 · 全州 BEV 乘用车，非门店销量</small>
                </>}
            </section>}
          </>;
        }}>
        <>
        {error ? <p role="alert">{error}{filtering && <button onClick={() => setResult(undefined)}>重试</button>}</p> : !data ? <LoadingSurface mode="inline" label="Loading Swiss report…" /> : <>
          <div className="swiss-summary">
            <div className="swiss-controls">
              {period && <div className="swiss-time" role="group" aria-label="上牌时间轴">
                <div className="swiss-switch">
                  {(["rolling12", "ytd", "month"] as const).map(key =>
                    <button type="button" key={key} aria-pressed={mode === key} onClick={() => setMode(key)}>{modes[key]}</button>)}
                </div>
                <div><strong>{start === period ? period : start + " — " + period}</strong>
                  <button type="button" disabled={period === latest} onClick={() => setMonth("")}>最新月</button>
                </div>
                <div className="time-axis-dual-slider">
                  <div className="dual-slider-track"><div className="dual-slider-highlight"
                    style={{ left: startIndex * step + "%", width: (endIndex - startIndex) * step + "%" }} /></div>
                  <input className="dual-slider-input dual-slider-start" type="range" min={0} max={periods.length - 1}
                    aria-label="上牌起始月" aria-valuetext={start} value={startIndex}
                    onChange={e => changeRange(periods[Math.min(e.target.valueAsNumber, endIndex)], period)} />
                  <input className="dual-slider-input dual-slider-end" type="range" min={0} max={periods.length - 1}
                    aria-label="上牌截止月" aria-valuetext={period} value={endIndex}
                    onChange={e => changeRange(periods[Math.min(e.target.valueAsNumber, startIndex)], periods[e.target.valueAsNumber])} />
                </div>
                <div>
                  <input type="month" aria-label="上牌开始月份" min={periods[0]} max={period} value={start}
                    onChange={e => changeRange(e.target.value, period)} />
                  <span>至</span>
                  <input type="month" aria-label="上牌月份" min={periods[0]} max={latest} value={period}
                    onChange={e => {
                      const value = e.target.value;
                      if (typeof mode !== "string") changeRange(value < start ? value : start, value);
                      else if (periods.includes(value)) setMonth(value);
                    }} />
                </div>
                {missing.length > 0 ? <small role="status">缺少 {missing.join("、")}，不计算区间合计。</small>
                  : !chosenMode && periods.length < 12 && <small>历史不足 12 个月，当前显示单月。</small>}
              </div>}
              {vehicles.map(([key, label]) => key === "bev" && filters.powertrain?.length ? null : <button key={key} aria-pressed={key === vehicle}
                className={key === vehicle ? "btn btn-primary" : "btn btn-secondary"} onClick={() => setVehicle(key)}>{label}</button>)}
            </div>
            {vehicle === "deck" && <small>SwissDeck · Car / SUV / MPV / Pickup，跨乘用车与轻型商用车统计。</small>}
            {period && vehicle === "deck" && periods.some(p => p >= start && p <= period && !report?.months[p]?.deck)
              ? <p role="status">所选时段缺少 SwissDeck 分类，请从统一月更入口重新导入含「车型类别」的分州表。</p>
              : period && report?.options?.make?.length && vehicle !== "lcv" ?
              <BrandComparison radius={{ km, setKm, excludeAI, setExcludeAI, auto: view === "network" && (!planning || overlay) }}
                region={view === "cantons" ? undefined : selected} planned={report.plannedDealers} filters={filters} available={networkMakes?.length ? networkMakes : report.options.make} mode={mode} period={period} vehicle={vehicle} select={(make, code) => {
                setSelected(code);
                if (view === "network" && report.plannedDealers?.length) {
                  setLayers({ ...layers, planned: true, rivals: true, shade: true });
                }
                if (filters.make?.length !== 1 || filters.make[0] !== make) setFilters({ ...filters, make: [make] });
              }} /> : !period || !report?.options?.make?.length ? <NetworkSnapshot canton={selected} /> : null}
            <div className="swiss-data">
              <div>分州文件合计<strong>{format(Object.keys(counts).length ? total : undefined)}</strong></div>
              <div>瑞士州合计 ({mapped.length}/26)<strong>{format(mapped.length ? mappedTotal : undefined)}</strong></div>
              <div>列支敦士登 FL<strong>{format(counts.FL)}</strong></div>
              <div>未知地区<strong>{format(counts.unknown)}</strong></div>
            </div>
            {period && !missing.length && filters.model?.length && (vehicle === "cars" || vehicle === "bev") ?
              <SwissMarketShare start={start} period={period} canton={selected} filters={filters} bev={vehicle === "bev"} /> : null}
            {!period && <p role="status">尚未发布瑞士分州月报。请联系管理员导入数据。</p>}
            {filtering && data.unavailable?.some(p => p >= start && p <= period)
              ? <p role="status">所选时段缺少所选字段的分州明细，请重新导入完整月表。</p>
              : filtering && !Object.keys(counts).length && <p role="status">所选时段没有完整的筛选记录。</p>}
            {period && vehicle === "bev" && !current.bev && <p role="status">{mode === "month" ? "本月" : "所选时段"}没有 BEV 乘用车记录。请使用含动力分类的分州月报，缺失不代表零辆。</p>}
            {partial && <p role="status">部分州缺少乘用车或轻型商用车记录，合计仅含已提供的数据。</p>}
            {(dealers.length > 0 || showLeaders) && <section className="swiss-detail" aria-label={dealers.length ? "本页网点与上牌" : "瑞士各州上牌排名"}>
              {dealers.length > 0 && <>
                <strong>本页网点所在州 · {pinned.size}/26</strong>
                {unmatched > 0 && <p>{unmatched} 行无法唯一匹配瑞士州界，未计入。</p>}
                {canCompare ? <p>所在州{scope}上牌 {format(pinnedTotal)} 辆，占瑞士{scope} {(100 * pinnedTotal / mappedTotal).toFixed(1)}%</p>
                  : <p>州数据或坐标不完整，或上牌合计为零，暂不计算占比。</p>}
              </>}
              {showLeaders && <details className="swiss-tools">
                <summary>
                  {mode === "ytd" ? `1–${Number(period.slice(-2))} 月累计` : modeLabel(mode)} · {rankScope}上牌{rankGrowth && "净增"}{gaps.length ? `前 ${gaps.length} 名` : "排名"}
                  <span> · {rankGrowth ? "去年同期 → 本期" : `占瑞士${scope}上牌比例`}</span>
                </summary>
                <div className="swiss-gap-controls">
                  <label>
                    <input type="checkbox" checked={rankGrowth} onChange={e => setRankGrowth(e.target.checked)} />
                    按同比净增排名
                  </label>
                </div>
                {!gaps.length && <p role="status">{gapRows.length !== ranking.length
                  ? rankGrowth ? "26 州本期或去年同期不完整，暂不排名。" : "26 州数据不完整，暂不排名。"
                  : rankScope + (rankGrowth ? "本期无同比净增。" : "本期无上牌。")}</p>}
                <div>{gaps.map(({ code, count, prior, rankValue }, index) => (
                  <button type="button" key={code} aria-pressed={selected === code}
                    onClick={() => setSelected(code)}>
                    {index + 1}. {names[code]} · {prior === null
                      ? `${format(count)} 辆 · ${(100 * count / gapTotal).toFixed(1)}%`
                      : `${format(prior)} → ${format(count)} 辆 · +${format(rankValue)}`}
                  </button>
                ))}</div>
              </details>}
              {dealers.length > 0 && <div className="swiss-legend">按州界估算，{planning ? "仅含筛选后的规划网点" : "仅含手动标点"}，不代表人口或商圈覆盖率。</div>}
            </section>}
            <div className="swiss-legend">0 <i /> {format(max)} 辆 · 灰色：无记录</div>
            <h2>{selected ? `${names[selected]} · ${format(counts[selected])}` : "各州排名 · 辆"}</h2>
            {period && (selected || allCantons) && <div className="swiss-legend">
              {!selected && <strong>瑞士 26 州 · {mode === "month" ? "本月" : modeLabel(mode)} {format(mappedTotal)} 辆</strong>}
              <span>{compareLastYear(data.months, period, vehicle, trendCanton, mode)}</span>
              {offerYtd && <span>{compareLastYear(data.months, period, vehicle, trendCanton, "ytd")}</span>}
              {vehicle === "bev" && (!selected || selectedCount != null) && <>
                {bevMix(data.months, period, trendCanton, mode)}
                {offerYtd && bevMix(data.months, period, trendCanton, "ytd")}
              </>}
            </div>}
            {!selected && !allCantons && mapped.length > 0 &&
              <div className="swiss-legend">瑞士 26 州数据不完整，暂不计算全国趋势。</div>}
            {selected && canCompare && <div className="swiss-legend" role="status">
              {pinned.has(selected) ? "本州已有标点，再增设网点不会扩大州级统计范围。"
                : pinned.size ? `若在本州设点，所在州${scope}上牌占比将达 ${(100 * (pinnedTotal + selectedCount) / mappedTotal).toFixed(1)}%（增加 ${(100 * selectedCount / mappedTotal).toFixed(1)} 个百分点）。不代表新增销量。`
                  : `本州占瑞士${scope}上牌的 ${(100 * selectedCount / mappedTotal).toFixed(1)}%，不代表门店销量。`}
            </div>}
          </div>
          <div className="swiss-ranking">{ranking.map(({ code, count }) => <button key={code} aria-pressed={code === selected} aria-label={`${names[code]} · ${format(count)}${pinned.has(code) ? " · 有标点" : ""}`}
            ref={code === selected ? selectedRow : null} onClick={() => setSelected(selected === code ? "" : code)}>
            <b>{code}</b><span>{names[code]}{pinned.has(code) && " · 有标点"}</span><strong>{format(count)}</strong>
          </button>)}</div>
        </>}
        </>
      </SwissBusinessMap>
    </Suspense>
    </div>
    {registrations && <p>JATO 瑞士分州月报 · 合计含列支敦士登和未知地区，地图仅显示瑞士 26 州。
      {data?.updatedAt && `最近发布：${new Date(data.updatedAt).toLocaleString()}`}
      <a href={geo.source}> © swisstopo · geoBoundaries (2022)</a></p>}
    {!planning && <details className="card swiss-tools">
      <summary>叠加门店坐标 · 估算人口覆盖（仅本页，不保存）</summary>
      <p>在线定位会请求相应区域的地图。门店名称与地址仅在点击外部地图链接时传给地图服务。</p>
      <label>每行一个门店：名称、纬度、经度（WGS84）、地址（选填），用逗号或制表符分隔。
        <textarea rows={4} value={locations} onChange={event => setLocations(event.target.value)} />
      </label>
      {invalid > 0 && <p role="alert">{invalid} 行格式无效或超出地图范围，未显示。</p>}
    </details>}
    {registrations && admin && <Link to="/data/jato-monthly-update">
      瑞士分州月更 · JATO Monthly Update
    </Link>}
  </section>;
}
