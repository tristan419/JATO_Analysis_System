import { lazy, Suspense, useEffect, useLayoutEffect, useMemo, useRef, useState, type ReactElement } from "react";
import inside from "point-in-polygon";
import { Link } from "react-router-dom";
import { request } from "../api/core";
import geo from "../assets/swiss-cantons.json";
import { ConfirmDialog } from "../components/ConfirmDialog";
import { LoadingSurface } from "../components/LoadingSurface";
import { PageLoadingShell } from "../components/PageFeedback";
import { useAuth } from "../contexts/AuthContext";
import { isAdminRole } from "../utils/pageNavigation";
import "./SwissRegionsPage.css";

const SwissBusinessMap = lazy(() => import("./SwissBusinessMap"));

const vehicles = [["cars", "乘用车"], ["bev", "BEV 乘用车"], ["lcv", "轻型商用车"], ["all", "全部车辆"]] as const;
type Vehicle = typeof vehicles[number][0];
type Counts = Record<string, number>;
type Month = Partial<Record<Exclude<Vehicle, "all">, Counts>>;
type Dataset = { months: Record<string, Month>; updatedAt?: string };
type Preview = { id: string; filename: string; added: string[]; replaced: string[] };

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

function registrationTotal(months: Dataset["months"], period: string, vehicle: Vehicle, code: string | null, ytd: boolean): number | undefined {
  const codes = code === null ? cantonCodes : [code];
  const [year, end] = period.split("-");
  const last = Number(end);
  let total = 0;
  for (let i = ytd ? 1 : last; i <= last; i++) {
    const month = months[`${year}-${String(i).padStart(2, "0")}`];
    if (!month) return undefined;
    const counts = countsFor(month, vehicle);
    for (const canton of codes) {
      if (counts[canton] == null || (vehicle === "all" && incompleteTotal(month, canton))) return undefined;
      total += counts[canton];
    }
  }
  return total;
}

function lastYearPeriod(period: string): string {
  const [year, month] = period.split("-");
  return `${Number(year) - 1}-${month}`;
}

function compareLastYear(months: Dataset["months"], period: string, vehicle: Vehicle, code: string | null, ytd = false): string {
  const baseline = lastYearPeriod(period);
  const now = registrationTotal(months, period, vehicle, code, ytd);
  const then = registrationTotal(months, baseline, vehicle, code, ytd);
  const label = `1–${Number(period.slice(-2))} 月累计：`;
  if (now == null) return ytd ? label + "缺月，暂不计算" : "同比：当月或去年同期数据不完整";
  const prefix = ytd ? `${label}${format(now)} 辆 · 去年同期` : baseline;
  if (then == null) return ytd ? prefix + "数据不完整" : "同比：当月或去年同期数据不完整";
  const delta = now - then, sign = delta > 0 ? "+" : "";
  const rate = then > 0 ? `同比 ${sign}${(100 * delta / then).toFixed(1)}%` : "去年为零，不计算增幅";
  return `${prefix}：${format(then)} 辆 · ${sign}${format(delta)} 辆 · ${rate}`;
}

function swissBevBenchmark(months: Dataset["months"], period: string, ytd: boolean, share: number): string {
  const label = `${ytd ? "累计" : "本月"}瑞士 26 州`;
  const cars = registrationTotal(months, period, "cars", null, ytd);
  const electric = registrationTotal(months, period, "bev", null, ytd);
  if (!cars || electric == null) return `${label}数据不完整，暂不对比`;
  const national = 100 * electric / cars;
  const gap = share - national;
  const comparison = gap === 0 ? "持平"
    : `${gap > 0 ? "高" : "低"} ${Math.abs(gap) < 0.05 ? "不足 0.1" : Math.abs(gap).toFixed(1)} 个百分点`;
  return `${label} ${national.toFixed(1)}% · 本州${comparison}`;
}

function bevMix(months: Dataset["months"], period: string, code: string | null, ytd = false): ReactElement {
  const cars = registrationTotal(months, period, "cars", code, ytd);
  const electric = registrationTotal(months, period, "bev", code, ytd);
  const scope = ytd ? "累计" : "本月";
  if (cars == null || electric == null) {
    return <span>{ytd ? "年初至今：缺月，暂不计算" : "本月数据不完整，不计算 BEV 占比"}</span>;
  }
  if (!cars) return <span>{scope}乘用车为零，不计算 BEV 占比</span>;
  const share = 100 * electric / cars;
  const baseline = lastYearPeriod(period);
  const priorCars = registrationTotal(months, baseline, "cars", code, ytd);
  const priorElectric = registrationTotal(months, baseline, "bev", code, ytd);
  let change: string;
  if (priorCars == null || priorElectric == null) change = "：去年同期数据不完整";
  else if (!priorCars) change = "：去年同期乘用车为零，不可比";
  else {
    const prior = 100 * priorElectric / priorCars;
    const delta = Number((share - prior).toFixed(1));
    change = ` ${delta > 0 ? "+" : ""}${delta.toFixed(1)} 个百分点 · 去年同期 ${prior.toFixed(1)}%`;
  }
  return <div>
    <span>{ytd ? "年初至今：" : code ? "本州乘用车中 BEV 占 " : "全国乘用车中 BEV 占 "}{share.toFixed(1)}%（{format(electric)} / {format(cars)}）</span>
    {code && <><br /><span>{swissBevBenchmark(months, period, ytd, share)}</span></>}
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

function SwissUpdate({ onPublish }: { onPublish: (dataset: Dataset) => void }): ReactElement {
  const [preview, setPreview] = useState<Preview | null>(null);
  const [busy, setBusy] = useState<boolean>(false);
  const [error, setError] = useState<string>("");
  async function upload(file: File | Preview): Promise<void> {
    setBusy(true);
    setError("");
    const body = new FormData();
    try {
      if (file instanceof File) {
        body.append("file", file);
        setPreview(await request<Preview>("/msrp/swiss-regions/preview", { method: "POST", body }));
      } else {
        body.append("preview_id", file.id);
        onPublish(await request<Dataset>("/msrp/swiss-regions/publish", { method: "POST", body }));
        setPreview(null);
      }
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "瑞士分州数据更新失败");
    } finally {
      setBusy(false);
    }
  }
  return <details className="card swiss-tools">
    <summary>瑞士分州月更 · 独立于全国 JATO</summary>
    <label>上传含 Data Export 的瑞士分州完整月表
      <input type="file" accept=".xlsx" disabled={busy} onChange={event => {
        const file = event.target.files?.[0];
        if (file) void upload(file);
        event.target.value = "";
      }} />
    </label>
    {busy && !preview && <p role="status">正在上传并解析月度数据，请保持页面打开…</p>}
    {!preview && error && <p role="alert">{error}</p>}
    {preview && <ConfirmDialog title="发布瑞士分州月报？" description={preview.filename}
      cancelLabel="取消" confirmLabel="确认发布" loadingLabel="正在发布" submitting={busy}
      error={error ? { title: "发布失败", message: error } : null}
      onCancel={() => { setPreview(null); setError(""); }} onConfirm={() => void upload(preview)}>
      <p>新增月份：{preview.added.join("、") || "无"}</p>
      <p>整月替换：{preview.replaced.join("、") || "无"}</p>
      <p>保留未列出的月份，不修改全国 JATO 数据。</p>
    </ConfirmDialog>}
  </details>;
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
  const [data, setData] = useState<Dataset | null>(null);
  const [error, setError] = useState<string>("");
  const [month, setMonth] = useState<string>("");
  const [vehicle, setVehicle] = useState<Vehicle>("cars");
  const [rankYtd, setRankYtd] = useState(false);
  const [rankGrowth, setRankGrowth] = useState(false);
  const [selected, setSelected] = useState<string>("");
  const [locations, setLocations] = useState<string>("");
  const [registrations, setRegistrations] = useState(false);
  const [showDemand, setShowDemand] = useState(false);
  const needsReport = registrations || showDemand;

  useEffect(() => {
    if (!needsReport || data) return;
    setError("");
    const controller = new AbortController();
    request<Dataset>("/market-scan/swiss-regions", { signal: controller.signal }).then(setData).catch(reason => {
      if (!controller.signal.aborted) setError(reason instanceof Error ? reason.message : "无法读取月报");
    });
    return () => controller.abort();
  }, [needsReport, data]);

  const periods = Object.keys(data?.months ?? {}).sort().reverse();
  const period = month || periods[0];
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
  }, [registrations, selected, period, vehicle]);

  const current = data?.months[period] ?? {};
  const counts = countsFor(current, vehicle);
  const ranking = geo.features.map(({ properties: { code } }) => ({ code, count: counts[code] }))
    .sort((a, b) => (b.count ?? -1) - (a.count ?? -1));
  const max = ranking[0].count;
  const total = Object.values(counts).reduce((sum, value) => sum + value, 0);
  const mapped = ranking.filter(item => item.count != null);
  const mappedTotal = mapped.reduce((sum, { count }) => sum + count, 0);
  const partial = vehicle === "all" && mapped.some(({ code }) => incompleteTotal(current, code));
  const { dealers, invalid } = useMemo(() => {
    const lines = locations.split(/\r?\n/).filter(line => line.trim());
    const dealers = lines.flatMap(line => {
      const [name, latitude, longitude, ...address] = line.split(/[,，\t]/).map(part => part.trim());
      const lat = Number(latitude), lon = Number(longitude);
      if (!name || !(lat >= 45.8 && lat <= 47.9 && lon >= 5.9 && lon <= 10.5)) return [];
      return [{ name, lat, lon, address: address.join(", "), canton: cantonAt([lon, lat]) }];
    });
    return { dealers, invalid: lines.length - dealers.length };
  }, [locations]);
  const pinned = new Set(dealers.flatMap(({ canton }) => canton ? [canton] : []));
  const unmatched = dealers.filter(dealer => !dealer.canton).length;
  const pinnedTotal = mapped.filter(item => pinned.has(item.code)).reduce((sum, item) => sum + item.count, 0);
  const allCantons = !partial && mapped.length === ranking.length;
  const complete = allCantons && !unmatched && !invalid;
  const trendCanton = selected || null;
  const canCompare = complete && mappedTotal > 0;
  const offerYtd = Boolean(period && !period.endsWith("-01"));
  const cumulative = rankYtd && offerYtd;
  const rankScope = pinned.size ? "未标点州" : "瑞士各州";
  const showRanking = complete && pinned.size < ranking.length;
  const gapRows = data && showRanking
    ? mapped.flatMap(({ code, count: monthly }) => {
        const count = cumulative ? registrationTotal(data.months, period, vehicle, code, true) : monthly;
        const prior = rankGrowth ? registrationTotal(data.months, lastYearPeriod(period), vehicle, code, cumulative) : null;
        if (count == null || prior === undefined) return [];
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

  return <section className="crud-shell swiss-page">
    <header className="swiss-head">
      <h1><span>SwissDeck</span> 瑞士门店地图</h1>
      <div className="swiss-switch" role="group" aria-label="地图视图">
        <button aria-pressed={!registrations} onClick={() => setRegistrations(false)}>商家地图</button>
        <button aria-pressed={registrations} onClick={() => setRegistrations(true)}>州级上牌</button>
      </div>
    </header>
    <Suspense fallback={<PageLoadingShell label="Loading Swiss map…" />}>
      <SwissBusinessMap dealers={dealers} layer={registrations ? {
        counts, selected, name: names[selected], select: setSelected, showShops: () => setRegistrations(false),
      } : null}
        validPins={!invalid && !unmatched}
        cantonLink={({ lon, lat }) => {
          const code = cantonAt([lon, lat]);
          if (!code) return null;
          const bev = current.bev?.[code];
          return <>
            <button type="button" onClick={() => {
              setSelected(code);
              setRegistrations(true);
            }}>查看 {names[code]} 州上牌</button>
            <button type="button" aria-expanded={showDemand} onClick={() => setShowDemand(!showDemand)}>本州 BEV 需求</button>
            {showDemand && <section className="swiss-demand" aria-label="所在州 BEV 需求" aria-live="polite">
              {error ? <span role="alert">{error} · 收起后重新展开可重试。</span>
                : !data ? "正在读取分州月报…"
                : !period ? "尚未发布瑞士分州月报。"
                : <>
                  <strong>{names[code]} · {period} · BEV 上牌{bev == null ? "无记录" : ` ${format(bev)} 辆`}</strong>
                  {bev != null && <>
                    <span>{compareLastYear(data.months, period, "bev", code)}</span>
                    {bevMix(data.months, period, code)}
                    {offerYtd && <span>{compareLastYear(data.months, period, "bev", code, true)}</span>}
                  </>}
                  <small>JATO 分州月报 · 全州 BEV 乘用车，非门店销量</small>
                </>}
            </section>}
          </>;
        }}>
        {error ? <p role="alert">{error}</p> : !data ? <LoadingSurface mode="inline" label="Loading Swiss report…" /> : <>
          <div className="swiss-summary">
            <div className="swiss-controls">
              <select aria-label="上牌月份" value={period ?? ""} disabled={!period} onChange={e => setMonth(e.target.value)}>
                {!period && <option value="">暂无月份</option>}
                {periods.map(key => <option key={key}>{key}</option>)}
              </select>
              {vehicles.map(([key, label]) => <button key={key} aria-pressed={key === vehicle}
                className={key === vehicle ? "btn btn-primary" : "btn btn-secondary"} onClick={() => setVehicle(key)}>{label}</button>)}
            </div>
            <div className="swiss-data">
              <div>分州文件合计<strong>{format(Object.keys(counts).length ? total : undefined)}</strong></div>
              <div>瑞士州合计 ({mapped.length}/26)<strong>{format(mapped.length ? mappedTotal : undefined)}</strong></div>
              <div>列支敦士登 FL<strong>{format(counts.FL)}</strong></div>
              <div>未知地区<strong>{format(counts.unknown)}</strong></div>
            </div>
            {!period && <p role="status">尚未发布瑞士分州月报。请联系管理员导入数据。</p>}
            {period && vehicle === "bev" && !current.bev && <p role="status">本月没有 BEV 乘用车记录。请使用含动力分类的分州月报，缺失不代表零辆。</p>}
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
                  {cumulative ? `1–${Number(period.slice(-2))} 月累计` : "当月"} · {rankScope}上牌{rankGrowth && "净增"}{gaps.length ? `前 ${gaps.length} 名` : "排名"}
                  <span> · {rankGrowth ? "去年同期 → 本期" : `占瑞士${scope}上牌比例`}</span>
                </summary>
                <div className="swiss-gap-controls">
                  {offerYtd && <label>
                    <input type="checkbox" checked={rankYtd} onChange={e => setRankYtd(e.target.checked)} />
                    按年初至今累计排名
                  </label>}
                  <label>
                    <input type="checkbox" checked={rankGrowth} onChange={e => setRankGrowth(e.target.checked)} />
                    按同比净增排名
                  </label>
                </div>
                {cumulative && <small>仅排名按累计统计，地图及州占比仍为当月。</small>}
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
              {dealers.length > 0 && <div className="swiss-legend">按州界估算，仅含手动标点，不代表人口或商圈覆盖率。</div>}
            </section>}
            <div className="swiss-legend">0 <i /> {format(max)} 辆 · 灰色：无记录</div>
            <h2>{selected ? `${names[selected]} · ${format(counts[selected])}` : "各州排名 · 辆"}</h2>
            {period && (selected || allCantons) && <div className="swiss-legend">
              {!selected && <strong>瑞士 26 州 · 本月 {format(mappedTotal)} 辆</strong>}
              <span>{compareLastYear(data.months, period, vehicle, trendCanton)}</span>
              {offerYtd && <span>{compareLastYear(data.months, period, vehicle, trendCanton, true)}</span>}
              {vehicle === "bev" && (!selected || selectedCount != null) && <>
                {bevMix(data.months, period, trendCanton)}
                {offerYtd && bevMix(data.months, period, trendCanton, true)}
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
      </SwissBusinessMap>
    </Suspense>
    {registrations && <p>JATO 瑞士分州月报 · 合计含列支敦士登和未知地区，地图仅显示瑞士 26 州。
      {data?.updatedAt && `最近发布：${new Date(data.updatedAt).toLocaleString()}`}
      <a href={geo.source}> © swisstopo · geoBoundaries (2022)</a></p>}
    <details className="card swiss-tools">
      <summary>叠加门店坐标 · 估算人口覆盖（仅本页，不保存）</summary>
      <p>在线定位会请求相应区域的地图。门店名称与地址仅在点击外部地图链接时传给地图服务。</p>
      <label>每行一个门店：名称、纬度、经度（WGS84）、地址（选填），用逗号或制表符分隔。
        <textarea rows={4} value={locations} onChange={event => setLocations(event.target.value)} />
      </label>
      {invalid > 0 && <p role="alert">{invalid} 行格式无效或超出地图范围，未显示。</p>}
    </details>
    {registrations && admin && data && <SwissUpdate onPublish={next => { setData(next); setMonth(""); }} />}
  </section>;
}
