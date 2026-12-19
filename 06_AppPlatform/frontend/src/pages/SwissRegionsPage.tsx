import { lazy, Suspense, useEffect, useState, type ReactElement } from "react";
import { request } from "../api/core";
import geo from "../assets/swiss-cantons.json";
import { ConfirmDialog } from "../components/ConfirmDialog";
import { useAuth } from "../contexts/AuthContext";
import { isAdminRole } from "../utils/pageNavigation";
import "./SwissRegionsPage.css";

const SwissBusinessMap = lazy(() => import("./SwissBusinessMap"));

const vehicles = [["cars", "乘用车"], ["lcv", "轻型商用车"], ["all", "全部车辆"]] as const;
type Vehicle = typeof vehicles[number][0];
type Counts = Record<string, number>;
type Month = Partial<Record<"cars" | "lcv", Counts>>;
type Dataset = { months: Record<string, Month>; updatedAt?: string };
type Preview = { id: string; filename: string; added: string[]; replaced: string[] };

const names: Record<string, string> = {
  AG: "Aargau", AI: "Appenzell Innerrhoden", AR: "Appenzell Ausserrhoden", BE: "Bern",
  BL: "Basel-Landschaft", BS: "Basel-Stadt", FR: "Fribourg", GE: "Genève", GL: "Glarus",
  GR: "Graubünden", JU: "Jura", LU: "Luzern", NE: "Neuchâtel", NW: "Nidwalden",
  OW: "Obwalden", SG: "St. Gallen", SH: "Schaffhausen", SO: "Solothurn", SZ: "Schwyz",
  TG: "Thurgau", TI: "Ticino", UR: "Uri", VD: "Vaud", VS: "Valais", ZG: "Zug", ZH: "Zürich",
};

// Local equirectangular projection at 47°N, shared by canton outlines and WGS84 points.
function project([lon, lat]: number[]): number[] {
  return [(lon - 5.8) * 145, (47.92 - lat) * 212];
}

function isMultiPolygon(points: number[][][] | number[][][][]): points is number[][][][] {
  return Array.isArray(points[0][0][0]);
}

const cantons = geo.features.map(({ geometry: { coordinates }, properties: { code } }) => {
  const rings = isMultiPolygon(coordinates) ? coordinates.flat() : coordinates;
  const path = rings.map(ring => "M" + ring.map(project).join("L") + "Z").join("");
  return { code, path };
});

function format(value?: number): string {
  return value?.toLocaleString("en-US") ?? "—";
}

function countsFor(month: Month, vehicle: Vehicle): Counts {
  if (vehicle !== "all") return month[vehicle] ?? {};
  const counts: Counts = { ...month.cars };
  for (const [code, count] of Object.entries(month.lcv ?? {})) counts[code] = (counts[code] ?? 0) + count;
  return counts;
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
  const { user } = useAuth();
  const admin = isAdminRole(user?.role);
  if (!admin && user?.primaryCountry !== "CH" && !user?.secondaryCountries.includes("CH")) {
    return <p className="alert">此页面需要瑞士（CH）市场权限。</p>;
  }
  return <SwissMap key={user?.username} admin={admin} />;
}

function SwissMap({ admin }: { admin: boolean }): ReactElement {
  const [data, setData] = useState<Dataset | null>(null);
  const [error, setError] = useState<string>("");
  const [month, setMonth] = useState<string>("");
  const [vehicle, setVehicle] = useState<Vehicle>("cars");
  const [selected, setSelected] = useState<string>("");
  const [locations, setLocations] = useState<string>("");
  const [online, setOnline] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    request<Dataset>("/market-scan/swiss-regions", { signal: controller.signal }).then(setData).catch(reason => {
      if (!controller.signal.aborted) setError(reason instanceof Error ? reason.message : "无法读取月报");
    });
    return () => controller.abort();
  }, []);

  const periods = Object.keys(data?.months ?? {}).sort().reverse();
  const period = month || periods[0];
  const current = data?.months[period] ?? {};
  const counts = countsFor(current, vehicle);
  const ranking = cantons.map(({ code }) => ({ code, count: counts[code] }))
    .sort((a, b) => (b.count ?? -1) - (a.count ?? -1));
  const max = ranking[0].count;
  const total = Object.values(counts).reduce((sum, value) => sum + value, 0);
  const mapped = ranking.filter(item => item.count != null);
  const mappedTotal = mapped.reduce((sum, { count }) => sum + count, 0);
  const partial = vehicle === "all" && mapped.some(({ code }) => current.cars?.[code] == null || current.lcv?.[code] == null);
  const lines = locations.split(/\r?\n/).filter(line => line.trim());
  const dealers = lines.flatMap(line => {
    const [name, latitude, longitude, ...address] = line.split(/[,，\t]/).map(part => part.trim());
    const lat = Number(latitude), lon = Number(longitude);
    if (!name || !(lat >= 45.8 && lat <= 47.9 && lon >= 5.9 && lon <= 10.5)) return [];
    return [{ name, lat, lon, address: address.join(", ") }];
  });

  return <section className="crud-shell swiss-page">
    <header className="header-card crud-hero">
      <div><span className="page-kicker">SwissDeck / Switzerland</span><h1>瑞士网点与州级上牌</h1></div>
      <div className="swiss-controls" aria-label="地图视图">
        <button className={online ? "btn btn-secondary" : "btn btn-primary"} aria-pressed={!online} onClick={() => setOnline(false)}>州级上牌</button>
        <button className={online ? "btn btn-primary" : "btn btn-secondary"} aria-pressed={online} onClick={() => setOnline(true)}>商家地图</button>
      </div>
      {!online && data && <div className="swiss-controls">
        <select aria-label="上牌月份" value={period ?? ""} disabled={!period} onChange={e => setMonth(e.target.value)}>
          {!period && <option value="">暂无月份</option>}
          {periods.map(key => <option key={key}>{key}</option>)}
        </select>
        {vehicles.map(([key, label]) => <button key={key} aria-pressed={key === vehicle}
          className={key === vehicle ? "btn btn-primary" : "btn btn-secondary"} onClick={() => setVehicle(key)}>{label}</button>)}
      </div>}
    </header>
    {online ? <Suspense fallback={<p role="status">加载商家地图…</p>}>
      <SwissBusinessMap dealers={dealers} />
    </Suspense> : error ? <p role="alert" className="alert">{error}</p> : !data ? <p role="status">读取瑞士月报…</p> : <>
    <div className="swiss-grid">
      <section className="card swiss-map">
        <div className="swiss-data">
          <div>分州文件合计<strong>{format(Object.keys(counts).length ? total : undefined)}</strong></div>
          <div>瑞士州合计 ({mapped.length}/26)<strong>{format(mapped.length ? mappedTotal : undefined)}</strong></div>
          <div>列支敦士登 FL<strong>{format(counts.FL)}</strong></div>
          <div>未知地区<strong>{format(counts.unknown)}</strong></div>
        </div>
        {!period && <p role="status">尚未发布瑞士分州月报。请联系管理员导入数据。</p>}
        {partial && <p role="status">部分州缺少乘用车或轻型商用车记录，合计仅含已提供的数据。</p>}
        <svg viewBox="0 0 700 460" aria-label="瑞士各州月度上牌量与门店位置">
          {cantons.map(({ code, path }) => {
            const value = counts[code];
            const shade = value == null ? "#d8dce1" : `hsl(213 68% ${94 - 63 * value / (max || 1)}%)`;
            return <path key={code} d={path} fill={shade} fillRule="evenodd" onClick={() => setSelected(code)}
              className={selected === code ? "active" : ""}>
              <title>{names[code]} · {format(value)}</title>
            </path>;
          })}
          {dealers.map(({ name, lat, lon }, index) => {
            const [x, y] = project([lon, lat]);
            return <circle key={index} cx={x} cy={y} r="5"><title>{name}</title></circle>;
          })}
        </svg>
        <div className="swiss-legend">
          <span>0 <i /> {format(max)} 辆</span><span>灰色：无记录</span><span>红点：门店 {dealers.length}</span>
          <a href={geo.source}>©swisstopo · geoBoundaries (2022)</a>
        </div>
      </section>
      <section className="card swiss-list">
        <h2>{selected ? `${names[selected]} · ${format(counts[selected])}` : "各州排名 · 辆"}</h2>
        <div>{ranking.map(({ code, count }) => <button key={code} aria-pressed={code === selected}
          onClick={() => setSelected(selected === code ? "" : code)}>
          <b>{code}</b><span>{names[code]}</span><strong>{format(count)}</strong>
        </button>)}</div>
      </section>
    </div>
    <p>来源：JATO 瑞士分州文件，独立于全国 JATO。文件合计含列支敦士登和未知地区，地图只统计瑞士各州。
      {data.updatedAt && ` 最近发布：${new Date(data.updatedAt).toLocaleString()}`}</p>
    </>}
    <details className="card swiss-tools">
      <summary>叠加门店坐标（仅本页，不保存）</summary>
      {online && <p>在线定位会请求相应区域的地图。门店名称与地址仅在点击外部地图链接时传给地图服务。</p>}
      <label>每行一个门店：名称、纬度、经度（WGS84）、地址（选填），用逗号或制表符分隔。
        <textarea rows={4} value={locations} onChange={event => setLocations(event.target.value)} />
      </label>
      {dealers.length < lines.length && <p role="alert">{lines.length - dealers.length} 行格式无效或超出地图范围，未显示。</p>}
    </details>
    {!online && admin && data && <SwissUpdate onPublish={next => { setData(next); setMonth(""); }} />}
  </section>;
}
