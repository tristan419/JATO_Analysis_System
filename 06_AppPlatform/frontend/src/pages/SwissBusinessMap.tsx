import { useEffect, useRef, useState, type ReactElement } from "react";
import { Map as StreetMap, NavigationControl, Marker, Popup } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import { develier, locate, nearby, type Business, type Point } from "./swissBusinesses";

function BusinessCard({ place }: { place: Business }): ReactElement {
  const coords = `${place.lat.toFixed(6)}, ${place.lon.toFixed(6)}`;
  const search = encodeURIComponent(place.address ? `${place.name}, ${place.address}, Switzerland` : coords);
  return <section className="swiss-detail" aria-label="商家详情">
    <small>{place.source ? "公开商家" : "本页添加的网点"}</small>
    <h2>{place.name}</h2>
    <p>{place.address || "暂无公开地址 · " + coords}</p>
    {place.phone && <a href={"tel:" + place.phone.replace(/[^0-9+]/g, "")}>{place.phone}</a>}
    {place.website && <a href={place.website} target="_blank" rel="noopener noreferrer">官网 ↗</a>}
    <div>
      <a href={"https://www.google.com/maps/search/?api=1&query=" + search} target="_blank" rel="noopener noreferrer">Google Maps ↗</a>
      <a href={"https://www.google.com/maps/dir/?api=1&destination=" + encodeURIComponent(coords)} target="_blank" rel="noopener noreferrer">导航 ↗</a>
      {place.source && <a href={place.source} target="_blank" rel="noopener noreferrer">来源 ↗</a>}
    </div>
  </section>;
}

export default function SwissBusinessMap({ dealers }: { dealers: Business[] }): ReactElement {
  const canvas = useRef<HTMLDivElement>(null);
  const map = useRef<StreetMap | null>(null);
  const [mapError, setMapError] = useState(false);
  const [origin, setOrigin] = useState<Point>(develier);
  const [shops, setShops] = useState<Business[]>([]);
  const [selected, setSelected] = useState<Business | null>(develier);
  const [message, setMessage] = useState("");
  const [busy, setBusy] = useState(true);
  const search = useRef<AbortController | null>(null);
  const local = Math.hypot((origin.lat - develier.lat) * 111, (origin.lon - develier.lon) * 76) <= 3;
  const places = [...dealers, ...(local ? [develier] : []), ...shops];
  const active = places.find(p => p.name === selected?.name && p.lat === selected.lat && p.lon === selected.lon);

  useEffect(() => {
    if (!canvas.current) return;
    let instance: StreetMap;
    try {
      instance = new StreetMap({
        container: canvas.current, center: [develier.lon, develier.lat], zoom: 12,
        minZoom: 6, maxZoom: 18, renderWorldCopies: false,
        style: { version: 8, sources: { swiss: {
          type: "raster", tileSize: 256, maxzoom: 18,
          tiles: ["https://wmts.geo.admin.ch/1.0.0/ch.swisstopo.pixelkarte-farbe/default/current/3857/{z}/{x}/{y}.jpeg"],
          attribution: '<a href="https://www.swisstopo.admin.ch/">© swisstopo</a>',
        } }, layers: [{ id: "streets", type: "raster", source: "swiss",
          paint: { "raster-saturation": -0.32, "raster-brightness-min": 0.16 } }] },
      });
    } catch { setMapError(true); return; }
    map.current = instance;
    instance.addControl(new NavigationControl({ showCompass: false }));
    instance.on("error", () => setMapError(true));
    instance.on("sourcedata", e => { if (e.isSourceLoaded && e.sourceId === "swiss") setMapError(false); });
    const observer = new ResizeObserver(() => instance.resize());
    observer.observe(canvas.current);
    return () => { observer.disconnect(); map.current = null; instance.remove(); };
  }, []);

  function choose(place: Business): void {
    setSelected(place);
    map.current?.jumpTo({ center: [place.lon, place.lat], zoom: Math.max(map.current.getZoom(), 14) });
  }

  useEffect(() => {
    const view = map.current;
    if (!view) return;
    const markers = places.map(place => {
      const pin = document.createElement("button");
      pin.className = "swiss-pin";
      pin.dataset.local = String(!place.source);
      pin.title = place.name;
      pin.setAttribute("aria-label", "定位 " + place.name);
      pin.setAttribute("aria-pressed", String(place === active));
      pin.onclick = event => { event.stopPropagation(); choose(place); };
      return new Marker({ element: pin }).setLngLat([place.lon, place.lat]).addTo(view);
    });
    const popup = active && new Popup({ closeButton: false, closeOnClick: false, offset: 17,
      focusAfterOpen: false, className: "swiss-popup", maxWidth: "240px" })
      .setLngLat([active.lon, active.lat]).setText(active.name + "\n" + (active.address || "暂无公开地址")).addTo(view);
    return () => { popup?.remove(); markers.forEach(marker => marker.remove()); };
  }, [dealers, shops, active, local]);

  async function find(target: string | Point): Promise<void> {
    search.current?.abort();
    const controller = new AbortController();
    search.current = controller;
    const timer = window.setTimeout(() => controller.abort(), 18000);
    setBusy(true);
    setMessage("");
    try {
      const point = typeof target === "string" ? await locate(target, controller.signal) : target;
      if (!point) { setMessage("没有找到该地点，请尝试城市、邮编或完整地址。"); return; }
      setOrigin(point);
      setShops([]);
      setSelected(point === develier ? develier : null);
      map.current?.jumpTo({ center: [point.lon, point.lat], zoom: 12 });
      const results = await nearby(point, controller.signal);
      setShops(results);
      if (!results.length) setMessage("该区域暂无公开汽车商家记录。");
      else if (results.length === 100) setMessage("仅显示前 100 家公开商家。");
    } catch {
      if (search.current === controller) setMessage("在线查询暂不可用，请重试。仍可查看已知网点。");
    } finally {
      window.clearTimeout(timer);
      if (search.current === controller) setBusy(false);
    }
  }

  useEffect(() => {
    void find(develier);
    return () => { search.current?.abort(); search.current = null; };
  }, []);

  return <section className="swiss-grid swiss-live" aria-label="瑞士商家地图">
    <div className="card swiss-streets">
      <form className="swiss-controls" onSubmit={event => {
        event.preventDefault();
        const text = String(new FormData(event.currentTarget).get("place") ?? "").trim();
        if (text) void find(text);
      }}>
        <input name="place" aria-label="城市、邮编或地址" placeholder="城市、邮编或街道地址 · 例如 Zürich" maxLength={150} required />
        <button className="btn btn-primary">搜索地点</button>
        <button className="btn btn-secondary" type="button" disabled={!map.current && mapError}
          onClick={() => { const c = map.current?.getCenter(); if (c) void find({ lat: c.lat, lon: c.lng }); }}>
          搜索地图中心附近
        </button>
      </form>
      <div className="swiss-canvas" ref={canvas} aria-label="在线街道底图" />
      {mapError && <p role="alert">在线底图加载受限，仍可使用商家列表和导航。</p>}
      <div className="swiss-legend">
        <span>蓝点：公开汽车商家 · 红点：本页网点</span>
        <span>公开商家不代表 O&amp;J 授权门店。</span>
        <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener noreferrer">© OpenStreetMap contributors</a>
      </div>
    </div>
    <aside className="card swiss-places">
      {active && <BusinessCard place={active} />}
      <h2>周边 3 km · 汽车销售与维修 ({shops.length + Number(local)})</h2>
      {busy && <span role="status">查找附近商家…</span>}
      {message && <span role="status">{message}</span>}
      <div className="swiss-hits">
        {places.map((place, i) => <button key={place.source ?? i} aria-pressed={place === active}
          onClick={() => choose(place)}>
          <strong>{place.name}</strong>
          <span>{!place.source && "本页网点 · "}{place.address || "暂无公开地址"}</span>
        </button>)}
      </div>
    </aside>
  </section>;
}
