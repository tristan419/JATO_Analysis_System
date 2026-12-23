import { useEffect, useMemo, useRef, useState, type ReactElement } from "react";
import { Map as StreetMap, NavigationControl, Marker, Popup, LngLatBounds, type MapLayerMouseEvent } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import geo from "../assets/swiss-cantons.json";
import { network as sales, salesSites } from "./swissSales";
import { SwissPopulation, type Candidate } from "./SwissPopulation";
import { SwissMapNotes, type MapNote } from "./SwissMapNotes";
import { drawSiteLayer, pointModes, type PointMode } from "./swissPointLayers";
import { develier, distanceM, locate, nearby, nearbyBoundary, nearbyRadiusM, nearbyStreet, type Business, type NearbyResult, type Point } from "./swissBusinesses";

const accessLabels = { yes: "标注公开", customers: "仅限顾客", unknown: "待核实" };
function stationAccess({ access, accessConditional }: Business): keyof typeof accessLabels {
  return !accessConditional && (access === "yes" || access === "customers") ? access : "unknown";
}

function ChargingSummary({ stations, choose }: { stations: Business[]; choose: (place: Business) => void }): ReactElement {
  const counts = { yes: 0, customers: 0, unknown: 0 };
  for (const station of stations) counts[stationAccess(station)]++;
  const open = stations.filter(place => stationAccess(place) === "yes"); // nearby() sorts by distance.
  const highPower = open.filter(place => place.maxSocketKw != null && place.maxSocketKw >= 150);
  const unknown = open.filter(place => place.maxSocketKw == null).length;
  const nearest = open[0], nearestHigh = highPower[0];
  return <div className="swiss-controls">
    <span className="swiss-legend">本次记录：标注公开 {counts.yes} · 仅限顾客 {counts.customers} · 待核实 {counts.unknown}</span>
    {open.length > 0 && <span className="swiss-legend">公开站中：单接口 ≥150 kW {highPower.length} 条 · 功率未知 {unknown} 条</span>}
    {nearest?.distanceM != null && <button className="btn" type="button" onClick={() => choose(nearest)}>
      定位最近公开站{nearest === nearestHigh && "（≥150 kW）"} · 直线约 {Math.round(nearest.distanceM)} 米
    </button>}
    {nearestHigh?.distanceM != null && nearestHigh !== nearest && <button className="btn" type="button" onClick={() => choose(nearestHigh)}>
      定位最近 ≥150 kW 公开站 · 直线约 {Math.round(nearestHigh.distanceM)} 米
    </button>}
  </div>;
}

function BusinessCard({ place, children }: { place: Business; children: ReactElement | null }): ReactElement {
  const [street, setStreet] = useState("");
  useEffect(() => {
    if (place.address || !place.source) return;
    const controller = new AbortController();
    nearbyStreet(place, controller.signal).then(setStreet).catch(() => setStreet(""));
    return () => controller.abort();
  }, [place]);
  const coords = `${place.lat.toFixed(6)}, ${place.lon.toFixed(6)}`;
  const search = encodeURIComponent(place.address && !place.charging ? `${place.name}, ${place.address}, Switzerland` : coords);
  return <section className="swiss-detail" aria-label="商家详情">
    <small>{place.charging ? "充电站 · OpenStreetMap" : place.source ? "公开商家" : "本页添加的网点"}</small>
    <h2>{place.name}</h2>
    {place.brand && <p>公开标注品牌：{place.brand}</p>}
    {place.charging && <p>使用条件：{accessLabels[stationAccess(place)]} · {place.access || "未标注，请现场确认"}
      {place.accessConditional && " · " + place.accessConditional}</p>}
    {place.charging && <p>单接口最高标注：{place.maxSocketKw == null ? "未知" : place.maxSocketKw + " kW"}</p>}
    <p>{place.address || "暂无公开地址 · " + coords}</p>
    {street && <p>附近街道：{street} <small>· swisstopo</small></p>}
    {place.phone && <a href={"tel:" + place.phone.replace(/[^0-9+]/g, "")}>{place.phone}</a>}
    {place.website && <a href={place.website} target="_blank" rel="noopener noreferrer">官网 ↗</a>}
    <div>
      <a href={"https://www.google.com/maps/search/?api=1&query=" + search} target="_blank" rel="noopener noreferrer">Google Maps ↗</a>
      <a href={"https://www.google.com/maps/dir/?api=1&destination=" + encodeURIComponent(coords)} target="_blank" rel="noopener noreferrer">导航 ↗</a>
      {place.source && <a href={place.source} target="_blank" rel="noopener noreferrer">来源 ↗</a>}
      {children}
    </div>
  </section>;
}

const layerNames = {
  rivals: "竞品销售网点", planned: "O&J 规划网点", shade: "州级上牌量",
  population: "人口密度", charging: "公共充电", retail: "商圈",
};
type LayerKey = keyof typeof layerNames;
type CantonLayer = {
  counts: Record<string, number>; selected: string; name: string;
  select: (code: string) => void; showShops: () => void;
  network?: {
    makes?: string[]; setMakes: (makes: string[]) => void; cantons: Record<string, string>;
    models?: string[]; model?: string; setModel: (model: string) => void;
    plan?: { search: string; setSearch: (value: string) => void };
    layers: Record<LayerKey, boolean>; hasPlan: boolean; toggle: (key: LayerKey) => void;
  };
};
type MapPlace = Business & { canton?: string };


type ShopGroup = { key: string; label: string; places: Business[] };
const unbranded = "未标注品牌";
type SearchOrigin = Point & { name?: string };
type ShopView = {
  shop: Business; origin: SearchOrigin; result: NearbyResult; shopFilter: string; trial: boolean;
  camera?: { center: [number, number]; zoom: number };
};

function gapDistance(metres: number): string {
  return metres < 1000 ? Math.round(metres) + " 米" : (metres / 1000).toFixed(1) + " km";
}

type SalesGap = { place: Business; metres: number };
function SalesCities({ places, gaps, choose }: {
  places: Business[]; gaps: SalesGap[] | null; choose: (place: Business) => void;
}): ReactElement {
  const cities = new Map<string, { name: string; count: number; farthest?: SalesGap }>();
  let missing = 0;
  for (const { city } of places) {
    if (!city) { missing++; continue; }
    const key = city.toLowerCase();
    const row = cities.get(key) ?? { name: city, count: 0 };
    row.count++;
    cities.set(key, row);
  }
  // Sales are already ordered by descending distance to the nearest local pin.
  for (const gap of gaps ?? []) {
    const row = cities.get(gap.place.city?.toLowerCase() ?? "");
    if (row && !row.farthest) row.farthest = gap;
  }
  const rows = [...cities.values()].sort((a, b) => (b.farthest?.metres ?? 0) - (a.farthest?.metres ?? 0) || b.count - a.count);
  return <details className="swiss-tools" aria-label="销售点城市分布">
    <summary>销售样本 · {rows.length} 个城市 · {missing} 条未标注城市</summary>
    <span>按本次 3 km 内的 OSM 地址分组，非全市覆盖率。{gaps && "点击定位距本页最近网点最远的销售点（直线）。"}</span>
    {rows.map(({ name, count, farthest }) => farthest
      ? <button type="button" key={name} onClick={() => choose(farthest.place)}>{name} · {count} 条 · 最远 {gapDistance(farthest.metres)}</button>
      : <div key={name}>{name} · {count} 条</div>)}
  </details>;
}

function groupShops(shops: Business[]): ShopGroup[] {
  const sales = shops.filter(place => place.service === "汽车销售");
  const brands = new Map<string, ShopGroup>();
  for (const place of sales) {
    const labels = place.brand?.split(/[;,]/).map(s => s.trim()).filter(Boolean) ?? [];
    for (const label of labels.length ? labels : [unbranded]) {
      const key = "brand:" + label.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase();
      const group: ShopGroup = brands.get(key) ?? { key, label, places: [] };
      if (!group.places.includes(place)) group.places.push(place);
      brands.set(key, group);
    }
  }
  return [
    { key: "sales", label: "汽车销售", places: sales },
    { key: "repair", label: "汽车维修", places: shops.filter(place => place.service === "汽车维修") },
    ...Array.from(brands.values()).sort((a, b) => b.places.length - a.places.length || a.label.localeCompare(b.label)),
  ];
}

export default function SwissBusinessMap({ dealers, layer, navigation, cantonLink, children, validPins, notes, changeNotes }: {
  notes?: MapNote[]; changeNotes: (notes: MapNote[]) => void;
  navigation: ReactElement;
  dealers: MapPlace[]; layer: CantonLayer | null; children: ReactElement;
  validPins: boolean;
  cantonLink: (point: Point) => ReactElement | null;
}): ReactElement {
  const showCantons = layer !== null;
  const [ready, setReady] = useState(false);
  const canvas = useRef<HTMLDivElement>(null);
  const map = useRef<StreetMap | null>(null);
  const streetCamera = useRef<ShopView["camera"]>(undefined);
  const [picking, setPicking] = useState(false);
  const focusCode = (picking || layer?.network) && layer?.selected;
  const [mapError, setMapError] = useState(false);
  const [contextError, setContextError] = useState(false);
  const [stationSummary, setStationSummary] = useState<string>("");
  const [query, setQuery] = useState("");
  const [origin, setOrigin] = useState<SearchOrigin>(develier);
  const [charging, setCharging] = useState(false);
  const [shopView, setShopView] = useState<ShopView | null>(null);
  const [result, setResult] = useState<NearbyResult | null>(null);
  const shops = result?.places;
  const [shopFilter, setShopFilter] = useState("");
  const [streetPlace, setSelected] = useState<Business | null>(develier);
  const [cantonPin, setCantonPin] = useState<MapPlace | null>(null);
  const selected = showCantons && cantonPin ? cantonPin : streetPlace;
  const [trial, setTrial] = useState(false);
  const [candidates, setCandidates] = useState<Candidate[]>([]);
  const [mode, setMode] = useState<PointMode>("dots");
  const [scope, setScope] = useState("nearby");
  const [metres, setMetres] = useState(500);
  const [message, setMessage] = useState<string | { retry: string | SearchOrigin }>("");
  const [busy, setBusy] = useState(false);
  const search = useRef<AbortController | null>(null);
  const local = !charging && distanceM(origin, develier.lat, develier.lon) <= nearbyRadiusM;
  const groups = useMemo(() => !charging && shops?.length ? groupShops(shops) : [], [charging, shops]);
  const filtered = groups.find(group => group.key === shopFilter);
  const nearbyPlaces = useMemo(() => filtered?.places ?? (local ? [develier, ...(shops ?? [])] : shops ?? []),
    [filtered, local, shops]);
  const salesByGap = !showCantons && validPins && dealers.length && filtered?.places.length && filtered.key !== "repair"
    ? nearbyPlaces.map(place => {
        let nearest = "", metres = Infinity;
        for (const dealer of dealers) {
          const distance = distanceM(place, dealer.lat, dealer.lon);
          if (distance < metres) {
            metres = distance;
            nearest = dealer.name;
          }
        }
        return { place, nearest, metres };
      }).sort((a, b) => b.metres - a.metres)
    : null;
  const selectCanton = layer?.select;
  const shortlist = useMemo(() => candidates.map(c => c.place), [candidates]);
  const source = charging ? "nearby" : scope;
  const network = layer?.network;
  const nationwide = Boolean(network);
  const makes = network?.makes;
  const region = layer?.selected;
  const [sharedOnly, setSharedOnly] = useState(false);
  const [showAll, setShowAll] = useState(false);
  const { shade, rivals, planned, population, charging: power, retail } = network?.layers ?? {};
  const overlay = planned && rivals;
  const showSites = planned || rivals;
  const [term, setTerm] = useState("");
  const [networkMode, setNetworkMode] = useState<PointMode>("cluster");
  const [gridMetres, setGridMetres] = useState(20000);
  const [gridNumbers, setGridNumbers] = useState(false);
  const [focus, setFocus] = useState<Business>();
  const display = network ? networkMode : mode;
  const gridSize = network ? gridMetres : metres;
  const plan = network?.plan;
  const selectedBrands = sales.brands.filter(b => !makes?.length || makes.includes(b.make));
  const competitors = useMemo(() => rivals ? salesSites(makes, region, term, sharedOnly) : [],
    [rivals, region, makes, term, sharedOnly]);
  const matching = plan ? dealers : competitors;
  const visible = overlay ? [...dealers, ...competitors] : matching;
  const focused = visible.find(site => site.address === focus?.address && site.name === focus.name);
  const sites = network ? matching : source === "dealers" ? dealers : source === "candidates" ? shortlist : nearbyPlaces;
  const dots = (showCantons && !network) || display === "dots";
  const places: MapPlace[] = layer ? dealers : [...dealers, ...nearbyPlaces,
    ...shortlist.filter(site => !charging && !nearbyPlaces.some(place => place.source === site.source))];
  const active = places.find(p => p.source === selected?.source && p.name === selected?.name
    && p.lat === selected.lat && p.lon === selected.lon
    && (!layer || (p.canton ?? "") === layer.selected));
  const cantonAction = !layer && active ? cantonLink(active) : null;
  const publicShop = cantonAction && active?.source && !active.charging ? active : null;
  const shortlisted = shortlist.some(place => place.source === publicShop?.source);
  const trialSite = trial && validPins ? publicShop : null;
  const brand = !layer && !trialSite && filtered?.key.startsWith("brand:") && filtered.label !== unbranded
    ? filtered : undefined;

  useEffect(() => {
    if (!canvas.current) return;
    let instance: StreetMap;
    try {
      instance = new StreetMap({
        container: canvas.current, center: [develier.lon, develier.lat], zoom: 13.7,
        minZoom: 4, maxZoom: 19, renderWorldCopies: false,
        style: "https://tiles.openfreemap.org/styles/liberty",
      });
    } catch { setMapError(true); return; }
    map.current = instance;
    instance.addControl(new NavigationControl({ showCompass: false }), "bottom-right");
    instance.on("error", () => setMapError(true));
    instance.on("load", () => { setReady(true); setMapError(false); });
    instance.on("idle", () => setMapError(false));
    const observer = new ResizeObserver(() => instance.resize());
    observer.observe(canvas.current);
    return () => { observer.disconnect(); map.current = null; instance.remove(); };
  }, []);

  useEffect(() => {
    const view = map.current;
    if (!showCantons) { setCantonPin(null); setPicking(false); return; }
    if (!view) return;
    streetCamera.current = { center: view.getCenter().toArray(), zoom: view.getZoom() };
    return () => { if (map.current === view && streetCamera.current) view.jumpTo(streetCamera.current); };
  }, [showCantons]);

  useEffect(() => {
    const view = map.current;
    if (!view || !showCantons) return;
    const shape = geo.features.find(f => f.properties.code === focusCode)?.geometry as
      GeoJSON.Polygon | GeoJSON.MultiPolygon | undefined;
    if (!shape) {
      setPicking(false);
      // Only refit the automatic overview. A user-controlled camera owns its zoom and centre.
      const fit = (): void => {
        view.fitBounds([[5.94, 45.8], [10.5, 47.84]], { padding: 26, duration: 0 });
      };
      fit();
      const centre = view.getCenter();
      let zoom = view.getZoom();
      const resize = (): void => {
        if (Math.abs(view.getZoom() - zoom) > 0.001 || view.getCenter().distanceTo(centre) > 1) return;
        fit();
        zoom = view.getZoom();
      };
      view.on("resize", resize);
      return () => { view.off("resize", resize); };
    }
    const bounds = new LngLatBounds();
    const polygons = shape.type === "Polygon" ? [shape.coordinates] : shape.coordinates;
    for (const [outer] of polygons) {
      for (const [lng, lat] of outer) bounds.extend([lng, lat]);
    }
    view.fitBounds(bounds, { padding: 48, duration: 0 });
  }, [focusCode, showCantons]);

  useEffect(() => {
    const view = map.current;
    if (!view || !ready || showCantons) return;
    const dot = document.createElement("span");
    dot.className = "swiss-origin";
    const anchor = new Marker({ element: dot }).setLngLat([origin.lon, origin.lat]).addTo(view);
    dot.setAttribute("aria-hidden", "true");
    view.addSource("nearby", { type: "geojson", data: { type: "LineString", coordinates: nearbyBoundary(origin) } });
    view.addLayer({ id: "nearby", type: "line", source: "nearby",
      paint: { "line-color": "#185fbd", "line-width": 2, "line-dasharray": [4, 3] } });
    return () => {
      anchor.remove();
      if (map.current !== view) return;
      view.removeLayer("nearby");
      view.removeSource("nearby");
    };
  }, [ready, showCantons, origin]);

  function showSearchArea(): void {
    const bounds = new LngLatBounds();
    for (const point of nearbyBoundary(origin)) bounds.extend(point);
    map.current?.fitBounds(bounds, { padding: 72, duration: 0 });
  }

  useEffect(() => {
    const view = map.current;
    if (!view || !ready || !showCantons) return;
    view.addSource("cantons", { type: "geojson", data: geo as GeoJSON.FeatureCollection });
    const firstLabel = view.getStyle().layers.find(item => item.type === "symbol")?.id;
    view.addLayer({ id: "cantons", type: "fill", source: "cantons", paint: { "fill-opacity": 0.6 } }, firstLabel);
    view.addLayer({ id: "borders", type: "line", source: "cantons", paint: { "line-color": "#264165" } }, firstLabel);
    return () => {
      if (map.current !== view) return;
      view.removeLayer("borders");
      view.removeLayer("cantons");
      view.removeSource("cantons");
    };
  }, [ready, showCantons]);

  useEffect(() => {
    const view = map.current;
    if (!view || !ready || !layer) return;
    const { counts, selected, select } = layer;
    view.setPaintProperty("cantons", "fill-opacity", !layer.network ? 0.6 : shade ? 0.42 : 0);
    const max = Math.max(1, ...geo.features.map(f => counts[f.properties.code] ?? 0));
    view.setPaintProperty("cantons", "fill-color", [
      "case", ["has", ["get", "code"], ["literal", counts]],
      ["interpolate", ["linear"], ["number", ["get", ["get", "code"], ["literal", counts]], 0],
        0, "#deecff", max, "#0649ac"], "#a7b2c1",
    ]);
    view.setPaintProperty("borders", "line-width", ["case", ["==", ["get", "code"], selected], 3, 0.7]);
    const click = (event: MapLayerMouseEvent): void => {
      if (layer.network && !picking) {
        const target = display === "grid" ? "site-cells" : "site-points";
        if (view.getLayer(target) && view.queryRenderedFeatures(event.point, { layers: [target] }).length) return;
      }
      const code = event.features?.[0]?.properties?.code;
      if (picking) {
        if (code !== selected) return;
        const { lng, lat } = event.lngLat;
        streetCamera.current = { center: [lng, lat], zoom: 13.7 };
        setQuery("");
        void find({ lat, lon: lng, name: `${layer.name} 州选点` }, false);
        layer.showShops();
        return;
      }
      if (typeof code === "string") select(code === selected ? "" : code);
    };
    view.on("click", "cantons", click);
    return () => { view.off("click", "cantons", click); };
  }, [ready, layer, picking, shade, display]);

  useEffect(() => {
    const view = map.current;
    if (!view || !ready || (!population && !power && !retail)) return;
    let current = true;
    const removers: (() => void)[] = [];
    setContextError(false);
    setStationSummary("");
    void import("./swissContext").then(({ drawContext, samples, contextPoints }) => {
      if (!current) return;
      if (population) removers.push(drawContext(view, "population", region));
      if (power) {
        removers.push(drawContext(view, "charging", region));
        const { month, locations } = samples.charging.official;
        const totals: Record<string, number> = locations;
        const count = contextPoints.charging.filter(point => !region || point.code === region).length;
        const scope = region || "CH";
        setStationSummary(`${scope} · BFE ${month} 月均 ${totals[scope].toLocaleString("en-US")} 个站址；地图有 ${count.toLocaleString("en-US")} 个公开站样本。`);
      }
      if (retail) removers.push(drawContext(view, "retail", region));
    }).catch(() => { if (current) setContextError(true); });
    return () => {
      current = false;
      if (map.current === view) removers.forEach(remove => remove());
    };
  }, [ready, population, power, retail, region]);

  function choose(place: Business): void {
    setTrial(false);
    setSelected(place);
    map.current?.jumpTo({ center: [place.lon, place.lat], zoom: Math.max(map.current.getZoom(), 15.5) });
  }

  function locateSales(place: Business): void {
    setFocus(place);
    map.current?.easeTo({ center: [place.lon, place.lat], zoom: 14, duration: 300 });
  }

  useEffect(() => {
    const view = map.current;
    if (!ready || !view || (!nationwide && (showCantons || display === "dots")) || !sites.length || picking) return;
    const remove = drawSiteLayer(view, display, sites, gridSize, nationwide ? locateSales : choose);
    return () => { if (map.current === view) remove(); };
  }, [ready, showCantons, sites, display, gridSize, nationwide, picking]);

  useEffect(() => {
    const view = map.current;
    if (ready && display === "grid" && view?.getLayer("site-grid-labels")) {
      view.setLayoutProperty("site-grid-labels", "visibility", gridNumbers ? "visible" : "none");
    }
  }, [ready, display, sites, gridSize, nationwide, picking, showCantons, gridNumbers]);

  function placeButton(place: Business, index: number, distanceLabel?: string): ReactElement {
    return <button key={place.source ?? index} aria-pressed={place === active} onClick={() => choose(place)}>
      <strong>{place.name}</strong>
      {distanceLabel && <span>{distanceLabel}</span>}
      {place.charging && place.distanceM != null && <span>距查询中心约 {Math.round(place.distanceM)} 米</span>}
      {(place.service || place.brand) && <span>{[place.service, place.brand, place.charging && accessLabels[stationAccess(place)],
        place.maxSocketKw && place.maxSocketKw + " kW"].filter(Boolean).join(" · ")}</span>}
      <span>{place.address || "暂无公开地址"}</span>
    </button>;
  }

  useEffect(() => {
    const view = map.current;
    if (!view) return;
    const pins: MapPlace[] = overlay && !picking ? dealers : !dots || nationwide ? [] : layer || source === "nearby" ? places : sites;
    const markers = pins.map(place => {
      const pin = document.createElement("button");
      pin.className = "swiss-pin";
      pin.dataset.planned = String(!!overlay);
      pin.dataset.local = String(!place.source);
      pin.dataset.candidate = String(shortlist.some(site => site.source === place.source));
      pin.title = place.name;
      pin.setAttribute("aria-pressed", String(place === active));
      pin.onclick = event => {
        event.stopPropagation();
        if (overlay) { locateSales(place); return; }
        if (selectCanton) {
          setCantonPin(place);
          selectCanton(place.canton ?? "");
        } else choose(place);
      };
      const marker = new Marker({ element: pin, anchor: "bottom" }).setLngLat([place.lon, place.lat]).addTo(view);
      // MapLibre assigns a generic name in addTo.
      pin.setAttribute("aria-label", "定位 " + place.name);
      return marker;
    });
    const popup = !active || !pins.includes(active) ? null : new Popup({ closeButton: false, closeOnClick: false, offset: 38, anchor: "bottom",
      focusAfterOpen: false, className: "swiss-popup", maxWidth: "240px" })
      .setLngLat([active.lon, active.lat]).setText(active.name + "\n" + (active.address || "暂无公开地址")).addTo(view);
    return () => { popup?.remove(); markers.forEach(marker => marker.remove()); };
  }, [dealers, shops, active, local, selectCanton, shopFilter, candidates, charging, dots, sites, source, nationwide, overlay, picking]);

  function checkCharging(shop: Business): void {
    const view = map.current;
    if (result) setShopView({
      shop, origin, result, shopFilter, trial,
      camera: view ? { center: view.getCenter().toArray(), zoom: view.getZoom() } : undefined,
    });
    void find(shop, true);
  }

  function returnToShop(): void {
    if (!shopView) { void find(origin, false); return; }
    search.current?.abort();
    search.current = null;
    setBusy(false);
    setCharging(false);
    setOrigin(shopView.origin);
    setResult(shopView.result);
    setShopFilter(shopView.shopFilter);
    setSelected(shopView.shop);
    setMessage("");
    setTrial(shopView.trial);
    if (shopView.camera) map.current?.jumpTo(shopView.camera);
    setShopView(null);
  }

  async function find(target: string | SearchOrigin, stations = charging): Promise<void> {
    search.current?.abort();
    const controller = new AbortController();
    search.current = controller;
    const timer = window.setTimeout(() => controller.abort(), 18000);
    let retry = target;
    setBusy(true);
    setMessage("");
    try {
      const point = typeof target === "string" ? await locate(target, controller.signal) : target;
      if (search.current !== controller) return;
      if (!point) { setMessage("没有找到该地点，仍显示原位置。请尝试城市、邮编或完整地址。"); return; }
      if (charging && point !== origin) setShopView(null);
      setCharging(stations);
      setTrial(false);
      retry = typeof target === "string" ? { ...point, name: `搜索「${target}」` } : point;
      setOrigin(retry);
      setShopFilter("");
      setResult(null);
      setSelected(!stations && point === develier ? develier : null);
      if (typeof target === "string" || stations !== charging) map.current?.jumpTo({ center: [point.lon, point.lat], zoom: stations ? 12 : 13.7 });
      const results = await nearby(point, controller.signal, stations);
      if (search.current !== controller) return;
      setResult(results);
    } catch {
      if (search.current === controller) setMessage({ retry });
    } finally {
      window.clearTimeout(timer);
      if (search.current === controller) setBusy(false);
    }
  }

  useEffect(() => {
    if (!showCantons && !search.current) void find(develier);
  }, [showCantons]);
  useEffect(() => () => { search.current?.abort(); search.current = null; }, []);

  const dealerRows = !layer && dealers.length > 0 && <>
    <h2>本页网点 · 不限距离 ({dealers.length})</h2>
    {dealers.map((place, index) => placeButton(place, index))}
  </>;
  return <section className="swiss-live" data-network={nationwide} aria-label="瑞士商家地图">
    {network && layer && <aside className="swiss-places swiss-network" aria-label={plan ? "O&J 规划网点" : "竞品销售网络"}>
      <div className="swiss-network-heading">
        <div><small>{plan ? "O&J · 规划中，尚未开售" : "SALES NETWORK · " + (selectedBrands.length === 1 ? selectedBrands[0].asOf ?? sales.asOf : "CH")}</small><h2>{layer.name || "瑞士全国"}{showSites && ` · ${matching.length} 处${overlay ? "竞品" : ""}`}</h2></div>
        <button type="button" onClick={() => {
          layer.select(""); setFocus(undefined); setPicking(false); setShowAll(false);
          if (plan) plan.setSearch("");
          else { network.setMakes([]); setSharedOnly(false); setTerm(""); }
          map.current?.fitBounds([[5.94, 45.8], [10.5, 47.84]], { padding: 26, duration: 300 });
        }}>重置视图</button>
      </div>
      <div className="swiss-layers" role="group" aria-label="地图图层">
        {(Object.keys(layerNames) as LayerKey[]).map(key =>
          <label key={key} title={key === "planned" && !network.hasPlan ? "暂无可用规划坐标" : layerNames[key]}>
            <input type="checkbox" aria-label={key === "shade" ? "叠加州级上牌量" : layerNames[key]}
              checked={network.layers[key]} disabled={key === "planned" && !network.hasPlan} onChange={() => network.toggle(key)} />
            <i className={key} />{layerNames[key]}{key === "planned" && overlay && ` · ${dealers.length}`}
          </label>)}
      </div>
      {notes && <SwissMapNotes notes={notes} change={changeNotes} view={ready ? map.current : null} focused={focused} />}
      <details className="swiss-more"><summary>更多地图工具</summary>{navigation}</details>
      {(population || power || retail) && <small>
        {population && "橙色越深，常住人口越集中 · STATPOP 2025。"}
        {power && stationSummary}
        {(power || retail) && <>公共充电站、购物中心及商业街区为样本，非全量。<a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noreferrer">© OpenStreetMap contributors · ODbL</a></>}
        {contextError && <span role="alert">参考图层加载失败，请关闭后重试。</span>}
      </small>}
      {rivals && <div className="swiss-brands" role="group" aria-label="竞品品牌">
        {sales.brands.map(({ name, make }) => {
          const checked = makes?.includes(make) ?? false;
          return <button key={make} aria-pressed={checked} onClick={() => network.setMakes(
            checked ? (makes ?? []).filter(v => v !== make) : [...(makes ?? []), make]
          )}>{name}</button>;
        })}
      </div>}
      {rivals && !!network.models?.length && <select aria-label="单车型销能" value={network.model ?? ""}
        onChange={e => network.setModel(e.target.value)}>
        <option value="">全部车型 · 单店销能</option>
        {network.models.map(model => <option key={model} value={model}>{model}</option>)}
      </select>}
      {rivals && selectedBrands.filter(b => b.partial).map(b => <small key={b.make}>
        {b.name} · 全国已核到 {Object.values(b.sites).reduce((sum, count) => sum + count, 0)} 店，分布在 {Object.keys(b.sites).length} 州。
        未核全，不参与全国排名。{region && !b.sites[region] && "该州暂无已核实样本，不代表没有门店。"}
      </small>)}
      {rivals && selectedBrands.some(b => b.make === "BYD") && <small>BYD 含官网已列出的试营业销售点。</small>}
      <select aria-label="网点所在州" value={region} onChange={e => layer.select(e.target.value)}>
        <option value="">瑞士全国 · 所有州</option>
        {Object.entries(network.cantons).sort().map(([code, name]) =>
          <option key={code} value={code}>{code} · {name}</option>)}
      </select>
      {rivals && <label><input type="checkbox" checked={sharedOnly} onChange={e => setSharedOnly(e.target.checked)} /> 仅多品牌共址</label>}
      {showSites && <div className="swiss-search"><input type="search" value={plan?.search ?? term}
        onChange={e => (plan?.setSearch ?? setTerm)(e.target.value)}
        aria-label={plan ? "搜索规划门店" : "搜索竞品门店"} placeholder="门店名称、城市或邮编" /></div>}
      {rivals && <div className="swiss-network-counts">
        <span>品牌网点<b>{competitors.reduce((n, site) => n + site.points, 0)}</b></span>
        <span>独立地址<b>{competitors.length}</b></span>
        <span>{makes && makes.length > 1 ? "组内共址" : "共址地址"}<b>{competitors.filter(s => s.shared).length}</b></span>
      </div>}
      <div className="swiss-legend">
        {region && <button onClick={() => layer.select("")}>清除 {region} ×</button>}
      </div>
      {focused && <section className="swiss-detail" aria-label="网点详情">
        <h2>{focused.name}</h2><p>{focused.address}</p>
        {"listings" in focused && focused.listings.map(item => {
          const make = sales.brands.find(b => b.make === item.make);
          return <p key={item.make}><a target="_blank" rel="noreferrer" href={item.url ?? make?.url}>{make?.name} ↗</a> · {item.name}{item.softLaunch && " · 试营业"}
            {make?.partial && item.url && (/\.kia\.ch\//.test(item.url) ? " · 品牌官网" : " · 经销商官网")}</p>;
        })}
        {"multiplePins" in focused && focused.multiplePins && <small>同址坐标有差异，选择单品牌查看对应定位。</small>}
        {"service" in focused && <small>{focused.service}</small>}
        <div><button onClick={() => {
          streetCamera.current = { center: [focused.lon, focused.lat], zoom: 13.7 };
          setQuery("");
          void find(focused, false);
          layer.showShops();
        }}>查周边商家与充电站</button>
        <a href={"https://www.google.com/maps/search/?api=1&query=" + encodeURIComponent(focused.name + ", " + focused.address)}
          target="_blank" rel="noopener noreferrer">Google Maps ↗</a></div>
      </section>}
      {showSites && <><div className="swiss-hits">
        {!matching.length && <p role="status">{plan ? "当前筛选下没有规划网点。" : "当前条件下暂无已核实的销售地址，不代表当地无门店。"}</p>}
        {(showAll ? visible : visible.slice(0, 30)).map(site => <button key={site.name + ":" + site.address} aria-pressed={site === focused} onClick={() => locateSales(site)}>
          <strong>{site.name}</strong><span>{site.canton} · {"service" in site ? "O&J · " + site.service : site.brand}</span><span>{site.address}</span>
        </button>)}
        {visible.length > 30 && <button onClick={() => setShowAll(!showAll)}>
          {showAll ? "收起列表" : `查看全部 ${visible.length} 个地址`}</button>}
      </div>
      {plan ? <small>内部规划 · 按筛选结果测算，不计入在营销售网络。坐标：swisstopo。</small>
        : <small>{overlay && "橙色为 O&J 规划，非在营，不计入竞品统计。"}未核实品牌不计零。多选仅计组内共址，搜索及共址不改变上牌口径。<a href={sales.source} target="_blank" rel="noreferrer">原始快照 ↗</a> · 单店来源见详情</small>}</>}
    </aside>}
    <div className="swiss-streets" data-mode={display}>
      <div className="swiss-canvas" ref={canvas} aria-label="在线街道底图" />
      {(!layer || showSites) && !picking && <div className="swiss-modes">
        <div className="swiss-switch" role="group" aria-label="点位显示方式">
          {(Object.keys(pointModes) as PointMode[]).map(key =>
            <button type="button" key={key} aria-pressed={display === key} onClick={() => network ? setNetworkMode(key) : setMode(key)}>{pointModes[key]}</button>)}
        </div>
        <div className="swiss-mode-key">
          {network ? <span>{plan ? "规划地址" : overlay ? "竞品地址" : "销售地址"}</span> : !charging && (dealers.length || shortlist.length || scope !== "nearby") ? (
            <select aria-label="统计点位" value={source} onChange={e => setScope(e.target.value)}>
              <option value="nearby">{filtered?.label ?? "附近商家"}</option>
              <option value="dealers">本页网点</option>
              <option value="candidates">全部候选点</option>
            </select>
          ) : <span>{charging ? "充电站记录" : filtered?.label ?? "附近商家"}</span>}
          <b>{sites.length} 个点</b>
          {display === "grid" && <select aria-label="网格边长" value={gridSize} onChange={e => (network ? setGridMetres : setMetres)(Number(e.target.value))}>
            <option value={500}>约 500 m</option><option value={1000}>约 1 km</option><option value={5000}>约 5 km</option>
            {network && <option value={20000}>约 20 km</option>}
          </select>}
        </div>
        {sites.length === 0 && !busy ? <small>无可显示点位</small>
          : display === "heat" ? <small>点位密度　低 <i /> 高</small>
          : display === "grid" ? <small className="swiss-grid-key">每格点数 <span>1</span><span>2–4</span><span>5–9</span><span>10+</span>
            <label><input type="checkbox" checked={gridNumbers} onChange={e => setGridNumbers(e.target.checked)} />显示数字</label>
          </small>
          : display === "cluster" ? <small>数字为点位数 · 点击聚合点放大</small> : null}
      </div>}
      {layer?.selected && ready && <button className="swiss-nearby" type="button" aria-pressed={picking}
        onClick={() => setPicking(!picking)}>
        {picking ? `点击 ${layer.name} 州内地点查周边 3 km 商家 · 取消` : `在 ${layer.name} 州选点查商家`}
      </button>}
      {!layer && ready && <button className="swiss-nearby" onClick={() => {
        const c = map.current?.getCenter();
        if (c) {
          setQuery("");
          void find({ lat: c.lat, lon: c.lng });
        }
      }}>搜索此区域</button>}
      {mapError && <p role="alert">在线底图加载受限，仍可使用列表。</p>}
    </div>
    <aside className={layer ? "swiss-list" : "swiss-places"}>
      {!network && navigation}
      {!validPins ? <p role="status">请修正无效或无法匹配瑞士州界的坐标，再估算人口覆盖。</p>
        : !overlay && (dealers.length || trialSite || candidates.length) ? <SwissPopulation dealers={dealers} trial={trialSite} brand={brand}
          candidates={candidates} onChange={setCandidates} locate={!layer && !charging ? choose : undefined} /> : null}
      {layer ? children : <>
        <form className="swiss-search" onSubmit={event => {
          event.preventDefault();
          if (query.trim()) void find(query.trim());
        }}>
          <input value={query} onChange={event => setQuery(event.target.value)} aria-label="城市、邮编或地址"
            placeholder="城市、邮编或街道地址" maxLength={150} required />
          <button>搜索地点</button>
        </form>
        <div className="swiss-switch" role="group" aria-label="搜索类别">
          <button aria-pressed={!charging} disabled={!charging} onClick={returnToShop}>{shopView ? "返回原门店" : "汽车商家"}</button>
          <button aria-pressed={charging} disabled={charging} onClick={() => void find(origin, true)}>充电站</button>
          {!busy && shops && !message && <button onClick={() => void find(origin)}>刷新结果</button>}
        </div>
        {groups.length > 0 && <div className="swiss-controls">
          <select aria-label="商家类型与销售品牌" value={shopFilter} onChange={e => {
            setTrial(false);
            setScope("nearby");
            setShopFilter(e.target.value);
          }}>
            <option value="">全部汽车商家</option>
            {groups.slice(0, 2).map(group => <option key={group.key} value={group.key}>{group.label} ({group.places.length})</option>)}
            <optgroup label="汽车销售 · 按品牌">
              {groups.slice(2).map(group => <option key={group.key} value={group.key}>{group.label} ({group.places.length})</option>)}
            </optgroup>
          </select>
          {filtered && <span className="swiss-legend">按 OSM 标注筛选，多品牌店可重复出现在各品牌中。非授权店名录。</span>}
        </div>}
        {active && <BusinessCard key={active.source ?? "local"} place={active}>
          <>
            {cantonAction}
            {publicShop && <button type="button" onClick={() => checkCharging(publicShop)}>查本店附近充电站</button>}
            {publicShop && validPins && <button type="button" aria-pressed={trial} onClick={() => setTrial(!trial)}>
              {trial ? "退出试算" : "在此试算人口覆盖"}
            </button>}
            {publicShop && validPins && publicShop.address && publicShop.service !== "汽车维修" &&
              <button type="button" disabled={shortlisted} onClick={() => {
                setTrial(false);
                setCandidates([...candidates, { place: publicShop, included: true }]);
              }}>{shortlisted ? "已加入候选" : "加入选址对比"}</button>}
          </>
        </BusinessCard>}
        <div className="swiss-legend">
          <span>直线距离起点：{origin.name ?? `${origin.lat.toFixed(4)}, ${origin.lon.toFixed(4)}`}</span>
          {ready && <button type="button" onClick={showSearchArea}>回看 3 km 范围</button>}
        </div>
        {charging && shops && shops.length > 0 && <ChargingSummary stations={shops} choose={choose} />}
        {busy && <span role="status">{charging ? "查找附近充电站…" : "查找附近商家…"}</span>}
        {typeof message !== "string" ? <div className="swiss-legend" role="status">
          <span>{typeof message.retry === "string" ? `定位「${message.retry}」失败，仍显示原位置。` : "在线查询暂不可用，仍可查看已知网点。"}</span>
          <button type="button" onClick={() => void find(message.retry)}>
            {typeof message.retry === "string" ? "重试定位" : charging ? "重试充电站查询" : "重试商家查询"}
          </button>
        </div> : message ? <span role="status">{message}</span>
          : !busy && !result?.capped && shops?.length === 0 && <span role="status">{charging ? "该区域暂无充电站记录，不代表没有充电设施。" : "该区域暂无公开汽车商家记录。"}</span>}
        {result?.capped && <span role="status">OSM 已返回 100 条，达到查询上限。筛选后的结果可能不完整。</span>}
        <div className="swiss-hits" key={salesByGap ? "gap:" + shopFilter : shopFilter}>
          {!salesByGap && dealerRows}
          <h2>周边 3 km · {charging ? "充电站记录" : filtered?.label ?? "公开商家"}{shops && ` (${nearbyPlaces.length})`}</h2>
          {filtered && filtered.key !== "repair" && nearbyPlaces.length > 0 &&
            <SalesCities places={nearbyPlaces} gaps={salesByGap} choose={choose} />}
          {salesByGap ? <>
            <span>距本页最近网点由远到近 · 仅本次搜索结果，非行车距离</span>
            {salesByGap.map(({ place, nearest, metres }, index) => placeButton(place, index,
              `最近网点：${nearest} · 直线约 ${gapDistance(metres)}`))}
            {dealerRows}
          </> : nearbyPlaces.map((place, index) => placeButton(place, index))}
        </div>
        <div className="swiss-legend">
          <span>{charging ? "充电站按记录计数，非枪数。仅计带单位的接口功率标注，不代表实际充电功率、免费或实时可用。"
            : dots ? "蓝色为公开商家，绿色为本页网点，红色为当前选择。公开商家不代表 O&J 授权门店。"
              : "按所选来源的点位记录统计，不代表授权门店、销量或实际客流。"}</span>
          <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener noreferrer">© OpenStreetMap contributors</a>
        </div>
      </>}
    </aside>
  </section>;
}
