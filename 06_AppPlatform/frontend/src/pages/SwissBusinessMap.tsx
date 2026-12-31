import { useEffect, useMemo, useRef, useState, type ReactElement } from "react";
import { Map as StreetMap, NavigationControl, Marker, Popup, LngLatBounds, type MapMouseEvent, type MapLayerMouseEvent } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import geo from "../assets/swiss-cantons.json";
import quarter from "../assets/swiss-residents-quarterly.json";
import income from "../assets/swiss-income.json";
import { network as sales, salesSites } from "./swissSales";
import { SwissPopulation, type Candidate } from "./SwissPopulation";
import type { ReachMap } from "./SwissRadiusCoverage";
import { SwissMapNotes, useMapPick, type MapNote } from "./SwissMapNotes";
import type { MapFilters } from "./SwissRegionsPage";
import { drawSiteLayer, pointModes, pointTarget, type PointMode } from "./swissPointLayers";
import { develier, distanceM, locate, nearby, nearbyBoundary, nearbyRadiusM, nearbyStreet, type Business, type NearbyResult, type Point } from "./swissBusinesses";

const accessLabels = { yes: "Public", customers: "Customers only", unknown: "Unverified" };
const currentResidents: Record<string, number> = quarter.values;
const netIncome: Record<string, number> = income.values;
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
    <span className="swiss-legend">Public {counts.yes} · Customers only {counts.customers} · Unverified {counts.unknown}</span>
    {open.length > 0 && <span className="swiss-legend">Public · ≥150 kW per socket {highPower.length} · Unknown power {unknown}</span>}
    {nearest?.distanceM != null && <button className="btn" type="button" onClick={() => choose(nearest)}>
      Nearest public station{nearest === nearestHigh && " (≥150 kW)"} · ~{Math.round(nearest.distanceM)} m
    </button>}
    {nearestHigh?.distanceM != null && nearestHigh !== nearest && <button className="btn" type="button" onClick={() => choose(nearestHigh)}>
      Nearest public station ≥150 kW · ~{Math.round(nearestHigh.distanceM)} m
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
  return <section className="swiss-detail" aria-label="Business details">
    <small>{place.charging ? "Charging station · OpenStreetMap" : place.source ? "Listed business" : "Your site"}</small>
    <h2>{place.name}</h2>
    {place.brand && <p>Brand: {place.brand}</p>}
    {place.charging && <p>Access: {accessLabels[stationAccess(place)]} · {place.access || "Check on site"}
      {place.accessConditional && " · " + place.accessConditional}</p>}
    {place.charging && <p>Max per socket: {place.maxSocketKw == null ? "Unknown" : place.maxSocketKw + " kW"}</p>}
    <p>{place.address || "No listed address · " + coords}</p>
    {street && <p>Nearby street: {street} <small>· swisstopo</small></p>}
    {place.phone && <a href={"tel:" + place.phone.replace(/[^0-9+]/g, "")}>{place.phone}</a>}
    {place.website && <a href={place.website} target="_blank" rel="noopener noreferrer">Website ↗</a>}
    <div>
      <a href={"https://www.google.com/maps/search/?api=1&query=" + search} target="_blank" rel="noopener noreferrer">Google Maps ↗</a>
      <a href={"https://www.google.com/maps/dir/?api=1&destination=" + encodeURIComponent(coords)} target="_blank" rel="noopener noreferrer">Directions ↗</a>
      {place.source && <a href={place.source} target="_blank" rel="noopener noreferrer">Source ↗</a>}
      {children}
    </div>
  </section>;
}

const layerNames = {
  rivals: "Competitor sites", planned: "O&J planned sites", shade: "Registrations",
  population: "Population density", charging: "Public charging", retail: "Retail areas",
};
type LayerKey = keyof typeof layerNames;
export type NetworkView = MapFilters & {
  layers: Record<LayerKey, boolean>; analysis: LayerKey | null; mode: PointMode;
  gridMetres: number; gridNumbers: boolean; sharedOnly: boolean; term: string;
};
type CantonLayer = {
  counts: Record<string, number>; selected: string; name: string; periodLabel: string; cantons: Record<string, string>;
  select: (code: string) => void; showShops: () => void;
  network?: {
    heat?: ReachMap;
    matchedOnly: boolean; setMatchedOnly: (value: boolean) => void;
    makes?: string[]; setMakes: (makes: string[]) => void;
    models?: string[]; model?: string; setModel: (model: string) => void;
    plan?: { search: string; setSearch: (value: string) => void };
    layers: Record<LayerKey, boolean>; hasPlan: boolean; canPlan: boolean;
    toggle: (key: LayerKey) => void;
    snapshot: MapFilters; restore: (saved: NetworkView) => void;
  };
};
type MapPlace = Business & { canton?: string; approximate?: boolean };


type ShopGroup = { key: string; label: string; places: Business[] };
const unbranded = "Unbranded";
type SearchOrigin = Point & { name?: string };
type ShopView = {
  shop: Business; origin: SearchOrigin; result: NearbyResult; shopFilter: string; trial: boolean;
  camera?: { center: [number, number]; zoom: number };
};

function gapDistance(metres: number): string {
  return metres < 1000 ? Math.round(metres) + " m" : (metres / 1000).toFixed(1) + " km";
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
  return <details className="swiss-tools" aria-label="Sales by city">
    <summary>Dealer sample · {rows.length} {rows.length === 1 ? "city" : "cities"} · {missing} without city</summary>
    <span>OSM addresses within 3 km.{gaps && " Select a city to locate the dealer farthest from your sites."}</span>
    {rows.map(({ name, count, farthest }) => farthest
      ? <button type="button" key={name} onClick={() => choose(farthest.place)}>{name} · {count} · Farthest {gapDistance(farthest.metres)}</button>
      : <div key={name}>{name} · {count}</div>)}
  </details>;
}

function groupShops(shops: Business[]): ShopGroup[] {
  const sales = shops.filter(place => place.service === "Sales");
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
    { key: "sales", label: "Sales", places: sales },
    { key: "repair", label: "Repairs", places: shops.filter(place => place.service === "Repairs") },
    ...Array.from(brands.values()).sort((a, b) => b.places.length - a.places.length || a.label.localeCompare(b.label)),
  ];
}

type TestSites = {
  locations: string; setLocations: (value: string) => void; invalid: number;
  cantonAt: (point: [number, number]) => string | undefined;
};

function SiteTool({ sites, view }: { sites: TestSites; view: StreetMap | null }): ReactElement {
  const [placing, setPlacing] = useState(false);
  const [outside, setOutside] = useState(false);
  const { locations, setLocations, invalid, cantonAt } = sites;
  useMapPick(view, placing, point => {
    if (!point || !cantonAt([point.lon, point.lat])) { setOutside(true); return; }
    const lines = locations.trim();
    const n = lines ? lines.split("\n").length + 1 : 1;
    setLocations([lines, `Site ${n}, ${point.lat.toFixed(6)}, ${point.lon.toFixed(6)}`].filter(Boolean).join("\n"));
    setPlacing(false);
    setOutside(false);
  });
  return <details className="swiss-test-sites" onToggle={event => {
    if (!event.currentTarget.open) { setPlacing(false); setOutside(false); }
  }}>
    <summary>Test sites</summary>
    <div>
      <button type="button" disabled={!view} aria-pressed={placing} onClick={() => {
        setPlacing(!placing); setOutside(false);
      }}>{placing ? "Click the map · Cancel" : "+ Drop pin"}</button>
      <small>Temporary · Not saved</small>
      <label>One site per line: name, latitude, longitude, optional address (WGS84).
        <textarea rows={4} value={locations} onChange={e => setLocations(e.target.value)} />
      </label>
      {outside && <small role="alert">Choose a point in Switzerland.</small>}
      {invalid > 0 && <small role="alert">{invalid} invalid or out-of-range.</small>}
    </div>
  </details>;
}

export default function SwissBusinessMap({ dealers, testSites, layer, navigation, cantonLink, children, validPins, notes, changeNotes }: {
  testSites?: TestSites;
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
  const marketCode = region || "CH";
  const matchedOnly = network?.matchedOnly ?? false;
  const [sharedOnly, setSharedOnly] = useState(false);
  const [showAll, setShowAll] = useState(false);
  const { shade, rivals, population, charging: power, retail } = network?.layers ?? {};
  const planned = network?.layers.planned && network.hasPlan;
  const overlay = planned && rivals;
  const showSites = planned || rivals;
  const [term, setTerm] = useState("");
  const [networkMode, setNetworkMode] = useState<PointMode>("cluster");
  const [analysisLayer, setAnalysisLayer] = useState<LayerKey | null>(null);
  const [gridMetres, setGridMetres] = useState(20000);
  const [gridNumbers, setGridNumbers] = useState(false);
  const sitePanel = useRef<HTMLElement>(null);
  const [focus, setFocus] = useState<Business>();
  const display = network ? networkMode : mode;
  const enabled = (["charging", "population", "retail", "rivals", "planned"] as const)
    .filter(key => key === "planned" ? planned : network?.layers[key]);
  const analysis = enabled.find(key => key === analysisLayer) ?? enabled[0] ?? null;
  const stacked = enabled.length > 1;
  const gridLabels = display === "grid" && gridNumbers;
  const showModes = !layer || enabled.length > 0;
  const gridSize = network ? gridMetres : metres;
  const plan = network?.plan;
  const selectedBrands = sales.brands.filter(b => !makes?.length || makes.includes(b.make));
  const competitors = useMemo(() => rivals ? salesSites(makes, region, term, sharedOnly, matchedOnly) : [],
    [rivals, region, makes, term, sharedOnly, matchedOnly]);
  const matching = plan ? dealers : competitors;
  const plannedOperators = planned ? new Set(dealers.map(site => site.name.trim().toLowerCase())).size : 0;
  const estimates = planned ? dealers.filter(site => site.approximate).length : 0;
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
    // Keep the camera and controls inside the gap between the two floating panels.
    const surface = canvas.current;
    const live = surface.closest(".swiss-live")!;
    const resize = (): void => {
      const rect = surface.getBoundingClientRect();
      const start = sitePanel.current?.getBoundingClientRect().right ?? rect.left;
      const end = live.querySelector(".swiss-list")?.getBoundingClientRect().left ?? rect.right;
      const floating = sitePanel.current && end - start > 120;
      const left = floating ? Math.max(0, Math.ceil(start - rect.left)) : 0;
      const right = floating ? Math.max(0, Math.ceil(rect.right - end)) : 0;
      surface.parentElement?.style.setProperty("--map-left", left + "px");
      surface.parentElement?.style.setProperty("--map-right", right + "px");
      const padding = instance.getPadding();
      if (left !== padding.left || right !== padding.right) instance.setPadding({ left, right, top: 0, bottom: 0 });
      instance.resize();
    };
    resize();
    const observer = new ResizeObserver(resize);
    observer.observe(surface);
    observer.observe(live);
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
    view.addSource("cantons", { type: "geojson", data: geo as GeoJSON.FeatureCollection, promoteId: "code" });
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
    const { selected, select } = layer;
    const heat = layer.network?.heat;
    const counts = heat?.rates ?? layer.counts;
    const base = heat ? 0.61 : !layer.network ? 0.6 : shade ? 0.42 : 0;
    view.setPaintProperty("cantons", "fill-opacity", ["case",
      ["==", ["get", "code"], selected], base ? 0.72 : 0.18,
      ["boolean", ["feature-state", "hover"], false], base ? 0.64 : 0.12, base]);
    const scale = heat ? [0, "#dc5038", 50, "#ffe497", 100, "#008574"]
      : [0, "#deecff", Math.max(1, ...geo.features.map(f => counts[f.properties.code] ?? 0)), "#0649ac"];
    view.setPaintProperty("cantons", "fill-color", [
      "case", ["has", ["get", "code"], ["literal", counts]],
      ["interpolate", ["linear"], ["number", ["get", ["get", "code"], ["literal", counts]], 0],
        ...scale], "#a7b2c1",
    ]);
    view.setPaintProperty("borders", "line-width", ["case", ["==", ["get", "code"], selected], 3,
      ["boolean", ["feature-state", "hover"], false], 2, 0.7]);
    view.setPaintProperty("borders", "line-color", ["case", ["==", ["get", "code"], selected], "#0649ac",
      ["boolean", ["feature-state", "hover"], false], "#087fc5", "#264165"]);
    const click = (event: MapLayerMouseEvent): void => {
      if (layer.network && !picking) {
        if (event.originalEvent.detail > 1) return;
        if (pointTarget(view, event)) return;
      }
      const code = event.features?.[0]?.properties?.code;
      if (picking) {
        if (code !== selected) return;
        const { lng, lat } = event.lngLat;
        streetCamera.current = { center: [lng, lat], zoom: 13.7 };
        setQuery("");
        void find({ lat, lon: lng, name: `${layer.name} location` }, false);
        layer.showShops();
        return;
      }
      if (typeof code === "string") {
        setFocus(undefined);
        select(code === selected ? "" : code);
      }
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
    void import("./swissContext").then(({ samples, contextPoints }) => {
      if (!current) return;
      for (const key of ["population", "charging", "retail"] as const) {
        if (!({ population, charging: power, retail })[key]) continue;
        const points = contextPoints[key].filter(p => !region || p.code === region)
          .map(({ position: [lon, lat], code, label, weight }) => ({ lon, lat, weight, name: label || code }));
        if (points.length) removers.push(drawSiteLayer(view, analysis === key ? display : "dots", points, gridSize, undefined, {
          id: key, color: { population: "#d36a06", charging: "#008557", retail: "#9e3489" }[key],
          unit: { population: "residents", charging: "charging sites", retail: "retail locations" }[key],
          weighted: key === "population", numbers: gridLabels, secondary: analysis !== key,
        }));
      }
      if (power) {
        const { month, locations, stations } = samples.charging.official;
        const totals: Record<string, number> = locations;
        const chargers: Record<string, number> = stations;
        const count = contextPoints.charging.filter(point => !region || point.code === region).length;
        setStationSummary(`${count.toLocaleString("en-US")} mapped sites (${samples.charging.asOf}) · ${marketCode} monthly avg ${month}: ${totals[marketCode].toLocaleString("en-US")} locations / ${chargers[marketCode].toLocaleString("en-US")} stations`);
      }
    }).catch(() => { if (current) setContextError(true); });
    return () => {
      current = false;
      if (map.current === view) removers.forEach(remove => remove());
    };
  }, [ready, population, power, retail, region, marketCode, display, gridSize, gridLabels, analysis]);

  useEffect(() => {
    const view = map.current;
    if (!view || !ready || !layer || picking) return;
    const units: Record<string, string> = { population: "residents", charging: "charging sites", retail: "retail locations" };
    const popup = new Popup({ closeButton: false, closeOnClick: false, focusAfterOpen: false, offset: 16,
      className: "swiss-popup swiss-map-hover" });
    let hovered: string | undefined;
    const highlight = (code?: string): void => {
      if (code === hovered) return;
      if (view.getSource("cantons")) {
        if (hovered) view.setFeatureState({ source: "cantons", id: hovered }, { hover: false });
        if (code) view.setFeatureState({ source: "cantons", id: code }, { hover: true });
      }
      hovered = code;
    };
    let lastText = "";
    const clear = (): void => { highlight(); lastText = ""; popup.remove(); };
    const hoverLayers = ["cantons", ...["plan", "site", ...Object.keys(units)]
      .flatMap(key => [key + "-cells", key + "-points"])];
    const show = (e: MapMouseEvent, text: string): void => {
      popup.setLngLat(e.lngLat);
      if (text !== lastText) {
        popup.setText(text);
        lastText = text;
      }
      if (!popup.isOpen()) popup.addTo(view);
    };
    const hover = (e: MapMouseEvent): void => {
      const layers = hoverLayers.filter(id => view.getLayer(id));
      const hits = view.queryRenderedFeatures(e.point, { layers });
      const site = hits.find(hit => hit.source === "swiss-site" || hit.source === "swiss-plan");
      if (site) {
        highlight();
        const { label, count, point_count } = site.properties;
        show(e, label || `${count ?? point_count} sites`);
        return;
      }
      const code = hits.find(hit => hit.source === "cantons")?.properties.code;
      highlight(typeof code === "string" ? code : undefined);
      const rows = new Map<string, string>();
      if (hovered) {
        const count = layer.counts[hovered];
        const heat = layer.network?.heat;
        rows.set("canton", [`${layer.cantons[hovered]} · ${hovered}`, heat?.label, heat?.detail(hovered), layer.periodLabel,
          count == null ? "Registrations unavailable" : count.toLocaleString("en-US") + " registrations"].filter(Boolean).join("\n"));
      }
      for (const hit of hits) {
        const key = hit.source.slice("swiss-".length);
        if (!units[key] || rows.has(key)) continue;
        const { label, total, count, weight } = hit.properties;
        const prefix = label ? label + " · " : "";
        rows.set(key, prefix + (total ?? count ?? weight).toLocaleString("en-US") + " " + units[key]);
      }
      if (!rows.size) return clear();
      show(e, [...rows.values()].join("\n"));
    };
    view.on("mousemove", hover);
    view.on("mouseout", clear);
    view.on("movestart", clear);
    return () => {
      if (map.current === view) clear();
      view.off("mousemove", hover); view.off("mouseout", clear); view.off("movestart", clear);
    };
  }, [ready, layer, picking, display]);

  useEffect(() => {
    const view = map.current;
    if (!view || !ready || !nationwide || !focused || picking) return;
    const pin = document.createElement("div");
    pin.className = "swiss-site-focus";
    pin.dataset.planned = String("service" in focused);
    pin.setAttribute("aria-hidden", "true");
    const badge = document.createElement("span");
    badge.textContent = focused.name;
    pin.append(badge);
    const marker = new Marker({ element: pin }).setLngLat([focused.lon, focused.lat]).addTo(view);
    return () => { marker.remove(); };
  }, [ready, nationwide, focused, picking]);

  function choose(place: Business): void {
    setTrial(false);
    setSelected(place);
    map.current?.jumpTo({ center: [place.lon, place.lat], zoom: Math.max(map.current.getZoom(), 15.5) });
  }

  function locateSales(place: Business): void {
    setFocus(place);
    if (sitePanel.current) sitePanel.current.scrollTop = 0;
    map.current?.easeTo({ center: [place.lon, place.lat], zoom: Math.max(14, map.current.getZoom()), duration: 300 });
  }

  useEffect(() => {
    const view = map.current;
    if (!ready || !view || (!nationwide && (showCantons || display === "dots")) || picking) return;
    const remove = sites.length && !plan ? drawSiteLayer(view, !nationwide || analysis === "rivals" ? display : "dots",
      sites, gridSize, nationwide ? locateSales : choose,
      { id: "site", color: "#147eac", unit: "Sites", numbers: gridLabels, secondary: nationwide && analysis !== "rivals" }) : undefined;
    const removePlan = planned && dealers.length ? drawSiteLayer(view, analysis === "planned" ? display : "dots",
      dealers, gridSize, locateSales, { id: "plan", color: "#d25314", unit: "O&J sites", numbers: gridLabels }) : undefined;
    return () => {
      if (map.current !== view) return;
      remove?.();
      removePlan?.();
    };
  }, [ready, showCantons, sites, display, gridSize, nationwide, picking, planned, dealers, !!plan, gridLabels, analysis]);

  function placeButton(place: Business, index: number, distanceLabel?: string): ReactElement {
    return <button key={place.source ?? index} aria-pressed={place === active} onClick={() => choose(place)}>
      <strong>{place.name}</strong>
      {distanceLabel && <span>{distanceLabel}</span>}
      {place.charging && place.distanceM != null && <span>From centre: ~{Math.round(place.distanceM)} m</span>}
      {(place.service || place.brand) && <span>{[place.service, place.brand, place.charging && accessLabels[stationAccess(place)],
        place.maxSocketKw && place.maxSocketKw + " kW"].filter(Boolean).join(" · ")}</span>}
      <span>{place.address || "No listed address"}</span>
    </button>;
  }

  useEffect(() => {
    const view = map.current;
    if (!view) return;
    const pins: MapPlace[] = nationwide ? (planned || picking ? [] : dealers) : !dots ? [] : layer || source === "nearby" ? places : sites;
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
      pin.setAttribute("aria-label", "Locate " + place.name);
      return marker;
    });
    const popup = !active || !pins.includes(active) ? null : new Popup({ closeButton: false, closeOnClick: false, offset: 38, anchor: "bottom",
      focusAfterOpen: false, className: "swiss-popup", maxWidth: "240px" })
      .setLngLat([active.lon, active.lat]).setText(active.name + "\n" + (active.address || "No listed address")).addTo(view);
    return () => { popup?.remove(); markers.forEach(marker => marker.remove()); };
  }, [dealers, shops, active, local, selectCanton, shopFilter, candidates, charging, dots, sites, source, nationwide, planned, overlay, picking]);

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
      if (!point) { setMessage("Not found. Try a city, postcode or full address."); return; }
      if (charging && point !== origin) setShopView(null);
      setCharging(stations);
      setTrial(false);
      retry = typeof target === "string" ? { ...point, name: `Search: ${target}` } : point;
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
    <h2>Your sites · All distances ({dealers.length})</h2>
    {dealers.map((place, index) => placeButton(place, index))}
  </>;
  const distancePanel = !overlay && (dealers.length || trialSite || candidates.length) ? <SwissPopulation dealers={dealers} trial={trialSite} brand={brand}
    candidates={candidates} onChange={setCandidates} locate={!layer && !charging ? choose : undefined} /> : null;
  return <section className="swiss-live" data-network={nationwide} aria-label="Swiss business map">
    {network && layer && <aside ref={sitePanel} className="swiss-places swiss-network" aria-label={plan ? "O&J planned sites" : "Competitor network"}>
      <div className="swiss-network-heading">
        <div><small>{plan ? "O&J · Planned, not open" : selectedBrands.length === 1
          ? `SALES NETWORK · Checked ${selectedBrands[0].evidence.checkedAt}` : "SALES NETWORK · CH"}</small>
          <h2>{layer.name || "Switzerland"}{showSites && ` · ${matching.length} ${overlay ? "competitor " : ""}${matching.length === 1 ? "site" : "sites"}`}</h2>
        </div>
        <button type="button" onClick={() => {
          layer.select(""); setFocus(undefined); setPicking(false); setShowAll(false);
          if (plan) plan.setSearch("");
          else { network.setMakes([]); setSharedOnly(false); network.setMatchedOnly(false); setTerm(""); }
          map.current?.fitBounds([[5.94, 45.8], [10.5, 47.84]], { padding: 26, duration: 300 });
        }}>Reset view</button>
      </div>
      {focused && <section className="swiss-detail swiss-site-detail" data-planned={"service" in focused} aria-label="Site details">
        <small>{focused.canton} · {"service" in focused ? "O&J planned site" : "Competitor site"}</small>
        <header>
          <h2>{focused.name}</h2>
          <button type="button" aria-label="Close site details" onClick={() => setFocus(undefined)}>×</button>
        </header>
        <p>{focused.address}</p>
        {"listings" in focused && focused.listings.map(item => {
          const make = sales.brands.find(b => b.make === item.make);
          return <p key={item.make}><a target="_blank" rel="noreferrer" href={item.url ?? make?.url}>{make?.name} ↗</a>{item.name !== focused.name && " · " + item.name}{item.matched === false && " · Check address"}{item.softLaunch && " · Soft launch"}
            {make?.partial && item.url && (/\.kia\.ch\//.test(item.url) ? " · Brand website" : " · Dealer website")}</p>;
        })}
        {"multiplePins" in focused && focused.multiplePins && <small>Pins differ. Select one brand for its exact location.</small>}
        {"service" in focused && <small>O&J · {focused.service}</small>}
        <div><button onClick={() => {
          streetCamera.current = { center: [focused.lon, focused.lat], zoom: 13.7 };
          setQuery("");
          void find(focused, false);
          layer.showShops();
        }}>Search nearby</button>
        <a href={"https://www.google.com/maps/search/?api=1&query=" + encodeURIComponent(focused.name + ", " + focused.address)}
          target="_blank" rel="noopener noreferrer">Google Maps ↗</a>
        <a href={`https://www.google.com/maps/dir/?api=1&destination=${focused.lat},${focused.lon}`}
          target="_blank" rel="noopener noreferrer">Directions ↗</a></div>
      </section>}
      <div className="swiss-layers" role="group" aria-label="Map layers">
        {(Object.keys(layerNames) as LayerKey[]).map(key =>
          <label key={key} title={key === "planned" && !network.canPlan ? "Planning data requires editor access" : layerNames[key]}>
            <input type="checkbox" aria-label={layerNames[key]}
              checked={network.layers[key]} disabled={key === "planned" && !network.canPlan} onChange={() => network.toggle(key)} />
            <i className={key} />{layerNames[key]}{key === "planned" && overlay && ` · ${dealers.length}`}
          </label>)}
      </div>
      {network.canPlan && network.layers.planned && !network.hasPlan &&
        <small role="status">No O&amp;J planned sites published in this environment.</small>}
      {network.heat ? <div className="swiss-reach-key">
        <strong>{network.heat.label} · Population reach</strong>
        <div className="swiss-legend">0% <i /> 100% · Grey: excluded</div>
        <small>Hover for residents reached · Click for canton details</small>
      </div> : <small className="swiss-legend">Hover a canton to preview · Click for details. Turn on Registrations to shade cantons.</small>}
      {planned && dealers.length > 0 && <small aria-label="Planned network summary">
        O&amp;J · {dealers.length} planned {dealers.length === 1 ? "site" : "sites"} · {plannedOperators} {plannedOperators === 1 ? "dealer" : "dealers"}
        {estimates > 0 && ` · ${estimates} approximate ${estimates === 1 ? "pin" : "pins"}`}
      </small>}
      {notes && <SwissMapNotes notes={notes} change={changeNotes} view={ready ? map.current : null} focused={focused}
        snapshot={{ ...network.snapshot, layers: network.layers, mode: networkMode, analysis, gridMetres, gridNumbers, sharedOnly, term }}
        restore={saved => {
          network.restore(saved);
          setNetworkMode(saved.mode); setAnalysisLayer(saved.analysis);
          setGridMetres(saved.gridMetres); setGridNumbers(saved.gridNumbers);
          setSharedOnly(saved.sharedOnly); setTerm(saved.term);
          setFocus(undefined); setPicking(false); setShowAll(false);
        }} />}
      <details className="swiss-more"><summary>More map tools</summary>{navigation}</details>
      {(population || power || retail) && <small>
        {population && <>{marketCode} · <a href={quarter.url} target="_blank" rel="noreferrer">{quarter.period}</a> · {currentResidents[marketCode].toLocaleString("en-US")} residents · Density grid: 2025
          <br /><a href={income.url} target="_blank" rel="noreferrer">{income.year}</a> · Median net income CHF {Math.round(netIncome[marketCode]).toLocaleString("en-US")} per tax unit<br /></>}
        {power && stationSummary}
        {power && <> <a href="https://opendata.swiss/en/dataset/ladestationen-fuer-elektroautos" target="_blank" rel="noreferrer">BFE · DIEMO ↗</a> </>}
        {retail && <>Retail sample ·  <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noreferrer">© OpenStreetMap contributors · ODbL</a></>}
        {contextError && <span role="alert">Layer unavailable. Toggle it to retry.</span>}
      </small>}
      {rivals && <div className="swiss-brands" role="group" aria-label="Competitor brands">
        {sales.brands.map(({ name, make }) => {
          const checked = makes?.includes(make) ?? false;
          return <button key={make} aria-pressed={checked} onClick={() => network.setMakes(
            checked ? (makes ?? []).filter(v => v !== make) : [...(makes ?? []), make]
          )}>{name}</button>;
        })}
      </div>}
      {rivals && !!network.models?.length && <select aria-label="Sales by model" value={network.model ?? ""}
        onChange={e => network.setModel(e.target.value)}>
        <option value="">All models · Sales per site</option>
        {network.models.map(model => <option key={model} value={model}>{model}</option>)}
      </select>}
      {rivals && !!makes?.length && selectedBrands.filter(b => b.partial).map(b => <small key={b.make}>
        {b.name} · {Object.values(b.sites).reduce((sum, count) => sum + count, 0)} listed sites in {Object.keys(b.sites).length} cantons
        {region && !b.sites[region] ? " · None listed here" : " · Partial sample"}
      </small>)}
      {rivals && !matchedOnly && makes?.includes("BYD") && <small>BYD includes soft launches.</small>}
      <select aria-label="Canton" value={region} onChange={e => layer.select(e.target.value)}>
        <option value="">Switzerland · All cantons</option>
        {Object.entries(layer.cantons).sort().map(([code, name]) =>
          <option key={code} value={code}>{code} · {name}</option>)}
      </select>
      {rivals && <label><input type="checkbox" checked={matchedOnly} onChange={e => network.setMatchedOnly(e.target.checked)} /> Matched sites only · Hide soft launches</label>}
      {rivals && <label><input type="checkbox" checked={sharedOnly} onChange={e => setSharedOnly(e.target.checked)} /> Co-located sites only</label>}
      {showSites && <div className="swiss-search"><input type="search" value={plan?.search ?? term}
        onChange={e => (plan?.setSearch ?? setTerm)(e.target.value)}
        aria-label={plan ? "Search planned sites" : "Search competitors"} placeholder="Name, city or postcode" /></div>}
      {rivals && <div className="swiss-network-counts">
        <span>Brand sites<b>{competitors.reduce((n, site) => n + site.points, 0)}</b></span>
        <span>Addresses<b>{competitors.length}</b></span>
        <span>{makes && makes.length > 1 ? "Shared (selection)" : "Shared"}<b>{competitors.filter(s => s.shared).length}</b></span>
      </div>}
      {rivals && selectedBrands.length > 0 && <details className="swiss-sources">
        <summary>Dealer sources · {selectedBrands[0].evidence.checkedAt}</summary>
        {selectedBrands.map(({ make, name, url, sites, evidence, softLaunches }) =>
          <small key={make}><a href={url} target="_blank" rel="noreferrer"><strong>{name} ↗</strong></a>
            {" · "}{evidence.matched} / {Object.values(sites).reduce((sum, n) => sum + n, 0)} matched
            {softLaunches > 0 && <> · {evidence.matched - softLaunches} open · {softLaunches} soft launches (opening not confirmed)</>}
            {" · "}{evidence.note.replace(/^BYD sales locator includes \d+ soft launches\. /, "")}</small>)}
      </details>}
      <div className="swiss-legend">
        {region && <button onClick={() => layer.select("")}>Clear {region} ×</button>}
      </div>
      {showSites && <><div className="swiss-hits">
        {!matching.length && <p role="status">{plan ? "No matching planned sites." : "No verified sites match these filters."}</p>}
        {(showAll ? visible : visible.slice(0, 30)).map(site => <button key={site.name + ":" + site.address} aria-pressed={site === focused} onClick={() => locateSales(site)}>
          <strong>{site.name}</strong><span>{site.canton} · {"service" in site ? "O&J · " + site.service : site.brand}</span><span>{site.address}</span>
        </button>)}
        {visible.length > 30 && <button onClick={() => setShowAll(!showAll)}>
          {showAll ? "Show fewer" : `Show all ${visible.length} addresses`}</button>}
      </div>
      {plan ? <small>Planned sites only · swisstopo</small>
        : <small>{overlay && "Orange: O&J plans · "}<a href={sales.source} target="_blank" rel="noreferrer">Network source ↗</a></small>}</>}
    </aside>}
    <div className="swiss-streets" data-mode={display}>
      <div className="swiss-canvas" ref={canvas} aria-label="Street map" />
      {testSites && !picking && <SiteTool sites={testSites} view={ready ? map.current : null} />}
      {showModes && !picking && <div className="swiss-modes">
        <div className="swiss-switch" role="group" aria-label="Map mode">
          {(Object.keys(pointModes) as PointMode[]).map(key =>
            <button type="button" key={key} aria-pressed={display === key} onClick={() => network ? setNetworkMode(key) : setMode(key)}>{pointModes[key]}</button>)}
        </div>
        <div className="swiss-mode-key">
          {network ? stacked && display !== "dots" ? (
            <select aria-label="Analysis layer" value={analysis ?? ""} onChange={e => setAnalysisLayer(enabled[e.target.selectedIndex])}>
              {enabled.map(key => <option key={key} value={key}>{layerNames[key]}</option>)}
            </select>
          ) : <span>{!showSites ? "Context layers" : plan ? "Planned" : overlay ? "Competitors" : "Sales"}</span> : !charging && (dealers.length || shortlist.length || scope !== "nearby") ? (
            <select aria-label="Site filter" value={source} onChange={e => setScope(e.target.value)}>
              <option value="nearby">{filtered?.label ?? "Nearby businesses"}</option>
              <option value="dealers">Your sites</option>
              <option value="candidates">Candidate sites</option>
            </select>
          ) : <span>{charging ? "Charging stations" : filtered?.label ?? "Nearby businesses"}</span>}
          {(!network || showSites) && <b>{stacked && display !== "dots" && (plan ? "O&J · " : "Rivals · ")}
            <span>{sites.length} {sites.length === 1 ? "site" : "sites"}</span></b>}
          {display === "grid" && <select aria-label="Cell size" value={gridSize} onChange={e => (network ? setGridMetres : setMetres)(Number(e.target.value))}>
            <option value={500}>~500 m</option><option value={1000}>~1 km</option><option value={5000}>~5 km</option>
            {network && <option value={20000}>~20 km</option>}
          </select>}
        </div>
        {stacked && display !== "dots" && <small>Other layers are shown as points.</small>}
        {sites.length === 0 && !busy && !shade && !power && !retail && !population && !overlay ? <small>No sites to show</small>
          : display === "heat" ? <small>Density: low <i /> high</small>
          : display === "grid" ? <small className="swiss-grid-key">Cell total · light to dark
            <label><input type="checkbox" checked={gridNumbers} onChange={e => setGridNumbers(e.target.checked)} />Show counts</label>
          </small>
          : null}
      </div>}
      {layer?.selected && ready && <button className="swiss-nearby" type="button" aria-pressed={picking}
        onClick={() => setPicking(!picking)}>
        {picking ? `Pick a point in ${layer.name} · Cancel` : `Find businesses in ${layer.name}`}
      </button>}
      {!layer && ready && <button className="swiss-nearby" onClick={() => {
        const c = map.current?.getCenter();
        if (c) {
          setQuery("");
          void find({ lat: c.lat, lon: c.lng });
        }
      }}>Search this area</button>}
      {mapError && <p role="alert">Map unavailable. Use the list instead.</p>}
    </div>
    <aside className={layer ? "swiss-list" : "swiss-places"}>
      {!network && navigation}
      {!validPins ? <p role="status">Check Swiss site coordinates to estimate population reach.</p>
        : plan && distancePanel ? <details className="swiss-tools">
          <summary>Straight-line radius · Visible sites</summary>
          {distancePanel}
        </details> : distancePanel}
      {layer ? children : <>
        <form className="swiss-search" onSubmit={event => {
          event.preventDefault();
          if (query.trim()) void find(query.trim());
        }}>
          <input value={query} onChange={event => setQuery(event.target.value)} aria-label="City, postcode or address"
            placeholder="City, postcode or address" maxLength={150} required />
          <button aria-label="Search location">Search</button>
        </form>
        <div className="swiss-switch" role="group" aria-label="Search category">
          <button aria-pressed={!charging} disabled={!charging} onClick={returnToShop}>{shopView ? "Back to dealer" : "Dealers"}</button>
          <button aria-pressed={charging} disabled={charging} onClick={() => void find(origin, true)}>Charging stations</button>
        </div>
        {groups.length > 0 && <div className="swiss-controls">
          <select aria-label="Category or brand" value={shopFilter} onChange={e => {
            setTrial(false);
            setScope("nearby");
            setShopFilter(e.target.value);
          }}>
            <option value="">All dealers & workshops</option>
            {groups.slice(0, 2).map(group => <option key={group.key} value={group.key}>{group.label} ({group.places.length})</option>)}
            <optgroup label="Sales by brand">
              {groups.slice(2).map(group => <option key={group.key} value={group.key}>{group.label} ({group.places.length})</option>)}
            </optgroup>
          </select>
          {filtered && <span className="swiss-legend">OSM listings, not verified dealerships.</span>}
        </div>}
        {active && <BusinessCard key={active.source ?? "local"} place={active}>
          <>
            {cantonAction}
            {publicShop && <button type="button" onClick={() => checkCharging(publicShop)}>Find nearby charging</button>}
            {publicShop && validPins && <button type="button" aria-pressed={trial} onClick={() => setTrial(!trial)}>
              {trial ? "End trial" : "Estimate population reach"}
            </button>}
            {publicShop && validPins && publicShop.address && publicShop.service !== "Repairs" &&
              <button type="button" disabled={shortlisted} onClick={() => {
                setTrial(false);
                setCandidates([...candidates, { place: publicShop, included: true }]);
              }}>{shortlisted ? "Shortlisted" : "Compare site"}</button>}
          </>
        </BusinessCard>}
        <div className="swiss-legend">
          <span>Distance from: {origin.name ?? `${origin.lat.toFixed(4)}, ${origin.lon.toFixed(4)}`}</span>
          {ready && <button type="button" onClick={showSearchArea}>Show 3 km radius</button>}
          {!busy && shops && !message && <button type="button" onClick={() => void find(origin)}>Refresh results</button>}
        </div>
        {charging && shops && shops.length > 0 && <ChargingSummary stations={shops} choose={choose} />}
        {busy && <span role="status">{charging ? "Finding charging stations…" : "Finding businesses…"}</span>}
        {typeof message !== "string" ? <div className="swiss-legend" role="status">
          <span>{typeof message.retry === "string" ? `Could not locate “${message.retry}”.` : "Search unavailable. Existing sites are still shown."}</span>
          <button type="button" onClick={() => void find(message.retry)}>
            {typeof message.retry === "string" ? "Retry location" : charging ? "Retry charging search" : "Retry business search"}
          </button>
        </div> : message ? <span role="status">{message}</span>
          : !busy && !result?.capped && shops?.length === 0 && <span role="status">{charging ? "No charging stations listed nearby." : "No automotive businesses listed nearby."}</span>}
        {result?.capped && <span role="status">100-result OSM limit reached. Filters may omit sites.</span>}
        <div className="swiss-hits" key={salesByGap ? "gap:" + shopFilter : shopFilter}>
          {!salesByGap && dealerRows}
          <h2>Within 3 km · {charging ? "Charging stations" : filtered?.label ?? "Listed businesses"}{shops && ` (${nearbyPlaces.length})`}</h2>
          {filtered && filtered.key !== "repair" && nearbyPlaces.length > 0 &&
            <SalesCities places={nearbyPlaces} gaps={salesByGap} choose={choose} />}
          {salesByGap ? <>
            <span>Farthest from your sites · Straight-line distance</span>
            {salesByGap.map(({ place, nearest, metres }, index) => placeButton(place, index,
              `Nearest site: ${nearest} · ~${gapDistance(metres)}`))}
            {dealerRows}
          </> : nearbyPlaces.map((place, index) => placeButton(place, index))}
        </div>
        <div className="swiss-legend">
          <span>{charging ? "Station records, not sockets. Availability is not live."
            : dots ? "Blue: listed · Green: your sites · Red: selected"
              : "Site counts, not sales or footfall."}</span>
          <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener noreferrer">© OpenStreetMap contributors</a>
        </div>
      </>}
    </aside>
  </section>;
}
