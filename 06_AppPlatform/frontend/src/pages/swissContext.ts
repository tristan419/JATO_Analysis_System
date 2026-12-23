import { Popup, type Map as StreetMap, type MapLayerMouseEvent } from "maplibre-gl";
import weights from "../assets/swiss-canton-weights-2025.json";
import charging from "../assets/swiss-charging.json";
import retail from "../assets/swiss-retail.json";

export const samples = { charging, retail };
export type ContextKey = "population" | "charging" | "retail";
type Entry = { code: string; position: [number, number]; label: string; weight: number };

function sample(rows: (string | number)[][], prefix = ""): Entry[] {
  return rows.map(([x, y, title, code]) => ({
    position: [Number(x), Number(y)], code: String(code), weight: 1,
    label: typeof title === "string" ? prefix + title : "Public charging location",
  }));
}

export const malls = sample(retail.points);
export const districts = sample(retail.districts, "Retail area · ");
export const contextPoints: Record<ContextKey, Entry[]> = {
  population: Object.entries(weights).flatMap(([code, cells]) => cells.map(([x, y, weight]): Entry =>
    ({ code, position: [x, y], label: "", weight }))),
  charging: sample(charging.points),
  retail: [...malls, ...districts],
};

// Draw under dealer pins, above canton fills; no DOM marker per POI.
export function drawContext(view: StreetMap, key: ContextKey, region?: string): () => void {
  const source = "ch-" + key;
  const features: GeoJSON.Feature<GeoJSON.Point>[] = contextPoints[key]
    .filter(p => !region || p.code === region).map(({ code, position, weight, label }) => ({
      type: "Feature", properties: { code, weight, label }, geometry: { type: "Point", coordinates: position },
    }));
  view.addSource(source, { type: "geojson", data: { type: "FeatureCollection", features } });
  const before = view.getStyle().layers.find(l => l.type === "symbol" || l.id.startsWith("site-"))?.id;
  if (key === "population") {
    view.addLayer({ id: source, source, type: "heatmap", paint: {
      "heatmap-weight": ["interpolate", ["linear"], ["get", "weight"], 0, 0, 1000, 0.16, 12000, 1],
      "heatmap-radius": ["interpolate", ["linear"], ["zoom"], 6, 7, 10, 21, 14, 75],
      "heatmap-opacity": 0.64,
      "heatmap-color": ["interpolate", ["linear"], ["heatmap-density"],
        0, "rgba(255,230,144,0)", 0.25, "#ffe690", 0.6, "#ffac3b", 1, "#e75616"],
    } }, before);
  } else {
    view.addLayer({ id: source, type: "circle", source, paint: {
      "circle-radius": ["interpolate", ["linear"], ["zoom"], 6, key === "retail" ? 3 : 1.7, 12, 6],
      "circle-color": key === "retail" ? "#9e3489" : "#008557", "circle-opacity": 0.85,
      "circle-stroke-color": "#fff", "circle-stroke-width": 0.7,
    } }, before);
  }
  let popup: Popup | undefined;
  const leave = (): void => { popup?.remove(); popup = undefined; };
  const hover = (event: MapLayerMouseEvent): void => {
    const hit = event.features?.[0];
    if (hit?.geometry.type !== "Point") return;
    const [x, y] = hit.geometry.coordinates;
    popup ??= new Popup({ closeButton: false, focusAfterOpen: false, offset: 9 });
    popup.setLngLat([x, y]).setText(hit.properties.code + " · " + hit.properties.label).addTo(view);
  };
  if (key !== "population") {
    view.on("mouseenter", source, hover);
    view.on("mouseleave", source, leave);
  }
  return () => {
    leave();
    view.off("mouseenter", source, hover);
    view.off("mouseleave", source, leave);
    view.removeLayer(source);
    view.removeSource(source);
  };
}
