import { Popup, type ExpressionSpecification, type GeoJSONSource, type Map as StreetMap, type MapLayerMouseEvent } from "maplibre-gl";
import type { Point } from "./swissBusinesses";

export const pointModes = { dots: "Points", cluster: "Clusters", heat: "Heatmap", grid: "Grid" };
export type PointMode = keyof typeof pointModes;

type MapPoint = Point & { name: string; weight?: number };
type Style = { id: string; color: string; unit: string; numbers?: boolean; weighted?: boolean; secondary?: boolean };
type Cell = { members: number[]; ring: [number, number][] };

// Anchor to a fixed Swiss reference latitude. Width is approximate; panning never moves the bins.
export function siteGrid(points: Point[], metres: number): Cell[] {
  const dy = metres / 111320;
  const dx = dy / Math.cos(47 * Math.PI / 180);
  const cells = new Map<string, Cell>();
  points.forEach(({ lon, lat }, i) => {
    const x = Math.floor(lon / dx), y = Math.floor(lat / dy);
    const key = x + ":" + y;
    let cell = cells.get(key);
    if (!cell) {
      const w = x * dx, s = y * dy, e = (x + 1) * dx, n = (y + 1) * dy;
      cell = { members: [], ring: [[w, s], [e, s], [e, n], [w, n], [w, s]] };
      cells.set(key, cell);
    }
    cell.members.push(i);
  });
  return [...cells.values()];
}

export function pointTarget(view: StreetMap, event: MapLayerMouseEvent): string | undefined {
  const hits = view.queryRenderedFeatures(event.point).filter(f =>
    f.source.startsWith("swiss-") && /-(points|cells)$/.test(f.layer.id));
  return (hits.find(f => ["swiss-plan", "swiss-site"].includes(f.source)) ?? hits[0])?.layer.id;
}

export function drawSiteLayer<T extends MapPoint>(view: StreetMap, mode: PointMode, points: T[],
  metres: number, choose: ((place: T) => void) | undefined, style: Style): () => void {
  const { id, color, unit, weighted, secondary } = style;
  const source = "swiss-" + id;
  const max = points.reduce((n, p) => Math.max(n, p.weight ?? 1), 1);
  const weight = (i: number): number => points[i].weight ?? 1;
  const value: ExpressionSpecification = ["coalesce", ["get", "total"], ["get", "weight"], 1];
  const size: ExpressionSpecification = ["interpolate", ["linear"], ["sqrt", ["min", 1, ["/", value, max]]], 0, 3, 1, 17];
  const cells = mode === "grid" ? siteGrid(points, metres) : [];
  const features: GeoJSON.Feature[] = mode === "grid"
    ? cells.map(({ ring, members }, index) => ({
        type: "Feature", properties: { index, count: members.reduce((sum, i) => sum + weight(i), 0) }, geometry: { type: "Polygon", coordinates: [ring] },
      }))
    : points.map(({ lon, lat }, index) => ({
        type: "Feature", properties: { index, weight: weight(index), label: points[index].name }, geometry: { type: "Point", coordinates: [lon, lat] },
      }));
  view.addSource(source, { type: "geojson", data: { type: "FeatureCollection", features },
    cluster: mode === "cluster", clusterRadius: 47, clusterMaxZoom: 17,
    clusterProperties: { total: ["+", ["get", "weight"]] } });
  if (mode === "heat") {
    view.addLayer({ id: id + "-density", type: "heatmap", source, paint: {
      "heatmap-radius": ["interpolate", ["linear"], ["zoom"], 6, 15, 13, 38, 17, 60],
      "heatmap-weight": weighted ? ["sqrt", ["/", ["get", "weight"], max]] : 1,
      "heatmap-intensity": 0.7, "heatmap-opacity": 0.72,
      "heatmap-color": ["interpolate", ["linear"], ["heatmap-density"],
        0, "transparent", 0.38, color, 0.76, "#ffbe56", 1, "#c51f39"],
    } });
  }
  if (mode === "grid") {
    view.addLayer({ id: id + "-cells", type: "fill", source, paint: {
      "fill-color": color, "fill-outline-color": color,
      "fill-opacity": weighted ? ["interpolate", ["linear"], ["get", "count"], 0, 0.1, max, 0.68]
        : ["step", ["get", "count"], 0.16, 2, 0.3, 5, 0.48, 10, 0.68],
    } });
    view.addLayer({ id: id + "-grid-labels", type: "symbol", source,
      layout: {
        visibility: style.numbers ? "visible" : "none", "text-field": ["to-string", ["get", "count"]],
        "text-font": ["Noto Sans Bold"], "text-size": 16,
      },
      paint: { "text-color": "#102c48", "text-halo-color": "#fff", "text-halo-width": 2 },
    });
  } else {
    const radius: ExpressionSpecification = secondary ? ["case", ["has", "point_count"], 10, id === "population" ? 1.5 : 3] : ["step", ["coalesce", ["get", "point_count"], 1], 6, 2, 15, 10, 18, 50, 21, 100, 24];
    if (mode === "cluster") {
      view.addLayer({ id: id + "-rings", type: "circle", source, filter: ["has", "point_count"],
        paint: { "circle-radius": ["+", radius, 5], "circle-color": color, "circle-opacity": 0.18 } });
    }
    view.addLayer({ id: id + "-points", type: "circle", source, paint: {
      "circle-radius": mode === "heat" ? (choose ? 3 : 1) : weighted && mode === "dots" && !secondary ? size : radius,
      "circle-color": color,
      "circle-opacity": mode === "heat" && !choose ? 0 : secondary ? 0.62 : 0.9,
      "circle-stroke-color": "#fff", "circle-stroke-width": mode === "heat" || secondary ? 0 : 1,
    } });
  }
  if (mode === "cluster") {
    view.addLayer({ id: id + "-labels", type: "symbol", source, filter: ["has", "point_count"],
      layout: {
        visibility: secondary ? "none" : "visible",
        "text-field": ["number-format", value, { locale: "en-US", "max-fraction-digits": 0 }],
        "text-font": ["Noto Sans Bold"], "text-size": weighted ? 11 : 14,
      },
      paint: { "text-color": "#fff", "text-halo-color": color, "text-halo-width": 1 },
    });
  }

  const target = mode === "grid" ? id + "-cells" : id + "-points";
  let popup: Popup | undefined;
  let live = true;
  const click = (event: MapLayerMouseEvent): void => {
    popup?.remove();
    const hit = event.features?.[0];
    if (!hit || event.originalEvent.detail > 1 || pointTarget(view, event) !== target) return;
    const { index, cluster_id: clusterId } = hit.properties;
    if (typeof clusterId === "number" && hit.geometry.type === "Point") {
      const [lon, lat] = hit.geometry.coordinates;
      const zoomTo = (zoom: number): void => {
        if (live) view.easeTo({ center: [lon, lat], zoom: Math.min(19, zoom), duration: 320 });
      };
      void view.getSource<GeoJSONSource>(source)?.getClusterExpansionZoom(clusterId)
        .then(zoomTo, () => zoomTo(view.getZoom() + 1));
      return;
    }
    if (typeof index !== "number") return;
    const indices = mode === "grid" ? cells[index].members : [index];
    if (!choose) {
      const total = indices.reduce((sum, i) => sum + weight(i), 0);
      popup = new Popup().setLngLat(event.lngLat)
        .setText((indices.length === 1 ? points[indices[0]].name + " · " : "") + total.toLocaleString("en-US") + " " + unit).addTo(view);
      return;
    }
    if (indices.length === 1) { choose(points[indices[0]]); return; }
    const list = document.createElement("div");
    list.className = "swiss-cell-hits";
    const title = document.createElement("strong");
    title.textContent = unit + " in cell · " + indices.length;
    list.append(title);
    for (const i of indices) {
      const row = document.createElement("button");
      row.type = "button";
      row.textContent = points[i].name;
      row.onclick = () => { popup?.remove(); choose(points[i]); };
      list.append(row);
    }
    popup = new Popup({ maxWidth: "260px" }).setLngLat(event.lngLat).setDOMContent(list).addTo(view);
  };
  view.on("click", target, click);
  return () => {
    live = false;
    popup?.remove();
    view.off("click", target, click);
    if (!view.getSource(source)) return;
    if (mode === "grid") view.removeLayer(id + "-grid-labels");
    if (mode === "cluster") {
      view.removeLayer(id + "-labels");
      view.removeLayer(id + "-rings");
    }
    view.removeLayer(target);
    if (mode === "heat") view.removeLayer(id + "-density");
    view.removeSource(source);
  };
}
