import { Popup, type ExpressionSpecification, type GeoJSONSource, type Map as StreetMap, type MapLayerMouseEvent } from "maplibre-gl";
import type { Business, Point } from "./swissBusinesses";

export const pointModes = { dots: "Points", cluster: "Clusters", heat: "Heatmap", grid: "Grid" };
export type PointMode = keyof typeof pointModes;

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

export function drawSiteLayer(view: StreetMap, mode: PointMode, points: Business[],
  metres: number, choose: (place: Business) => void): () => void {
  const source = "swiss-sites";
  const cells = mode === "grid" ? siteGrid(points, metres) : [];
  const features: GeoJSON.Feature[] = mode === "grid"
    ? cells.map(({ ring, members }, index) => ({
        type: "Feature", properties: { index, count: members.length }, geometry: { type: "Polygon", coordinates: [ring] },
      }))
    : points.map(({ lon, lat }, index) => ({
        type: "Feature", properties: { index }, geometry: { type: "Point", coordinates: [lon, lat] },
      }));
  view.addSource(source, { type: "geojson", data: { type: "FeatureCollection", features },
    cluster: mode === "cluster", clusterRadius: 47, clusterMaxZoom: 17 });
  if (mode === "heat") {
    view.addLayer({ id: "site-density", type: "heatmap", source, paint: {
      "heatmap-radius": ["interpolate", ["linear"], ["zoom"], 6, 15, 13, 38, 17, 60],
      "heatmap-intensity": 0.7, "heatmap-opacity": 0.83,
      "heatmap-color": ["interpolate", ["linear"], ["heatmap-density"],
        0, "rgba(27,86,188,0)", 0.15, "#2477d4", 0.37, "#00b598", 0.63, "#ffe275", 0.82, "#ff913a", 1, "#cc2840"],
    } });
  }
  if (mode === "grid") {
    view.addLayer({ id: "site-cells", type: "fill", source, paint: {
      "fill-color": ["step", ["get", "count"], "#8bc6ee", 2, "#3c98dc", 5, "#1664b5", 10, "#123e88"],
      "fill-opacity": 0.64, "fill-outline-color": "#104688",
    } });
    view.addLayer({ id: "site-grid-labels", type: "symbol", source,
      layout: {
        visibility: "none", "text-field": ["to-string", ["get", "count"]],
        "text-font": ["Noto Sans Bold"], "text-size": 16,
      },
      paint: { "text-color": "#102c48", "text-halo-color": "#fff", "text-halo-width": 2 },
    });
  } else {
    const radius: ExpressionSpecification = ["step", ["coalesce", ["get", "point_count"], 1], 6, 2, 15, 10, 18, 50, 21, 100, 24];
    if (mode === "cluster") {
      view.addLayer({ id: "site-rings", type: "circle", source, filter: ["has", "point_count"],
        paint: { "circle-radius": ["+", radius, 5], "circle-color": "#0d4479", "circle-opacity": 0.18 } });
    }
    view.addLayer({ id: "site-points", type: "circle", source, paint: {
      "circle-radius": mode === "heat" ? 4 : radius,
      "circle-color": ["step", ["coalesce", ["get", "point_count"], 1], "#1686ae", 2, "#0b716f", 5, "#1657a4", 10, "#142f58"],
      "circle-stroke-color": "#fff", "circle-stroke-width": 1.8,
    } });
  }
  if (mode === "cluster") {
    view.addLayer({ id: "site-labels", type: "symbol", source, filter: ["has", "point_count"],
      layout: {
        "text-field": ["to-string", ["get", "point_count"]],
        "text-font": ["Noto Sans Bold"], "text-size": 16, "text-allow-overlap": true,
      },
      paint: { "text-color": "#fff" },
    });
  }

  const target = mode === "grid" ? "site-cells" : "site-points";
  let popup: Popup | undefined;
  let live = true;
  const click = (event: MapLayerMouseEvent): void => {
    popup?.remove();
    const hit = event.features?.[0];
    if (!hit) return;
    const { index, cluster_id: id } = hit.properties;
    if (typeof id === "number" && hit.geometry.type === "Point") {
      const [lon, lat] = hit.geometry.coordinates;
      const zoomTo = (zoom: number): void => {
        if (live) view.easeTo({ center: [lon, lat], zoom: Math.min(19, zoom), duration: 320 });
      };
      void view.getSource<GeoJSONSource>(source)?.getClusterExpansionZoom(id)
        .then(zoomTo, () => zoomTo(view.getZoom() + 1));
      return;
    }
    if (typeof index !== "number") return;
    const indices = mode === "grid" ? cells[index].members : [index];
    if (indices.length === 1) { choose(points[indices[0]]); return; }
    const list = document.createElement("div");
    list.className = "swiss-cell-hits";
    const title = document.createElement("strong");
    title.textContent = "Sites in cell · " + indices.length;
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
    if (mode === "grid") view.removeLayer("site-grid-labels");
    if (mode === "cluster") {
      view.removeLayer("site-labels");
      view.removeLayer("site-rings");
    }
    view.removeLayer(target);
    if (mode === "heat") view.removeLayer("site-density");
    view.removeSource(source);
  };
}
