export type Point = { lat: number; lon: number };
export type Business = Point & {
  name: string; address: string; city?: string; phone?: string; website?: string; source?: string;
  brand?: string; service?: string; charging?: boolean; distanceM?: number; access?: string;
  accessConditional?: string; maxSocketKw?: number;
};

// Public municipal listing, not a claim of O&J affiliation. Coordinates: swisstopo address 101169333.
export const develier: Business = {
  name: "Thal-Garage Develier SA", address: "Route de Delémont 63, 2802 Develier",
  lat: 47.360916, lon: 7.307206, phone: "+41 32 423 24 24",
  source: "https://www.develier.ch/fr/Vivre/Commerces-et-entreprises-2/Thal-garage-Develier-SA.html",
};

type Shop = {
  type: string; id: number; tags: Record<string, string>;
  lat?: number; lon?: number; center?: Point;
};

export function distanceM({ lat, lon }: Point, y: number, x: number): number {
  return Math.hypot(y - lat, (x - lon) * Math.cos(lat * Math.PI / 180)) * 111320;
}

export const nearbyRadiusM = 3000;

export function nearbyBoundary(point: Point): [number, number][] {
  const { lat, lon } = point;
  const dx = nearbyRadiusM / distanceM(point, lat, lon + 1);
  const dy = nearbyRadiusM / distanceM(point, lat + 1, lon);
  return Array.from({ length: 65 }, (_, i) => {
    const angle = (i % 64) * Math.PI / 32;
    return [lon + dx * Math.cos(angle), lat + dy * Math.sin(angle)];
  });
}

// OSM socket:*:output is per connector. Station totals and socket counts are not connector power.
function maxSocketKw(tags: Record<string, string>): number | undefined {
  let highest = 0;
  for (const [key, value] of Object.entries(tags)) {
    if (!/^socket:[^:]+:output$/.test(key)) continue;
    for (const output of value.split(";")) {
      const match = /^(\d+(?:\.\d+)?)\s*(W|kW|MW)$/.exec(output.trim());
      if (!match) continue;
      const kw = Number(match[1]) * (match[2] === "MW" ? 1000 : match[2] === "W" ? 0.001 : 1);
      if (Number.isFinite(kw)) highest = Math.max(highest, kw);
    }
  }
  return highest || undefined;
}

export type NearbyResult = { places: Business[]; capped: boolean };
export async function nearby(point: Point, signal: AbortSignal, charging = false): Promise<NearbyResult> {
  const filter = charging ? '["amenity"="charging_station"]["access"!~"^(private|no)$"]' : '["shop"~"^(car|car_repair)$"]["name"]';
  const query = `[out:json][timeout:12];nwr(around:${nearbyRadiusM},${point.lat.toFixed(4)},${point.lon.toFixed(4)})${filter};out center 100;`;
  const res = await fetch("https://overpass.osm.ch/api/interpreter?" + new URLSearchParams({ data: query }), { signal });
  if (!res.ok) throw new Error("OSM");
  const data: { elements: Shop[]; remark?: string } = await res.json();
  if (data.remark) throw new Error("OSM");
  const places = data.elements.flatMap(shop => {
    const { lat, lon } = shop.center ?? shop;
    const t = shop.tags;
    if (!t || lat == null || lon == null || !Number.isFinite(lat) || !Number.isFinite(lon)) return [];
    const vehicle = t.motorcar || t.motor_vehicle || t.vehicle;
    // Vehicle compatibility alone cannot establish public access or lift a customer restriction.
    const access = charging && vehicle && vehicle !== "yes" ? vehicle : t.access;
    if (charging && (t.amenity !== "charging_station" || t.access === "private" || t.access === "no"
      || access === "no" || access === "private")) return [];
    const name = t.name || (charging && (t.operator || t.brand || "Unnamed charging station"));
    if (!name) return [];
    const street = [t["addr:street"], t["addr:housenumber"]].filter(Boolean).join(" ");
    const city = [t["addr:postcode"], t["addr:city"]].filter(Boolean).join(" ");
    const website = t.website || t["contact:website"];
    return [{ lat, lon, name, city: t["addr:city"]?.trim(), address: t["addr:full"] || [street, city].filter(Boolean).join(", "),
      charging, distanceM: distanceM(point, lat, lon), access,
      accessConditional: t["motorcar:conditional"] || t["motor_vehicle:conditional"] || t["vehicle:conditional"] || t["access:conditional"],
      maxSocketKw: charging ? maxSocketKw(t) : undefined,
      brand: t.brand, service: charging ? "Charging station" : t.shop === "car" ? "Sales" : t.shop === "car_repair" ? "Repairs" : undefined,
      phone: t.phone || t["contact:phone"], website: /^https?:\/\//i.test(website) ? website : undefined,
      source: `https://www.openstreetmap.org/${shop.type}/${shop.id}` }];
  });
  if (charging) places.sort((a, b) => a.distanceM - b.distanceM);
  return { places, capped: data.elements.length >= 100 };
}

export async function locate(text: string, signal: AbortSignal): Promise<Point | undefined> {
  const params = new URLSearchParams({ searchText: text, type: "locations", origins: "address,zipcode,gg25,gazetteer", sr: "4326", limit: "1" });
  const res = await fetch("https://api3.geo.admin.ch/rest/services/api/SearchServer?" + params, { signal });
  if (!res.ok) throw new Error("swisstopo");
  const data: { results: { attrs: Point }[] } = await res.json();
  const hit = data.results[0]?.attrs;
  return hit && { lat: hit.lat, lon: hit.lon };
}

// Only a street hint: a nearby building is not proof of a shop's exact address.
export async function nearbyStreet({ lat, lon }: Point, signal: AbortSignal): Promise<string> {
  const params = new URLSearchParams({
    geometry: `${lon},${lat}`, geometryType: "esriGeometryPoint", geometryFormat: "geojson", sr: "4326",
    layers: "all:ch.swisstopo.amtliches-gebaeudeadressverzeichnis",
    mapExtent: `${lon - 0.005},${lat - 0.005},${lon + 0.005},${lat + 0.005}`,
    imageDisplay: "1000,1000,96", tolerance: "45",
  });
  const res = await fetch("https://api3.geo.admin.ch/rest/services/ech/MapServer/identify?" + params, { signal });
  if (!res.ok) return "";
  const data: { results: {
    geometry: { coordinates: [number, number] }; properties: { stn_label?: string; zip_label?: string };
  }[] } = await res.json();
  let nearest = 35;
  let street = "";
  for (const { geometry, properties } of data.results) {
    const [x, y] = geometry.coordinates;
    const metres = distanceM({ lat, lon }, y, x);
    if (metres < nearest && properties.stn_label) {
      nearest = metres;
      street = [properties.stn_label, properties.zip_label].filter(Boolean).join(", ");
    }
  }
  return street;
}
