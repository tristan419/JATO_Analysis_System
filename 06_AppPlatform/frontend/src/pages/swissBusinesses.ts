export type Point = { lat: number; lon: number };
export type Business = Point & {
  name: string; address: string; phone?: string; website?: string; source?: string;
  brand?: string; service?: string;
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

export async function nearby(point: Point, signal: AbortSignal): Promise<Business[]> {
  const query = `[out:json][timeout:12];nwr(around:3000,${point.lat.toFixed(4)},${point.lon.toFixed(4)})["shop"~"^(car|car_repair)$"]["name"];out center 100;`;
  const res = await fetch("https://overpass.osm.ch/api/interpreter?" + new URLSearchParams({ data: query }), { signal });
  if (!res.ok) throw new Error("OSM");
  const data: { elements: Shop[]; remark?: string } = await res.json();
  if (data.remark) throw new Error("OSM");
  return data.elements.flatMap(shop => {
    const { lat, lon } = shop.center ?? shop;
    const t = shop.tags;
    if (!t?.name || lat == null || lon == null || !Number.isFinite(lat) || !Number.isFinite(lon)) return [];
    const street = [t["addr:street"], t["addr:housenumber"]].filter(Boolean).join(" ");
    const city = [t["addr:postcode"], t["addr:city"]].filter(Boolean).join(" ");
    const website = t.website || t["contact:website"];
    return [{ lat, lon, name: t.name, address: t["addr:full"] || [street, city].filter(Boolean).join(", "),
      brand: t.brand, service: t.shop === "car" ? "汽车销售" : t.shop === "car_repair" ? "汽车维修" : undefined,
      phone: t.phone || t["contact:phone"], website: /^https?:\/\//i.test(website) ? website : undefined,
      source: `https://www.openstreetmap.org/${shop.type}/${shop.id}` }];
  });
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
    const metres = Math.hypot(y - lat, (x - lon) * Math.cos(lat * Math.PI / 180)) * 111320;
    if (metres < nearest && properties.stn_label) {
      nearest = metres;
      street = [properties.stn_label, properties.zip_label].filter(Boolean).join(", ");
    }
  }
  return street;
}
