import snapshot from "../assets/swiss-sales-network.json";

type Listing = { make: string; name: string; lat: number; lon: number; softLaunch?: boolean; url?: string; matched?: boolean };
const addresses: { address: string; canton: string; listings: Listing[] }[] = snapshot.addresses;

export function isMatched(row: Listing): boolean {
  return !row.softLaunch && row.matched !== false;
}

function brandsFor(matchedOnly: boolean) {
  return snapshot.brands.map(brand => {
    const sites: Record<string, number> = {};
    for (const site of addresses) {
      if (site.listings.some(row => row.make === brand.make && (!matchedOnly || isMatched(row)))) sites[site.canton] = (sites[site.canton] ?? 0) + 1;
    }
    const softLaunches = addresses.filter(site => site.listings.some(row => row.make === brand.make && row.softLaunch)).length;
    return { ...brand, sites, softLaunches, residents20km: matchedOnly ? brand.matchedResidents20km ?? brand.residents20km : brand.residents20km };
  });
}

export const network = { ...snapshot, addresses, brands: brandsFor(false), matchedBrands: brandsFor(true) };

const labels = new Map(network.brands.map(brand => [brand.make, brand.name]));

export function salesSites(makes: string[] | undefined, region: string | undefined, term: string, sharedOnly: boolean, matchedOnly = false) {
  const query = term.trim().toLowerCase();
  return network.addresses.flatMap(({ address, canton, listings: all }) => {
    if (region && canton !== region) return [];
    const listings = matchedOnly ? all.filter(isMatched) : all;
    const rows = makes?.length ? listings.filter(row => makes.includes(row.make)) : listings;
    const shared = (makes && makes.length > 1 ? rows : listings).length > 1;
    if (!rows.length || (sharedOnly && !shared)) return [];
    const matches = rows.filter(row => (row.name + " " + address).toLowerCase().includes(query));
    if (!matches.length) return [];
    const { lat, lon, name } = matches[0];
    const multiplePins = listings.some(row => row.lat !== lat || row.lon !== lon);
    const brand = listings.map(row => labels.get(row.make)).join(" · ");
    return [{ address, canton, name, lat, lon, brand, listings, shared, multiplePins, points: rows.length }];
  });
}
