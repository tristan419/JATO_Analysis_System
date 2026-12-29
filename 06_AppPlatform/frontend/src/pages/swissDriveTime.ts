import type { Point } from "./swissBusinesses";

// Swiss ARE, NPVM 2023, car travel times (TTC_PW), CC BY 4.0:
// https://doi.org/10.5281/zenodo.15755932. Zone centres in lookup/NO order.
// Gzip: uint32 LE size, float32 LE lon/lat, then TTC_PW transposed to
// destination rows. Two origins per byte, low nibble first. Each code is
// the first inclusive limit below that covers the trip, or 4 if over 45.
export const driveLimits = [15, 20, 30, 45] as const;
export type Minutes = typeof driveLimits[number];
export type DriveTime = (sites: Point[], minutes: Minutes) => (cell: number[]) => number;
export type ReachMethod = "weighted" | "radius" | { drive: DriveTime; minutes: Minutes };

export function readDriveTime(buffer: ArrayBuffer): DriveTime {
  const size = new DataView(buffer).getUint32(0, true);
  const stride = Math.ceil(size / 2);
  if (!size || buffer.byteLength !== 4 + size * (8 + stride)) throw new Error("Invalid travel matrix");
  const centres = new Float32Array(buffer, 4, size * 2);
  const bands = new Uint8Array(buffer, 4 + size * 8);
  const origins = new WeakMap<number[], number>();
  // Latitude distance alone is a lower bound. Search outwards from the
  // insertion point, retaining the original matrix order for exact ties.
  const byLatitude = Array.from({ length: size }, (_, i) => i)
    .sort((a, b) => centres[2 * a + 1] - centres[2 * b + 1]);
  function closest(lon: number, lat: number): number {
    const scale = Math.cos(lat * Math.PI / 180);
    let lo = 0, hi = size;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (centres[2 * byLatitude[mid] + 1] < lat) lo = mid + 1;
      else hi = mid;
    }
    let best = Infinity, zone = 0;
    for (const step of [1, -1]) {
      for (let j = step === 1 ? lo : lo - 1; j >= 0 && j < size; j += step) {
        const i = byLatitude[j];
        const dy = centres[i * 2 + 1] - lat;
        if (dy * dy > best) break;
        const dx = (centres[i * 2] - lon) * scale;
        const d = dx * dx + dy * dy;
        if (d < best || (d === best && i < zone)) { best = d; zone = i; }
      }
    }
    return zone;
  }
  return (sites, minutes) => {
    const offsets = sites.map(site => closest(site.lon, site.lat) * stride);
    const limit = driveLimits.indexOf(minutes);
    return cell => {
      let i = origins.get(cell);
      if (i === undefined) {
        i = closest(cell[0], cell[1]);
        origins.set(cell, i);
      }
      for (const offset of offsets) {
        if (((bands[offset + (i >> 1)] >> ((i % 2) * 4)) & 15) <= limit) return 1;
      }
      return 0;
    };
  };
}

export async function loadDriveTime(): Promise<DriveTime> {
  const response = await fetch(new URL("../assets/swiss-npvm-2023.bin", import.meta.url));
  if (!response.ok || !response.body) throw new Error("Travel matrix unavailable");
  const data = response.body.pipeThrough(new DecompressionStream("gzip"));
  return readDriveTime(await new Response(data).arrayBuffer());
}
