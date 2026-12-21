function brandDisplayRank(brand: string): number {
  const upper = brand.toUpperCase();
  return upper.includes("OMODA") ? 0 : upper.includes("JAECOO") ? 1 : 2;
}

function firstModelNumber(value: string): number {
  const match = value.match(/\d+/);
  return match ? Number(match[0]) : Number.MAX_SAFE_INTEGER;
}

function powertrainDisplayRank(value: string): number {
  const upper = value.toUpperCase();
  return upper === "ICE" ? 0 : upper === "HEV" ? 1 : upper === "BEV" ? 2 : upper === "PHEV" || upper.includes("SHS") ? 3 : 9;
}

type BomVersionSku = {
  sourceFileName?: string | null;
  sourceSheetName?: string | null;
  sourceRowNumber?: number | null;
  colourTier?: string | null;
  fobByCountry?: Record<string, {
    status?: string | null;
    baseFobEur?: number | null;
    finalFobEur?: number | null;
    colourSurchargeEur?: number | null;
  }>;
};

// A display order within one model and powertrain, not an assigned equipment grade.
export function sortBomVersions<T extends BomVersionSku>(versions: ReadonlyMap<string, T[]>): [string, T[]][] {
  if (versions.size < 2) return [...versions];
  const sheets = new Set<string>();
  const entries = [...versions].map(([name, skus]) => {
    const prices = new Map<string, number>();
    let row = Number.MAX_SAFE_INTEGER;
    for (const sku of skus) {
      if (sku.sourceSheetName && sku.sourceRowNumber && sku.sourceRowNumber > 0) {
        sheets.add(JSON.stringify([sku.sourceFileName, sku.sourceSheetName]));
        row = Math.min(row, sku.sourceRowNumber);
      }
      for (const [country, fob] of Object.entries(sku.fobByCountry ?? {})) {
        if (!fob || fob.status === "conflict") continue;
        const fee = fob.colourSurchargeEur ?? (sku.colourTier === "single" ? 0 : null);
        const base = fob.baseFobEur ?? (fob.finalFobEur != null && fee != null ? fob.finalFobEur - fee : null);
        if (base != null && Number.isFinite(base) && base > 0 && base < (prices.get(country) ?? Infinity)) {
          prices.set(country, base);
        }
      }
    }
    return { name, skus, prices, row, score: 0, comparable: false };
  });
  // Each pair gets one majority vote across shared markets. Compute scores before
  // sorting: comparing different country subsets inside a comparator can cycle.
  for (const [i, a] of entries.entries()) {
    for (let j = 0; j < i; j++) {
      const b = entries[j];
      let votes = 0;
      for (const [country, price] of a.prices) {
        const other = b.prices.get(country);
        if (other == null) continue;
        a.comparable = true;
        b.comparable = true;
        votes += Math.sign(price - other);
      }
      a.score += Math.sign(votes);
      b.score -= Math.sign(votes);
    }
  }
  return entries.sort((a, b) =>
    Number(b.comparable) - Number(a.comparable) || a.score - b.score
    || (sheets.size === 1 ? a.row - b.row : 0)
    || a.name.localeCompare(b.name, "en", { numeric: true }) || a.name.localeCompare(b.name),
  ).map(({ name, skus }) => [name, skus]);
}

export function compareProductModels(
  brandA: string, modelA: string, ptA: string,
  brandB: string, modelB: string, ptB: string,
): number {
  return brandDisplayRank(brandA) - brandDisplayRank(brandB)
    || brandA.localeCompare(brandB)
    || firstModelNumber(modelA) - firstModelNumber(modelB)
    || powertrainDisplayRank(ptA) - powertrainDisplayRank(ptB)
    || ptA.localeCompare(ptB) || modelA.localeCompare(modelB);
}
