import type { OrderGeniusGridRow } from "../components/OrderGeniusGrid";

export function getOrderGeniusRowId(row: OrderGeniusGridRow): string {
  return [
    row._countryCode || "",
    row.materialCode,
    row.__groupKey || "",
    row.lifecycleStatus || "active",
    row.version || "",
    row.colour || "",
    row.interiorColorName || "",
  ].join("|");
}
