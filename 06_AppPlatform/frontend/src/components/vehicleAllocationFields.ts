import type { PiVehicleUnit } from "../types/orderGeniusVehicle";

export type VehicleColumnKey = keyof PiVehicleUnit | "config" | "cocPdf" | `custom:${string}`;
// The persisted label also identifies existing transfer columns.
export const TRANSFER_LABEL = "Transfer route / 调拨路径";
export function vehicleColumnLabel(label: string): string {
  return label === TRANSFER_LABEL ? "Transfer route" : label;
}
export type VehicleTextField = "vin" | "engineId" | "logisticsNo" | "physicalCountryCode" | "productionDate" | "etd" | "eta" | "actualDepartureDate" | "actualArrivalDate" | "readyForPickupDate" | "shipName" | "dealerCode" | "dealerName" | "customerRef" | "remark";
export interface VehicleColumn {
  key: VehicleColumnKey;
  label: string;
  optional?: boolean;
  kind?: "date" | "number" | "values";
  editOrder?: number;
}
// The actual allocation fields, shared by table, filters, editor and export labels.
export const VEHICLE_COLUMNS: VehicleColumn[] = [
  { key: "carCode", label: "Car Code" }, { key: "vin", label: "VIN", editOrder: 0 },
  { key: "engineId", label: "Engine ID", optional: true, editOrder: 0.5 },
  { key: "logisticsNo", label: "Logistics No", editOrder: 0.6 },
  { key: "piCode", label: "PI" }, { key: "shipmentBatchCode", label: "Shipment batch" }, { key: "countryCode", label: "Country", kind: "values" },
  { key: "materialCode", label: "Material" }, { key: "config", label: "Config" },
  { key: "exteriorColorName", label: "Exterior", kind: "values" },
  { key: "interiorColorName", label: "Interior", kind: "values" },
  { key: "fobEur", label: "FOB (EUR)", kind: "number" },
  { key: "freightEur", label: "Freight (EUR)", optional: true, kind: "number" },
  { key: "insuranceEur", label: "Insurance (EUR)", optional: true, kind: "number" },
  { key: "cocPdf", label: "COC PDF", optional: true, kind: "values" },
  { key: "allocationStatus", label: "Allocation", kind: "values" },
  { key: "logisticsStatus", label: "Logistics", kind: "values" },
  { key: "physicalCountryCode", label: "Physical country", kind: "values", editOrder: 0.7 },
  { key: "customsStatus", label: "Customs", kind: "values" },
  { key: "shipName", label: "Ship", editOrder: 8 },
  { key: "eta", label: "ETA", kind: "date", editOrder: 3 },
  { key: "readyForPickupDate", label: "Ready for pickup", kind: "date", editOrder: 6 },
  { key: "productionDate", label: "Production", optional: true, kind: "date", editOrder: 1 },
  { key: "etd", label: "ETD", optional: true, kind: "date", editOrder: 2 },
  { key: "actualDepartureDate", label: "Actual departure", optional: true, kind: "date", editOrder: 4 },
  { key: "actualArrivalDate", label: "Actual arrival", optional: true, kind: "date", editOrder: 5 },
  { key: "dealerCode", label: "Dealer code", optional: true, editOrder: 9 },
  { key: "dealerName", label: "Dealer name", optional: true, editOrder: 10 },
  { key: "customerRef", label: "Customer ref", optional: true, editOrder: 11 },
  { key: "remark", label: "Note", optional: true, editOrder: 12 },
];
export const COLUMN_GROUPS = [
  { label: "Identity", keys: ["carCode", "vin", "engineId", "logisticsNo", "piCode", "shipmentBatchCode", "countryCode", "materialCode", "config", "exteriorColorName", "interiorColorName"] },
  { label: "Price & documents", keys: ["fobEur", "freightEur", "insuranceEur", "cocPdf", "remark"] },
  { label: "Status & dates", keys: ["allocationStatus", "logisticsStatus", "physicalCountryCode", "customsStatus", "shipName", "eta", "readyForPickupDate", "productionDate", "etd", "actualDepartureDate", "actualArrivalDate", "dealerCode", "dealerName", "customerRef"] },
];
export const VEHICLE_TEXT_FIELDS = VEHICLE_COLUMNS.filter((column): column is VehicleColumn & { key: VehicleTextField; editOrder: number } => column.editOrder !== undefined)
  .sort((a, b) => a.editOrder - b.editOrder);
const SEARCH_KEYS: Array<keyof PiVehicleUnit> = ["brand", "bom", "modelName", "version", "powertrain", "orderMonth", "exteriorColorCode", "officialPiNo", "piLineCode",
  ...VEHICLE_COLUMNS.filter((column): column is VehicleColumn & { key: keyof PiVehicleUnit } => column.key !== "config" && column.key !== "cocPdf" && column.kind !== "number" && column.kind !== "date").map((column) => column.key)];
export function matchesVehicleText(vehicle: PiVehicleUnit, query: string, statusLabels: Record<string, string> = {}): boolean {
  const fields = SEARCH_KEYS.map((key) => compactVehicleSearch(String(vehicle[key] ?? "")));
  fields.push(...[vehicle.allocationStatus, vehicle.logisticsStatus].map((key) => compactVehicleSearch(statusLabels[key] ?? "")));
  return query.split(/[,;，；\n\r]+/).filter((group) => group.trim()).some((group) =>
    group.trim().split(/\s+/).every((term) => fields.some((field) => field.includes(compactVehicleSearch(term)))));
}

function compactVehicleSearch(value: string): string { return value.toUpperCase().replace(/[-_/\s]/g, ""); }

export function parseVehicleSearch(value: string, allowLogistics = false): { vins: string[] | null; duplicates: number; invalid: string[]; error: string } {
  const entries = value.toUpperCase().split(/[\s,;，；]+/).filter(Boolean);
  const batch = entries.some((entry) => /^[A-Z0-9]{17}$/.test(entry));
  if (!batch) return { vins: null, duplicates: 0, invalid: [], error: "" };
  const unique = [...new Set(entries)];
  const vins = unique.filter((entry) => /^[A-HJ-NPR-Z0-9]{17}$/.test(entry));
  return { vins,
    duplicates: entries.length - unique.length, invalid: unique.filter((entry) => !/^[A-HJ-NPR-Z0-9]{17}$/.test(entry)),
    error: unique.length > 1000 ? "Use at most 1,000 IDs" : !vins.length && !allowLogistics ? "No valid VIN" : "" };
}
