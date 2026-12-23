import type { ConfigCell } from "../../types/materialAssets";
export function errorMessage(error: unknown): string { return error instanceof Error ? error.message : String(error); }
export function formatBytes(value: number): string {
  const [unit, divisor]: [string, number] = value >= 1e9 ? ["GB", 1e9] : value >= 1e6 ? ["MB", 1e6] : value >= 1e3 ? ["KB", 1e3] : ["B", 1];
  return `${(value / divisor).toFixed(divisor === 1 ? 0 : 1)} ${unit}`;
}
export function configurationValue(cell: ConfigCell | null): string {
  if (!cell) return "Not recorded";
  if (!cell.raw_value?.trim()) return "Not filled";
  const equipment = ["STANDARD", "OPTIONAL", "NOT_AVAILABLE", "NOT_APPLICABLE"].includes(cell.availability ?? "");
  const unit = !equipment && cell.unit && !cell.raw_value.toLowerCase().endsWith(cell.unit.toLowerCase()) ? ` ${cell.unit}` : "";
  return cell.raw_value + unit;
}
