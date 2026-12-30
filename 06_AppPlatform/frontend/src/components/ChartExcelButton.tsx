import { useState, type ReactElement } from "react";
import { requestBlob } from "../api/core";
import { downloadBlob } from "../utils/download";
import { LoadingActionButton } from "./LoadingActionButton";

interface ChartSheet {
  headers: string[];
  rows: Array<Array<string | number | null>>;
  percentages?: boolean;
}

export interface ChartTable extends ChartSheet {
  breakdown?: ChartSheet;
}

export interface SeriesColumn {
  name: string;
  labels: string[];
  values: Array<number | null>;
}

// Align by category, not by position: markets can be ranked differently per model.
export function chartMatrix(category: string, labels: string[], series: SeriesColumn[]): ChartTable {
  const columns = series.map(col => new Map(col.labels.map((label, i) => [label, col.values[i]])));
  return {
    headers: [category, ...series.map(col => col.name)],
    rows: labels.map(label => [label, ...columns.map(column => column.get(label) ?? null)]),
  };
}

interface Props {
  filename: string;
  table: () => ChartTable;
  disabled?: boolean;
}

export function ChartExcelButton({ filename, table, disabled }: Props): ReactElement {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  async function onExport(): Promise<void> {
    setBusy(true);
    setError("");
    try {
      const data = table();
      if (!data.rows.length || data.headers.length < 2) throw new Error("No visible data to export.");
      const blob = await requestBlob("/analysis/chart-xlsx", {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(data),
      });
      downloadBlob(blob, "OJEUR-" + filename + ".xlsx");
    } catch (e) {
      setError(e instanceof Error ? e.message : "Excel export failed.");
    } finally {
      setBusy(false);
    }
  }
  return <>
    <LoadingActionButton variant="secondary" size="sm" onClick={onExport} disabled={disabled}
      loading={busy} loadingLabel="Exporting…" title="Download visible data for Excel / WPS">Excel ↓</LoadingActionButton>
    {error && <small role="alert">{error}</small>}
  </>;
}
