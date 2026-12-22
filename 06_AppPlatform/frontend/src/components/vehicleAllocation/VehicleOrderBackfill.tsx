import { useState } from "react";
import { api } from "../../api/client";
import type { VehicleBackfillConfirmation, VehicleBackfillPreview, VehicleImportResult } from "../../types/orderGeniusVehicle";

const checks: [VehicleBackfillConfirmation, string][] = [
  ["confirmHistorical", "Restore this order only; materials stay Historical / 仅补录本单，不重新启用物料"],
  ["confirmHistoricalSurcharge", "Review colour surcharge differences or missing history / 已核对颜色加价差异或历史缺失"],
  ["confirmUndatedDefaultFob", "Use the displayed undated default FOB / 使用上表所示的无日期基准价"],
];

interface Props {
  countries: string[];
  busy: boolean;
  onBusy: (busy: boolean) => void;
  onApplied: (result: VehicleImportResult) => void;
}

export function VehicleOrderBackfill({ countries, busy, onBusy, onApplied }: Props) {
  const [country, setCountry] = useState("");
  const [orderDate, setOrderDate] = useState("");
  const [file, setFile] = useState<File | null>(null);
  const [workbook, setWorkbook] = useState<Pick<VehicleBackfillPreview, "sheets" | "voyages" | "unmatchedOverview"> | null>(null);
  const [sheet, setSheet] = useState("");
  const [preview, setPreview] = useState<VehicleBackfillPreview | null>(null);
  const [error, setError] = useState("");
  const [confirmed, setConfirmed] = useState<Partial<Record<VehicleBackfillConfirmation, boolean>>>({});
  const required = checks.filter(([key]) => preview?.requiredConfirmations?.[key]?.length);
  const needsReview = required.some(([key]) => !confirmed[key]);
  const chooseVoyage = (workbook?.sheets.length ?? 0) > 1;
  const needsDate = Boolean(workbook && (!orderDate || (chooseVoyage && !sheet)));

  function resetPreview(): void {
    setPreview(null);
    setConfirmed({});
    setError("");
  }

  async function reviewOrApply() {
    if (busy || !file || !country || needsDate || needsReview) return;
    onBusy(true);
    setError("");
    try {
      if (preview?.importId) {
        const result = required.length
          ? await api.applyVehicleAllocationImport(preview.importId, confirmed)
          : await api.applyVehicleAllocationImport(preview.importId);
        resetPreview();
        onApplied(result);
      } else {
        const plan = await api.previewVehicleOrderBackfill(file, country, orderDate, sheet);
        const { sheets, voyages, unmatchedOverview } = plan;
        setWorkbook({ sheets, voyages, unmatchedOverview });
        if (sheets.length > 1 && !sheet) setOrderDate("");
        setPreview(plan.lines ? plan : null);
      }
    } catch (reason) {
      resetPreview();
      setError(reason instanceof Error ? reason.message : "Check the order date and file, then preview again.");
    } finally {
      onBusy(false);
    }
  }

  return <details>
    <summary>Missing order or PI? Restore from XLSX / 补录选品及订单</summary>
    <section className="va-tool-card">
      <p>Choose the order market, not the transit country. Review visible rows with full material codes and VINs. Existing VINs stay unchanged.</p>
      <div className="va-button-row" onChange={resetPreview}>
        <label>Order market <select disabled={busy} value={country} onChange={e => setCountry(e.target.value)}>
          <option value="">Select…</option>
          {countries.map(code => <option key={code}>{code}</option>)}
        </select></label>
        <label>Actual order date <input disabled={busy || (chooseVoyage && !sheet)} type="date" value={orderDate} onChange={e => setOrderDate(e.target.value)} /></label>
      </div>
      <input type="file" accept=".xlsx" aria-label="Restore orders XLSX" disabled={busy}
        onChange={e => {
          resetPreview();
          if (file) setOrderDate("");
          setFile(e.target.files?.[0] ?? null);
          setWorkbook(null);
          setSheet("");
        }} />
      {workbook && <>
        {chooseVoyage && <strong>Choose one voyage / 选择航次</strong>}
        {workbook.sheets.map(name => {
          const voyage = workbook.voyages?.find(v => v.sheet === name);
          return <div key={name}>
            <label>{chooseVoyage && <input type="radio" name="backfill-voyage" checked={sheet === name} disabled={busy}
              onChange={() => { resetPreview(); setSheet(name); setOrderDate(""); }} />}
              {name}{voyage && ` · ${voyage.rows} rows`}
            </label>
            {voyage && <p>Order month: detail {voyage.detailMonths.join(", ") || "—"} · Overview {voyage.overviewMonths.join(", ") || "—"}
              {voyage.scheduleIssues > 0 && <strong> · ETD/ETA excluded on {voyage.scheduleIssues} rows</strong>}
            </p>}
          </div>;
        })}
        {workbook.unmatchedOverview?.length ? <p>Overview plans without matching VIN details (excluded): {workbook.unmatchedOverview.join(", ")}</p> : null}
        {needsDate && <p role="status">Check the source months and enter the actual order date. Sailing dates are not order dates.</p>}
      </>}
      {preview?.lines && <>
        <strong>{country} · {orderDate} · {preview.sheet ?? file?.name}</strong>
        {preview.piCodes?.length ? <p>Reuse existing PIs: {preview.piCodes.join(", ")}</p> : null}
        <div style={{ overflow: "auto", maxHeight: 260 }}>
          <table className="va-backfill-table" aria-label="Order changes">
            <thead><tr><th>Material</th><th>Skip</th><th>Reuse PI</th><th>Selection</th><th>New PI units</th><th>FOB €</th></tr></thead>
            <tbody>{preview.lines.map(line => <tr key={line.materialCode}>
              <td>{line.materialCode}</td><td>{line.skipped}</td><td>{line.reuse}</td>
              <td>{line.selected} → {line.selected + line.addQuantity}</td><td>{line.newUnits}</td>
              <td>{line.fobEur?.toLocaleString("en-GB") ?? "—"}</td>
            </tr>)}</tbody>
          </table>
        </div>
        {preview.warnings?.map(message => <p key={message}>{message}</p>)}
        {required.length > 0 && <div className="og-historical-backfill-confirmations">
          {required.map(([key, label]) => <label key={key}>
            <input type="checkbox" disabled={busy} checked={confirmed[key] ?? false}
              onChange={event => setConfirmed({ ...confirmed, [key]: event.currentTarget.checked })} />
            <span>{label}: {preview.requiredConfirmations?.[key]?.join(", ")}</span>
          </label>)}
        </div>}
        {!preview.importId && <p role="status">All VINs already recorded. No changes.</p>}
      </>}
      {error && <div role="alert" className="va-import-error">{error}</div>}
      <button type="button" disabled={busy || needsReview || !country || needsDate || !file ||
        Boolean(preview?.lines && !preview.importId)} onClick={() => void reviewOrApply()}>
        {preview?.importId ? "Confirm order changes & fill VINs / 确认补录"
          : !workbook && !orderDate ? "Review workbook / 识别航次" : "Preview order changes / 预览补录"}
      </button>
    </section>
  </details>;
}
