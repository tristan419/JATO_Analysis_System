import { useState } from "react";
import { ConfirmDialog } from "./ConfirmDialog";
import type { PiVehicleUnit, VehicleCustomColumn } from "../types/orderGeniusVehicle";
import { TRANSFER_LABEL, VEHICLE_COLUMNS, vehicleColumnLabel, type VehicleColumnKey } from "./vehicleAllocationFields";

interface Props {
  columns: VehicleCustomColumn[]; visible: ReadonlySet<VehicleColumnKey>; targets: PiVehicleUnit[]; busy: boolean;
  countries?: string[];
  error: string; onRetry: () => void; onVisible: (keys: Set<VehicleColumnKey>) => void;
  onCreate: (label: string) => Promise<void>; onDelete: (id: string) => Promise<void>;
  onSave: (id: string, value: string, targets: PiVehicleUnit[]) => Promise<void>;
}
export function VehicleColumnSettings({ columns, visible, targets, busy, error, onRetry, onVisible, onCreate, onDelete, onSave, countries = [] }: Props) {
  const [name, setName] = useState("");
  const [message, setMessage] = useState("");
  const [pending, setPending] = useState(false);
  const [deleting, setDeleting] = useState<VehicleCustomColumn | null>(null);
  const [editing, setEditing] = useState<VehicleCustomColumn | null>(null);
  const [value, setValue] = useState("");
  const [clearRoute, setClearRoute] = useState(false);
  const [confirmValue, setConfirmValue] = useState(false);
  const [valueTargets, setValueTargets] = useState<PiVehicleUnit[]>([]);
  async function action(work: () => Promise<void>): Promise<void> {
    setPending(true); setMessage("");
    try { await work(); } catch (reason: unknown) { setMessage(reason instanceof Error ? reason.message : "Not saved. Try again."); }
    finally { setPending(false); }
  }
  function toggle(key: VehicleColumnKey): void {
    const next = new Set(visible); if (next.has(key)) next.delete(key); else next.add(key); onVisible(next);
  }
  const waiting = busy || pending;
  const route = editing?.label === TRANSFER_LABEL;
  const [from = "", to = ""] = value.split(" → ");
  const invalid = route && !clearRoute && (from === to || !countries.includes(from) || !countries.includes(to));
  return <fieldset className="va-columns" aria-label="Columns"><legend>Columns</legend>
    <p>Visibility and column order are personal. System columns cannot be deleted. Custom values are shared with users who have access to the vehicle.</p>
    {error && <p role="alert">{error}<button type="button" disabled={waiting} onClick={onRetry}>Retry</button></p>}
    {message && <p role="status">{message}</p>}
    {countries.length > 1 && !columns.some(c => c.label === TRANSFER_LABEL) &&
      <button type="button" disabled={waiting || Boolean(error)} onClick={() => void action(() => onCreate(TRANSFER_LABEL))}>
        Add transfer route
      </button>}
    <details><summary>System columns</summary><div className="va-column-options">{VEHICLE_COLUMNS.map((column) => <label key={column.key}>
      <input type="checkbox" checked={visible.has(column.key)} onChange={() => toggle(column.key)} />{column.label}</label>)}</div></details>
    <div className="va-column-add"><input aria-label="New column name" maxLength={60} value={name} onChange={(event) => setName(event.target.value)} placeholder="New shared text column…" />
      <button type="button" disabled={waiting || !name.trim() || Boolean(error)} onClick={() => void action(async () => { await onCreate(name.trim()); setName(""); setMessage("Column added and saved"); })}>Add column</button></div>
    {columns.map((column) => <div className="va-custom-column" key={column.id}>
      <label><input type="checkbox" checked={visible.has(`custom:${column.id}`)} onChange={() => toggle(`custom:${column.id}`)} />{vehicleColumnLabel(column.label)}</label>
      <small>Created by: {column.createdBy}</small>
      <button type="button" className="btn-secondary" disabled={waiting || !targets.length} onClick={() => {
        setEditing(column); setClearRoute(false); setValueTargets([...targets]); const first = targets[0].customValues?.[column.id] ?? "";
        setValue(targets.every((v) => (v.customValues?.[column.id] ?? "") === first) ? first : ""); setMessage("");
      }}>Edit {targets.length} selected {targets.length === 1 ? "vehicle" : "vehicles"}</button>
      {column.canDelete && <button type="button" className="btn-ghost" disabled={waiting} onClick={() => { setDeleting(column); setMessage(""); }}>Delete</button>}
    </div>)}
    {editing && <section aria-label="Edit shared values"><strong>{vehicleColumnLabel(editing.label)} · {valueTargets.length} vehicles</strong>
      {route ? <>
        <p>Record a transfer only. The original PI, market and actual location stay unchanged.</p>
        {["From country", "To country"].map((label, index) => <label key={label}>{label}
          <select value={index ? to : from} onChange={e => {
            setClearRoute(false);
            setValue(index ? from + " → " + e.target.value : e.target.value + " → " + to);
          }}>
            <option value="">Select country</option>
            {countries.map(code => <option key={code} value={code} disabled={code === (index ? from : to)}>{code}</option>)}
          </select></label>)}
        <button type="button" disabled={waiting} onClick={() => { setValue(""); setClearRoute(true); }}>Clear route</button>
      </> : <textarea aria-label="Custom value" maxLength={2000} value={value} onChange={(event) => setValue(event.target.value)} />}
      <button type="button" disabled={waiting || invalid} onClick={() => setConfirmValue(true)}>Save values</button><button type="button" className="btn-secondary" disabled={waiting} onClick={() => setEditing(null)}>Cancel</button></section>}
    {(deleting || (editing && confirmValue)) && <ConfirmDialog title={deleting ? `Delete column: ${vehicleColumnLabel(deleting.label)}` : `Save: ${vehicleColumnLabel(editing?.label ?? "")}`}
      description={deleting ? `Disable this column for all accounts? ${targets.filter((v) => Boolean(v.customValues?.[deleting.id])).length} selected vehicles have values. Historical values, system columns and other data will remain unchanged.` : `For the ${valueTargets.length} selected vehicles, ${value ? "overwrite this column" : "clear this column"}${route && value ? ": " + value : ""}. Prices, VINs and other columns will not change.`}
      cancelLabel="Cancel" confirmLabel={deleting ? "Confirm column deletion" : "Confirm save"} loadingLabel="Saving…" submitting={pending} error={message ? { title: "Not saved", message } : null}
      onCancel={() => { setDeleting(null); setConfirmValue(false); }} onConfirm={() => void action(async () => {
        if (deleting) { await onDelete(deleting.id); setDeleting(null); }
        else if (editing) { await onSave(editing.id, value, valueTargets); setConfirmValue(false); setEditing(null); setMessage("Values saved"); }
      })} />}
  </fieldset>;
}
