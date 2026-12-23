import { useState, type FormEvent } from "react";
import { CommandSelect, type CommandSelectOption } from "./CommandSelect";
import { ConfirmDialog } from "./ConfirmDialog";
import type { AllocationStatus, CustomsStatus, LogisticsStatus, PiVehicleUnit, UpdateVehiclePayload } from "../types/orderGeniusVehicle";
import { VEHICLE_COLUMNS, VEHICLE_TEXT_FIELDS } from "./vehicleAllocationFields";
interface Props {
  vehicles: PiVehicleUnit[];
  readOnly: boolean;
  crossPi?: boolean;
  busy: boolean;
  allocationOptions: Array<CommandSelectOption<AllocationStatus>>;
  logisticsOptions: Array<CommandSelectOption<LogisticsStatus>>;
  onSave: (patch: UpdateVehiclePayload) => Promise<void>;
}
function commonValue(vehicles: PiVehicleUnit[], key: keyof UpdateVehiclePayload): string | undefined {
  const values = vehicles.map((vehicle) => key === "rowVersion" ? "" : String(vehicle[key] ?? ""));
  return values.every((value) => value === values[0]) ? values[0] ?? "" : undefined;
}
export function VehicleAllocationEditor({ vehicles, readOnly, crossPi = false, busy, allocationOptions, logisticsOptions, onSave }: Props) {
  const [patch, setPatch] = useState<UpdateVehiclePayload>({});
  const [message, setMessage] = useState("");
  const [confirming, setConfirming] = useState(false);
  const logisticsFields = new Set(["logisticsNo", "physicalCountryCode", "shipName", "etd", "eta", "actualDepartureDate", "actualArrivalDate", "readyForPickupDate", "remark"]);
  async function persist(): Promise<void> {
    try { await onSave(patch); setConfirming(false); }
    catch (reason: unknown) { setMessage(reason instanceof Error ? reason.message : "Not saved"); }
  }
  function keep(key: keyof UpdateVehiclePayload): void {
    setPatch((current) => { const next = { ...current }; delete next[key]; return next; });
  }
  function value(key: keyof UpdateVehiclePayload): string {
    return key in patch ? String(patch[key] ?? "") : commonValue(vehicles, key) ?? "";
  }
  async function submit(event: FormEvent<HTMLFormElement>): Promise<void> {
    event.preventDefault();
    if (busy || readOnly || !vehicles.length) return;
    if (!Object.keys(patch).length) { setMessage("Change a field first"); return; }
    if ([patch.freightEur, patch.insuranceEur].some((cost) => cost != null && (!Number.isFinite(cost) || cost < 0 || cost >= 10 ** 12 || Math.abs(cost * 100 - Math.round(cost * 100)) > 0.0001))) {
      setMessage("Use non-negative EUR amounts with up to 2 decimals"); return;
    }
    setMessage("");
    if (crossPi) setConfirming(true); else await persist();
  }
  return <form id="vehicle-edit-form" className="va-editor" onSubmit={(event) => void submit(event)}>
    <p>{vehicles.length === 1 ? vehicles[0].carCode : `${vehicles.length} selected vehicles`}</p>
    <p className="va-edit-help">Only changed fields are saved. Blank input keeps the original; use Clear explicitly.</p>
    {message ? <p role="alert">{message}</p> : null}
    <fieldset disabled={readOnly || busy}><legend>Status</legend>
      {!crossPi && <label>Allocation<CommandSelect<AllocationStatus> disabled={readOnly || busy} value={allocationOptions.find((option) => option.value === value("allocationStatus"))?.value ?? ""} options={allocationOptions} placeholder="Multiple values / Keep" onChange={(next) => next ? setPatch((current) => ({ ...current, allocationStatus: next })) : keep("allocationStatus")} />{"allocationStatus" in patch ? <button type="button" className="btn-secondary" onClick={() => keep("allocationStatus")}>Keep original</button> : null}</label>}
      <label>Logistics<CommandSelect<LogisticsStatus> disabled={readOnly || busy} value={logisticsOptions.find((option) => option.value === value("logisticsStatus"))?.value ?? ""} options={logisticsOptions} placeholder="Multiple values / Keep" onChange={(next) => next ? setPatch((current) => ({ ...current, logisticsStatus: next })) : keep("logisticsStatus")} />{"logisticsStatus" in patch ? <button type="button" className="btn-secondary" onClick={() => keep("logisticsStatus")}>Keep original</button> : null}</label>
      <label>Customs
        <CommandSelect<CustomsStatus | "unknown"> disabled={readOnly || busy}
          value={"customsStatus" in patch ? patch.customsStatus ?? "unknown"
            : commonValue(vehicles, "customsStatus") === undefined ? "" : vehicles[0]?.customsStatus ?? "unknown"}
          options={[{ value: "unknown", label: "Unconfirmed" }, { value: "ready", label: "Ready for customs" }, { value: "cleared", label: "Cleared" }]}
          placeholder="Multiple values / Keep"
          onChange={(next) => next ? setPatch((current) => ({ ...current, customsStatus: next === "unknown" ? null : next })) : keep("customsStatus")} />
        {"customsStatus" in patch && <button type="button" className="btn-secondary" onClick={() => keep("customsStatus")}>Keep original</button>}
      </label>
    </fieldset>
    <fieldset disabled={readOnly || busy}><legend>Vehicle & dates</legend>
      <p className="va-wide">Physical country uses two letters (e.g. CH). It does not change the order market.</p>
      {VEHICLE_TEXT_FIELDS.filter((field) => crossPi ? logisticsFields.has(field.key) : !["vin", "engineId"].includes(field.key) || vehicles.length === 1).map(({ key, label, kind }) =>
        <label key={key} className={key === "remark" ? "va-wide" : ""}>{label}
          {key === "remark" ? <textarea aria-label={label} readOnly={readOnly} value={value(key)} placeholder={commonValue(vehicles, key) === undefined ? "Multiple values / Keep" : "Keep"} onChange={(event) => event.target.value ? setPatch((current) => ({ ...current, [key]: event.target.value })) : keep(key)} /> :
            <input aria-label={label} type={kind === "date" ? "date" : "text"} readOnly={readOnly} value={value(key)} placeholder={commonValue(vehicles, key) === undefined ? "Multiple values / Keep" : "Keep"} onChange={(event) => event.target.value ? setPatch((current) => ({ ...current, [key]: key === "vin" || key === "physicalCountryCode" ? event.target.value.toUpperCase() : event.target.value })) : keep(key)} />}
          <span className="va-edit-actions">
            {commonValue(vehicles, key) === undefined && !(key in patch) ? <small>Multiple values / Keep</small> : null}
            {key !== "vin" ? <button type="button" className="btn-secondary" onClick={() => setPatch((current) => ({ ...current, [key]: null }))}>Clear</button> : <small>Clear VIN using import preview</small>}
            {key in patch ? <button type="button" className="btn-secondary" onClick={() => keep(key)}>Keep original</button> : null}
          </span>
        </label>)}
    </fieldset>
    <fieldset disabled={readOnly || busy}><legend>Costs (EUR)</legend>
      {(["freightEur", "insuranceEur"] as const).map((key) => <label key={key}>{VEHICLE_COLUMNS.find((column) => column.key === key)?.label}
        <input aria-label={key === "freightEur" ? "Freight (EUR)" : "Insurance (EUR)"} type="number" min="0" step="0.01" readOnly={readOnly} value={value(key)} placeholder={commonValue(vehicles, key) === undefined ? "Multiple values / Keep" : "Keep"} onChange={(event) => event.target.value === "" ? keep(key) : setPatch((current) => ({ ...current, [key]: Number(event.target.value) }))} />
        <span className="va-edit-actions"><button type="button" className="btn-secondary" onClick={() => setPatch((current) => ({ ...current, [key]: null }))}>Clear</button>{key in patch ? <button type="button" className="btn-secondary" onClick={() => keep(key)}>Keep original</button> : null}</span>
      </label>)}
    </fieldset>
    {confirming && <ConfirmDialog title="Confirm vehicle update"
      description={`${vehicles.length} vehicles · ${new Set(vehicles.map((v) => v.piCode)).size} PIs · ${[...new Set(vehicles.map((v) => v.countryCode))].join(" / ")}`}
      cancelLabel="Back" confirmLabel="Confirm save" loadingLabel="Saving" submitting={busy}
      error={message ? { title: "Not saved", message } : null} onCancel={() => setConfirming(false)} onConfirm={() => void persist()}>
      <p>Only selected fields change; PI ownership and FOB stay unchanged.</p>
      <ul>{Object.entries(patch).map(([key, next]) => <li key={key}>{VEHICLE_COLUMNS.find((c) => c.key === key)?.label ?? key}: {next === null ? "Clear" : key === "logisticsStatus" ? logisticsOptions.find((o) => o.value === next)?.label ?? String(next) : String(next)}</li>)}</ul>
    </ConfirmDialog>}
  </form>;
}
