import { useState, type ReactElement } from "react";
import type { PiVehicleUnit, VehicleStatusFlowConfig } from "../../types/orderGeniusVehicle";
import { VehicleStatusBoard } from "./VehicleStatusBoard";

interface Props {
  vehicles: PiVehicleUnit[];
  statusFlow: VehicleStatusFlowConfig | null;
  transferId?: string;
}

const axes = { orderMonth: "Order month", voyage: "Voyage", eta: "Port ETA" };
type Axis = keyof typeof axes;
const stages = ["Not shipped", "At sea", "Arrived", "Cancelled"] as const;
type Stage = typeof stages[number];
const colors: Record<Stage, string> = {
  "Not shipped": "#cd892b", "At sea": "#2865d4", Arrived: "#10877d", Cancelled: "#909aaa",
};

function stage(v: PiVehicleUnit): Stage {
  if (v.allocationStatus === "cancelled") return "Cancelled";
  if (v.actualArrivalDate || v.allocationStatus === "delivered" ||
      ["arrived_at_port", "in_warehouse", "ready_for_pickup", "delivered"].includes(v.logisticsStatus)) return "Arrived";
  return v.actualDepartureDate || v.logisticsStatus === "on_vessel" ? "At sea" : "Not shipped";
}

function bucket(v: PiVehicleUnit, axis: Axis): string {
  if (axis !== "voyage") return v[axis]?.slice(0, 7) || "Undated";
  const ship = v.shipName?.trim().replace(/\s+/g, " ").toUpperCase();
  if (!ship) return stage(v) === "Not shipped" ? "Unassigned" : "Vessel unknown";
  // Shipment batch belongs to the PI, so it must not split a dated sailing.
  if (v.etd) return ship + " · ETD " + v.etd;
  if (v.actualDepartureDate) return ship + " · ATD " + v.actualDepartureDate;
  return [ship, v.shipmentBatchCode?.trim(), "Sailing unconfirmed"].filter(Boolean).join(" · ");
}

function groupsBy(vehicles: PiVehicleUnit[], axis: Axis | "model"): Map<string, PiVehicleUnit[]> {
  const groups = new Map<string, PiVehicleUnit[]>();
  for (const v of vehicles) {
    const key = axis === "model" ? v.modelName?.trim() || "Unknown model" : bucket(v, axis);
    const rows = groups.get(key);
    if (rows) rows.push(v);
    else groups.set(key, [v]);
  }
  return groups;
}

function counts(vehicles: PiVehicleUnit[]): Record<Stage, number> {
  const result = { "Not shipped": 0, "At sea": 0, Arrived: 0, Cancelled: 0 };
  for (const v of vehicles) result[stage(v)]++;
  return result;
}

function units(n: number): string {
  return n.toLocaleString() + (n === 1 ? " unit" : " units");
}

export function VehicleOverview({ vehicles: scope, statusFlow, transferId }: Props): ReactElement {
  const [axis, setAxis] = useState<Axis>("orderMonth");
  const [detail, setDetail] = useState<{ key: string; step?: Stage } | null>(null);
  const transfer = (v: PiVehicleUnit): string => transferId ? v.customValues?.[transferId]?.trim() ?? "" : "";
  const [route, setRoute] = useState("");
  const routes = [...new Set(scope.map(transfer).filter(Boolean))].sort();
  const activeRoute = routes.includes(route) ? route : "";
  const vehicles = activeRoute ? scope.filter(v => transfer(v) === activeRoute) : scope;
  const totals = counts(vehicles);
  const booked = vehicles.filter(v => stage(v) === "Not shipped" && v.shipName?.trim()).length;
  const today = new Date().toISOString().slice(0, 10);
  const pastEta = (v: PiVehicleUnit): boolean => Boolean(v.eta && v.eta < today && stage(v) !== "Arrived" && stage(v) !== "Cancelled");
  const overdue = vehicles.filter(pastEta).length;
  const groups = groupsBy(vehicles, axis);
  const periods = [...groups].sort(([a], [b]) => a.localeCompare(b));
  const scale = 2 * Math.ceil(Math.max(1, ...periods.map(([, group]) => group.length)) / 2);
  const selected = detail && groups.get(detail.key)?.filter(v => !detail.step || detail.step === stage(v));
  const linkedAxis = axis === "voyage" ? "orderMonth" : "voyage";
  const drill = (key: string, step?: Stage): void => setDetail({ key, step });
  const shipments = new Map<string, { vehicle: PiVehicleUnit; units: number; sailing: number; atPort: number; ready: number; cleared: number }>();
  for (const vehicle of vehicles) {
    const key = JSON.stringify([vehicle.countryCode, vehicle.physicalCountryCode, transfer(vehicle), vehicle.logisticsNo, vehicle.shipmentBatchCode, vehicle.shipName, vehicle.etd, vehicle.eta, vehicle.piCode]);
    const group = shipments.get(key) ?? { vehicle, units: 0, sailing: 0, atPort: 0, ready: 0, cleared: 0 };
    group.units++;
    const state = stage(vehicle);
    if (state === "At sea") group.sailing++;
    if (state === "Arrived") group.atPort++;
    if (state !== "Cancelled" && vehicle.customsStatus === "ready") group.ready++;
    if (state !== "Cancelled" && vehicle.customsStatus === "cleared") group.cleared++;
    shipments.set(key, group);
  }
  const rows = [...shipments].sort(([, a], [, b]) => (a.vehicle.eta || "9999-12-31").localeCompare(b.vehicle.eta || "9999-12-31"));
  return <section className="va-overview" aria-label="Vehicle overview">
    {vehicles.length === 0 ? <p className="va-tool-card">Choose a PI or search for vehicles to see an overview. Check the table filters if no rows match.</p> : <>
      <section className="va-tool-card va-months" aria-label="Order fulfilment">
        <header><h2>{axis === "voyage" ? "Vehicle status by voyage" : "Vehicle status by month"} · {units(vehicles.length)}</h2>
          {routes.length > 0 && <label>Transfer route <select value={activeRoute} onChange={event => {
            setRoute(event.target.value); setDetail(null);
          }}>
            <option value="">All vehicles</option>
            {routes.map(path => <option key={path}>{path}</option>)}
          </select></label>}
          <div>{(["orderMonth", "voyage", "eta"] as const).map(key => <button type="button" key={key}
            aria-pressed={axis === key} onClick={() => { setAxis(key); setDetail(null); }}>
            {axes[key]}</button>)}</div>
        </header>
        <div className="va-month-key" aria-label="Fulfilment totals">
          {stages.map(label => (label !== "Cancelled" || totals[label] > 0) && <div key={label}>
            <i style={{ background: colors[label] }} />{label} <b>{totals[label].toLocaleString()}</b>
            {label === "Not shipped" && <small>{booked} booked · {totals[label] - booked} awaiting vessel</small>}
            {label === "At sea" && <small>Departure confirmed</small>}
            {label === "Arrived" && <small>At port or beyond · not necessarily in market</small>}
          </div>)}
        </div>
        <p>{axis === "voyage" ? "Grouped by vessel and ETD. If ETD is missing, actual departure (ATD) or an unconfirmed batch is shown separately."
          : axis === "eta" ? "Planned port arrival, not actual receipt. Undated = no ETA."
            : "Current status by order month. Undated = no order month."}
          {overdue > 0 && <strong className="va-eta-alert">Past ETA without confirmed arrival: {overdue}</strong>}
        </p>
        <div className={"va-month-plot" + (axis === "voyage" ? " is-voyage" : "")}>
          <div className="va-month-axis"><span>{scale}</span><span>{scale / 2}</span><span>0</span></div>
          {periods.map(([key, group]) => {
            const summary = counts(group);
            return <div className="va-month-col" key={key}>
              <div className="va-month-stack">
                <button className="va-month-total" type="button" aria-label={key + " · All · " + group.length}
                  onClick={() => drill(key)}>{group.length}</button>
                {stages.map(step => {
                  const count = summary[step];
                  const caption = key + " · " + step + " · " + count;
                  return count > 0 && <button key={step} type="button" title={caption} aria-label={caption}
                    style={{ background: colors[step], height: (100 * count / scale) + "%" }}
                    onClick={() => drill(key, step)} />;
                })}
              </div>
              <button className="va-group-name" type="button" aria-pressed={detail?.key === key} onClick={() => drill(key)}>{key}</button>
            </div>;
          })}
        </div>
        {detail && selected?.length ? <div className="va-month-detail" aria-label="Allocation breakdown">
          <header><strong>{detail.key} · {detail.step ?? "All"} · {units(selected.length)}</strong>
            <button type="button" onClick={() => setDetail(null)}>Close details</button></header>
          <div className="va-cross-links">
            <strong>{linkedAxis === "voyage" ? "Voyages" : "Order months"}</strong>
            {[...groupsBy(selected, linkedAxis)].sort(([a], [b]) => a.localeCompare(b)).map(([key, group]) =>
              <button type="button" key={key} onClick={() => { setAxis(linkedAxis); drill(key); }}
                aria-label={"Open " + key + " · " + group.length + " matching"}>
                {key} · {group.length} ↗
              </button>)}
          </div>
          <small>Counts show the overlap. Open a link to see its full breakdown within the current filters.</small>
          <div className="va-cross-links">
            <strong>Model mix</strong>
            {[...groupsBy(selected, "model")].sort(([, a], [, b]) => b.length - a.length).map(([name, group]) =>
              <span key={name}>{name} · {group.length}</span>)}
          </div>
          <div className="va-shipments"><table className="data-table" aria-label="Matching vehicles"><thead><tr>
            {["Order month", "PI", "Model", "Ship", "Batch", "ETD", "Port ETA", "Actual departure", "Actual arrival", "Status", "Customs", "Market", "Transfer", "Physical country", "Car code", "VIN", "Logistics No"].map(title =>
              <th key={title}>{title}</th>)}
          </tr></thead><tbody>{selected.map(v => <tr key={v.carCode}>
            {[v.orderMonth, v.piCode, v.modelName, v.shipName, v.shipmentBatchCode, v.etd,
              pastEta(v) ? <strong className="va-eta-alert">{v.eta} · Check</strong> : v.eta,
              v.actualDepartureDate, v.actualArrivalDate, stage(v), v.customsStatus, v.countryCode,
              transfer(v), v.physicalCountryCode, v.carCode, v.vin, v.logisticsNo].map((value, i) =>
              <td key={i}>{value || "—"}</td>)}
          </tr>)}</tbody></table></div>
        </div> : <small>Select a bar or its total to trace orders and voyages. ETD and ETA alone never confirm shipment or arrival.</small>}
      </section>
      <VehicleStatusBoard scopeLabel="Filtered vehicles" vehicles={vehicles} statusFlow={statusFlow} />
      <section className="va-tool-card">
        <h2>Shipments by ETA</h2>
        <p>Current table filters · Market is the original order country. Customs counts require confirmation, not ETA or arrival. / 订单市场不随调拨变化，清关仅统计已确认状态。</p>
        <div className="va-shipments">
          <table className="data-table">
            <thead><tr>{["ETA", "Market", "Physical country", "Logistics No", "Transfer", "Ship", "Shipment batch", "ETD", "PI", "At sea", "Arrived", "Ready for customs", "Cleared", "Total"].map(label =>
              <th key={label} scope="col">{label}</th>)}</tr></thead>
            <tbody>{rows.map(([key, { vehicle, units, sailing, atPort, ready, cleared }]) => <tr key={key}>
              <td>{vehicle.eta || "—"}</td><td>{vehicle.countryCode}</td><td>{vehicle.physicalCountryCode || "—"}</td>
              <td>{vehicle.logisticsNo || "—"}</td><td>{transfer(vehicle) || "—"}</td><td>{vehicle.shipName || "—"}</td>
              <td>{vehicle.shipmentBatchCode || "—"}</td><td>{vehicle.etd || "—"}</td><td>{vehicle.piCode}</td>
              <td>{sailing}</td><td>{atPort}</td><td>{ready}</td><td>{cleared}</td><td>{units}</td>
            </tr>)}</tbody>
          </table>
        </div>
      </section>
    </>}
  </section>;
}
