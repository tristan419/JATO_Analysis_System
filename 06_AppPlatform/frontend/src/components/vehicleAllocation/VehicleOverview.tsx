import { useState, type ReactElement } from "react";
import type { PiVehicleUnit, VehicleStatusFlowConfig } from "../../types/orderGeniusVehicle";
import { VehicleStatusBoard } from "./VehicleStatusBoard";

interface Props {
  vehicles: PiVehicleUnit[];
  statusFlow: VehicleStatusFlowConfig | null;
  transferId?: string;
}

const steps = [
  ["Pending", "#b3c0d1"], ["Production", "#617999"], ["Ready to ship", "#7961bb"],
  ["At sea", "#2865d4"], ["At port", "#d88c22"], ["Warehouse / pickup", "#10877d"],
  ["Delivered", "#38532b"], ["Cancelled", "#b65153"],
] as const;

function stage(v: PiVehicleUnit): number {
  if (v.allocationStatus === "cancelled") return 7;
  if (v.allocationStatus === "delivered" || v.logisticsStatus === "delivered") return 6;
  switch (v.logisticsStatus) {
    case "in_production": return 1;
    case "ready_for_shipping": return 2;
    case "on_vessel": return 3;
    case "arrived_at_port": return 4;
    case "in_warehouse": case "ready_for_pickup": return 5;
    default: return 0;
  }
}

export function VehicleOverview({ vehicles: scope, statusFlow, transferId }: Props): ReactElement {
  const [axis, setAxis] = useState<"orderMonth" | "eta">("orderMonth");
  const [detail, setDetail] = useState<{ month: string; step?: number } | null>(null);
  const months = new Map<string, PiVehicleUnit[]>();
  const transfer = (v: PiVehicleUnit): string => transferId ? v.customValues?.[transferId]?.trim() ?? "" : "";
  const [route, setRoute] = useState("");
  const routes = [...new Set(scope.map(transfer).filter(Boolean))].sort();
  const activeRoute = routes.includes(route) ? route : "";
  const vehicles = activeRoute ? scope.filter(v => transfer(v) === activeRoute) : scope;
  const shipments = new Map<string, { vehicle: PiVehicleUnit; units: number; sailing: number; atPort: number; ready: number; cleared: number }>();
  for (const vehicle of vehicles) {
    const month = vehicle[axis]?.slice(0, 7) || "Undated";
    if (!months.has(month)) months.set(month, []);
    months.get(month)?.push(vehicle);
    const key = JSON.stringify([vehicle.countryCode, vehicle.physicalCountryCode, transfer(vehicle), vehicle.logisticsNo, vehicle.shipmentBatchCode, vehicle.shipName, vehicle.eta, vehicle.piCode]);
    const group = shipments.get(key) ?? { vehicle, units: 0, sailing: 0, atPort: 0, ready: 0, cleared: 0 };
    group.units++;
    if (vehicle.logisticsStatus === "on_vessel") group.sailing++;
    if (vehicle.logisticsStatus === "arrived_at_port") group.atPort++;
    if (vehicle.customsStatus === "ready") group.ready++;
    if (vehicle.customsStatus === "cleared") group.cleared++;
    shipments.set(key, group);
  }
  const rows = [...shipments].sort(([, a], [, b]) => (a.vehicle.eta || "9999-12-31").localeCompare(b.vehicle.eta || "9999-12-31"));
  const periods = [...months].sort(([a], [b]) => a.localeCompare(b));
  const scale = 2 * Math.ceil(Math.max(1, ...periods.map(([, group]) => group.length)) / 2);
  const selected = detail && months.get(detail.month)?.filter(v => detail.step == null || detail.step === stage(v));
  return <section className="va-overview" aria-label="Vehicle overview">
    {vehicles.length === 0 ? <p className="va-tool-card">Choose a PI or search for vehicles to see an overview. Check the table filters if no rows match.</p> : <>
      <section className="va-tool-card va-months" aria-label="Monthly status">
        <header><h2>Vehicle status by month · {vehicles.length.toLocaleString()} {vehicles.length === 1 ? "unit" : "units"}</h2>
          {routes.length > 0 && <label>Transfer route <select value={activeRoute} onChange={event => {
            setRoute(event.target.value); setDetail(null);
          }}>
            <option value="">All vehicles</option>
            {routes.map(path => <option key={path}>{path}</option>)}
          </select></label>}
          <div>{(["orderMonth", "eta"] as const).map(key => <button type="button" key={key}
            aria-pressed={axis === key} onClick={() => { setAxis(key); setDetail(null); }}>
            {key === "orderMonth" ? "Order month" : "Port ETA"}</button>)}</div>
        </header>
        <p>Current status of filtered vehicles, grouped by {axis === "eta" ? "planned port arrival, not actual receipt" : "order month"}. Delivered is a status, not monthly retail sales.</p>
        <div className="va-month-key">{steps.map(([label, color], i) =>
          <span key={label}><i style={{ background: color }} />{label} <b>{vehicles.filter(v => stage(v) === i).length}</b></span>)}</div>
        <div className="va-month-plot">
          <div className="va-month-axis"><span>{scale}</span><span>{scale / 2}</span><span>0</span></div>
          {periods.map(([month, group]) => <div className="va-month-col" key={month}>
            <div className="va-month-stack">
              <button className="va-month-total" type="button" aria-label={`${month} · All · ${group.length}`}
                onClick={() => setDetail({ month })}>{group.length}</button>
              {steps.map(([label, color], step) => {
                const count = group.filter(v => stage(v) === step).length;
                const caption = `${month} · ${label} · ${count}`;
                return count > 0 && <button key={label} type="button" title={caption} aria-label={caption}
                  style={{ background: color, height: `${100 * count / scale}%` }}
                  onClick={() => setDetail({ month, step })} />;
              })}
            </div>
            <b>{month}</b>
          </div>)}
        </div>
        {detail && selected?.length ? <div className="va-month-detail">
          <header><strong>{detail.month} · {detail.step == null ? "All" : steps[detail.step][0]} · {selected.length} {selected.length === 1 ? "unit" : "units"}</strong>
            <button type="button" onClick={() => setDetail(null)}>Close details</button></header>
          <div className="va-shipments"><table className="data-table"><thead><tr>
            {["PI", "Market", "Transfer", "Physical country", "Car code", "VIN", "Logistics No", "Ship", "Port ETA", "Status", "Customs"].map(title =>
              <th key={title}>{title}</th>)}
          </tr></thead><tbody>{selected.map(v => <tr key={v.carCode}>
            {[v.piCode, v.countryCode, transfer(v), v.physicalCountryCode, v.carCode, v.vin, v.logisticsNo, v.shipName, v.eta, steps[stage(v)][0], v.customsStatus].map((value, i) =>
              <td key={i}>{value || "—"}</td>)}
          </tr>)}</tbody></table></div>
        </div> : <small>Choose a bar or its total to inspect the vehicles. Undated vehicles have no {axis === "eta" ? "ETA" : "order month"}.</small>}
      </section>
      <VehicleStatusBoard scopeLabel="Filtered vehicles" vehicles={vehicles} statusFlow={statusFlow} />
      <section className="va-tool-card">
        <h2>Shipments by ETA</h2>
        <p>Current table filters · Market is the original order country. Customs counts require confirmation, not ETA or arrival. / 订单市场不随调拨变化，清关仅统计已确认状态。</p>
        <div className="va-shipments">
          <table className="data-table">
            <thead><tr>{["ETA", "Market", "Physical country", "Logistics No", "Transfer", "Ship", "Shipment batch", "PI", "In transit", "At port", "Ready for customs", "Cleared", "Total"].map(label =>
              <th key={label} scope="col">{label}</th>)}</tr></thead>
            <tbody>{rows.map(([key, { vehicle, units, sailing, atPort, ready, cleared }]) => <tr key={key}>
              <td>{vehicle.eta || "—"}</td><td>{vehicle.countryCode}</td><td>{vehicle.physicalCountryCode || "—"}</td>
              <td>{vehicle.logisticsNo || "—"}</td><td>{transfer(vehicle) || "—"}</td><td>{vehicle.shipName || "—"}</td>
              <td>{vehicle.shipmentBatchCode || "—"}</td><td>{vehicle.piCode}</td>
              <td>{sailing}</td><td>{atPort}</td><td>{ready}</td><td>{cleared}</td><td>{units}</td>
            </tr>)}</tbody>
          </table>
        </div>
      </section>
    </>}
  </section>;
}
