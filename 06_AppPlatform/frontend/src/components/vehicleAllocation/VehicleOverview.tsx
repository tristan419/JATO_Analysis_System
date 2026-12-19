import type { ReactElement } from "react";
import type { PiVehicleUnit, VehicleStatusFlowConfig } from "../../types/orderGeniusVehicle";
import { VehicleStatusBoard } from "./VehicleStatusBoard";

interface Props {
  vehicles: PiVehicleUnit[];
  statusFlow: VehicleStatusFlowConfig | null;
}

export function VehicleOverview({ vehicles, statusFlow }: Props): ReactElement {
  const shipments = new Map<string, { vehicle: PiVehicleUnit; units: number; sailing: number; atPort: number; ready: number; cleared: number }>();
  for (const vehicle of vehicles) {
    const key = JSON.stringify([vehicle.countryCode, vehicle.physicalCountryCode, vehicle.logisticsNo, vehicle.shipmentBatchCode, vehicle.shipName, vehicle.eta, vehicle.piCode]);
    const group = shipments.get(key) ?? { vehicle, units: 0, sailing: 0, atPort: 0, ready: 0, cleared: 0 };
    group.units++;
    if (vehicle.logisticsStatus === "on_vessel") group.sailing++;
    if (vehicle.logisticsStatus === "arrived_at_port") group.atPort++;
    if (vehicle.customsStatus === "ready") group.ready++;
    if (vehicle.customsStatus === "cleared") group.cleared++;
    shipments.set(key, group);
  }
  const rows = [...shipments].sort(([, a], [, b]) => (a.vehicle.eta || "9999-12-31").localeCompare(b.vehicle.eta || "9999-12-31"));
  return <section className="va-overview" aria-label="Vehicle overview">
    {vehicles.length === 0 ? <p className="va-tool-card">Choose a PI or search for vehicles to see an overview. Check the table filters if no rows match.</p> : <>
      <VehicleStatusBoard scopeLabel="Filtered vehicles" vehicles={vehicles} statusFlow={statusFlow} />
      <section className="va-tool-card">
        <h2>Shipments by ETA</h2>
        <p>Current table filters · Market is the original order country. Customs counts require confirmation, not ETA or arrival. / 订单市场不随调拨变化，清关仅统计已确认状态。</p>
        <div className="va-shipments">
          <table className="data-table">
            <thead><tr>{["ETA", "Market", "Physical country", "Logistics No", "Ship", "Shipment batch", "PI", "In transit", "At port", "Ready for customs", "Cleared", "Total"].map(label =>
              <th key={label} scope="col">{label}</th>)}</tr></thead>
            <tbody>{rows.map(([key, { vehicle, units, sailing, atPort, ready, cleared }]) => <tr key={key}>
              <td>{vehicle.eta || "—"}</td><td>{vehicle.countryCode}</td><td>{vehicle.physicalCountryCode || "—"}</td>
              <td>{vehicle.logisticsNo || "—"}</td><td>{vehicle.shipName || "—"}</td>
              <td>{vehicle.shipmentBatchCode || "—"}</td><td>{vehicle.piCode}</td>
              <td>{sailing}</td><td>{atPort}</td><td>{ready}</td><td>{cleared}</td><td>{units}</td>
            </tr>)}</tbody>
          </table>
        </div>
      </section>
    </>}
  </section>;
}
