// @vitest-environment jsdom
import { useState } from "react";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { VehicleColumnSettings } from "../../components/VehicleColumnSettings";
import { TRANSFER_LABEL, VEHICLE_COLUMNS, type VehicleColumnKey } from "../../components/vehicleAllocationFields";
import type { PiVehicleUnit } from "../../types/orderGeniusVehicle";

afterEach(cleanup);
function setup(transfer = false) {
  const targets: PiVehicleUnit[] = [{ carCode: "CAR-A", rowVersion: 3, customValues: { mine: "old" },
    fobEur: 10000, freightEur: null, insuranceEur: null, vehicleUnitId: "A", piCode: "PI-CH-202608-001", piLineCode: "L1",
    officialPiNo: null, orderingAccountCode: null, orderingAccountName: null, shipmentBatchCode: null, portOfDischarge: null,
    vin: null, materialCode: null, bom: null, brand: "OMODA", modelName: null, version: null, powertrain: null,
    exteriorColorName: null, exteriorColorCode: null, interiorColorName: null, interiorColourCode: null,
    orderDate: null, orderMonth: null, productionDate: null, etd: null, eta: null, actualDepartureDate: null,
    actualArrivalDate: null, readyForPickupDate: null, shipName: null, countryCode: "CH", dealerCode: null,
    dealerName: null, customerRef: null, allocationStatus: "unallocated", logisticsStatus: "pending",
    shippingScheduleUrl: null, feishuTrackingUrl: null, remark: null }];
  const onCreate = vi.fn().mockResolvedValue(undefined), onDelete = vi.fn().mockResolvedValue(undefined), onSave = vi.fn().mockResolvedValue(undefined);
  function Panel() {
    const [visible, setVisible] = useState(new Set<VehicleColumnKey>(VEHICLE_COLUMNS.filter((c) => !c.optional).map((c) => c.key)));
    return <VehicleColumnSettings countries={["HR", "CH"]} columns={[{ id: "mine", label: transfer ? TRANSFER_LABEL : "船批号", createdBy: "me", canDelete: true }, { id: "other", label: "提单说明", createdBy: "other", canDelete: false }]}
      visible={visible} targets={targets} busy={false} error="" onRetry={vi.fn()} onVisible={setVisible} onCreate={onCreate} onDelete={onDelete} onSave={onSave} />;
  }
  render(<Panel />); return { targets, onCreate, onDelete, onSave };
}
it("creates one shared route and requires two distinct countries before confirming selected units", async () => {
  const { onCreate } = setup();
  fireEvent.click(screen.getByRole("button", { name: /Add transfer route/ }));
  await waitFor(() => expect(onCreate).toHaveBeenCalledWith(TRANSFER_LABEL));
  cleanup();
  const { onSave, targets } = setup(true);
  expect(screen.getByRole("checkbox", { name: "Transfer route" })).toBeTruthy();
  expect(screen.getByRole("checkbox", { name: "提单说明" })).toBeTruthy();
  expect(screen.queryByRole("button", { name: /Add transfer route/ })).toBeNull();
  fireEvent.click(screen.getAllByRole("button", { name: "Edit 1 selected vehicle" })[0]);
  fireEvent.change(screen.getByLabelText("From country"), { target: { value: "HR" } });
  expect(screen.getByText("Save values").hasAttribute("disabled")).toBe(true);
  expect(within(screen.getByLabelText("To country")).getByText("HR").hasAttribute("disabled")).toBe(true);
  fireEvent.change(screen.getByLabelText("To country"), { target: { value: "CH" } });
  fireEvent.click(screen.getByText("Save values"));
  expect(screen.getByRole("dialog").textContent).toContain("HR → CH");
  expect(onSave).not.toHaveBeenCalled();
  fireEvent.click(screen.getByText("Confirm save"));
  await waitFor(() => expect(onSave).toHaveBeenCalledWith("mine", "HR → CH", targets));
});
it("keeps Engine ID optional and exposes deletion only for server-authorized custom columns", async () => {
  const { onDelete, onCreate } = setup();
  fireEvent.click(screen.getByText("System columns"));
  const engine = screen.getByRole("checkbox", { name: "Engine ID" }) as HTMLInputElement;
  expect(engine.checked).toBe(false); fireEvent.click(engine); expect(engine.checked).toBe(true);
  expect(screen.getAllByRole("button", { name: "Delete" })).toHaveLength(1);
  fireEvent.click(screen.getByRole("button", { name: "Delete" })); expect(onDelete).not.toHaveBeenCalled();
  const confirmation = screen.getByRole("dialog"); expect(confirmation.textContent).toContain("Historical values");
  fireEvent.click(within(confirmation).getByRole("button", { name: "Confirm column deletion" }));
  await waitFor(() => expect(onDelete).toHaveBeenCalledWith("mine"));
  fireEvent.change(screen.getByLabelText("New column name"), { target: { value: "  交付批次  " } });
  fireEvent.click(screen.getByRole("button", { name: "Add column" })); await waitFor(() => expect(onCreate).toHaveBeenCalledWith("交付批次"));
});
it("edits shared values against explicit selected vehicles and confirms before saving", async () => {
  const { targets, onSave } = setup();
  fireEvent.click(screen.getAllByRole("button", { name: "Edit 1 selected vehicle" })[0]);
  expect((screen.getByLabelText("Custom value") as HTMLTextAreaElement).value).toBe("old");
  fireEvent.change(screen.getByLabelText("Custom value"), { target: { value: "SHIP-42" } });
  fireEvent.click(screen.getByRole("button", { name: "Save values" })); expect(onSave).not.toHaveBeenCalled();
  fireEvent.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Confirm save" }));
  await waitFor(() => expect(onSave).toHaveBeenCalledWith("mine", "SHIP-42", targets));
});
