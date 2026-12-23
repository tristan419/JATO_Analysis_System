// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { VehicleAllocationSearch } from "../../components/VehicleAllocationSearch";
import { VehicleOverview } from "../../components/vehicleAllocation/VehicleOverview";
import { api } from "../../api/client";
import { matchesVehicleText, parseVehicleSearch } from "../../components/vehicleAllocationFields";
import type { PiVehicleUnit, VehicleAllocationSearchResult } from "../../types/orderGeniusVehicle";
import { orderGeniusPowertrainColor } from "../../utils/orderGeniusBomAdmin";

const vehicles = [1, 2].map((n) => ({ carCode: `CAR-${n}`, piCode: "PI-CH-202608-001", countryCode: "CH", vin: `LVTDB21B9RD12345${n}` } as PiVehicleUnit));
const result: VehicleAllocationSearchResult = { vehicles, items: [{ piCode: vehicles[0].piCode, countries: ["CH"], orderMonth: "2026-08",
  powertrains: ["BEV"], matched: 2, vehicleTotal: 450, carCodes: vehicles.map((v) => v.carCode) }], total: 1, matched: 2, page: 1, pageSize: 8, missingVins: [] };
function setup(selectedCount = 0) {
  const onApply = vi.fn(), onPreview = vi.fn(), onAdd = vi.fn().mockResolvedValue(undefined);
  render(<VehicleAllocationSearch busy={false} selectedCount={selectedCount} onPreview={onPreview} onApply={onApply} onAdd={onAdd} />);
  return { input: screen.getByRole("combobox", { name: "Search PI, VIN, material" }), onApply, onPreview, onAdd };
}
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.useRealTimers(); });

describe("business allocation search", () => {
  it("uses only unallocated, cleared stock in the order market and divides by the unrounded monthly retail rate", () => {
    const stock: PiVehicleUnit = { ...vehicles[0], allocationStatus: "unallocated", logisticsStatus: "in_warehouse",
      physicalCountryCode: "CH", customsStatus: "cleared" };
    const variants: Partial<PiVehicleUnit>[] = [
      {}, { logisticsStatus: "ready_for_pickup" }, { customsStatus: "ready" }, { physicalCountryCode: "HR" },
      { logisticsStatus: "arrived_at_port" }, { logisticsStatus: "on_vessel" }, { logisticsStatus: "delivered" },
      { allocationStatus: "allocated" }, { allocationStatus: "delivered" }, { allocationStatus: "reserved" }, { allocationStatus: "cancelled" },
    ];
    render(<VehicleOverview statusFlow={null} vehicles={variants.map((v, i) => ({ ...stock, ...v, carCode: "CAR-" + i }))} />);
    const cover = screen.getByLabelText("Estimated stock cover");
    expect(cover.textContent).toBe("—");
    fireEvent.change(screen.getByLabelText("Monthly retail sales"), { target: { value: "4" } });
    expect(cover.textContent).toBe("0.5 months");
    fireEvent.change(screen.getByLabelText("Sales period"), { target: { value: "3" } });
    expect(cover.textContent).toBe("—");
    fireEvent.change(screen.getByLabelText("3-month retail total"), { target: { value: "1" } });
    expect(cover.textContent).toBe("6.0 months");
    fireEvent.change(screen.getByLabelText("Sales period"), { target: { value: "6" } });
    fireEvent.change(screen.getByLabelText("6-month retail total"), { target: { value: "0" } });
    expect(cover.textContent).toBe("—");
    expect(screen.getByText(/No retail sales/)).toBeTruthy();
  });
  it("requires verification for missing stock data, accepts a true zero and resets both inputs for a new fleet", () => {
    const stock: PiVehicleUnit = { ...vehicles[0], allocationStatus: "unallocated", logisticsStatus: "in_warehouse" };
    const { rerender } = render(<VehicleOverview statusFlow={null} vehicles={[stock]} />);
    const cover = screen.getByLabelText("Estimated stock cover");
    const verified = screen.getByLabelText("Saleable stock");
    fireEvent.change(screen.getByLabelText("Monthly retail sales"), { target: { value: "2" } });
    expect(cover.textContent).toBe("—");
    expect(screen.getByText(/missing location or customs/)).toBeTruthy();
    fireEvent.change(verified, { target: { value: "0" } });
    expect(cover.textContent).toBe("0.0 months");
    for (const value of ["-1", "1.5", "2"]) {
      fireEvent.change(verified, { target: { value } });
      expect(cover.textContent).toBe("—");
      expect(screen.getByRole("alert")).toBeTruthy();
    }
    fireEvent.change(verified, { target: { value: "1" } });
    fireEvent.click(screen.getByRole("button", { name: "Voyage" }));
    expect(cover.textContent).toBe("0.5 months");
    rerender(<VehicleOverview statusFlow={null} vehicles={[{ ...stock, carCode: "OTHER", countryCode: "GR" }]} />);
    expect(screen.getByLabelText("Estimated stock cover").textContent).toBe("—");
    expect(screen.getByLabelText("Saleable stock").getAttribute("value")).toBe("");
    expect(screen.getByLabelText("Monthly retail sales").getAttribute("value")).toBe("");
  });
  it("traces split orders to mixed sailings and back without counting a booking as shipped", () => {
    const lots = [
      ["2026-09", "A", 60], ["2026-09", "B", 40], ["2026-10", "A", 20],
      ["2026-10", "B", 30], ["2026-10", "C", 100], ["2026-11", "C", 50],
    ] as const;
    const data = lots.flatMap(([month, ship, amount]) => Array.from({ length: amount }, (_, i): PiVehicleUnit => ({
      ...vehicles[0], orderMonth: month, piCode: "PI-" + month, carCode: month + ship + i, vin: null,
      shipmentBatchCode: "BATCH-" + month, modelName: month === "2026-09" ? "Model X" : "Model Y",
      shipName: ship, logisticsNo: "L-" + month, etd: "2026-11-14", eta: "2026-12-14",
      actualArrivalDate: ship === "A" ? "2026-12-14" : null,
      actualDepartureDate: ship === "B" ? "2026-11-15" : null, logisticsStatus: "pending",
    })));
    render(<VehicleOverview statusFlow={null} vehicles={data} />);
    const totals = screen.getByLabelText("Fulfilment totals");
    expect(Array.from(totals.querySelectorAll("b"), el => el.textContent)).toEqual(["150", "70", "80"]);
    expect(totals.textContent).toContain("150 booked");
    fireEvent.click(screen.getByRole("button", { name: "Grouped" }));
    expect(screen.getByRole("button", { name: "2026-10 · At sea · 30" }).textContent).toBe("30");
    fireEvent.click(screen.getByRole("button", { name: "Cumulative" }));
    for (const name of ["Through 2026-09 · All · 100", "Through 2026-11 · All · 300", "Through 2026-10 · At sea · 70"]) {
      expect(screen.getByRole("button", { name })).toBeTruthy();
    }
    fireEvent.click(screen.getByRole("button", { name: "Through 2026-10 · All · 250" }));
    expect(screen.getByRole("table", { name: "Matching vehicles" }).querySelectorAll("tbody tr")).toHaveLength(250);
    fireEvent.click(screen.getByRole("button", { name: "Stacked" }));
    expect(screen.queryByRole("table", { name: "Matching vehicles" })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "2026-10 · All · 150" }));
    fireEvent.click(screen.getByRole("button", { name: "Open B · ETD 2026-11-14 · 30 matching" }));
    expect(screen.getByRole("button", { name: "B · ETD 2026-11-14 · At sea · 70" })).toBeTruthy();
    expect(screen.getByText("Model X · 40")).toBeTruthy();
    expect(screen.getByText("Model Y · 30")).toBeTruthy();
    expect(screen.getByRole("button", { name: "C · ETD 2026-11-14 · Not shipped · 150" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "A · ETD 2026-11-14 · Arrived · 80" })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Open 2026-09 · 40 matching" }));
    expect(screen.getByRole("table", { name: "Matching vehicles" }).querySelectorAll("tbody tr")).toHaveLength(100);
  });
  it("excludes undated rows from cumulative ETA and returns from a voyage to a single order month", () => {
    const base = { ...vehicles[0], shipName: "A", orderMonth: "2026-11", logisticsStatus: "on_vessel" as const };
    render(<VehicleOverview statusFlow={null} vehicles={[
      { ...base, eta: "2027-01-01" },
      { ...base, carCode: "DEC", eta: "2026-12-31", orderMonth: "2026-10" },
      { ...base, carCode: "MISSING", eta: null },
    ]} />);
    const click = (name: string) => fireEvent.click(screen.getByRole("button", { name }));
    click("Port ETA");
    click("Cumulative");
    click("Through 2027-01 · At sea · 2");
    expect(screen.getByText("DEC")).toBeTruthy();
    expect(screen.queryByText("MISSING")).toBeNull();
    click("Undated · All · 1");
    expect(screen.getByText("MISSING")).toBeTruthy();
    click("Open A · Sailing unconfirmed · 1 matching");
    expect(screen.queryByRole("button", { name: "Cumulative" })).toBeNull();
    click("Open 2026-11 · 2 matching");
    expect(screen.getByRole("button", { name: "Stacked" }).getAttribute("aria-pressed")).toBe("true");
    expect(screen.queryByText("DEC")).toBeNull();
  });
  it("keeps repeat sailings and unassigned orders separate; dates validate progress, never customs", () => {
    const base = { ...vehicles[0], eta: "2020-02-01", shipName: "Sea Wind", etd: "2020-01-01" };
    render(<VehicleOverview statusFlow={null} vehicles={[
      { ...base, logisticsStatus: "pending" },
      { ...base, carCode: "CAR-A", shipName: " SEA  WIND ", actualDepartureDate: "2020-01-02" },
      { ...base, carCode: "CAR-B", etd: "2020-01-03", actualArrivalDate: "2020-02-02" },
      { ...base, carCode: "CAR-C", shipName: null, eta: null, logisticsStatus: "ready_for_shipping" },
      { ...base, carCode: "CAR-D", shipName: null, logisticsStatus: "delivered" },
      { ...base, carCode: "CAR-E", shipName: "Other", allocationStatus: "cancelled", actualArrivalDate: "2020-02-02" },
    ]} />);
    fireEvent.click(screen.getByRole("button", { name: "Voyage" }));
    for (const name of ["SEA WIND · ETD 2020-01-01 · All · 2", "SEA WIND · ETD 2020-01-03 · Arrived · 1",
      "Unassigned · Not shipped · 1", "Vessel unknown · Arrived · 1", "OTHER · ETD 2020-01-01 · Cancelled · 1"]) {
      expect(screen.getByRole("button", { name })).toBeTruthy();
    }
    expect(screen.getByText("Past ETA without confirmed arrival: 2")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Unassigned · Not shipped · 1" }));
    expect(screen.getByText("CAR-C")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Port ETA" }));
    expect(screen.queryByText("CAR-C")).toBeNull();
    expect(screen.getByRole("button", { name: "2020-02 · All · 5" })).toBeTruthy();
  });
  it("groups current status once per unit and switches from order months to planned arrival without stale details", () => {
    const base = { ...vehicles[0], orderMonth: "2026-11", countryCode: "HR", customValues: { route: "HR → CH" } };
    render(<VehicleOverview statusFlow={null} transferId="route" vehicles={[
      { ...base, logisticsStatus: "on_vessel", eta: "2027-01-04" },
      { ...vehicles[1], orderMonth: "2026-11", allocationStatus: "cancelled", logisticsStatus: "on_vessel" },
    ]} />);
    expect(screen.getByRole("button", { name: "2026-11 · All · 2" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "2026-11 · Cancelled · 1" })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "2026-11 · At sea · 1" }));
    expect(screen.getByText("CAR-1").closest("tr")?.textContent).toContain("HR → CH");
    expect(screen.queryByText("CAR-2")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Port ETA" }));
    expect(screen.queryByText("CAR-1")).toBeNull();
    expect(screen.getByRole("button", { name: "2027-01 · At sea · 1" })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Undated · All · 1" }));
    expect(screen.getByText("CAR-2").closest("tr")?.textContent).toContain("Cancelled");
    fireEvent.change(screen.getByRole("combobox", { name: "Transfer route" }), { target: { value: "HR → CH" } });
    expect(screen.queryByText("CAR-2")).toBeNull();
    expect(screen.queryByRole("button", { name: /Undated · All/ })).toBeNull();
    expect(screen.getByText("Vehicle status by month · 1 unit")).toBeTruthy();
  });
  it("shows the real location and counts only confirmed customs statuses per logistics number", () => {
    const base = { ...vehicles[0], countryCode: "HR", physicalCountryCode: "CH", logisticsNo: "LG-1", eta: "2020-01-01" };
    render(<VehicleOverview statusFlow={null} vehicles={[
      { ...base, logisticsStatus: "arrived_at_port" }, { ...base, customsStatus: "ready" },
      { ...base, logisticsNo: "LG-2", customsStatus: "cleared", actualArrivalDate: "2020-01-02" },
    ]} />);
    const rows = screen.getAllByRole("row").slice(1).map(row => Array.from(row.querySelectorAll("td"), cell => cell.textContent));
    expect(rows[0].slice(1, 4)).toEqual(["HR", "CH", "LG-1"]);
    expect(rows[0].slice(-4)).toEqual(["1", "1", "0", "2"]);
    expect(rows[1].slice(-4)).toEqual(["1", "0", "1", "1"]);
  });
  it("checks pasted numbers alongside VINs, including 17-character logistics numbers", async () => {
    const search = vi.spyOn(api, "searchVehicleAllocation").mockResolvedValue({ ...result,
      vehicles: [{ ...vehicles[0], logisticsNo: "LG-123" }, { ...vehicles[1], logisticsNo: "OOOOOOOOOOOOOOOOO" }] });
    const { input } = setup();
    fireEvent.paste(input, { clipboardData: { getData: () => "LG-123\nOOOOOOOOOOOOOOOOO\nLVTDB21B9RD123451" } });
    await screen.findByText(/Logistics No LG-123/);
    expect(search.mock.calls[0].slice(0, 2)).toEqual(["LG-123\nOOOOOOOOOOOOOOOOO", ["LVTDB21B9RD123451"]]);
    expect(screen.queryByText(/exceptions/)).toBeNull();
    fireEvent.paste(input, { clipboardData: { getData: () => "OOOOOOOOOOOOOOOOO" } });
    await waitFor(() => expect(search.mock.calls[1]?.slice(0, 2)).toEqual(["OOOOOOOOOOOOOOOOO", []]));
  });
  it("retains snapshot matching, exact VIN parsing and the shared powertrain palette", () => {
    const v = { countryCode: "CH", orderMonth: "2026-08", modelName: "JAECOO5", powertrain: "BEV" } as PiVehicleUnit;
    expect(matchesVehicleText(v, "CH 2026/08 JAECOO5 BEV")).toBe(true);
    expect(matchesVehicleText(v, "JAECOO5 CL")).toBe(false);
    expect(parseVehicleSearch("LVTDB21B9RD123456\tLVTDB21B9RD123456\nBAD")).toMatchObject({ vins: ["LVTDB21B9RD123456"], duplicates: 1, invalid: ["BAD"] });
    expect(parseVehicleSearch("OOOOOOOOOOOOOOOOO").error).toContain("No valid VIN");
    expect(orderGeniusPowertrainColor("HEV")).toBe("#ca8a04");
  });
  it("waits 100ms after IME, displays results but never selects or mutates implicitly", async () => {
    vi.useFakeTimers(); const search = vi.spyOn(api, "searchVehicleAllocation").mockResolvedValue(result);
    const { input, onPreview, onAdd } = setup();
    expect(screen.queryByLabelText("Search scope")).toBeNull();
    fireEvent.compositionStart(input); fireEvent.change(input, { target: { value: "CH" } });
    await act(async () => { await vi.advanceTimersByTimeAsync(200); }); expect(search).not.toHaveBeenCalled();
    fireEvent.compositionEnd(input); await act(async () => { await vi.advanceTimersByTimeAsync(99); }); expect(search).not.toHaveBeenCalled();
    await act(async () => { await vi.advanceTimersByTimeAsync(1); }); expect(search).toHaveBeenCalledTimes(1);
    expect(onPreview).toHaveBeenCalledWith(vehicles); expect(onAdd).not.toHaveBeenCalled();
    fireEvent.keyDown(input, { key: "ArrowDown" }); expect(document.activeElement?.textContent).toBe("Select all 2 matches");
    fireEvent.keyDown(input, { key: "Escape" }); expect(screen.queryByRole("region", { name: "Search preview" })).toBeNull();
  });
  it("invalidates old responses and clear restores viewing without selecting", async () => {
    let finish: (v: VehicleAllocationSearchResult) => void = () => undefined;
    const search = vi.spyOn(api, "searchVehicleAllocation").mockImplementationOnce(() => new Promise((r) => { finish = r; })).mockResolvedValue(result);
    const { input, onPreview, onApply, onAdd } = setup();
    fireEvent.change(input, { target: { value: "OLD" } }); await waitFor(() => expect(search).toHaveBeenCalledTimes(1));
    fireEvent.change(input, { target: { value: "NEW" } }); await screen.findByRole("button", { name: "Select all 2 matches" });
    expect(search.mock.calls[0][3]?.aborted).toBe(true);
    await act(async () => finish({ ...result, vehicles: [] })); expect(onPreview).toHaveBeenCalledTimes(1);
    fireEvent.click(screen.getByRole("button", { name: "Clear search" }));
    expect(onPreview).toHaveBeenLastCalledWith(null); expect(onApply).toHaveBeenLastCalledWith("", null); expect(onAdd).not.toHaveBeenCalled();
  });
  it("summarizes pasted VINs, shows only real exceptions and selects just matching cars", async () => {
    const search = vi.spyOn(api, "searchVehicleAllocation").mockResolvedValue({ ...result, missingVins: ["LVTDB21B9RD123457"] });
    const { input, onAdd } = setup();
    const text = "LVTDB21B9RD123456\nLVTDB21B9RD123456\nLVTDB21B9RD123457\nBAD";
    fireEvent.paste(input, { clipboardData: { getData: () => text } });
    await screen.findByRole("button", { name: "Select all 2 matches" });
    expect(search).toHaveBeenCalledTimes(1); expect(input.getAttribute("readonly")).not.toBeNull();
    expect((input as HTMLInputElement).value).toBe("2 VINs · View"); expect(screen.queryByText("Append")).toBeNull();
    expect(screen.getByText("Duplicates removed: 1")).toBeTruthy(); expect(screen.getByText(/2 exceptions/)).toBeTruthy();
    fireEvent.click(input); expect((screen.getByLabelText("VIN source") as HTMLTextAreaElement).value).toBe(text);
    fireEvent.click(screen.getByRole("button", { name: "Select all 2 matches" })); await waitFor(() => expect(onAdd).toHaveBeenCalledWith([vehicles[0].piCode], ["CAR-1", "CAR-2"], text, ["LVTDB21B9RD123456", "LVTDB21B9RD123457"], true));
  });
  it("selects every vehicle beyond eight PIs and only offers append when selection exists", async () => {
    const many = Array.from({ length: 10 }, (_, i) => ({ ...vehicles[0], carCode: `CAR-${i}`, piCode: `PI-${i}` }));
    vi.spyOn(api, "searchVehicleAllocation").mockResolvedValue({ ...result, vehicles: many, total: 10, matched: 10, missingLogisticsNos: ["MISSING"] });
    const query = "LG-1，MISSING\nLG-2";
    const { input, onAdd } = setup(3); fireEvent.paste(input, { clipboardData: { getData: () => query } });
    fireEvent.click(await screen.findByRole("button", { name: "Append" }));
    await waitFor(() => expect(onAdd).toHaveBeenCalledWith(many.map((v) => v.piCode), many.map((v) => v.carCode), query, null, false));
  });
  it("requeries the identical batch without clear and supports replacement or Backspace", async () => {
    const search = vi.spyOn(api, "searchVehicleAllocation").mockResolvedValue(result);
    const { input, onAdd, onApply } = setup(); const text = "LVTDB21B9RD123456,LVTDB21B9RD123457";
    fireEvent.change(input, { target: { value: text } }); fireEvent.click(await screen.findByRole("button", { name: "Select all 2 matches" }));
    await waitFor(() => expect(onAdd).toHaveBeenCalledTimes(1));
    fireEvent.paste(input, { clipboardData: { getData: () => text } }); await screen.findByRole("button", { name: "Select all 2 matches" });
    expect(search).toHaveBeenCalledTimes(2); expect(onAdd).toHaveBeenCalledTimes(1); expect(onApply).not.toHaveBeenCalled();
    fireEvent.paste(input, { clipboardData: { getData: () => "LVTDB21B9RD123458" } });
    await waitFor(() => expect(search.mock.calls.at(-1)?.[1]).toEqual(["LVTDB21B9RD123458"]));
    fireEvent.keyDown(input, { key: "Backspace" }); expect(onApply).toHaveBeenLastCalledWith("", null);
  });
  it("removes stale ship information when the next search fails or becomes too short", async () => {
    vi.spyOn(api, "searchVehicleAllocation").mockResolvedValueOnce({ ...result, vehicles: vehicles.map(v => ({
      ...v, shipmentBatchCode: "LG-001", shipName: "Sea Wind", eta: "2026-11-15",
    })) }).mockRejectedValueOnce(new Error("Offline"));
    const { input, onPreview } = setup();
    fireEvent.change(input, { target: { value: "LG-001" } });
    await screen.findByText(/LG-001 · Sea Wind · ETA 2026-11-15/);
    fireEvent.change(input, { target: { value: "L" } });
    expect(onPreview).toHaveBeenLastCalledWith([]);
    fireEvent.change(input, { target: { value: "LG-002" } });
    await screen.findByText("Offline");
    expect(screen.queryByText(/Sea Wind/)).toBeNull();
    expect(onPreview).toHaveBeenLastCalledWith([]);
  });
  it("distinguishes short input, failure and empty results without an empty dropdown", async () => {
    const search = vi.spyOn(api, "searchVehicleAllocation").mockRejectedValueOnce(new Error("Search unavailable")).mockResolvedValue({ ...result, vehicles: [], matched: 0, total: 0, items: [] });
    const { input, onPreview } = setup(); fireEvent.change(input, { target: { value: "C" } }); expect(search).not.toHaveBeenCalled();
    fireEvent.change(input, { target: { value: "FAIL" } }); await screen.findByText("Search unavailable"); expect(onPreview).not.toHaveBeenCalled();
    fireEvent.change(input, { target: { value: "NONE" } }); await screen.findByText("No matches"); expect(onPreview).toHaveBeenCalledWith([]);
    expect(screen.queryByRole("region", { name: "Search preview" })).toBeNull();
  });
});
