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
  return { input: screen.getByRole("combobox", { name: "Search PI, VIN, material / 搜索" }), onApply, onPreview, onAdd };
}
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.useRealTimers(); });

describe("business allocation search", () => {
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
      { ...base, logisticsNo: "LG-2", customsStatus: "cleared" },
    ]} />);
    const rows = screen.getAllByRole("row").slice(1).map(row => Array.from(row.querySelectorAll("td"), cell => cell.textContent));
    expect(rows[0].slice(1, 4)).toEqual(["HR", "CH", "LG-1"]);
    expect(rows[0].slice(-4)).toEqual(["1", "1", "0", "2"]);
    expect(rows[1].slice(-4)).toEqual(["0", "0", "1", "1"]);
  });
  it("checks pasted numbers alongside VINs, including 17-character logistics numbers", async () => {
    const search = vi.spyOn(api, "searchVehicleAllocation").mockResolvedValue({ ...result,
      vehicles: [{ ...vehicles[0], logisticsNo: "LG-123" }, { ...vehicles[1], logisticsNo: "OOOOOOOOOOOOOOOOO" }] });
    const { input } = setup();
    fireEvent.paste(input, { clipboardData: { getData: () => "LG-123\nOOOOOOOOOOOOOOOOO\nLVTDB21B9RD123451" } });
    await screen.findByText(/Logistics No LG-123/);
    expect(search.mock.calls[0].slice(0, 2)).toEqual(["LG-123\nOOOOOOOOOOOOOOOOO", ["LVTDB21B9RD123451"]]);
    expect(screen.queryByText(/异常/)).toBeNull();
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
    expect(screen.queryByLabelText("Search scope / 搜索范围")).toBeNull();
    fireEvent.compositionStart(input); fireEvent.change(input, { target: { value: "CH" } });
    await act(async () => { await vi.advanceTimersByTimeAsync(200); }); expect(search).not.toHaveBeenCalled();
    fireEvent.compositionEnd(input); await act(async () => { await vi.advanceTimersByTimeAsync(99); }); expect(search).not.toHaveBeenCalled();
    await act(async () => { await vi.advanceTimersByTimeAsync(1); }); expect(search).toHaveBeenCalledTimes(1);
    expect(onPreview).toHaveBeenCalledWith(vehicles); expect(onAdd).not.toHaveBeenCalled();
    fireEvent.keyDown(input, { key: "ArrowDown" }); expect(document.activeElement?.textContent).toBe("勾选这 2 台");
    fireEvent.keyDown(input, { key: "Escape" }); expect(screen.queryByRole("region", { name: "Search preview / 搜索预览" })).toBeNull();
  });
  it("invalidates old responses and clear restores viewing without selecting", async () => {
    let finish: (v: VehicleAllocationSearchResult) => void = () => undefined;
    const search = vi.spyOn(api, "searchVehicleAllocation").mockImplementationOnce(() => new Promise((r) => { finish = r; })).mockResolvedValue(result);
    const { input, onPreview, onApply, onAdd } = setup();
    fireEvent.change(input, { target: { value: "OLD" } }); await waitFor(() => expect(search).toHaveBeenCalledTimes(1));
    fireEvent.change(input, { target: { value: "NEW" } }); await screen.findByRole("button", { name: "勾选这 2 台" });
    expect(search.mock.calls[0][3]?.aborted).toBe(true);
    await act(async () => finish({ ...result, vehicles: [] })); expect(onPreview).toHaveBeenCalledTimes(1);
    fireEvent.click(screen.getByRole("button", { name: "Clear search / 清空搜索" }));
    expect(onPreview).toHaveBeenLastCalledWith(null); expect(onApply).toHaveBeenLastCalledWith("", null); expect(onAdd).not.toHaveBeenCalled();
  });
  it("summarizes pasted VINs, shows only real exceptions and selects just matching cars", async () => {
    const search = vi.spyOn(api, "searchVehicleAllocation").mockResolvedValue({ ...result, missingVins: ["LVTDB21B9RD123457"] });
    const { input, onAdd } = setup();
    const text = "LVTDB21B9RD123456\nLVTDB21B9RD123456\nLVTDB21B9RD123457\nBAD";
    fireEvent.paste(input, { clipboardData: { getData: () => text } });
    await screen.findByRole("button", { name: "勾选这 2 台" });
    expect(search).toHaveBeenCalledTimes(1); expect(input.getAttribute("readonly")).not.toBeNull();
    expect((input as HTMLInputElement).value).toBe("2 VINs · 查看"); expect(screen.queryByText("追加")).toBeNull();
    expect(screen.getByText("已去重 1 条")).toBeTruthy(); expect(screen.getByText(/异常 2 条/)).toBeTruthy();
    fireEvent.click(input); expect((screen.getByLabelText("VIN source / VIN原文") as HTMLTextAreaElement).value).toBe(text);
    fireEvent.click(screen.getByRole("button", { name: "勾选这 2 台" })); await waitFor(() => expect(onAdd).toHaveBeenCalledWith([vehicles[0].piCode], ["CAR-1", "CAR-2"], text, ["LVTDB21B9RD123456", "LVTDB21B9RD123457"], true));
  });
  it("selects every vehicle beyond eight PIs and only offers append when selection exists", async () => {
    const many = Array.from({ length: 10 }, (_, i) => ({ ...vehicles[0], carCode: `CAR-${i}`, piCode: `PI-${i}` }));
    vi.spyOn(api, "searchVehicleAllocation").mockResolvedValue({ ...result, vehicles: many, total: 10, matched: 10, missingLogisticsNos: ["MISSING"] });
    const query = "LG-1，MISSING\nLG-2";
    const { input, onAdd } = setup(3); fireEvent.paste(input, { clipboardData: { getData: () => query } });
    fireEvent.click(await screen.findByRole("button", { name: "追加" }));
    await waitFor(() => expect(onAdd).toHaveBeenCalledWith(many.map((v) => v.piCode), many.map((v) => v.carCode), query, null, false));
  });
  it("requeries the identical batch without clear and supports replacement or Backspace", async () => {
    const search = vi.spyOn(api, "searchVehicleAllocation").mockResolvedValue(result);
    const { input, onAdd, onApply } = setup(); const text = "LVTDB21B9RD123456,LVTDB21B9RD123457";
    fireEvent.change(input, { target: { value: text } }); fireEvent.click(await screen.findByRole("button", { name: "勾选这 2 台" }));
    await waitFor(() => expect(onAdd).toHaveBeenCalledTimes(1));
    fireEvent.paste(input, { clipboardData: { getData: () => text } }); await screen.findByRole("button", { name: "勾选这 2 台" });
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
    fireEvent.change(input, { target: { value: "NONE" } }); await screen.findByText("No matches / 无匹配结果"); expect(onPreview).toHaveBeenCalledWith([]);
    expect(screen.queryByRole("region", { name: "Search preview / 搜索预览" })).toBeNull();
  });
});
