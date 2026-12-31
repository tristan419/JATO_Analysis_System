// @vitest-environment jsdom

import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { api } from "../../api/client";
import { BomAdminPanel } from "../../pages/OrderGeniusPage";
import { clearCachedPageValue } from "../../utils/pageCache";
import type { CountryTemplateFobPeriod } from "../../types/orderGenius";
import { MaterialFinanceMatrix } from "../../components/finance";

type Deferred<T> = {
  promise: Promise<T>;
  resolve: (value: T) => void;
};

function deferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((nextResolve) => {
    resolve = nextResolve;
  });
  return { promise, resolve };
}

function bomResponse(modelName: string) {
  return {
    items: [{
      materialCode: `T-${modelName}`,
      bomTemplate: `T-${modelName}-**`,
      brand: "OMODA",
      modelName,
      version: "Comfort-FWD",
      powertrain: "BEV",
      colour: "Water blue",
      colourCode: "W3",
      colourType: "single",
      colourTier: "single",
      colourHex: "#94A3B8",
      interiorColorName: "Black-Black",
      lifecycleStatus: "active",
      fobByCountry: { SE: { finalFobEur: 13600 } },
      rowVersion: 1,
    }],
    countries: ["SE"],
    activeFobCountries: ["SE"],
  };
}

const colourRuleSummary = {
  totalRules: 0,
  fillable: 0,
  missing: 0,
  nameConflict: 0,
  swatchConflict: 0,
  complete: 0,
  fillableSkus: 0,
  invalidIdentitySkuCount: 0,
  invalidIdentitySampleMaterialCodes: [],
};

describe("BOM Admin A load continuity", () => {
  it("keeps period save actions in a full-width row below the colour selector", async () => {
    // @ts-ignore Frontend browser types omit Node modules; this test runs in Vitest.
    const { readFileSync } = await import("node:fs") as {
      readFileSync: (path: string, encoding: "utf8") => string;
    };
    const globalStyles = readFileSync("src/index.css", "utf8");
    expect(globalStyles).toMatch(/\.bom-fob-period-draft\s*>\s*\.bom-fob-period-actions\s*\{\s*grid-column:\s*1\s*\/\s*-1\s*;/);
  });

  beforeEach(() => {
    vi.useFakeTimers();
    localStorage.clear();
    clearCachedPageValue("order-genius:bom-admin");
    vi.spyOn(api, "getAccountCountryOptions").mockResolvedValue({ items: [] });
    vi.spyOn(api, "getOrderGeniusColourSurcharges").mockResolvedValue({ items: [] });
    vi.spyOn(api, "getOrderGeniusSpecialColourSurcharges").mockResolvedValue({ items: [] });
    vi.spyOn(api, "getOrderGeniusColourHexRules").mockResolvedValue({
      items: [],
      summary: colourRuleSummary,
    });
  });

  afterEach(() => {
    cleanup();
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  it("keeps NL CBU drafts and saves independent for Regular, P1 and P2", async () => {
    const save = vi.fn().mockResolvedValue(undefined);
    const rows = [12060, 11760, 11460].map((price, i) => ({
      financeId: null, countryCode: "NL", materialCode: "T**001", bomTemplate: "T**001",
      brand: "JAECOO", modelName: "JAECOO7 ICE", version: "Select-FWD", powertrain: "ICE", colour: "", colourCode: "",
      periodId: i ? `price-${i}` : null, phase: i || null, bomFobEur: price, fobEur: price,
      retailPriceEur: null, wholesalePriceEur: null, dealerPriceEur: null, costEur: null, marginEur: null, marginRate: null,
      vehicleMarginEur: 900 - i * 300, vehicleMarginRate: null, vehicleProfitEur: null, vehicleProfitRate: null,
      fobDeltaEur: null, marginDeltaEur: null, memo: null, sourceMode: null, sourcePayload: null, updatedBy: null, updatedAtUtc: null,
    }));
    render(<MaterialFinanceMatrix rows={rows} density="compact" onSaveRow={save} />);
    expect(screen.getByLabelText<HTMLInputElement>("T**001 P2 FOB").readOnly).toBe(true);
    const p2 = screen.getByLabelText<HTMLInputElement>("T**001 P2 unit margin");
    fireEvent.change(p2, { target: { value: "325" } });
    await act(async () => { await vi.advanceTimersByTimeAsync(2000); });
    expect(save).toHaveBeenCalledTimes(1);
    expect(save.mock.calls[0][1]).toMatchObject({ periodId: "price-2", vehicleMarginEur: 325 });
    expect(save.mock.calls[0][1]).not.toHaveProperty("fobEur");
    expect(screen.getByLabelText<HTMLInputElement>("T**001 P1 unit margin").value).toBe("600");
    expect(screen.getByLabelText<HTMLInputElement>("T**001 unit margin").value).toBe("900");
  });


  it("offers brand-wide rules independent of search and saves only explicit changes, including zero", async () => {
    vi.spyOn(api, "getBomAdmin").mockResolvedValue({ ...bomResponse("OMODA4"), brands: ["EXLANTIX", "NEWCO", "OMODA"] });
    vi.mocked(api.getOrderGeniusColourSurcharges).mockResolvedValue({ items: [{
      colourSurchargeRuleId: "old", brand: "OMODA", colourType: "dual", surchargeEur: 200, isActive: true,
    }] });
    const save = vi.spyOn(api, "updateOrderGeniusColourSurcharge").mockImplementation(async body => ({
      ...body, colourSurchargeRuleId: "new", isActive: true,
    }));
    render(<BomAdminPanel isAdmin={true} />);
    await act(async () => { await Promise.resolve(); });
    expect(screen.getByLabelText("Search BOM").getAttribute("placeholder")).toContain("HEV, CH, Active");
    fireEvent.click(screen.getByText("Edit tools"));
    const charge = screen.getByLabelText("EXLANTIX Special surcharge");
    expect(screen.getByLabelText<HTMLInputElement>("NEWCO Dual surcharge").value).toBe("");
    expect(screen.getByLabelText<HTMLInputElement>("OMODA Dual surcharge").value).toBe("200");
    fireEvent.change(charge, { target: { value: "0" } });
    const form = charge.closest("form");
    if (!form) throw new Error("Missing surcharge form");
    await act(async () => { fireEvent.submit(form); });
    expect(save).toHaveBeenCalledTimes(1);
    expect(save).toHaveBeenCalledWith({ brand: "EXLANTIX", colourType: "special", surchargeEur: 0 });
  });

  it("selects a payment group within visible priced countries including phase-only prices and blocks an empty preview", async () => {
    const response = bomResponse("ET");
    const fobByCountry = Object.fromEntries(["SE", "GR", "HR"].map(code => [code, { baseFobEur: 11000 }]));
    vi.spyOn(api, "getBomAdmin").mockResolvedValue({
      ...response, countries: ["SE", "CH", "GR", "DK"], items: [{ ...response.items[0], fobByCountry, financeCountries: ["CH"],
        fobPeriodsByCountry: { CH: [{ periodId: "p1", countryCode: "CH", bomTemplate: "T-ET-**", validFrom: "2026-01-01",
          validTo: null, baseFobEur: 11400, allowedColourCodes: null, remark: null, rowVersion: 1 }] } }],
    });
    vi.mocked(api.getAccountCountryOptions).mockResolvedValue({
      items: ["SE", "CH", "GR", "HR", "DK"].map(code => ({
        countryCode: code, countryName: code, paymentTermCode: code === "SE" ? "TT" : "LC90",
        paymentMethod: null, lcDays: null,
      })),
    });
    const adjust = vi.spyOn(api, "adjustBomTemplatePhases").mockResolvedValue({
      fingerprint: "fp", changes: [], skipped: [{ countryCode: "GR", reason: "No positive FOB" }],
    });
    await act(async () => { render(<BomAdminPanel isAdmin={true} />); });
    fireEvent.click(screen.getByRole("button", { name: /OMODA ET/ }));
    fireEvent.click(screen.getByRole("button", { name: "Edit" }));
    const badge = screen.getByTitle("CH finance / CBU maintained").closest("sup");
    expect(badge?.textContent).toBe("P1%");
    fireEvent.click(screen.getByText("LC90 · 2"));
    expect(screen.getByLabelText<HTMLInputElement>("CH").checked).toBe(true);
    expect(screen.getByLabelText<HTMLInputElement>("GR").checked).toBe(true);
    expect(screen.getByLabelText<HTMLInputElement>("SE").checked).toBe(false);
    expect(screen.getByLabelText<HTMLInputElement>("DK").checked).toBe(false);
    expect(screen.queryByLabelText("HR")).toBeNull();
    const date = screen.getByLabelText<HTMLInputElement>("New phase start date");
    const now = new Date();
    expect(date.value).toBe(new Date(now.getTime() - now.getTimezoneOffset() * 60_000).toISOString().slice(0, 10));
    await act(async () => { fireEvent.click(within(screen.getByText("Preview phase").parentElement!).getByText("-300")); });
    expect(adjust).toHaveBeenCalledWith({ bomTemplate: "T-ET-**", materialCodes: ["T-ET"],
      countryCodes: ["CH", "GR"], validFrom: date.value, deltaEur: -300 });
    expect(screen.getByText(/GR · Skipped: No positive FOB/)).toBeTruthy();
    expect(screen.getByText("Confirm phases").closest("button")?.disabled).toBe(true);
  });

  it("previews each country and confirms a new phase without ever adjusting the default", async () => {
    const response = bomResponse("ET");
    vi.spyOn(api, "getBomAdmin").mockResolvedValue({ ...response, countries: ["CH", "GR"],
      items: [{ ...response.items[0], fobByCountry: { CH: { baseFobEur: 15000 }, GR: { baseFobEur: 14300 } } }] });
    const defaults = vi.spyOn(api, "adjustBomTemplateFobs");
    const phases = vi.spyOn(api, "adjustBomTemplatePhases").mockResolvedValue({
      fingerprint: "confirmed", skipped: [], changes: [
        { countryCode: "CH", oldBaseEur: 15000, newBaseEur: 15200, validFrom: "2027-01-15",
          validTo: null, previousFrom: "2026-03-01", periodId: null, priceSource: "Regular", nextPhase: 2, ended: false, previousTo: null },
        { countryCode: "GR", oldBaseEur: 14300, newBaseEur: 14500, validFrom: "2027-01-15",
          validTo: "2027-06-30", previousFrom: "2026-01-01", periodId: "existing", priceSource: "P2", nextPhase: 3, ended: true, previousTo: "2026-12-31" },
      ],
    });
    await act(async () => { render(<BomAdminPanel isAdmin={true} />); });
    fireEvent.click(screen.getByRole("button", { name: /OMODA ET/ }));
    fireEvent.click(screen.getByRole("button", { name: "Edit" }));
    const quick = screen.getByRole("button", { name: "Preview phase" }).parentElement!;
    fireEvent.change(screen.getByLabelText("New phase start date"), { target: { value: "" } });
    fireEvent.click(within(quick).getByText("+200"));
    expect(phases).not.toHaveBeenCalled();
    fireEvent.change(screen.getByLabelText("New phase start date"), { target: { value: "2027-01-15" } });
    await act(async () => fireEvent.click(within(quick).getByText("+200")));
    const params = { bomTemplate: "T-ET-**", countryCodes: ["CH", "GR"], materialCodes: ["T-ET"],
      validFrom: "2027-01-15", deltaEur: 200 };
    expect(phases).toHaveBeenCalledWith(params);
    const dialog = within(screen.getByRole("dialog", { name: /New FOB phase/ }));
    expect(dialog.getByText("P2 · 15,200")).toBeTruthy();
    expect(dialog.getByText("P3 · 14,500")).toBeTruthy();
    expect(dialog.getByText(/Ended 2026-12-31/)).toBeTruthy();
    expect(dialog.getByText("2027-06-30")).toBeTruthy();
    fireEvent.click(dialog.getByText("Cancel"));
    expect(phases).toHaveBeenCalledTimes(1);
    await act(async () => fireEvent.click(within(quick).getByText("+200")));
    await act(async () => fireEvent.click(screen.getByText("Confirm phases")));
    expect(phases).toHaveBeenLastCalledWith({ ...params, fingerprint: "confirmed" });
    expect(defaults).not.toHaveBeenCalled();
  });

  it("orders model groups by brand, numeric model and saved powertrain after reload", async () => {
    const identities: Array<[string, string, string]> = [
      ["JAECOO", "JAECOO5 HEV", "HEV"],
      ["OMODA", "OMODA10 ICE", "ICE"],
      ["OMODA", "OMODA5 BEV", "BEV"],
      ["OMODA", "OMODA5 REEV", "REEV"],
      ["OMODA", "OMODA5 SHS", "PHEV"],
      ["OMODA", "OMODA5 HEV", "HEV"],
      ["OMODA", "OMODA5 Other", "Other"],
      ["OMODA", "OMODA5 ICE", "ICE"],
      ["OMODA", "OMODA7 ICE", "ICE"],
      ["OMODA", "OMODA concept", "ICE"],
      ["OMODA", "OMODA5 MHEV", "MHEV"],
    ];
    const items = identities.map(([brand, modelName, powertrain], index) => ({
      ...bomResponse(modelName).items[0], brand, powertrain,
      materialCode: `CODE${index}`, bomTemplate: `T**${index}`,
    }));
    const response = { ...bomResponse("sample"), items };
    const getBom = vi.spyOn(api, "getBomAdmin").mockResolvedValue(response);
    const update = vi.spyOn(api, "updateSkuMetadata");
    const { container } = render(<BomAdminPanel isAdmin={true} />);
    await act(async () => { await Promise.resolve(); });
    const groupNames = () => Array.from(container.querySelectorAll(".bom-admin-model-group > [role=button]"))
      .map((element) => element.querySelector("span[title]")?.textContent);
    const expected = [
      "OMODA OMODA5 ICE", "OMODA OMODA5 HEV", "OMODA OMODA5 BEV", "OMODA OMODA5 SHS",
      "OMODA OMODA5 MHEV", "OMODA OMODA5 Other", "OMODA OMODA5 REEV",
      "OMODA OMODA7 ICE", "OMODA OMODA10 ICE", "OMODA OMODA concept", "JAECOO JAECOO5 HEV",
    ];
    expect(groupNames()).toEqual(expected);
    getBom.mockResolvedValue({ ...response, items: [...items].reverse() });
    fireEvent.change(screen.getByLabelText("Search BOM"), { target: { value: "HEV" } });
    await act(async () => { await vi.advanceTimersByTimeAsync(350); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Clear" })); });
    expect(groupNames()).toEqual(expected);
    expect(update).not.toHaveBeenCalled();
    expect(items.map((item) => item.powertrain)).toEqual(identities.map((identity) => identity[2]));
  });

  it.each([
    ["HEV", "HEV"], ["Other", "Other"], ["", "Needs confirmation"],
  ])("uses saved %s for both group and dropdown, never the BEV model name", async (saved, label) => {
    const response = bomResponse("OMODA5 BEV");
    response.items[0].powertrain = saved;
    vi.spyOn(api, "getBomAdmin").mockResolvedValue(response);
    const update = vi.spyOn(api, "updateSkuMetadata");
    const { container } = render(<BomAdminPanel isAdmin={true} />);
    await act(async () => { await Promise.resolve(); });
    const group = screen.getByRole("button", { name: /OMODA OMODA5 BEV/ });
    expect(group.textContent).toContain(`· ${label} ·`);
    fireEvent.click(group);
    fireEvent.click(screen.getByRole("button", { name: "Edit" }));
    expect(container.querySelector<HTMLInputElement>('input[name="powertrain"]')?.value).toBe(saved);
    expect(container.querySelector(".bom-edit-powertrain-select")?.textContent).toContain(label);
    expect(update).not.toHaveBeenCalled();
  });

  it.each([
    ["historical", null], ["not_yet_active", "2099-01-01"],
  ] as const)("copies a %s HEV without changing the source or losing its dates", async (status, effectiveFrom) => {
    const response = bomResponse("OMODA5 BEV");
    Object.assign(response.items[0], {
      powertrain: "HEV", materialCode: "T71506JBWMH0008", bomTemplate: "T71506J**MH0008",
      colourCode: "BW", colourHex: "#555555", interiorColorName: "Brown", remark: "New interior",
      fobByCountry: { SE: { baseFobEur: 15000, remark: "SE only" } },
      lifecycleStatus: status, effectiveFrom, isActive: false,
    });
    vi.spyOn(api, "getBomAdmin").mockResolvedValue(response);
    const create = vi.spyOn(api, "createMaterialSku").mockResolvedValue({ materialCode: "T71506JBWMH0011" });
    const price = vi.spyOn(api, "updateBomTemplateFob").mockResolvedValue({
      bomTemplate: "T71506J**MH0011", countryCode: "SE", baseFobEur: 15000, created: 1, updated: 0, cleared: 0, details: [],
    });
    const update = vi.spyOn(api, "updateSkuMetadata");
    render(<BomAdminPanel isAdmin={true} />);
    await act(async () => { await Promise.resolve(); });
    const group = screen.getByRole("button", { name: /OMODA OMODA5 BEV/ });
    if (group.getAttribute("aria-expanded") !== "true") await act(async () => { fireEvent.click(group); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Edit" })); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /Copy material/i })); });
    fireEvent.change(screen.getByPlaceholderText("New material code"), { target: { value: "T71506J**MH0011" } });
    if (status === "historical") fireEvent.click(within(screen.getByLabelText("Draft lifecycle status")).getByRole("button", { name: "Active" }));
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Add" })); });
    expect(create).toHaveBeenCalledWith(expect.objectContaining({
      materialCode: "T71506JBWMH0011", powertrain: "HEV", modelName: "OMODA5 BEV", lifecycleStatus: "active", remark: "New interior",
      effectiveFrom, interiorColorName: "Brown", colourHex: "#555555",
    }));
    expect(price).toHaveBeenCalledWith(expect.objectContaining({ countryCode: "SE", remark: "SE only" }));
    expect(response.items[0].powertrain).toBe("HEV");
    expect(response.items[0].lifecycleStatus).toBe(status);
    expect(update).not.toHaveBeenCalled();
  });

  it("asks to confirm a missing source powertrain instead of copying it as ICE", async () => {
    const response = bomResponse("OMODA5 HEV");
    response.items[0].powertrain = "";
    vi.spyOn(api, "getBomAdmin").mockResolvedValue(response);
    const create = vi.spyOn(api, "createMaterialSku");
    render(<BomAdminPanel isAdmin={true} />);
    await act(async () => { await Promise.resolve(); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /OMODA OMODA5 HEV/ })); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Edit" })); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /Copy material/i })); });
    expect(screen.getByText(/Choose and save the source template powertrain before copying/)).toBeTruthy();
    expect(screen.queryByPlaceholderText("New material code")).toBeNull();
    expect(create).not.toHaveBeenCalled();
  });

  it("requires an explicit powertrain when adding a new material", async () => {
    vi.spyOn(api, "getBomAdmin").mockResolvedValue(bomResponse("Existing"));
    const create = vi.spyOn(api, "createMaterialSku");
    const { container } = render(<BomAdminPanel isAdmin={true} />);
    await act(async () => { await Promise.resolve(); });
    fireEvent.click(screen.getByRole("button", { name: "+ Material" }));
    for (const [placeholder, value] of [
      ["Material Code", "T71506JBWMH0011"], ["Brand", "OMODA"], ["Model", "OMODA5 HEV"],
      ["Version", "Comfort"], ["Colour", "White"], ["Code", "BW"],
    ]) fireEvent.change(screen.getByPlaceholderText(placeholder), { target: { value } });
    expect(container.querySelector(".bom-add-powertrain-select")?.textContent).toContain("Choose powertrain");
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Add" })); });
    expect(screen.getByText("Missing: Powertrain")).toBeTruthy();
    expect(create).not.toHaveBeenCalled();
  });

  it("shows entry, mid and high trims in order within the same model and powertrain", async () => {
    const response = bomResponse("JAECOO7 ICE");
    const items = ["Exclusive-AWD", "Luxury-FWD", "Select-FWD"].map((version, index) => ({
      ...response.items[0], brand: "JAECOO", powertrain: "ICE", version,
      sourceFileName: "BOM", sourceSheetName: "JAECOO7 ICE", sourceRowNumber: [25, 14, 3][index],
      materialCode: `CODE${index}`, bomTemplate: `T5**000${index}`,
    }));
    vi.spyOn(api, "getBomAdmin").mockResolvedValue({ ...response, items });
    render(<BomAdminPanel isAdmin={true} />);
    await act(async () => { await Promise.resolve(); });
    fireEvent.click(screen.getByRole("button", { name: /JAECOO7 ICE/ }));
    expect(screen.getAllByText(/colour-SKUs ·/).map(el => el.textContent?.split(" ·")[0]))
      .toEqual(["Select-FWD", "Luxury-FWD", "Exclusive-AWD"]);
  });

  it("orders unfamiliar trims by comparable market prices without weighting colours or mixing countries", async () => {
    const response = bomResponse("Nova");
    const items = [
      // CH reverses the SE/CZ order by a large amount; NL lists only Zen.
      { version: "Air", fobByCountry: { SE: { finalFobEur: 18000 }, CZ: { baseFobEur: 12000 }, CH: { baseFobEur: 10000 } } },
      { version: "Orbit", fobByCountry: { SE: { finalFobEur: 15000 }, CZ: { baseFobEur: 11000 }, CH: { baseFobEur: 26000 } } },
      { version: "Zen", colourTier: "dual", fobByCountry: { SE: { finalFobEur: 15800, colourSurchargeEur: 1000 }, NL: { baseFobEur: 40000 } } },
      { version: "Zen", fobByCountry: { SE: { baseFobEur: 16000 } } },
      { version: "V10", fobByCountry: { SE: { baseFobEur: 0 } } },
      { version: "V2", fobByCountry: { SE: { status: "conflict", baseFobEur: 1 } } },
    ].map((item, index) => ({
      ...response.items[0], ...item, brand: "NEW", materialCode: `N${index}`, bomTemplate: `N**${index}`,
    }));
    vi.spyOn(api, "getBomAdmin").mockResolvedValue({ ...response, items });
    render(<BomAdminPanel isAdmin={true} />);
    await act(async () => { await Promise.resolve(); });
    fireEvent.click(screen.getByRole("button", { name: /NEW Nova/ }));
    expect(screen.getAllByText(/colour-SKUs ·/).map(el => el.textContent?.split(" ·")[0]))
      .toEqual(["Zen", "Orbit", "Air", "V2", "V10"]);
  });

  it("orders versions and BOM templates within a model independently of response order", async () => {
    const items = [
      { version: "Zulu", bomTemplate: "T5**0001" },
      { version: "Alpha", bomTemplate: "T5**0003" },
      { version: "Alpha", bomTemplate: "T5**0002" },
    ].map((identity, index) => ({
      ...bomResponse("OMODA5 HEV").items[0], ...identity,
      materialCode: `CODE${index}`, powertrain: "HEV",
    }));
    vi.spyOn(api, "getBomAdmin").mockResolvedValue({ ...bomResponse("sample"), items });
    const { container } = render(<BomAdminPanel isAdmin={true} />);
    await act(async () => { await Promise.resolve(); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /OMODA OMODA5 HEV/ })); });
    expect(screen.getAllByText(/^(Alpha|Zulu) ·/).map((element) => element.textContent?.split(" ·")[0]))
      .toEqual(["Alpha", "Zulu"]);
    expect(Array.from(container.querySelectorAll("tbody tr")).map((row) => row.querySelector("td")?.textContent))
      .toEqual(["T5**0002OMODA5 HEV", "T5**0003OMODA5 HEV", "T5**0001OMODA5 HEV"]);
  });

  it("keeps only the final A→B→A search intent and refreshes that key", async () => {
    const requests: Array<{ params: unknown; deferred: Deferred<any> }> = [];
    vi.spyOn(api, "getBomAdmin").mockImplementation((params) => {
      const request = { params, deferred: deferred<any>() };
      requests.push(request);
      return request.deferred.promise;
    });

    render(<BomAdminPanel isAdmin={true} />);
    expect(requests).toHaveLength(1);
    await act(async () => {
      requests[0].deferred.resolve(bomResponse("Initial"));
      await requests[0].deferred.promise;
    });

    const input = screen.getByPlaceholderText(/Search model/);
    fireEvent.change(input, { target: { value: "alpha" } });
    fireEvent.change(input, { target: { value: "beta" } });
    fireEvent.change(input, { target: { value: "alpha" } });
    fireEvent.keyDown(input, { key: "Enter" });
    await act(() => vi.advanceTimersByTimeAsync(349));
    expect(requests).toHaveLength(1);
    await act(() => vi.advanceTimersByTimeAsync(1));
    expect(requests.map(request => request.params)).toEqual([undefined, { search: "alpha" }]);
    await act(async () => { requests[1].deferred.resolve(bomResponse("Alpha")); });
    expect(document.body.textContent).toContain("Alpha");

  });

  it("does not let a stale response paint over the newer search", async () => {
    const requests: Array<{ params: unknown; deferred: Deferred<any> }> = [];
    vi.spyOn(api, "getBomAdmin").mockImplementation((params) => {
      const request = { params, deferred: deferred<any>() };
      requests.push(request);
      return request.deferred.promise;
    });

    render(<BomAdminPanel isAdmin={true} />);
    await act(async () => {
      requests[0].deferred.resolve(bomResponse("Initial"));
      await requests[0].deferred.promise;
    });

    const input = screen.getByPlaceholderText(/Search model/);
    fireEvent.change(input, { target: { value: "alpha" } });
    await act(() => vi.advanceTimersByTimeAsync(350));
    fireEvent.change(input, { target: { value: "beta" } });
    await act(() => vi.advanceTimersByTimeAsync(350));

    await act(async () => {
      requests[1].deferred.resolve(bomResponse("Stale Alpha"));
      await requests[1].deferred.promise;
      await Promise.resolve();
    });
    expect(requests).toHaveLength(3);
    expect(requests[2].params).toEqual({ search: "beta" });

    await act(async () => {
      requests[2].deferred.resolve(bomResponse("Fresh Beta"));
      await requests[2].deferred.promise;
    });
    expect(document.body.textContent).toContain("Fresh Beta");
    expect(document.body.textContent).not.toContain("Stale Alpha");
  });

  it("shows the backend colour decision without substituting a frontend default", async () => {
    const response = bomResponse("Pricing sample");
    response.items[0].colourTier = "dual";
    const items = response.items.map((item) => ({
      ...item, colourPricing: { status: "matched_amount", amount: 475, source: "model_colour" },
    }));
    vi.spyOn(api, "getBomAdmin").mockResolvedValue({ ...response, items });
    vi.spyOn(api, "getOrderGeniusSpecialColourSurcharges").mockResolvedValue({ items: [] });
    await act(async () => { render(<BomAdminPanel isAdmin={true} />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /OMODA Pricing sample/ })); });
    expect(screen.getByTitle(/dual · rule \+475€/)).toBeTruthy();
    expect(screen.queryByTitle(/dual · rule \+200€/)).toBeNull();
  });

  it("saves product fields once and waits for BOM and matrix readback without inventing a version", async () => {
    const response = bomResponse("Product sample");
    const refreshed = { ...response, items: response.items.map((item) => ({ ...item, version: "7 seats", powertrain: "HEV" })) };
    const readback = deferred<typeof response>();
    const matrixReadback = deferred<void>();
    vi.spyOn(api, "getBomAdmin").mockResolvedValueOnce(response).mockReturnValueOnce(readback.promise).mockResolvedValue(refreshed);
    const save = vi.spyOn(api, "updateSkuMetadata").mockResolvedValue({
      materialCodes: ["T-Product sample"], updated: 1,
      productFields: { brand: "OMODA", modelName: "Product sample", version: "7 seats", powertrain: "HEV" },
    });
    const remarkSave = vi.spyOn(api, "updateSkuRemark");
    const changed = vi.fn(() => matrixReadback.promise);
    await act(async () => { render(<BomAdminPanel isAdmin={true} onFobChanged={changed} />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /OMODA Product sample/ })); });
    fireEvent.click(screen.getByRole("button", { name: "Edit" }));
    fireEvent.change(screen.getByPlaceholderText("Version"), { target: { value: "7 seats" } });
    await act(async () => { fireEvent.click(screen.getByText("Save Changes")); });
    expect(save).toHaveBeenCalledTimes(1);
    expect(save).toHaveBeenCalledWith("T-Product sample", expect.objectContaining({ rowVersions: { "T-Product sample": 1 }, remark: "" }));
    expect(remarkSave).not.toHaveBeenCalled();
    expect(screen.getByText("Saving...").hasAttribute("disabled")).toBe(true);
    expect(screen.queryByText("Saved product fields.")).toBeNull();
    await act(async () => { readback.resolve(refreshed); await readback.promise; });
    expect(changed).toHaveBeenCalledOnce();
    expect(screen.getByText("Saving...").hasAttribute("disabled")).toBe(true);
    await act(async () => { matrixReadback.resolve(); await matrixReadback.promise; });
    expect(screen.getAllByText("Saved product fields.").length).toBeGreaterThan(0);
    expect((screen.getByPlaceholderText("Version") as HTMLInputElement).value).toBe("7 seats");
    expect(document.body.textContent).toContain("HEV");
    await act(async () => { fireEvent.click(screen.getByText("Save Changes")); });
    expect(save).toHaveBeenLastCalledWith("T-Product sample", expect.objectContaining({ rowVersions: { "T-Product sample": 1 } }));
  });

  it.each([null, [], ["W3"], ["W3", "CL"]] as Array<string[] | null>)("saves and reloads exact colour release scope %j", async (codes) => {
    vi.spyOn(api, "getBomAdmin").mockResolvedValue(bomResponse("Release sample"));
    const colours = [{ colourCode: "W3", colourName: "Water blue", colourHex: null },
      { colourCode: "CL", colourName: "Black", colourHex: "#111111" }];
    const period = { periodId: "p1", countryCode: "SE", bomTemplate: "T-Release sample-**",
      validFrom: "2026-10-01", validTo: "2026-10-31", baseFobEur: 14000,
      allowedColourCodes: codes, remark: null, rowVersion: 1 };
    vi.spyOn(api, "listBomTemplateFobPeriods")
      .mockResolvedValueOnce({ periods: [], materialCodes: ["T-Release sample"], usesPeriods: false, colours })
      .mockResolvedValue({ periods: [period], materialCodes: ["T-Release sample"], usesPeriods: true, colours });
    const save = vi.spyOn(api, "saveBomTemplateFobPeriod").mockResolvedValue(period);
    await act(async () => { render(<BomAdminPanel isAdmin={true} />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /OMODA Release sample/ })); });
    await act(async () => { fireEvent.click(screen.getByText("13,600")); });
    const dialog = screen.getByRole("dialog", { name: "Country template FOB periods" });
    await act(async () => { fireEvent.click(within(dialog).getByRole("button", { name: "New phase" })); });
    fireEvent.change(within(dialog).getByLabelText("From"), { target: { value: "2026-10-01" } });
    fireEvent.change(within(dialog).getByLabelText("To"), { target: { value: "2026-10-31" } });
    fireEvent.change(within(dialog).getByLabelText("Single base EUR"), { target: { value: "14000" } });
    if (codes !== null) {
      fireEvent.click(within(dialog).getByLabelText(/All colours, including future additions/));
      for (const code of ["W3", "CL"]) {
        if (!codes.includes(code)) fireEvent.click(within(dialog).getByLabelText(`Release ${code}`));
      }
    }
    await act(async () => { fireEvent.click(within(dialog).getByRole("button", { name: "Add phase" })); });
    expect(save).toHaveBeenCalledWith(expect.objectContaining({ allowedColourCodes: codes }));
    await act(async () => { fireEvent.click(within(dialog).getByRole("button", { name: /^P1/ })); });
    expect((within(dialog).getByLabelText(/All colours, including future additions/) as HTMLInputElement).checked).toBe(codes === null);
    for (const code of ["W3", "CL"]) {
      expect((within(dialog).getByLabelText(`Release ${code}`) as HTMLInputElement).checked).toBe(codes === null || codes.includes(code));
    }
  });

  it("uses one fixed editor, guards dirty focus and saves each phase by id without changing the default", async () => {
    vi.spyOn(api, "getBomAdmin").mockResolvedValue(bomResponse("Phases"));
    const colours = Array.from({ length: 8 }, (_, index) => ({ colourCode: `C${index}`, colourName: `Colour ${index}`, colourHex: null }));
    const periods: CountryTemplateFobPeriod[] = [
      { periodId: "first", countryCode: "SE", bomTemplate: "T-Phases-**", validFrom: "2026-08-01", validTo: "2026-08-31", baseFobEur: 14000, remark: null, rowVersion: 1, allowedColourCodes: null },
      { periodId: "second", countryCode: "SE", bomTemplate: "T-Phases-**", validFrom: "2026-10-01", validTo: null, baseFobEur: 14000, remark: null, rowVersion: 1, allowedColourCodes: ["C0", "C1", "C2", "C3"] },
    ];
    vi.spyOn(api, "listBomTemplateFobPeriods").mockImplementation(async () => ({ periods: [...periods], materialCodes: ["T-Phases"], usesPeriods: true, colours }));
    const save = vi.spyOn(api, "saveBomTemplateFobPeriod").mockImplementation(async (payload) => {
      const index = periods.findIndex((period) => period.periodId === payload.periodId);
      periods[index] = { ...periods[index], allowedColourCodes: payload.allowedColourCodes, rowVersion: periods[index].rowVersion + 1 };
      return periods[index];
    });
    const changed = vi.fn();
    await act(async () => { render(<BomAdminPanel isAdmin={true} onFobChanged={changed} />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /OMODA Phases/ })); });
    await act(async () => { fireEvent.click(screen.getByText("13,600")); });
    const dialog = screen.getByRole("dialog", { name: "Country template FOB periods" });
    expect(within(dialog).getAllByLabelText("Release C0")).toHaveLength(1);
    expect(within(dialog).queryByLabelText("From")).toBeNull();
    expect(within(dialog).getByText(/Released 8\/8/)).toBeTruthy();
    expect(within(dialog).getByText(/Released 4\/8/)).toBeTruthy();
    await act(async () => { fireEvent.click(within(dialog).getByRole("button", { name: /^P1/ })); });
    const firstEditor = within(dialog).getByRole("group", { name: "Editing P1" });
    expect(firstEditor.closest(".bom-fob-period-item")).toBeNull();
    expect(within(dialog).queryByRole("button", { name: /Save global default/ })).toBeNull();
    fireEvent.click(within(firstEditor).getByLabelText("Release C7"));
    expect(within(dialog).getByRole("button", { name: /^P2/ }).hasAttribute("disabled")).toBe(true);
    await act(async () => { fireEvent.click(within(firstEditor).getByRole("button", { name: /^Save P1/ })); });
    expect(save).toHaveBeenLastCalledWith(expect.objectContaining({ periodId: "first", allowedColourCodes: ["C0", "C1", "C2", "C3", "C4", "C5", "C6"] }));
    expect(periods[1].allowedColourCodes).toEqual(["C0", "C1", "C2", "C3"]);
    expect(within(dialog).getAllByRole("group", { name: /Editing P1/ })).toHaveLength(1);
    await act(async () => { fireEvent.click(within(dialog).getByRole("button", { name: /^P2/ })); });
    const secondEditor = within(dialog).getByRole("group", { name: "Editing P2" });
    expect(secondEditor.parentElement).toBe(firstEditor.parentElement);
    fireEvent.click(within(secondEditor).getByLabelText("Release C3"));
    await act(async () => { fireEvent.click(within(secondEditor).getByRole("button", { name: /^Save P2/ })); });
    expect(save).toHaveBeenLastCalledWith(expect.objectContaining({ periodId: "second", allowedColourCodes: ["C0", "C1", "C2"] }));
    expect(periods[0].allowedColourCodes).toHaveLength(7);
    await act(async () => { fireEvent.click(within(dialog).getByRole("button", { name: "New phase" })); });
    fireEvent.click(within(dialog).getByLabelText("Release C0"));
    await act(async () => { fireEvent.click(within(dialog).getByRole("button", { name: "Cancel changes" })); });
    expect(save).toHaveBeenCalledTimes(2);
    expect(within(dialog).getByRole("button", { name: /Save global default/ })).toBeTruthy();
    expect(within(dialog).queryByLabelText("From")).toBeNull();
  });

  it.each([null, [], ["W3"], ["W3", "CL"]] as Array<string[] | null>)("saves default colours %j without submitting a price or overwriting phases", async (codes) => {
    vi.spyOn(api, "getBomAdmin").mockResolvedValue(bomResponse("Global"));
    const colours = ["W3", "CL"].map((colourCode) => ({ colourCode, colourName: colourCode, colourHex: null }));
    vi.spyOn(api, "listBomTemplateFobPeriods").mockResolvedValue({ periods: [], materialCodes: ["T-Global", "T-Global-hidden"], usesPeriods: false, colours, defaultAllowedColourCodes: null });
    const save = vi.spyOn(api, "updateBomTemplateFob").mockResolvedValue({ bomTemplate: "T-Global-**", countryCode: "SE", baseFobEur: null, updated: 0, created: 0, cleared: 0, details: [] });
    const phaseSave = vi.spyOn(api, "saveBomTemplateFobPeriod");
    await act(async () => { render(<BomAdminPanel isAdmin={true} />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /OMODA Global/ })); });
    await act(async () => { fireEvent.click(screen.getByText("13,600")); });
    const dialog = screen.getByRole("dialog", { name: "Country template FOB periods" });
    expect(within(dialog).queryByLabelText("From")).toBeNull();
    if (codes !== null) {
      fireEvent.click(within(dialog).getByLabelText(/All colours, including future additions/));
      for (const code of ["W3", "CL"]) if (!codes.includes(code)) fireEvent.click(within(dialog).getByLabelText(`Release ${code}`));
    }
    await act(async () => { fireEvent.click(within(dialog).getByRole("button", { name: /Save global default/ })); });
    expect(save).toHaveBeenCalledWith(expect.objectContaining({ allowedColourCodes: codes, materialCodes: ["T-Global", "T-Global-hidden"] }));
    expect(within(dialog).getByText(/2 material codes/)).toBeTruthy();
    expect(save.mock.calls[0][0]).not.toHaveProperty("baseFobEur");
    expect(phaseSave).not.toHaveBeenCalled();
    expect((within(dialog).getByLabelText("Base FOB EUR") as HTMLInputElement).value).toBe("13600");
    expect(within(dialog).getByRole("button", { name: /Save global default/ }).hasAttribute("disabled")).toBe(false);
  });

  it("opens country periods outside the BOM card and keeps the draft after a save failure", async () => {
    vi.spyOn(api, "getBomAdmin").mockResolvedValue(bomResponse("Period sample"));
    vi.spyOn(api, "listBomTemplateFobPeriods").mockResolvedValue({ periods: [], materialCodes: ["T-Period sample"], usesPeriods: false, colours: [] });
    const save = vi.spyOn(api, "saveBomTemplateFobPeriod").mockRejectedValue(new Error("Country price conflict"));
    await act(async () => { render(<BomAdminPanel isAdmin={true} />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /OMODA Period sample/ })); });
    await act(async () => { fireEvent.click(screen.getByText("13,600")); });
    const dialog = screen.getByRole("dialog", { name: "Country template FOB periods" });
    expect(dialog.closest(".bom-admin-panel")).toBeNull();
    expect(dialog.parentElement?.classList.contains("bom-fob-period-backdrop")).toBe(true);
    expect(api.listBomTemplateFobPeriods).toHaveBeenCalledWith({ bomTemplate: "T-Period sample-**", countryCode: "SE" });
    await act(async () => { fireEvent.click(within(dialog).getByRole("button", { name: "New phase" })); });
    fireEvent.change(within(dialog).getByLabelText("From"), { target: { value: "2026-08-01" } });
    fireEvent.change(within(dialog).getByLabelText("To"), { target: { value: "2026-08-31" } });
    const base = within(dialog).getByLabelText("Single base EUR") as HTMLInputElement;
    fireEvent.change(base, { target: { value: "14000" } });
    await act(async () => { fireEvent.click(within(dialog).getByRole("button", { name: "Add phase" })); });
    expect(save).toHaveBeenCalledWith(expect.objectContaining({ countryCode: "SE", bomTemplate: "T-Period sample-**", validFrom: "2026-08-01", validTo: "2026-08-31", baseFobEur: 14000 }));
    expect(base.value).toBe("14000");
    expect(within(dialog).getByText("Country price conflict")).toBeTruthy();
    fireEvent.keyDown(dialog, { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("shows latest-start Single base with Pn without changing the default input", async () => {
    const response = bomResponse("Period summary");
    const periods = [
      { periodId: "past", countryCode: "SE", bomTemplate: "T-Period summary-**", validFrom: "2026-07-01", validTo: "2026-08-31", baseFobEur: 14000, remark: null, rowVersion: 1, allowedColourCodes: null },
      { periodId: "future", countryCode: "SE", bomTemplate: "T-Period summary-**", validFrom: "2027-01-01", validTo: null, baseFobEur: 15000, remark: null, rowVersion: 1, allowedColourCodes: null },
    ];
    vi.spyOn(api, "getBomAdmin").mockResolvedValue({ ...response, items: response.items.map((item) => ({ ...item, fobPeriodsByCountry: { SE: periods } })) });
    vi.spyOn(api, "listBomTemplateFobPeriods").mockResolvedValue({ periods, materialCodes: ["T-Period summary"], usesPeriods: true, colours: [] });
    await act(async () => { render(<BomAdminPanel isAdmin={true} />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /OMODA Period summary/ })); });
    expect(screen.getByText("P2")).toBeTruthy();
    const price = screen.getByText("15,000");
    expect(price.closest("td")?.title).toContain("Undated default: 13,600");
    expect(price.closest("td")?.title).toContain("Management summary, not a quote for today");
    await act(async () => { fireEvent.click(price); });
    expect((screen.getByLabelText("Base FOB EUR") as HTMLInputElement).value).toBe("13600");
    expect(document.body.textContent).toContain("T-Period summary-**");
  });

  it("confirms the server-priced default once before deleting the last period", async () => {
    vi.spyOn(api, "getBomAdmin").mockResolvedValue(bomResponse("Restore sample"));
    vi.spyOn(api, "listBomTemplateFobPeriods")
      .mockResolvedValueOnce({ periods: [{ periodId: "p1", countryCode: "SE", bomTemplate: "T-Restore sample-**", validFrom: "2026-08-01", validTo: "2026-08-31", baseFobEur: 14000, remark: null, rowVersion: 1, allowedColourCodes: [] }], materialCodes: ["T-Restore sample"], usesPeriods: true, colours: [] })
      .mockResolvedValue({ periods: [], materialCodes: ["T-Restore sample"], usesPeriods: false, colours: [] });
    const impact = { periodId: "p1", fingerprint: "fp", lastPeriod: true, defaultBaseFobEur: 13000 };
    const remove = vi.spyOn(api, "deleteBomTemplateFobPeriod")
      .mockResolvedValueOnce({ ...impact, deleted: false })
      .mockResolvedValue({ ...impact, deleted: true });
    const changed = vi.fn();
    await act(async () => { render(<BomAdminPanel isAdmin={true} onFobChanged={changed} />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /OMODA Restore sample/ })); });
    await act(async () => { fireEvent.click(screen.getByText("13,600")); });
    await act(async () => { fireEvent.click(within(screen.getByRole("dialog")).getByRole("button", { name: /^P1/ })); });
    await act(async () => { fireEvent.click(within(screen.getByRole("dialog")).getByRole("button", { name: /Delete selected phase/ })); });
    expect(remove).toHaveBeenLastCalledWith("p1", 1, undefined);
    expect(screen.getByText(/undated Single base 13,000 EUR/)).toBeTruthy();
    expect(changed).not.toHaveBeenCalled();
    await act(async () => { fireEvent.click(screen.getByText("Confirm remove period")); });
    expect(remove).toHaveBeenLastCalledWith("p1", 1, "fp");
    expect(changed).toHaveBeenCalledOnce();
    expect(within(screen.getByRole("dialog")).getByRole("button", { name: /Save global default/ })).toBeTruthy();
    expect(within(screen.getByRole("dialog")).queryByRole("button", { name: /^P1/ })).toBeNull();
  });

  it("switches between the filtered table and its FOB ranges without reloading or resetting the search", async () => {
    const query = "hev，premium,exclusive,nl,ch,active";
    const item = { ...bomResponse("J5").items[0], powertrain: "HEV", version: "Premium-FWD" };
    const getBom = vi.spyOn(api, "getBomAdmin").mockResolvedValue({
      countries: ["CH", "NL"], items: [
        { ...item, fobByCountry: { NL: { baseFobEur: 13700 }, CH: { finalFobEur: 14500 }, SE: { baseFobEur: 98000 } } },
        { ...item, materialCode: "B", bomTemplate: "B**", version: "Exclusive-AWD",
          fobByCountry: { NL: { baseFobEur: 11000 }, CH: { baseFobEur: 12000 } },
          fobPeriodsByCountry: {
            NL: [{ validFrom: "2027-01-01", baseFobEur: 15100 }, { validFrom: "2026-01-01", baseFobEur: 14100 }],
            CH: [{ validFrom: "2027-01-01", baseFobEur: 0 }],
          } },
      ],
    });
    await act(async () => { render(<BomAdminPanel isAdmin={true} />); });
    fireEvent.change(screen.getByLabelText("Search BOM"), { target: { value: query } });
    await act(() => vi.advanceTimersByTimeAsync(350));
    expect(getBom).toHaveBeenLastCalledWith({ search: query });
    fireEvent.click(screen.getByRole("button", { name: /OMODA J5/ }));
    expect(screen.getByText("15,100")).toBeTruthy();
    const calls = getBom.mock.calls.length;
    fireEvent.click(screen.getByRole("button", { name: "Price chart" }));
    const chart = within(screen.getByRole("region", { name: "FOB price chart" }));
    const [nl, ch] = chart.getAllByRole("group");
    expect(nl.textContent).toContain("Exclusive-AWD15,100");
    expect(nl.textContent).toContain("Premium-FWD13,700");
    expect(ch.textContent).toBe("CHPremium-FWD14,500");
    expect(chart.queryByText("98,000")).toBeNull();
    fireEvent.change(chart.getByLabelText("Chart country"), { target: { value: "CH" } });
    expect(chart.getAllByRole("group")).toHaveLength(1);
    fireEvent.click(screen.getByRole("button", { name: "Table" }));
    expect(screen.getByLabelText<HTMLInputElement>("Search BOM").value).toBe(query);
    expect(screen.getByRole("button", { name: /OMODA J5/ }).getAttribute("aria-expanded")).toBe("true");
    expect(getBom).toHaveBeenCalledTimes(calls);
  });

  it("does not chart missing, paused or disputed prices as a zero or a fallback quote", async () => {
    const item = bomResponse("J5").items[0];
    vi.spyOn(api, "getBomAdmin").mockResolvedValue({
      countries: ["CH", "NL", "SE"], items: [{ ...item,
        fobByCountry: { NL: { status: "conflict", baseFobEur: 20000 }, CH: { finalFobEur: 12500 } },
        fobPeriodsByCountry: { CH: [{ validFrom: "2026-01-01", baseFobEur: 0 }] },
      }],
    });
    await act(async () => { render(<BomAdminPanel isAdmin={true} />); });
    fireEvent.click(screen.getByRole("button", { name: "Price chart" }));
    expect(screen.getByText("No confirmed FOB prices for this selection.")).toBeTruthy();
  });

  it("searches the target country's rows and renders only NL plus that country; Clear restores all columns", async () => {
    const response = bomResponse("Country columns");
    const item = { ...response.items[0], fobByCountry: { NL: { finalFobEur: 12000 }, CH: { finalFobEur: 13600 }, SE: { finalFobEur: 14000 } } };
    const getBom = vi.spyOn(api, "getBomAdmin").mockImplementation(async (params) => ({
      ...response, items: [item], countries: params?.country ? ["NL", params.country] : ["NL", "CH", "SE"],
      activeFobCountries: ["NL", "CH", "SE"],
    }));
    await act(async () => { render(<BomAdminPanel isAdmin={true} />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /OMODA Country columns/ })); });
    const input = screen.getByPlaceholderText(/Search model/);
    fireEvent.change(input, { target: { value: "CH" } });
    await act(() => vi.advanceTimersByTimeAsync(350));
    expect(getBom).toHaveBeenLastCalledWith({ country: "CH" });
    expect(screen.getAllByRole("columnheader").map((cell) => cell.textContent).filter((text) => /^(NL|CH|SE)/.test(text || ""))).toEqual(["NL", "CH"]);
    expect(screen.getByText("12,000")).toBeTruthy();
    expect(screen.queryByText("14,000")).toBeNull();
    const calls = getBom.mock.calls.length;
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: /^Clear$/ })); });
    await act(() => vi.advanceTimersByTimeAsync(350));
    expect(getBom).toHaveBeenCalledTimes(calls + 1);
    expect(getBom).toHaveBeenLastCalledWith(undefined);
    expect(document.activeElement).toBe(input);
    expect(screen.getAllByRole("columnheader").map((cell) => cell.textContent).filter((text) => /^(NL|CH|SE)/.test(text || ""))).toEqual(["NL", "CH", "SE"]);
  });
});
