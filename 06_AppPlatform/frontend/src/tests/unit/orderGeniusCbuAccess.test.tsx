// @vitest-environment jsdom
import { cleanup, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { api } from "../../api/client";
import { OrderGeniusCbuPage } from "../../pages/OrderGeniusCbuPage";
import type { CountryPaymentTerm } from "../../types/orderGenius";

function country(countryCode: string): CountryPaymentTerm {
  return { countryCode, countryName: countryCode, paymentTermCode: "TT", paymentMethod: "TT", lcDays: null };
}

beforeEach(() => {
  vi.spyOn(api, "getAccountCountryOptions").mockResolvedValue({ items: [country("NL")] });
  vi.spyOn(api, "getCountryMaterialFinanceOptions").mockImplementation(async ({ country }) => ({
    countryCode: country, paymentTermCode: "TT", brands: [], models: [], powertrains: [],
    versions: [], colours: [], materialCodes: [],
  }));
  vi.spyOn(api, "listCountryMaterialFinance").mockResolvedValue({ items: [] });
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

it.each([["", "CH"], ["?country=NL", "CH"], ["?country=si", "SI"]])(
  "waits for assigned countries before using a CBU link %s",
  async (query, expected) => {
    vi.spyOn(api, "getOrderGeniusCountries").mockResolvedValue({ items: [country("CH"), country("SI")] });
    render(<MemoryRouter initialEntries={["/product/order-genius/cbu" + query]}><OrderGeniusCbuPage /></MemoryRouter>);
    expect(screen.getByRole("status").textContent).toContain("Loading assigned countries");
    expect(api.getCountryMaterialFinanceOptions).not.toHaveBeenCalled();
    expect(api.listCountryMaterialFinance).not.toHaveBeenCalled();
    const selector = await screen.findByRole("combobox", { name: "Country" });
    expect(within(selector).getAllByRole("option").map(option => option.textContent)).toEqual(["CH", "SI"]);
    expect(api.getAccountCountryOptions).not.toHaveBeenCalled();
    await waitFor(() => {
      for (const queryApi of [api.getCountryMaterialFinanceOptions, api.listCountryMaterialFinance]) {
        expect(queryApi).toHaveBeenCalledTimes(1);
        expect(queryApi).toHaveBeenCalledWith(expect.objectContaining({ country: expected }));
      }
    });
  },
);

it("does not load finance or show the import panel when no country is assigned", async () => {
  vi.spyOn(api, "getOrderGeniusCountries").mockResolvedValue({ items: [] });
  render(<MemoryRouter initialEntries={["/?country=NL"]}><OrderGeniusCbuPage /></MemoryRouter>);
  expect((await screen.findByRole("alert")).textContent).toContain("No countries assigned");
  expect(screen.queryByRole("combobox")).toBeNull();
  expect(api.getCountryMaterialFinanceOptions).not.toHaveBeenCalled();
  expect(api.listCountryMaterialFinance).not.toHaveBeenCalled();
});

it("keeps NL as the default when authorized", async () => {
  vi.spyOn(api, "getOrderGeniusCountries").mockResolvedValue({ items: [country("CH"), country("NL")] });
  render(<MemoryRouter><OrderGeniusCbuPage /></MemoryRouter>);
  await screen.findByRole("combobox", { name: "Country" });
  await waitFor(() => expect(api.listCountryMaterialFinance).toHaveBeenCalledWith(expect.objectContaining({ country: "NL" })));
});

it("stays closed when the country check fails", async () => {
  vi.spyOn(api, "getOrderGeniusCountries").mockRejectedValue(new Error("Unable to verify access"));
  render(<MemoryRouter><OrderGeniusCbuPage /></MemoryRouter>);
  expect((await screen.findByRole("alert")).textContent).toContain("Unable to verify access");
  expect(api.getCountryMaterialFinanceOptions).not.toHaveBeenCalled();
  expect(api.listCountryMaterialFinance).not.toHaveBeenCalled();
});
