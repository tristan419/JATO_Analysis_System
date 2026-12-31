// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import SwissRegionsPage from "../../pages/SwissRegionsPage";
import { distanceM, nearbyBoundary } from "../../pages/swissBusinesses";
import { siteGrid } from "../../pages/swissPointLayers";
import { readDriveTime } from "../../pages/swissDriveTime";
import { cantonReach, catchmentLoads, proximity, sampleReach, storeCapacity } from "../../pages/SwissRadiusCoverage";
import { contextPoints, districts, malls, samples } from "../../pages/swissContext";
import residents from "../../assets/swiss-residents-2025.json";
import quarterly from "../../assets/swiss-residents-quarterly.json";
import income from "../../assets/swiss-income.json";
import { network, salesSites } from "../../pages/swissSales";
import { gridPoint, populationReach } from "../../pages/SwissPopulation";
import population from "../../assets/swiss-population-2025.json";
import { filterMenuByRole, MEGA_MENU_ITEMS } from "../../utils/pageNavigation";

const { user, request, session } = vi.hoisted(() => ({
  session: { signedIn: true },
  user: { username: "tester", role: "viewer", primaryCountry: "DE", secondaryCountries: ["CH"] },
  request: vi.fn(),
}));
vi.mock("../../contexts/AuthContext", () => ({ useAuth: () => ({ user, token: session.signedIn ? "test" : null }) }));
vi.mock("../../api/core", () => ({ request }));
let testMap: object | undefined;
vi.mock("maplibre-gl", () => ({
  Map: class { constructor() { if (!testMap) throw new Error("WebGL unavailable"); return testMap; } },
  NavigationControl: class {},
  LngLatBounds: class { extend() {} },
  Popup: class {
    setLngLat() { return this; }
    setText(text: string) { popupText(text); return this; }
    isOpen() { return false; }
    addTo() {}
    remove() {}
  },
  Marker: class {
    constructor(private options: { element: HTMLElement }) {}
    setLngLat() { return this; }
    addTo() { document.body.append(this.options.element); return this; }
    remove() { this.options.element.remove(); }
  },
}));
const popupText = vi.fn();
beforeEach(() => {
  request.mockResolvedValue({ months: {} });
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({ elements: [] })));
});
afterEach(() => {
  cleanup();
  testMap = undefined;
  vi.unstubAllGlobals();
  request.mockReset();
  session.signedIn = true;
  user.role = "viewer";
  user.secondaryCountries = ["CH"];
});

it("keeps planned locations out of competitor counts and recalculates coverage for the visible sites", async () => {
  request.mockResolvedValue({ months: {}, plannedDealers: [
    { name: "Garage A", address: "8001 Zürich", lat: 47.37, lon: 8.54, plannedMonth: "2027-02" },
    { name: "Garage B", address: "1201 Genève", lat: 46.21, lon: 6.14, plannedMonth: "2027-02", approximate: true },
  ] });
  render(<SwissRegionsPage />);
  await screen.findByText("461 sites");
  expect(document.querySelector(".swiss-presets")).toBeNull();
  fireEvent.click(screen.getByLabelText("O&J planned sites"));
  fireEvent.click(screen.getByLabelText("Competitor sites"));
  expect(screen.getByText("2 sites")).toBeTruthy();
  expect(screen.queryByLabelText("Co-located sites only")).toBeNull();
  expect(screen.getByText(/GE · O&J · Planned 2027-02 · Approximate/)).toBeTruthy();
  expect(screen.getByLabelText("Planned network summary").textContent).toContain("2 planned sites · 2 dealers · 1 approximate pin");
  fireEvent.change(screen.getByLabelText("Search planned sites"), { target: { value: "8001" } });
  expect(screen.getByText("1 site")).toBeTruthy();
  expect(screen.getByLabelText("Planned network summary").textContent).toContain("1 planned site · 1 dealer");
  const site = screen.getByRole("button", { name: /Garage A/ });
  const panel = screen.getByRole("complementary", { name: "O&J planned sites" });
  panel.scrollTop = 320;
  fireEvent.click(site);
  expect(panel.scrollTop).toBe(0);
  expect(screen.getByLabelText("Site details").textContent).toContain("8001 Zürich");
  expect(screen.getByRole("link", { name: /Directions/ }).getAttribute("href")).toContain("destination=47.37,8.54");
  fireEvent.click(screen.getByRole("button", { name: "Close site details" }));
  expect(screen.queryByLabelText("Site details")).toBeNull();
  expect(screen.getByLabelText<HTMLInputElement>("Search planned sites").value).toBe("8001");
  fireEvent.click(screen.getByText("Straight-line radius · Visible sites"));
  const reach = populationReach(population, [{ lat: 47.37, lon: 8.54 }], 20);
  expect(await screen.findByText(new RegExp(reach.reached.toLocaleString("en-US") + " people"))).toBeTruthy();
  fireEvent.change(screen.getByLabelText("Canton"), { target: { value: "GE" } });
  expect(screen.getByText("0 sites")).toBeTruthy();
  expect(screen.queryByLabelText("Population reach")).toBeNull();
  fireEvent.click(screen.getByText("Reset view"));
  fireEvent.click(screen.getByLabelText("Competitor sites"));
  fireEvent.click(screen.getByLabelText("O&J planned sites"));
  expect(screen.getByText("461 sites")).toBeTruthy();
  expect(screen.queryByText("Garage A")).toBeNull();
});

it("uses canton geometry for registrations and keeps four modes for point layers", async () => {
  request.mockResolvedValue({ months: { "2026-11": { cars: { ZH: 15 } } },
    plannedDealers: [{ name: "A", address: "Bern", lat: 46.9, lon: 7.4, plannedMonth: "2027-01" }] });
  render(<SwissRegionsPage />);
  await screen.findByText("461 sites");
  expect(screen.getByText("Test sites").closest(".swiss-streets")).toBeTruthy();
  expect(screen.getByText("BYD ↗").tagName).toBe("STRONG");
  expect(screen.getByText(/19 open · 17 soft launches/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Competitor sites"));
  fireEvent.click(screen.getByLabelText("Registrations"));
  expect(screen.queryByText("Heatmap")).toBeNull();
  expect(screen.getByLabelText("Zürich · 15")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Registrations"));
  for (const layer of ["O&J planned sites", "Population density", "Public charging", "Retail areas"]) {
    fireEvent.click(screen.getByLabelText(layer, { selector: "input" }));
    for (const mode of ["Points", "Clusters", "Heatmap", "Grid"]) {
      const button = screen.getByText(mode);
      fireEvent.click(button);
      expect(button.getAttribute("aria-pressed")).toBe("true");
    }
    expect(screen.getByLabelText<HTMLInputElement>("Show counts").checked).toBe(false);
    fireEvent.click(screen.getByLabelText(layer, { selector: "input" }));
  }
});

it("opens the verified national network, deduplicates addresses and links canton and brand filters", async () => {
  request.mockResolvedValue({ months: { "2026-11": { cars: { ZH: 15 } } } });
  render(<SwissRegionsPage />);
  await screen.findByText("461 sites");
  expect(screen.getByText("Clusters").getAttribute("aria-pressed")).toBe("true");
  fireEvent.click(screen.getByLabelText("Co-located sites only"));
  expect(screen.getByText("84 sites")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Co-located sites only"));
  fireEvent.click(screen.getByText("Tesla"));
  expect(screen.getByText("SALES NETWORK · Checked 2026-12-23")).toBeTruthy();
  expect(screen.getByText("13 sites")).toBeTruthy();
  await screen.findByLabelText("Zürich · 15");
  expect(JSON.parse(request.mock.calls[1][1].body)).toEqual({ make: ["TESLA"] });
  fireEvent.click(screen.getByLabelText("Zürich · 15"));
  expect(screen.getByText("2 sites")).toBeTruthy();
  for (const name of ["Points", "Grid", "Heatmap", "Clusters"]) {
    fireEvent.click(screen.getByText(name));
    expect(screen.getByText("2 sites")).toBeTruthy();
  }
  fireEvent.click(screen.getByText("Reset view"));
  expect(screen.getByText("461 sites")).toBeTruthy();
  fireEvent.click(screen.getByText("Grid"));
  const labels = screen.getByLabelText<HTMLInputElement>("Show counts");
  expect(labels.checked).toBe(false);
  fireEvent.click(labels);
  fireEvent.click(screen.getByText("Clusters"));
  expect(screen.queryByLabelText("Show counts")).toBeNull();
  fireEvent.click(screen.getByText("Grid"));
  expect(screen.getByLabelText<HTMLInputElement>("Show counts").checked).toBe(true);
  expect(fetch).not.toHaveBeenCalled();
});

it("can request an empty plan without treating test sites as O&J, then refresh published data", async () => {
  user.role = "admin";
  request.mockResolvedValueOnce({ months: {}, mapNotes: [] })
    .mockResolvedValueOnce({ months: { "2026-11": { cars: { ZH: 15 } } }, mapNotes: [],
      plannedDealers: [{ name: "Plan ZH", address: "Zurich", lat: 47.37, lon: 8.54, plannedMonth: "2027-01" }] });
  render(<SwissRegionsPage />);
  await screen.findByText(/No canton reports published/);
  fireEvent.click(screen.getByLabelText("O&J planned sites"));
  expect(screen.getByText(/No O&J planned sites/)).toBeTruthy();
  expect(screen.queryByLabelText("Planned network summary")).toBeNull();
  expect(screen.queryByLabelText("Zürich · —")).toBeNull();
  fireEvent.click(screen.getByText("Refresh map data"));
  await screen.findByLabelText("Planned network summary");
  expect(screen.getByLabelText("Zürich · 15 · Pinned")).toBeTruthy();
});

function setupMap() {
  const canvas = document.createElement("div");
  const layers: string[] = [];
  const addSource = vi.fn();
  const on = vi.fn();
  const queryRenderedFeatures = vi.fn();
  const setFeatureState = vi.fn();
  const setPaintProperty = vi.fn();
  vi.stubGlobal("ResizeObserver", class { observe() {} disconnect() {} });
  testMap = {
    style: {}, getStyle: () => ({ layers: [] }), getCanvasContainer: () => canvas,
    unproject: ([x]: number[]) => ({ lng: 7 + x / 100, lat: 47 }),
    getPadding: () => ({ left: 0, right: 0 }), getCenter: () => ({ toArray: () => [8, 47] }), getZoom: () => 8,
    on(event: string, handler: string | (() => void), delegate?: unknown) {
      on(event, handler, delegate);
      if (event === "load" && typeof handler === "function") handler();
    },
    queryRenderedFeatures, setFeatureState, easeTo: vi.fn(),
    off: vi.fn(), addControl: vi.fn(), fitBounds: vi.fn(), resize: vi.fn(), remove: vi.fn(), setPaintProperty,
    addSource, getSource: () => true, removeSource: vi.fn(), getLayer: (id: string) => layers.includes(id),
    addLayer({ id }: { id: string }, before?: string) { layers.splice(before ? layers.indexOf(before) : layers.length, 0, id); },
    removeLayer(id: string) { layers.splice(layers.indexOf(id), 1); },
  };
  return { canvas, layers, addSource, on, queryRenderedFeatures, setFeatureState, setPaintProperty };
}

it("previews and selects the canton without shading, but gives the site click priority", async () => {
  const { on, queryRenderedFeatures, setFeatureState } = setupMap();
  request.mockResolvedValue({ months: { "2026-11": { cars: { ZH: 15 } } } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Zürich · 15");
  expect(screen.getByLabelText<HTMLInputElement>("Registrations").checked).toBe(false);
  expect(screen.getByLabelText<HTMLInputElement>("O&J planned sites").disabled).toBe(true);
  const move = on.mock.calls.filter(([event]) => event === "mousemove").at(-1)?.[1];
  const click = (id: string, properties: object) => {
    const listener = on.mock.calls.filter(([event, layer]) => event === "click" && layer === id).at(-1)?.[2];
    act(() => listener({ point: {}, features: [{ properties }], originalEvent: { detail: 1 } }));
  };
  queryRenderedFeatures.mockReturnValue([{ source: "cantons", properties: { code: "ZH" } }]);
  act(() => move({ point: {}, lngLat: {} }));
  expect(setFeatureState).toHaveBeenCalledWith({ source: "cantons", id: "ZH" }, { hover: true });
  expect(popupText).toHaveBeenCalledWith(expect.stringMatching(/Zürich · ZH.*2026-11.*15 registrations/s));
  expect(screen.queryByLabelText("Selected canton")).toBeNull();
  click("cantons", { code: "ZH" });
  expect(screen.getByLabelText("Selected canton").textContent).toContain("Zürich · 15");
  expect(setFeatureState).toHaveBeenCalledWith({ source: "cantons", id: "ZH" }, { hover: false });
  click("cantons", { code: "ZH" });
  queryRenderedFeatures.mockReturnValue([{ source: "swiss-site", layer: { id: "site-points", type: "circle" } }]);
  click("cantons", { code: "ZH" });
  click("site-points", { index: 0 });
  expect(screen.queryByLabelText("Selected canton")).toBeNull();
  expect(document.querySelector(".swiss-site-focus")?.textContent).toBe(screen.getByLabelText("Site details").querySelector("h2")?.textContent);
  fireEvent.click(screen.getByLabelText("Close site details"));
  expect(document.querySelector(".swiss-site-focus")).toBeNull();
});

it("keeps plans above a single analysis layer and restores a named sketch with its filters", async () => {
  const { canvas, layers, addSource } = setupMap();
  request.mockResolvedValueOnce({ months: { "2026-11": { cars: { ZH: 15 } } }, mapNotes: [],
    plannedDealers: [{ name: "Plan ZH", address: "Zürich", lat: 47.37, lon: 8.54, plannedMonth: "2027-01" }] })
    .mockImplementationOnce((_url, { body }) => Promise.resolve([{ ...JSON.parse(body), id: "a".repeat(32) }]));
  render(<SwissRegionsPage />);
  fireEvent.click(await screen.findByLabelText("O&J planned sites"));
  for (const label of ["Competitor sites", "Public charging", "Registrations"]) fireEvent.click(screen.getByLabelText(label));
  fireEvent.change(screen.getByLabelText("Search planned sites"), { target: { value: "Plan" } });
  fireEvent.click(screen.getByText("Heatmap"));
  await waitFor(() => expect(layers).toContain("charging-density"));
  expect(layers.filter(id => id.endsWith("-density"))).toEqual(["charging-density"]);
  expect(layers.at(-1)).toBe("plan-points");
  fireEvent.click(screen.getByText("Layer views · 0"));
  fireEvent.click(screen.getByText("+ Layer view"));
  fireEvent.change(screen.getByLabelText("Layer view name"), { target: { value: "Launch route" } });
  fireEvent.click(screen.getByText("Draw line"));
  fireEvent.click(canvas, { clientX: 10 });
  expect(screen.getByText<HTMLButtonElement>("Save view").disabled).toBe(true);
  fireEvent.click(canvas, { clientX: 15 });
  fireEvent.click(screen.getByText("Undo point"));
  fireEvent.click(canvas, { clientX: 20 });
  fireEvent.click(screen.getByText("Finish line"));
  fireEvent.click(screen.getByText("Save view"));
  await screen.findByText("Launch route");
  expect(JSON.parse(request.mock.calls.at(-1)?.[1].body).lines).toEqual([[{ lon: 7.1, lat: 47 }, { lon: 7.2, lat: 47 }]]);
  fireEvent.click(screen.getByText("Close view"));
  expect(layers).not.toContain("swiss-sketch");
  fireEvent.click(screen.getByText("Grid"));
  fireEvent.change(screen.getByLabelText("Analysis layer"), { target: { value: "planned" } });
  expect(layers).toContain("plan-cells");
  fireEvent.click(screen.getByLabelText("Public charging"));
  fireEvent.change(screen.getByLabelText("Search planned sites"), { target: { value: "other" } });
  fireEvent.click(screen.getByText("Launch route"));
  await waitFor(() => expect(layers).toContain("charging-density"));
  expect(layers.at(-1)).toBe("plan-points");
  expect(screen.getByLabelText<HTMLInputElement>("Search planned sites").value).toBe("Plan");
  expect(addSource.mock.calls.filter(([id]) => id === "swiss-sketch").at(-1)?.[1].data.features[0].geometry.coordinates)
    .toEqual([[[7.1, 47], [7.2, 47]]]);
});

it("saves a personal note on a selected dealership, retains failed edits and deletes after confirmation", async () => {
  const note = { id: "a".repeat(32), text: "Check showroom", lon: 7.31125, lat: 47.361427 };
  request.mockResolvedValueOnce({ months: {}, mapNotes: [] }).mockRejectedValueOnce(new Error("409 note limit")).mockResolvedValueOnce([note]);
  render(<SwissRegionsPage />);
  fireEvent.change(await screen.findByLabelText("Search competitors"), { target: { value: "Willemin" } });
  fireEvent.click(screen.getByText("Garage St-Christophe Willemin SA"));
  fireEvent.click(screen.getByText("Map notes · 0"));
  fireEvent.click(screen.getByText("Note selected site"));
  fireEvent.change(screen.getByLabelText("Note text"), { target: { value: " Check showroom " } });
  fireEvent.click(screen.getByText("Save note"));
  await screen.findByText("Note limit reached. Delete a note first.");
  fireEvent.click(screen.getByText("Save note"));
  await screen.findByText("Map notes · 1");
  expect(JSON.parse(request.mock.calls.at(-1)?.[1].body)).toEqual({ text: note.text, lat: note.lat, lon: note.lon });
  fireEvent.change(screen.getByLabelText("Search competitors"), { target: { value: "Zürich" } });
  fireEvent.click(screen.getByText(note.text));
  request.mockRejectedValueOnce(new Error("offline"));
  fireEvent.change(screen.getByLabelText("Note text"), { target: { value: "Follow up next week" } });
  fireEvent.click(screen.getByText("Save note"));
  await screen.findByText(/Could not save changes/);
  expect(screen.getByLabelText<HTMLTextAreaElement>("Note text").value).toBe("Follow up next week");
  vi.stubGlobal("confirm", vi.fn().mockReturnValueOnce(false).mockReturnValueOnce(true));
  fireEvent.click(screen.getByText("Delete note"));
  expect(screen.getByLabelText("Note text")).toBeTruthy();
  request.mockResolvedValueOnce([]);
  fireEvent.click(screen.getByText("Delete note"));
  await screen.findByText("Map notes · 0");
  expect(request).toHaveBeenLastCalledWith("/market-scan/swiss-regions/notes/" + note.id, { method: "DELETE" });
});

it("distinguishes verified sales addresses from brand listings and preserves each brand's pin", () => {
  const sites = salesSites([], "", "", false);
  expect(sites).toHaveLength(461);
  expect(sites.reduce((n, site) => n + site.points, 0)).toBe(569);
  expect(sites.filter(site => site.shared)).toHaveLength(84);
  expect(salesSites(["SKODA"], "", "", true)).toHaveLength(48);
  expect(salesSites(["SKODA", "VOLKSWAGEN"], "", "", true)).toHaveLength(34);
  expect(salesSites(["AUDI"], "ZG", "Alte Steinhauserstrasse 1", false)).toMatchObject([
    { name: "Audi Center AMAG Zug", lat: 47.1861859, multiplePins: true, points: 1 },
  ]);
  expect(salesSites(["SKODA"], "ZG", "Audi Center", false)).toHaveLength(0);
  expect(salesSites(["TOYOTA"], "", "", false)).toHaveLength(0);
});

it("shows the brand distribution gap and updates sales per site with the canton selector", async () => {
  const months = { "2026-11": { cars: { ...zeros, ZH: 100 } } };
  request.mockResolvedValueOnce({ months, options: { make: ["TESLA"] } })
    .mockResolvedValueOnce({ byMake: { TESLA: months } });
  render(<SwissRegionsPage />);
  const verdict = await screen.findByLabelText("Competitor performance");
  expect(verdict.textContent).toContain("Review Zürich");
  fireEvent.change(screen.getByLabelText("Canton"), { target: { value: "ZH" } });
  expect(verdict.querySelector("tbody tr")?.lastChild?.firstChild?.textContent).toBe("50");
  expect(request).toHaveBeenCalledTimes(2);
});

it("uses launch-to-date per site including zeros, switches basis locally and compares the last month to three previous months", async () => {
  const months = Object.fromEntries([0, 26, 0, 13, 65].map((ZH, i) => ["2026-0" + (i + 1), { cars: { ...zeros, ZH } }]));
  request.mockResolvedValueOnce({ months, options: { make: ["TESLA"] } }).mockResolvedValueOnce({ byMake: { TESLA: months } });
  render(<SwissRegionsPage />);
  const verdict = await screen.findByLabelText("Competitor performance");
  const output = () => verdict.querySelector("td:last-child")?.firstChild?.textContent;
  expect(output()).toBe("2");
  expect(verdict.textContent).toContain("2026-02 · 4 months");
  expect(verdict.textContent).toContain("Tesla · 2026-05 · Latest month +400% · 5/site vs 1 prior 3-mo avg");
  fireEvent.click(screen.getByText("YTD"));
  fireEvent.click(screen.getByText("Monthly in period"));
  expect(output()).toBe("1.6");
  expect(verdict.textContent).toContain("2026-01 · 5 months");
  fireEvent.click(screen.getByText("Period total"));
  expect(output()).toBe("8");
  fireEvent.change(screen.getByLabelText("Canton"), { target: { value: "ZH" } });
  expect(output()).toBe("52");
  fireEvent.change(screen.getByLabelText("Canton"), { target: { value: "AI" } });
  expect(output()).toBe("—");
  expect(verdict.querySelector(".swiss-spike")).toBeNull();
  expect(request).toHaveBeenCalledTimes(2);
});

it.each([
  [[0, 0, 0, 26], "new activity"],
  [[1, 1, 1, 2], ""],
  [[26, 26, 26, 38], ""],
  [[26, 26, 26, 39], "Latest month +50%"],
  [[26, null, 26, 78], ""],
  [[26, 26, 26, 52, 52, 52], "3-mo avg +100%"],
  [[0, 0, 0, 13, 13, 13], "3-mo avg new activity"],
] as const)("distinguishes zero baseline, noise, threshold and missing data: %j", async (series, expected) => {
  const months = Object.fromEntries(series.map((ZH, i) => ["2026-0" + (i + 1), { cars: { ...zeros, ZH } }]));
  request.mockResolvedValueOnce({ months, options: { make: ["TESLA"] } }).mockResolvedValueOnce({ byMake: { TESLA: months } });
  render(<SwissRegionsPage />);
  const verdict = await screen.findByLabelText("Competitor performance");
  const spike = verdict.querySelector("span.swiss-spike");
  if (expected) expect(spike?.textContent).toContain(expected);
  else expect(spike).toBeNull();
  if (series[1] == null) expect(verdict.textContent).toContain("Missing 2026-02");
});

it("ignores a cancelled report when switching from the network to a shop", async () => {
  let finish: (value: unknown) => void = () => {};
  request.mockReturnValueOnce(new Promise(resolve => { finish = resolve; }))
    .mockResolvedValueOnce({ months: { "2026-11": { cars: { JU: 50 } } } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  fireEvent.click(await screen.findByText("View Jura registrations"));
  await screen.findByLabelText("Jura · 50");
  await act(async () => finish({ months: {} }));
  expect(screen.getByLabelText("Jura · 50")).toBeTruthy();
});

it("bins each site once on a fixed grid, retaining co-located businesses", () => {
  const a = { lon: 7.31, lat: 47.36 }, b = { lon: 7.35, lat: 47.36 };
  const cells = siteGrid([a, a, b], 500);
  expect(cells.map(c => c.members)).toEqual([[0, 1], [2]]);
  expect(cells[0].ring).toEqual(siteGrid([b, a], 500)[1].ring);
  expect(cells[0].ring[0]).toEqual(cells[0].ring[4]);
  expect(siteGrid([], 500)).toEqual([]);
});

it("changes point visualization without refetching, losing the selected scope or changing the search", async () => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({ elements: [
    { id: 20, type: "node", lat: 47.361, lon: 7.31, tags: { name: "Shop A", shop: "car", brand: "Skoda", "addr:full": "Address 1" } },
  ] })));
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  const filter = await screen.findByLabelText("Category or brand");
  fireEvent.change(filter, { target: { value: "sales" } });
  for (const name of ["Clusters", "Heatmap", "Grid", "Points"]) {
    const button = screen.getByRole("button", { name });
    fireEvent.click(button);
    expect(button.getAttribute("aria-pressed")).toBe("true");
    expect(screen.getByText("1 site")).toBeTruthy();
    if (name === "Grid") fireEvent.change(screen.getByLabelText("Cell size"), { target: { value: "1000" } });
  }
  expect(fetch).toHaveBeenCalledTimes(1);
  expect((filter as HTMLSelectElement).value).toBe("sales");
});

it("matches swisstopo's LV95 example and counts overlapping circles just once", () => {
  const example = gridPoint({ lat: 46 + 2 / 60 + 38.87 / 3600, lon: 8 + 43 / 60 + 49.79 / 3600 });
  expect(example.x).toBeCloseTo(2700, 3);
  expect(example.y).toBeCloseTo(1100, 3);
  const west = { lat: 46.952406, lon: 7.439583 };
  const east = { lat: west.lat, lon: 7.455 };
  const row = { "1200": [2599, 30, 2600, 20, 2601, 10, 2607, 5] };
  expect(populationReach(row, [west], 1, [east])).toEqual({ reached: 50, total: 65, extra: 10, overlap: 20 });
  expect(populationReach(row, [west, west], 1, [west])).toEqual({ reached: 50, total: 65, extra: 0, overlap: 50 });
  expect(populationReach(row, [west], 1, [east, west, east])).toEqual({ reached: 50, total: 65, extra: 10, overlap: 50 });
  expect(populationReach(row, [east], 1).reached).toBe(30);
  expect(populationReach(row, [west, east, west], 1).reached).toBe(60);
});

it("uses the same STATPOP denominator and grid for every brand and the map", () => {
  expect(network.population).toBe(9_127_125);
  for (const brand of [...network.brands, ...network.matchedBrands]) {
    const sites = salesSites([brand.make], undefined, "", false, network.matchedBrands.includes(brand));
    expect(sites.length).toBe(Object.values(brand.sites).reduce((a, b) => a + b, 0));
    expect(populationReach(population, sites, 20)).toMatchObject({
      reached: brand.residents20km, total: network.population,
    });
  }
});

it("previews a public location only on demand and never adds it to the dealer list", async () => {
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [{
    type: "node", id: 1, lat: 47.36, lon: 7.31,
    tags: { name: "Garage B", shop: "car", "addr:full": "Rue du Test 3" },
  }] })).mockResolvedValueOnce(Response.json({ elements: [{
    type: "node", id: 2, lat: 47.36, lon: 7.31,
    tags: { name: "Test charger", amenity: "charging_station", "addr:full": "Rue du Test 4" },
  }] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  const input = screen.getByLabelText(/One site per line/);
  await screen.findByText("Garage B");
  fireEvent.click(screen.getByText("Estimate population reach"));
  await screen.findByText(/This site/);
  expect(screen.queryByText(/New .*people · Overlap/)).toBeNull();
  fireEvent.click(screen.getByText("Garage B"));
  expect(screen.queryByLabelText("Population reach")).toBeNull();
  const list = "Local,47.36,7.31";
  fireEvent.change(input, { target: { value: list } });
  fireEvent.click(screen.getByText("Estimate population reach"));
  await screen.findByText(/New 0 people · Overlap [1-9]/);
  expect(screen.getByText("Trial · Garage B")).toBeTruthy();
  expect(screen.getByDisplayValue(list)).toBeTruthy();
  expect(fetch).toHaveBeenCalledTimes(1);
  fireEvent.click(screen.getByText("End trial"));
  expect(screen.getByText("Residents within radius")).toBeTruthy();
  fireEvent.click(screen.getByText("Local"));
  expect(screen.queryByText("Estimate population reach")).toBeNull();
  expect(screen.queryByText("Find nearby charging")).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Charging stations" }));
  fireEvent.click(await screen.findByText("Test charger"));
  expect(screen.queryByText("Estimate population reach")).toBeNull();
  expect(screen.queryByText("Find nearby charging")).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("keeps shortlists separate from local pins and shows only the marginal reach of overlapping sites", async () => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValueOnce(Response.json({ elements: [
    { type: "node", id: 1, lat: 47.360916, lon: 7.307206, tags: { name: "Sales B", shop: "car", "addr:full": "Rue 2" } },
    { type: "node", id: 2, lat: 47.36, lon: 7.31, tags: { name: "Workshop C", shop: "car_repair", "addr:full": "Rue 3" } },
  ] })));
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  await screen.findByText("Sales B");
  fireEvent.click(screen.getByText("Compare site"));
  await screen.findByText(/Candidate sites · 1\/1/);
  fireEvent.click(screen.getByText("Sales B"));
  fireEvent.click(screen.getByText("Compare site"));
  expect(screen.getAllByText(/Unique 0 people · Overlap [1-9]/)).toHaveLength(2);
  expect(screen.getByText(/Candidates only/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Sales B"));
  expect(screen.getByText(/No incremental reach/)).toBeTruthy();
  fireEvent.click(screen.getByText("10 km"));
  expect(screen.getByText(/Candidate sites · 1\/2 · 10 km/)).toBeTruthy();
  fireEvent.click(screen.getByText("Workshop C"));
  expect(screen.queryByText("Compare site")).toBeNull();
  const input = screen.getByLabelText(/One site per line/);
  expect((input as HTMLTextAreaElement).value).toBe("");
  fireEvent.change(input, { target: { value: "Local,47.360916,7.307206" } });
  expect(screen.getByText(/Combined.*New 0 people/)).toBeTruthy();
  fireEvent.click(screen.getAllByText("Remove")[0]);
  expect(screen.getByText(/Candidate sites · 0\/1/)).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(1);
});

it("estimates reach for valid hand-entered pins only, separately from registrations and shops", async () => {
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  const input = screen.getByLabelText(/One site per line/);
  expect(screen.queryByLabelText("Population reach")).toBeNull();
  const pin = "Zürich,47.3769,8.5417";
  fireEvent.change(input, { target: { value: pin } });
  const value = await screen.findByText(/people · \d+\.\d+%/);
  const count = () => Number(value.textContent?.split(" ")[0].replaceAll(",", ""));
  const initial = count();
  expect(initial).toBeGreaterThan(0);
  fireEvent.change(input, { target: { value: pin + "\n" + pin } });
  expect(count()).toBe(initial);
  fireEvent.click(screen.getByText("10 km"));
  expect(count()).toBeLessThan(initial);
  fireEvent.click(screen.getByText("30 km"));
  expect(count()).toBeGreaterThan(initial);
  for (const other of ["broken", "Outside,47.14,9.52"]) {
    fireEvent.change(input, { target: { value: pin + "\n" + other } });
    expect(screen.queryByLabelText("Population reach")).toBeNull();
  }
  expect(request).toHaveBeenCalledTimes(1);
});

it("filters the CH map, keeps the selected canton and resets without reloading the report", async () => {
  const options = {
    make: ["A", "B"], powertrain: ["BEV", "HEV"], origin: ["中系", "欧系"],
    segment: ["Car C及以上", "SUV C及以上"],
  };
  request.mockImplementation(async (path: string, init: RequestInit) => {
    const count = init.body ? 42 : 105;
    if (path.endsWith("?mix_canton=ZH")) return { mix: {
      powertrain: { "2026-11": { cars: { BEV: init.body === "{}" ? 105 : 42 } } }, segment: {},
    } };
    return { months: { "2026-11": { cars: { ZH: count } } }, options };
  });
  render(<SwissRegionsPage />);
  fireEvent.click(await screen.findByText("Canton registrations"));
  const canton = await screen.findByRole("button", { name: "Zürich · 105" });
  fireEvent.click(canton);
  fireEvent.click(screen.getByLabelText("Expand registration filters"));
  fireEvent.change(screen.getByPlaceholderText("Search Brand origin…"), { target: { value: "Chinese" } });
  expect(screen.queryByText("European")).toBeNull();
  fireEvent.click(screen.getByLabelText("Chinese"));
  expect(screen.getByText("Brand origin · Chinese ×")).toBeTruthy();
  fireEvent.change(screen.getByPlaceholderText("Search Segment…"), { target: { value: "and above" } });
  fireEvent.click(screen.getByLabelText("SUV C and above"));
  fireEvent.click(screen.getByLabelText("Car C and above"));
  expect(screen.getByText("Segment · SUV C and above / Car C and above ×")).toBeTruthy();
  expect(document.body.textContent).not.toMatch(/\p{Script=Han}/u);
  fireEvent.click(screen.getByLabelText("A"));
  fireEvent.click(screen.getByLabelText("BEV"));
  fireEvent.click(screen.getByLabelText("HEV"));
  expect((await screen.findByRole("button", { name: "Zürich · 42" })).getAttribute("aria-pressed")).toBe("true");
  const calls = () => request.mock.calls.filter(([url]) => !url.includes("mix_canton") && !url.includes("spike_period"));
  expect(calls()).toHaveLength(2);
  expect(calls()[1][0]).toBe("/market-scan/swiss-regions/query");
  expect(JSON.parse(calls()[1][1].body)).toEqual({
    origin: ["中系"], make: ["A"], powertrain: ["BEV", "HEV"], segment: ["SUV C及以上", "Car C及以上"],
  });
  await waitFor(() => {
    const mix = request.mock.calls.filter(([url]) => url.endsWith("?mix_canton=ZH")).at(-1);
    expect(mix?.[1].body).toBe(calls()[1][1].body);
    expect(mix?.[1].signal.aborted).toBe(false);
  });
  fireEvent.click(screen.getByText("Reset filters"));
  expect(screen.getByRole("button", { name: "Zürich · 105" })).toBeTruthy();
  expect(calls()).toHaveLength(2);
});

it("compares canton bars, switches dimensions and cumulatively adds only the selected months across years", async () => {
  const months = {
    "2025-12": { cars: { TI: 6 } },
    "2026-01": { cars: { TI: 4 } },
    "2026-02": { cars: { TI: 10 } },
  };
  const mix = {
    powertrain: {
      "2025-12": { cars: { BEV: 6 } }, "2026-01": { cars: { ICE: 4, BEV: 0 } },
      "2026-02": { cars: { BEV: 3, ICE: 7 } },
    },
    segment: {
      "2025-12": { cars: { "SUV C及以上": 6 } }, "2026-01": { cars: { "SUV A": 4 } },
      "2026-02": { cars: { "SUV C及以上": 10 } },
    },
  };
  request.mockImplementation(async (url: string) => url.includes("spike_period") ? { spikes: [] }
    : url.includes("mix_canton") ? { mix } : { months, options: { powertrain: ["BEV", "ICE"], segment: ["SUV A", "SUV C及以上"] } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Registration end");
  expect(request).toHaveBeenCalledTimes(1);
  fireEvent.change(screen.getByLabelText("First registration month"), { target: { value: "2025-12" } });
  fireEvent.change(screen.getByLabelText("Canton"), { target: { value: "TI" } });
  await screen.findByLabelText("Monthly registrations");
  const section = screen.getByLabelText("Canton registration mix");
  expect(section.querySelector(".swiss-mix-row")?.textContent).toBe("ICE1155.0%");
  const points = () => Array.from(section.querySelectorAll("circle title"), el => el.textContent);
  expect(points().slice(3)).toEqual(["BEV · 2025-12 · 6", "BEV · 2026-01 · 0", "BEV · 2026-02 · 3"]);
  fireEvent.click(screen.getByRole("button", { name: "Cumulative" }));
  expect(points()).toEqual(["ICE · 2025-12 · 0", "ICE · 2026-01 · 4", "ICE · 2026-02 · 11",
    "BEV · 2025-12 · 6", "BEV · 2026-01 · 6", "BEV · 2026-02 · 9"]);
  fireEvent.change(screen.getByLabelText("Trend series"), { target: { value: "BEV" } });
  expect(points()).toHaveLength(3);
  fireEvent.click(screen.getByRole("button", { name: "Segment" }));
  expect(section.querySelector(".swiss-mix-row")?.textContent).toBe("SUV C and above1680.0%");
  fireEvent.change(screen.getByLabelText("First registration month"), { target: { value: "2026-01" } });
  expect(points()[0]).toBe("SUV C and above · 2026-01 · 0");
  expect(points()[1]).toBe("SUV C and above · 2026-02 · 10");
  expect(request.mock.calls.filter(([url]) => !url.includes("spike_period"))).toHaveLength(2);
});

it("shows a Swiss Market Radar lead before expansion and explains only flagged cantons without refetching", async () => {
  const months = Object.fromEntries(["08", "09", "10", "11"].map(m => ["2026-" + m, { cars: { ZH: 100 } }]));
  request.mockResolvedValueOnce({ months, options: { segment: ["Car A0"] } })
    .mockResolvedValueOnce({ spikes: [{ label: "Car A0", cantons: [
      { code: "ZH", avg: 18, now: 53 }, { code: "BE", avg: 10, now: 32 },
      { code: "AG", avg: 0, now: 9 }, { code: "VD", avg: 2, now: 7 },
    ] }] });
  render(<SwissRegionsPage />);
  const radar = (await screen.findByText("Market Radar")).closest("summary")!;
  await waitFor(() => expect(radar.textContent).toContain("Car A0 surged in 4 cantons. Review stock in Zürich, Bern, and Aargau."));
  expect(radar.closest("details")?.open).toBe(false);
  expect(screen.queryByRole("tooltip")).toBeNull();
  fireEvent.mouseEnter(radar);
  const proof = screen.getByRole("tooltip");
  expect(proof.textContent).toContain("2026-08 – 2026-10 monthly avg → 2026-11");
  expect(proof.textContent).toContain("Combined: 30 → 101 (+71)");
  expect(proof.textContent).toContain("Zürich18 → 53+35+194%");
  expect(proof.textContent).toContain("Aargau0 → 9+9New");
  expect(proof.textContent).not.toContain("Vaud");
  fireEvent.keyDown(window, { key: "Escape" });
  expect(screen.queryByRole("tooltip")).toBeNull();
  fireEvent.mouseEnter(radar);
  expect(screen.getByRole("tooltip")).toBeTruthy();
  fireEvent.mouseLeave(radar);
  expect(screen.queryByRole("tooltip")).toBeNull();
  fireEvent.focus(radar);
  expect(radar.getAttribute("aria-describedby")).toBe(screen.getByRole("tooltip").id);
  fireEvent.keyDown(radar, { key: "Escape" });
  expect(screen.queryByRole("tooltip")).toBeNull();
  fireEvent.click(radar);
  expect(radar.closest("details")?.open).toBe(true);
  fireEvent.change(screen.getByLabelText("Registration start"), { target: { value: "1" } });
  expect(radar.textContent).toContain("4 cantons");
  expect(request).toHaveBeenCalledTimes(2);
  request.mockResolvedValueOnce({ spikes: [] }).mockResolvedValueOnce({ spikes: null }).mockRejectedValueOnce(new Error());
  fireEvent.change(screen.getByLabelText("Registration end"), { target: { value: "2" } });
  expect(radar.textContent).not.toContain("Car A0");
  await screen.findByText("No qualifying spikes.");
  expect(request.mock.calls[2][0]).toContain("spike_period=2026-10");
  fireEvent.click(screen.getByLabelText("Compare by version"));
  await screen.findByText("Incomplete history for this breakdown.");
  fireEvent.click(screen.getByLabelText("Compare by segment"));
  await screen.findByText("Comparison unavailable.");
});

it("aligns upward and downward pulses with both timeline handles, using prior history only as a baseline", async () => {
  const points = [10, 10, 10, 15, 0, 2].map((value, i) => ["2026-0" + (i + 1), value] as const);
  const months = Object.fromEntries(points.map(([key, n]) => [key, { cars: { TI: n + 3 } }]));
  const powertrain = Object.fromEntries(points.map(([key, BEV]) => [key, { cars: { BEV, ICE: 3 } }]));
  const model = Object.fromEntries(points.map(([key, n], i) => {
    const a = [9, 9, 9, 8, 0, 2][i];
    return [key, { cars: { "A · Main": a, "B · Growth": n - a } }];
  }));
  request.mockResolvedValueOnce({ months, options: { powertrain: ["BEV"] } })
    .mockResolvedValueOnce({ mix: { powertrain } })
    .mockImplementation(async (url: string) => url.includes("mix_models") ? { mix: { model } } : { spikes: [] });
  const calls = () => request.mock.calls.filter(([url]) => !url.includes("spike_period") || url.includes("spike_period=2026-04"));
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Registration start");
  fireEvent.change(screen.getByLabelText("Canton"), { target: { value: "TI" } });
  await screen.findByLabelText("Monthly registrations");
  const first = screen.getByLabelText("Registration start");
  const last = screen.getByLabelText("Registration end");
  fireEvent.change(first, { target: { value: "3" } });
  fireEvent.change(last, { target: { value: "4" } });
  const trend = screen.getByLabelText("Monthly registrations");
  expect(trend.querySelectorAll("circle")).toHaveLength(4);
  expect(trend.querySelectorAll("path")).toHaveLength(2);
  expect(screen.getByText("2026-05 · BEV -100% · 0 vs 11.7 avg")).toBeTruthy();
  const april = trend.querySelector("rect")!;
  vi.spyOn(april, "getBoundingClientRect").mockReturnValue({ top: 4, height: 185 } as DOMRect);
  fireEvent.mouseMove(april, { clientY: 106 });
  expect(screen.getByRole("tooltip").textContent).toContain("ICE · 3");
  expect(screen.getByText("2026-04 · ICE 3")).toBeTruthy();
  fireEvent.mouseMove(april, { clientY: 162 });
  expect(screen.getByRole("tooltip").textContent).toContain("2026-04 · BEV +50% · 15 vs 10 avg");
  expect(await screen.findByText("B · Growth")).toBeTruthy();
  expect(screen.getByRole("tooltip").textContent).toContain("1 → 7+6");
  expect(screen.queryByText("A · Main")).toBeNull();
  expect(calls()[2][0]).toContain("mix_canton=TI&mix_models=true");
  expect(JSON.parse(calls()[2][1].body)).toEqual({ powertrain: ["BEV"] });
  request.mockResolvedValueOnce({ spikes: [{ label: "SUV B", cantons: [
    { code: "BE", now: 15, avg: 10 }, { code: "ZH", now: 6, avg: 0 },
  ] }] }).mockResolvedValueOnce({ spikes: [{ label: "B · Growth · Plus", cantons: [{ code: "ZH", now: 6, avg: 0 }] }] });
  fireEvent.click(april);
  fireEvent.mouseLeave(trend);
  const pinned = screen.getByRole("region", { name: "Model changes" });
  expect(pinned.textContent).toContain("B · Growth");
  expect(pinned.textContent).toContain("A · Main");
  expect(await screen.findByText("SUV B", { selector: ".swiss-spikes section strong" })).toBeTruthy();
  expect(screen.getByText("Market Radar").closest("summary")?.textContent).toContain("2026-04");
  expect(calls()[3][0]).toContain("spike_period=2026-04&spike_group=segment&spike_vehicle=cars");
  expect(JSON.parse(calls()[3][1].body)).toEqual({ powertrain: ["BEV"] });
  fireEvent.click(screen.getByLabelText("Compare by version"));
  expect(await screen.findByText("B · Growth · Plus", { selector: ".swiss-spikes section strong" })).toBeTruthy();
  expect(screen.getByText("Market Radar").closest("summary")?.textContent).toContain("Verify early registrations in Zürich");
  expect(calls()[4][0]).toContain("spike_group=version");
  fireEvent.click(screen.getByLabelText("Close breakdown"));
  expect(screen.queryByLabelText("Model changes")).toBeNull();
  fireEvent.mouseEnter(trend.querySelectorAll("rect")[1]);
  await screen.findByText(/Top declines/);
  expect(screen.getByRole("tooltip").querySelector("div")?.textContent).toContain("A · Main");
  fireEvent.mouseLeave(trend);
  expect(screen.queryByRole("tooltip")).toBeNull();
  fireEvent.change(last, { target: { value: "3" } });
  expect(trend.querySelectorAll("circle")).toHaveLength(2);
  expect(screen.queryByText(/2026-05 · BEV -100%/)).toBeNull();
  expect(calls()).toHaveLength(6);
});

it("distinguishes true zero from missing mix data and discards stale canton requests", async () => {
  const months = { "2026-11": { cars: { TI: 0, ZH: 1, BE: 12 } } };
  let finish: (data: unknown) => void = () => {};
  request.mockResolvedValueOnce({ months, options: { powertrain: ["BEV"] } })
    .mockImplementationOnce(() => new Promise(resolve => { finish = resolve; }))
    .mockResolvedValueOnce({ mix: { powertrain: { "2026-11": { cars: { BEV: 0 } } } } })
    .mockResolvedValueOnce({ mix: { powertrain: { "2026-11": { cars: { BEV: 11 } } } } });
  render(<SwissRegionsPage />);
  const select = await screen.findByLabelText("Canton");
  fireEvent.change(select, { target: { value: "ZH" } });
  fireEvent.change(select, { target: { value: "TI" } });
  await screen.findByText("No registrations in this period.");
  await act(async () => finish({ mix: { powertrain: { "2026-11": { cars: { ICE: 1 } } } } }));
  expect(request.mock.calls[1][1].signal.aborted).toBe(true);
  expect(screen.getByText("No registrations in this period.")).toBeTruthy();
  fireEvent.change(select, { target: { value: "BE" } });
  await screen.findByText("Incomplete powertrain data for this period.");
  expect(screen.queryByLabelText("Cumulative registrations by month")).toBeNull();
});

it("shows 26 real cantons, keeps non-canton volumes separate, and updates locally", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-10": { cars: { BE: 0 } },
    "2026-11": { cars: { ZH: 7, FL: 3, unknown: 1 }, lcv: { ZH: 2, BE: 1 } },
  } });
  const { container } = render(<SwissRegionsPage />);
  expect(request).toHaveBeenCalledTimes(1);
  fireEvent.click(screen.getByText("Canton registrations"));
  const totals = await screen.findByText("Registration totals");
  expect(totals.closest("details")?.open).toBe(false);
  fireEvent.click(totals);
  expect(screen.getByText("11")).toBeTruthy();
  expect(screen.queryByText(/JATO Monthly Update/)).toBeNull();
  expect(container.querySelectorAll(".swiss-ranking button").length).toBe(26);
  fireEvent.click(screen.getByLabelText("Zürich · 7"));
  expect(screen.getByText("Zürich · 7")).toBeTruthy();
  // Without a working map the report is still usable, but there is no point picker.
  expect(screen.queryByText(/Search this area/)).toBeNull();
  fireEvent.click(screen.getByText("All vehicles"));
  expect(screen.getByText(/Partial total/)).toBeTruthy();
  expect(screen.getByText("Zürich · 9")).toBeTruthy();
  expect(screen.getByText("14")).toBeTruthy();
  fireEvent.click(screen.getByText("LCVs"));
  expect(screen.queryByText(/Partial total/)).toBeNull();
  expect(screen.getByText("Zürich · 2")).toBeTruthy();
  fireEvent.click(screen.getByText("Passenger cars"));
  fireEvent.change(screen.getByLabelText("Registration month"), { target: { value: "2026-10" } });
  expect(screen.getByLabelText("Bern · 0")).toBeTruthy();
  expect(screen.getByText("Zürich · —")).toBeTruthy();
  fireEvent.change(screen.getByLabelText(/One site per line/), { target: { value: "店 A,47.4,8.5\n店 B,缺失,7" } });
  fireEvent.click(screen.getByText("Nearby businesses"));
  expect(screen.getByText("店 A")).toBeTruthy();
  expect(screen.getByText(/1 invalid/)).toBeTruthy();
  fireEvent.click(screen.getByText("Canton registrations"));
  expect(screen.getByLabelText("Bern · 0")).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(1);
});

const zeros = Object.fromEntries("AG AI AR BE BL BS FR GE GL GR JU LU NE NW OW SG SH SO SZ TG TI UR VD VS ZG ZH".split(" ").map(code => [code, 0]));

it("uses a shared rolling window across years, moves its endpoint and never makes up a missing month", async () => {
  const months = Object.fromEntries(Array.from({ length: 13 }, (_, index) => {
    const date = new Date(Date.UTC(2025, 10 + index, 1));
    return [date.toISOString().slice(0, 7), { cars: { ...zeros, ZH: index + 1, FL: 30 }, bev: { ...zeros, ZH: 1 } }];
  }));
  request.mockResolvedValueOnce({ months, options: { make: ["BYD"] } })
    .mockResolvedValueOnce({ market: months, byMake: { BYD: months } });
  render(<SwissRegionsPage />);
  const slider = await screen.findByLabelText("Registration end");
  expect(screen.getByText("Rolling 12").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText("2025-12 — 2026-11")).toBeTruthy();
  const firstMonth = screen.getByRole("combobox", { name: "First registration month" }) as HTMLSelectElement;
  expect(firstMonth.selectedOptions[0].textContent).toBe("2025-12");
  expect((screen.getByRole("combobox", { name: "Registration month" }) as HTMLSelectElement).selectedOptions[0].textContent).toBe("2026-11");
  expect(screen.getByLabelText("Zürich · 90")).toBeTruthy();
  const verdict = await screen.findByLabelText("Competitor performance");
  expect(verdict.querySelector("tbody tr td:nth-child(3)")?.textContent).toBe("90");
  fireEvent.change(slider, { target: { value: "11" } });
  expect(screen.getByLabelText("Zürich · 77")).toBeTruthy();
  const from = screen.getByLabelText("Registration start");
  fireEvent.change(from, { target: { value: "5" } });
  expect(screen.getByText("2026-04 — 2026-10")).toBeTruthy();
  expect(verdict.querySelector("tbody tr td:nth-child(3)")?.textContent).toBe("63");
  fireEvent.change(from, { target: { value: "12" } });
  expect(from.getAttribute("aria-valuetext")).toBe("2026-10");
  expect(screen.getByLabelText("Zürich · 12")).toBeTruthy();
  fireEvent.change(from, { target: { value: "0" } });
  fireEvent.change(slider, { target: { value: "10" } });
  fireEvent.click(screen.getByText("Rolling 12"));
  expect(screen.getByText(/Missing 2025-10/)).toBeTruthy();
  expect(firstMonth.value).toBe("2025-10");
  expect(firstMonth.selectedOptions[0].disabled).toBe(true);
  expect(screen.getByLabelText("Zürich · —")).toBeTruthy();
  fireEvent.click(screen.getByText("Latest month"));
  fireEvent.click(screen.getByText("YTD"));
  expect(screen.getByLabelText("Zürich · 88")).toBeTruthy();
  fireEvent.click(screen.getByText("Month"));
  expect(screen.getByLabelText("Zürich · 13")).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(2);
});

it("overlays plans without inflating rival counts, hides the top banner and keeps layers reversible", async () => {
  request.mockResolvedValue({ months: { "2026-11": { cars: { ...zeros, ZH: 15 } } },
    plannedDealers: [{ name: "Plan ZH", address: "Zürich", lat: 47.37, lon: 8.54, plannedMonth: "2027-01" }] });
  render(<SwissRegionsPage />);
  const plan = await screen.findByRole("checkbox", { name: /O&J planned sites/ });
  fireEvent.click(screen.getByText("BYD"));
  fireEvent.click(plan);
  expect(document.querySelector(".swiss-head")).toBeNull();
  expect(screen.getByLabelText("Map layers").querySelectorAll("input")).toHaveLength(6);
  expect(screen.getByText("36 sites")).toBeTruthy();
  expect(screen.getByText("Plan ZH")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Registrations"));
  fireEvent.click(screen.getByLabelText("Competitor sites"));
  expect(screen.getByText("1 site")).toBeTruthy();
  expect(document.querySelector(".swiss-head")).toBeNull();
  fireEvent.click(screen.getByLabelText("Registrations"));
  for (const title of ["Population density", "Public charging", "Retail areas"]) fireEvent.click(screen.getByLabelText(title));
  expect(screen.getByText(/9,175,991 residents/).textContent).toContain("2026 Q3");
  fireEvent.change(screen.getByLabelText("Canton"), { target: { value: "ZH" } });
  expect(screen.getByText(/1,640,414 residents/).textContent).toContain("CHF 63,593 per tax unit");
  fireEvent.change(screen.getByLabelText("Canton"), { target: { value: "" } });
  fireEvent.click(plan);
  expect(screen.getByLabelText("Map layers").querySelectorAll("input:checked")).toHaveLength(3);
  expect(screen.queryByText("Plan ZH")).toBeNull();
  expect(screen.queryByText("36 sites")).toBeNull();
  expect(document.querySelector(".swiss-head")).toBeNull();
  expect(screen.getByLabelText("Map views").closest("aside")).toBeTruthy();
});

it("keeps the original matrix order when two zones are equally close", () => {
  const buffer = new ArrayBuffer(4 + 3 * 8 + 3 * 2);
  new DataView(buffer).setUint32(0, 3, true);
  new Float32Array(buffer, 4, 6).set([8, 46, 8, 48, 12, 47]);
  new Uint8Array(buffer, 28).set([0x40, 0x04, 0x44, 0x04, 0x44, 0x04]);
  const reachable = readDriveTime(buffer)([{ lon: 8, lat: 47 }], 20);
  expect(reachable([8, 47])).toBe(1);
  expect(reachable([8, 47.001])).toBe(0);
});

it("routes from residents to any site and decodes all four time limits without overlap", () => {
  const buffer = new ArrayBuffer(4 + 5 * 8 + 5 * 3);
  new DataView(buffer).setUint32(0, 5, true);
  const cells = [6, 7, 8, 9, 10].map(lon => [lon, 47]);
  new Float32Array(buffer, 4, 10).set(cells.flat());
  new Uint8Array(buffer, 44).set([0x10, 0x32, 0x04, 0x04, 0x41, 0x04]);
  const drive = readDriveTime(buffer);
  const store = { lon: 6, lat: 47 };
  expect(cells.map(drive([store], 15))).toEqual([1, 0, 0, 0, 0]);
  expect(cells.map(drive([store, store], 20))).toEqual([1, 1, 0, 0, 0]);
  expect(cells.map(drive([store, { lon: 7, lat: 47 }], 20))).toEqual([1, 1, 1, 0, 0]);
  expect(cells.map(drive([store], 30))).toEqual([1, 1, 1, 0, 0]);
  expect(cells.map(drive([store], 45))).toEqual([1, 1, 1, 1, 0]);
  expect(drive([], 45)(cells[0])).toBe(0);
  expect(() => readDriveTime(buffer.slice(0, 39))).toThrow();
  const method = { drive, minutes: 30 } as const;
  expect(proximity([store], 1, method)(cells[1])).toBe(1);
  expect(sampleReach(cells.map(position => ({ code: "ZH", position: [position[0], position[1]], label: "", weight: 1 })),
    [store], 1, method)(["ZH"])).toBe("3 / 5 · 60.0%");
});

it("tapers only the outer half and never adds overlapping site weights", () => {
  const origin = { lon: 0, lat: 0 };
  const north = (km: number) => [0, km * 180 / (Math.PI * 6371)];
  const score = proximity([origin, origin], 28, "weighted");
  expect([0, 1, 14, 21, 28, 35].map(d => score(north(d)))).toEqual([1, 1, 1, expect.closeTo(0.5), expect.closeTo(0), 0]);
  expect(proximity([origin], 28)(north(21))).toBe(1);
  expect(proximity([], 28, "weighted")(north(0))).toBe(0);
  const sites = [{ lat: 47.38, lon: 8.54 }, { lat: 47.5, lon: 8.7 }];
  const rows = cantonReach(sites, 28, sites, "weighted");
  const hard = cantonReach(sites, 28);
  expect(rows.every((row, i) => row.gap === 0 && row.share <= hard[i].share)).toBe(true);
  expect(rows.some((row, i) => row.share < hard[i].share)).toBe(true);
  const loads = catchmentLoads(sites, 28, "weighted");
  for (const { code, share } of rows) {
    expect(storeCapacity(loads, [code], Infinity).reachable).toBeCloseTo(share * residents[code as keyof typeof residents]);
  }
});

it("deduplicates overlapping catchments, distinguishes an empty sample and verifies source geography", () => {
  expect(Object.values(residents).reduce((n, p) => n + p, 0)).toBe(network.population);
  expect(Object.keys(residents).sort()).toEqual(Object.keys(zeros).sort());
  expect(Object.keys(income.values).sort()).toEqual([...Object.keys(zeros), "CH"].sort());
  expect(Object.keys(samples.charging.official.locations).sort()).toEqual([...Object.keys(zeros), "CH"].sort());
  expect(samples.charging.official.locations.CH).toBe(9097);
  expect(Object.keys(quarterly.values).sort()).toEqual([...Object.keys(zeros), "CH"].sort());
  const { CH, ...cantons } = quarterly.values;
  expect(Object.values(cantons).reduce((total, n) => total + n, 0)).toBe(CH);
  expect(Object.keys(samples.charging.official.stations).sort()).toEqual(Object.keys(quarterly.values).sort());
  expect(samples.charging.official.stations.CH).toBe(19903);
  expect(samples.charging.official.connectorsCH).toBe(20593);
  expect(malls).toHaveLength(292);
  expect(districts).toHaveLength(18);
  expect(contextPoints.charging).toHaveLength(6080);
  expect(new Set(contextPoints.retail.map(p => p.code)).size).toBe(26);
  for (const points of [contextPoints.charging, contextPoints.retail]) {
    expect(points.every(p => p.code in residents && p.position.every(Number.isFinite))).toBe(true);
    expect(new Set(points.map(p => p.position.join(","))).size).toBe(points.length);
    const [{ position: [lon, lat], code }, other] = points;
    const nearby = sampleReach([points[0], other], [{ lat, lon }, { lat, lon }], 0);
    const total = other.code === code ? 2 : 1;
    expect(nearby([code])).toContain("1 / " + total + " ·");
    expect(nearby(["FL"])).toBe("No sample");
  }
});

it("shares overlapping residents once and apportions a single cross-border site's capacity across cantons", () => {
  const zh = { lat: 47.37, lon: 8.54 };
  const codes = Object.keys(residents);
  const single = storeCapacity(catchmentLoads([zh], 28), codes, 100000);
  const pair = storeCapacity(catchmentLoads([zh, zh], 28), codes, 100000);
  expect(pair.reachable).toBeCloseTo(single.reachable);
  expect(pair.served).toBeCloseTo(200000);
  const cross = [{ SG: 300, AR: 100 }];
  expect(storeCapacity(cross, ["SG"], 200)).toEqual({ reachable: 300, served: 150 });
  expect(storeCapacity(cross, ["AR"], 200)).toEqual({ reachable: 100, served: 50 });
  expect(storeCapacity(cross, ["SG", "AR"], 600).served).toBe(400);
});

it("uses the exact model for productivity without changing the brand site denominator", async () => {
  const options = { make: ["BYD"], model: ["SEAL", "SEAL U", "SEALION 7"] };
  const all = { "2026-11": { cars: { ...zeros, ZH: 720 } } };
  const seal = { "2026-11": { cars: { ...zeros, ZH: 108 } } };
  request.mockImplementation(async (url: string, params?: { body?: string }) => {
    const filter = JSON.parse(params?.body ?? "{}");
    const months = filter.model?.[0] === "SEAL U" ? seal : all;
    if (url.includes("by_make")) return { market: all, byMake: { BYD: months } };
    if (url.includes("share")) return { shares: [] };
    return { options, months };
  });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Competitor performance");
  fireEvent.click(screen.getByRole("button", { name: "BYD" }));
  fireEvent.change(await screen.findByLabelText("Sales by model"), { target: { value: "SEAL U" } });
  const row = (await screen.findByText("BYD · SEAL U")).closest("tr");
  expect(Array.from(row?.querySelectorAll("td") ?? [], cell => cell.firstChild?.textContent)).toEqual(["36", "108", "3"]);
  fireEvent.change(screen.getByLabelText("Sales by model"), { target: { value: "" } });
  expect((await screen.findByLabelText("Competitor performance")).textContent).toContain("720");
});

it("defaults to 20-minute resident coverage and keeps out-of-canton destinations on drilldown", async () => {
  const { on, queryRenderedFeatures, setPaintProperty } = setupMap();
  const buffer = new ArrayBuffer(4 + 2 * 8 + 2);
  new DataView(buffer).setUint32(0, 2, true);
  new Float32Array(buffer, 4, 4).set([6.14, 46.21, 8.54, 47.37]);
  new Uint8Array(buffer, 20).set([0x10, 0x04]); // ZH → GE in 16–20 minutes in this fixture.
  const matrix = new Response(buffer).body!.pipeThrough(new CompressionStream("gzip"));
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response(matrix)));
  const months = { "2026-11": { cars: { ...zeros, GE: 100, ZH: 0 } } };
  const plannedDealers = [{ name: "Plan GE", address: "Genève", lat: 46.21, lon: 6.14, plannedMonth: "2027-02" }];
  request.mockResolvedValueOnce({ months, plannedDealers, options: { make: ["BYD"] } })
    .mockResolvedValueOnce({ market: months, byMake: { BYD: months } });
  render(<SwissRegionsPage />);
  expect((await screen.findByText("20 min")).getAttribute("aria-pressed")).toBe("true");
  const shade = screen.getByLabelText<HTMLInputElement>("Registrations");
  fireEvent.click(shade);
  fireEvent.click(screen.getByText("20 min heatmap"));
  expect(shade.checked).toBe(false);
  expect(screen.getByLabelText<HTMLInputElement>("O&J planned sites").checked).toBe(true);
  await screen.findByText("O&J plan · ≤ 20 min · Population reach");
  const fill = () => setPaintProperty.mock.calls.filter(([, key]) => key === "fill-color").at(-1)?.[2];
  expect(fill()[2]).toContain(100);
  expect(fill()[1][2][1]).toMatchObject({ GE: 100, ZH: 100 });
  const features = [{ source: "cantons", properties: { code: "ZH" } }];
  queryRenderedFeatures.mockReturnValue(features);
  act(() => on.mock.calls.filter(([event]) => event === "mousemove").at(-1)?.[1]({ point: {}, lngLat: {} }));
  expect(popupText).toHaveBeenCalledWith(expect.stringMatching(/Zürich · ZH.*O&J plan · ≤ 20 min.*100.00%.*1,632,918.*0 registrations/s));
  const updates = popupText.mock.calls.length;
  act(() => on.mock.calls.filter(([event]) => event === "mousemove").at(-1)?.[1]({ point: {}, lngLat: {} }));
  expect(popupText).toHaveBeenCalledTimes(updates);
  act(() => on.mock.calls.filter(([event, id]) => event === "click" && id === "cantons").at(-1)?.[2]({
    point: {}, features, originalEvent: { detail: 1 },
  }));
  expect(screen.getByLabelText("Selected canton").textContent).toContain("100.00%");
  const plan = screen.getByText(/O&J plan · 1 site/).closest("summary")!;
  expect(plan.textContent).toContain("1,632,918 / 1,632,918 residents");
  expect(plan.textContent).toContain("100.00%");
  fireEvent.click(screen.getByText("15 min"));
  expect(plan.textContent).toContain("0 / 1,632,918 residents");
  expect(plan.textContent).toContain("0.00%");
  expect(fill()[1][2][1]).toMatchObject({ GE: 100, ZH: 0 });
  expect(screen.getByLabelText("Selected canton").textContent).toContain("≤ 15 min · 0.00%");
  fireEvent.change(screen.getByLabelText("Heatmap network"), { target: { value: "BYD" } });
  expect(screen.getByLabelText("Selected canton").textContent).toContain("BYD · ≤ 15 min");
  fireEvent.click(shade);
  expect(screen.queryByLabelText("Heatmap network")).toBeNull();
  expect(screen.getByLabelText("Selected canton").textContent).not.toContain("residents");
  expect(fill()[2]).toContain("#0649ac");
});

it("prioritizes rival-only demand and keeps the radius on canton drilldown", async () => {
  const months = { "2026-11": { cars: { ...zeros, ZH: 120, FL: 5000 } } };
  const plannedDealers = [{ name: "Plan GE", address: "Genève", lat: 46.21, lon: 6.14, plannedMonth: "2027-02" }];
  request.mockResolvedValueOnce({ months, plannedDealers, options: { make: ["BYD"] } })
    .mockResolvedValueOnce({ market: months, byMake: { BYD: months } })
    .mockResolvedValueOnce({ months, options: { make: ["BYD"] } })
    .mockResolvedValueOnce({ market: months, byMake: { BYD: months } });
  render(<SwissRegionsPage />);
  const advice = await screen.findByLabelText("Network recommendation");
  expect(advice.hasAttribute("open")).toBe(false);
  expect(advice.dataset.priority).toBe("high");
  fireEvent.click(screen.getByText("Details"));
  expect(advice.textContent).toContain("Review Zürich against BYD");
  expect(screen.getByLabelText("Site capacity").textContent).toContain("residents / site");
  expect(screen.getByText("Distance weighted").getAttribute("aria-pressed")).toBe("true");
  fireEvent.click(screen.getByText("Within radius"));
  expect(request).toHaveBeenCalledTimes(2);
  fireEvent.click(screen.getByText("Radius · 28 km"));
  fireEvent.click(screen.getByText("15 km"));
  fireEvent.click(screen.getByText("View BYD · ZH ↗"));
  await screen.findByLabelText("Network recommendation");
  expect(screen.getByText("Within radius").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText("15 km").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText(/CHF 63,593/)).toBeTruthy();
  expect(screen.getByText(/ZH · 2026-11 · 909 public charging locations/)).toBeTruthy();
  expect(screen.getByText(/1,640,414 permanent residents/).textContent).toContain("2026 Q3");
  expect(screen.getByText(/909 public charging locations/).textContent).toContain("2,845 stations");
  expect(screen.queryByText(/20,593 connectors/)).toBeNull();
  expect(screen.getAllByText(/Population ·/)[0].textContent).toContain("0 / 1,632,918");
  fireEvent.click(screen.getByText("Exclude AI from comparison"));
  fireEvent.change(screen.getByLabelText("Canton"), { target: { value: "AI" } });
  expect(screen.queryByLabelText("Network recommendation")).toBeNull();
  expect(screen.getAllByText("Shopping centres · No sample")).toHaveLength(2);
});

it("flags AI fleet risk before site scouting and hides secondary networks initially", async () => {
  const months = { "2026-11": { cars: { ...zeros, AI: 100 } } };
  const make = ["VOLKSWAGEN", "SKODA", "MG", "BYD"];
  const plannedDealers = [{ name: "Plan GE", address: "Genève", lat: 46.21, lon: 6.14, plannedMonth: "2027-02" }];
  request.mockResolvedValueOnce({ months, plannedDealers, options: { make } })
    .mockResolvedValueOnce({ market: months, byMake: { VOLKSWAGEN: months } });
  render(<SwissRegionsPage />);
  const advice = await screen.findByLabelText("Network recommendation");
  expect(advice.dataset.priority).toBe("watch");
  expect(advice.querySelector("summary")?.textContent).toContain("Verify fleet registrations");
  expect(advice.textContent).not.toContain("Scout");
  expect(screen.getByText("3 more networks").closest("details")?.open).toBe(false);
  fireEvent.click(screen.getByText("Recalculate without AI ↗"));
  expect(screen.getByText("No comparable registrations")).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(2);
});

it("identifies partial networks and soft launches without mixing them into confirmed rankings", async () => {
  expect(salesSites(["BYD", "MG"], "", "", true)).toHaveLength(1);
  expect(network.addresses.flatMap(a => a.listings).filter(l => l.softLaunch)).toHaveLength(17);
  const months = { "2026-11": { cars: { ...zeros, BE: 22 } } };
  request.mockResolvedValue({ months, options: { make: ["KIA"] } });
  render(<SwissRegionsPage />);
  fireEvent.click(await screen.findByText("Kia"));
  expect(screen.getByText("84 sites")).toBeTruthy();
  expect(screen.getByText(/84 listed sites in 25 cantons/)).toBeTruthy();
  expect(screen.queryByText(/Map notes/)).toBeNull();
  const kia = salesSites(["KIA"], "", "", false);
  expect(kia.some(site => site.name.includes("Keigel") && site.address.includes("Pratteln"))).toBe(false);
  expect(salesSites(["BYD"], "", "Pratteln", false)).toHaveLength(1);
  expect(screen.getByText(/84 \/ 84 matched/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText(/Matched sites only/));
  expect(screen.getByText("84 sites")).toBeTruthy();
  const praz = salesSites(["KIA"], "FR", "Montbrelloz", false, true);
  expect(praz).toHaveLength(1);
  expect(praz[0].listings[0].url).toBe("https://www.garage-du-praz.ch/");
  expect(salesSites(["BYD"], "", "", false, true)).toHaveLength(19);
  expect(populationReach(population, kia, 20).reached).toBe(network.brands.find(b => b.make === "KIA")?.residents20km);
  expect(salesSites(["KIA", "BYD"], "VD", "Saint-Sulpice", true)).toHaveLength(1);
  expect(await screen.findByText(/Excluded from reach and rankings/)).toBeTruthy();
  expect(screen.queryByLabelText("Competitor performance")).toBeNull();
  expect(request.mock.calls.some(([url]) => url.includes("by_make=true"))).toBe(false);
});

it("keeps the radius market separate from selected-brand units and supports cross-canton coverage", async () => {
  const market = { "2026-11": { deck: { ...zeros, ZH: 100, FL: 30 }, bev: { ...zeros, ZH: 20 } } };
  const skoda = { "2026-11": { deck: { ...zeros, ZH: 12 } } };
  request.mockResolvedValueOnce({ months: market, options: { make: ["SKODA"] } })
    .mockResolvedValueOnce({ market, byMake: { SKODA: skoda } });
  render(<SwissRegionsPage />);
  fireEvent.click(await screen.findByRole("button", { name: "SwissDeck" }));
  fireEvent.click(await screen.findByText(/Population reach · 20 min by car/));
  fireEvent.click(await screen.findByText(/Radius · 28 km/));
  const radius = await screen.findByRole("spinbutton", { name: "Custom km" });
  fireEvent.change(radius, { target: { value: "400" } });
  fireEvent.blur(radius);
  expect(screen.getByText("Market registrations · 100 / 100")).toBeTruthy();
  expect(screen.getByText("Škoda registrations · 100.0% · 12 / 12")).toBeTruthy();
  expect(screen.getByText("BEV cars · 100.0% · 20 / 20")).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(2);
});

it("does not substitute passenger totals for a historical report with no vehicle class", async () => {
  request.mockResolvedValueOnce({ months: { "2026-11": { cars: { ...zeros, ZH: 100 } } } });
  render(<SwissRegionsPage />);
  fireEvent.click(await screen.findByRole("button", { name: "SwissDeck" }));
  expect(screen.getByText(/JATO Monthly Update/)).toBeTruthy();
});

it("compares sales sites with complete brand YTD, excluding FL, unknown and incomplete brands", async () => {
  const months = { "2026-01": { cars: { ...zeros, ZH: 50, AI: 50, FL: 900, unknown: 10 } } };
  request.mockResolvedValueOnce({ months, options: { make: ["TESLA", "SKODA", "AUDI"] } })
    .mockResolvedValueOnce({ byMake: { TESLA: months, SKODA: months, AUDI: { "2026-01": { cars: { ZH: 2 } } } } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Canton registrations"));
  fireEvent.click(await screen.findByText(/Network fit/));
  expect(request.mock.calls[1][0]).toContain("by_make=true");
  expect(screen.getByText(/13 sites .*50.0% of 100 registrations in cantons with a site/)).toBeTruthy();
  expect(screen.getByText(/National per site · Monthly since launch 7.69 .*Population within 20 km 60.6%/)).toBeTruthy();
  expect(screen.getByText(/Site share 14.9% · Registration share 50.0%/)).toBeTruthy();
  expect(screen.getByText(/87 brand sites · 87 addresses · 0 shared/)).toBeTruthy();
  expect(screen.getByText(/Unranked: AUDI/)).toBeTruthy();
  expect(screen.getByText(/Tesla · Best fit/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText(/Exclude AI from comparison/));
  expect(screen.getByText(/13 sites .*100.0% of 50 registrations in cantons with a site/)).toBeTruthy();
  expect(screen.queryByText(/Population within 20 km/)).toBeNull();
  expect(screen.queryByText(/brand sites ·/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(2);
});

it("counts a multi-brand address once and intersects co-location groups with the ranked brands", async () => {
  const months = { "2026-01": { cars: { ...zeros, ZH: 50 } } };
  const make = ["TESLA", "SKODA", "VOLKSWAGEN", "AUDI", "CUPRA"];
  request.mockResolvedValueOnce({ months, options: { make } })
    .mockResolvedValueOnce({ byMake: Object.fromEntries(make.map(code => [code, months])) });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Canton registrations"));
  fireEvent.click(await screen.findByText(/Network fit/));
  expect(screen.getByText(/288 brand sites · 201 addresses · 63 shared/)).toBeTruthy();
  expect(screen.getByText(/Škoda × Volkswagen · 34 shared addresses/)).toBeTruthy();
  expect(screen.getByText(/Shared addresses 45 \/ 74 sites/)).toBeTruthy();
});

it("switches to monthly coverage without treating missing months as zero or reloading sales", async () => {
  const months = { "2026-11": { cars: { ...zeros, AI: 25, BE: 50, ZH: 25 } } };
  request.mockResolvedValueOnce({ months, options: { make: ["TESLA"] } })
    .mockResolvedValueOnce({ byMake: { TESLA: months } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Canton registrations"));
  fireEvent.click(await screen.findByText(/Network fit/));
  fireEvent.click(screen.getByText("YTD"));
  expect(screen.getByText(/No comparable registrations for this period/)).toBeTruthy();
  fireEvent.click(screen.getByText("Month"));
  expect(screen.getByText(/25 registrations \/ 0 sites · \+25.0 pp/)).toBeTruthy();
  expect(screen.getByRole("button", { name: /Bern · 50 registrations \/ 1 sites · \+42.3/ })).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(2);
});

it("keeps address evidence separate from sales when no monthly report is published", async () => {
  request.mockResolvedValueOnce({ months: {} });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Canton registrations"));
  fireEvent.click(await screen.findByText(/National network snapshot/));
  expect(screen.getByText(/Tesla · 13 sites · Population 60.6%/)).toBeTruthy();
  expect(screen.queryByText(/National per site · Monthly since launch/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("keeps the selected canton in the ranking viewport when the segment reorders it", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-11": { cars: { JU: 100, ZH: 50 }, bev: { JU: 1, ZH: 40 } },
  } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Canton registrations"));
  const row = await screen.findByLabelText("Jura · 100");
  const list = row.parentElement!;
  vi.spyOn(list, "getBoundingClientRect").mockReturnValue(new DOMRect(0, 100, 300, 80));
  const bounds = vi.spyOn(row, "getBoundingClientRect").mockReturnValue(new DOMRect(0, 100, 300, 50));
  fireEvent.click(row);
  expect(list.scrollTop).toBe(0);
  bounds.mockReturnValue(new DOMRect(0, 150, 300, 50));
  const bev = screen.getByText("BEV cars");
  bev.focus();
  fireEvent.click(bev);
  expect(list.scrollTop).toBe(20);
  expect(document.activeElement).toBe(bev);
  bounds.mockReturnValue(new DOMRect(0, 80, 300, 50));
  fireEvent.click(screen.getByText("Passenger cars"));
  expect(list.scrollTop).toBe(0);
  expect(request).toHaveBeenCalledTimes(1);
});

it("counts a canton once for local pins, excludes public shops and non-Swiss totals, and highlights a gap", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-11": { cars: { ...zeros, JU: 30, BE: 20, ZH: 50, FL: 3, unknown: 7 } },
    "2026-10": { cars: { ZH: 12 } },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Registration month");
  fireEvent.click(screen.getByText("Nearby businesses"));
  const input = screen.getByLabelText(/One site per line/);
  const site = await screen.findByRole("button", { name: "View Jura registrations" });
  expect(request).toHaveBeenCalledTimes(1);
  fireEvent.click(site);
  await screen.findByLabelText("Zürich · 50");
  expect(screen.getByText(/Canton share of Swiss registrations: 30.0%/)).toBeTruthy();
  expect(screen.queryByLabelText("Sites and registrations")).toBeNull();
  const pins = "A,47.4,8.5\nB,47.38,8.54\nC,46.95,7.45";
  fireEvent.change(input, { target: { value: pins } });
  expect(screen.getByText("Cantons with pins · 2/26")).toBeTruthy();
  expect(screen.getByText("70 registrations · 70.0% of Swiss registrations")).toBeTruthy();
  fireEvent.click(screen.getByText(/Unpinned cantons · Registrations · Top 1/));
  fireEvent.click(screen.getByText("1. Jura · 30 · 30.0%"));
  expect(screen.getByLabelText("Jura · 30").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText(/With this canton: 100.0% \(\+30.0 pp\)/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Zürich · 50 · Pinned"));
  expect(screen.getByText(/Canton already included/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Aargau · 0"));
  expect(screen.getByText(/With this canton: 70.0% \(\+0.0 pp\)/)).toBeTruthy();
  fireEvent.change(input, { target: { value: pins + "\nOutside,47.14,9.52" } });
  expect(screen.queryByText(/With this canton/)).toBeNull();
  expect(screen.getByText(/1 unmatched/)).toBeTruthy();
  expect(screen.queryByText(/Unpinned cantons · Registrations · Top/)).toBeNull();
  fireEvent.change(input, { target: { value: pins } });
  fireEvent.change(screen.getByLabelText("Registration month"), { target: { value: "2026-10" } });
  expect(screen.getByText(/Canton share unavailable/)).toBeTruthy();
  expect(screen.queryByText(/With this canton/)).toBeNull();
  expect(screen.queryByText(/Unpinned cantons · Registrations · Top/)).toBeNull();
  fireEvent.click(screen.getByText("Nearby businesses"));
  expect(screen.getByLabelText("Business details").textContent).toContain("Route de Delémont 63");
  expect(request).toHaveBeenCalledTimes(1);
});

it("ranks canton demand without a dealer list and switches scope only for valid pins", async () => {
  request.mockResolvedValueOnce({ months: {
    "2025-01": { bev: { ...zeros, VD: 5, ZH: 80 } },
    "2025-02": { bev: { ...zeros, BE: 50, VD: 10 } },
    "2026-01": { bev: { ...zeros, VD: 60, ZH: 90 } },
    "2026-02": { bev: { ...zeros, BE: 60, VD: 10, ZH: 20, FL: 300, unknown: 500 } },
    "2026-04": { bev: { ...zeros, BE: 15 } },
  } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Canton registrations"));
  const month = await screen.findByLabelText("Registration month");
  fireEvent.change(month, { target: { value: "2026-02" } });
  fireEvent.click(screen.getByText("BEV cars"));
  fireEvent.click(screen.getByText(/Month · All cantons · Registrations · Top 3/));
  expect(screen.getByText("1. Bern · 60 · 66.7%")).toBeTruthy();
  expect(screen.queryByLabelText("Sites and registrations")).toBeNull();
  fireEvent.click(screen.getByText("YTD"));
  expect(screen.getByText("1. Zürich · 110 · 45.8%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Rank by YoY increase"));
  fireEvent.click(screen.getByText("1. Vaud · 15 → 70 · +55"));
  expect(screen.getByLabelText("Vaud · 70").getAttribute("aria-pressed")).toBe("true");
  const input = screen.getByLabelText(/One site per line/);
  fireEvent.change(input, { target: { value: "A,46.52,6.63" } });
  expect(screen.getByText(/Unpinned cantons · YoY increase · Top 2/)).toBeTruthy();
  expect(screen.getByText("1. Zürich · 80 → 110 · +30")).toBeTruthy();
  fireEvent.change(input, { target: { value: "" } });
  expect(screen.getByText(/All cantons · YoY increase · Top 3/)).toBeTruthy();
  fireEvent.change(month, { target: { value: "2026-04" } });
  expect(screen.getByText(/Missing 2026-03. Period total unavailable/)).toBeTruthy();
  expect(screen.queryByText(/^1\./)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("ranks up to three unpinned cantons by the current segment, excluding FL and unknown", async () => {
  request.mockResolvedValueOnce({ months: { "2026-11": {
    cars: { ...zeros, ZH: 100, BE: 60, JU: 50, VD: 40, AG: 30 },
    bev: { ...zeros, ZH: 50, BE: 5, JU: 10, VD: 15, AG: 20, FL: 40, unknown: 10 },
  } } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Canton registrations"));
  await screen.findByLabelText("Zürich · 100");
  fireEvent.change(screen.getByLabelText(/One site per line/), { target: { value: "A,47.4,8.5" } });
  fireEvent.click(screen.getByText(/Unpinned cantons · Registrations · Top 3/));
  expect(screen.getByText("1. Bern · 60 · 21.4%")).toBeTruthy();
  fireEvent.click(screen.getByText("BEV cars"));
  expect(screen.getByText("1. Aargau · 20 · 20.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("2. Vaud · 15 · 15.0%"));
  expect(screen.getByLabelText("Vaud · 15").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText("3. Jura · 10 · 10.0%")).toBeTruthy();
  expect(screen.queryByText(/4\. Bern/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("ranks unpinned BEV demand over the same complete months as the map", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-01": { bev: { ...zeros, ZH: 20, VD: 80, FL: 100 } },
    "2026-02": { bev: { ...zeros, ZH: 30, BE: 60, VD: 10, unknown: 100 } },
    "2026-04": { bev: { ...zeros, ZH: 30, BE: 60 } },
  } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Canton registrations"));
  const period = await screen.findByLabelText("Registration month");
  fireEvent.change(period, { target: { value: "2026-02" } });
  fireEvent.click(screen.getByText("BEV cars"));
  fireEvent.change(screen.getByLabelText(/One site per line/), { target: { value: "A,47.4,8.5" } });
  fireEvent.click(screen.getByText(/Unpinned cantons · Registrations · Top 2/));
  expect(screen.getByText("1. Bern · 60 · 60.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("YTD"));
  fireEvent.click(screen.getByText("1. Vaud · 90 · 45.0%"));
  expect(screen.getByLabelText("Vaud · 90").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText(/YTD · Unpinned cantons/)).toBeTruthy();
  fireEvent.change(period, { target: { value: "2026-04" } });
  expect(screen.getByText(/Missing 2026-03. Period total unavailable/)).toBeTruthy();
  expect(screen.queryByText(/1\. Bern/)).toBeNull();
  fireEvent.change(period, { target: { value: "2026-01" } });
  expect(screen.getByLabelText("Vaud · 80")).toBeTruthy();
  expect(screen.getByText("1. Vaud · 80 · 80.0%")).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(1);
});

it("ranks positive year-on-year unit gains by matched period, not base size or percentage", async () => {
  request.mockResolvedValueOnce({ months: {
    "2025-01": { bev: { ...zeros, VD: 70, BE: 1, AG: 10 } },
    "2025-02": { bev: { ...zeros, BE: 58, AG: 11 } },
    "2025-03": { bev: { ...zeros, ZH: 2, BE: 3 } },
    "2025-04": { bev: { VD: 4 } },
    "2026-01": { bev: { ...zeros, VD: 70, BE: 25, AG: 1 } },
    "2026-02": { bev: { ...zeros, ZH: 90, BE: 60, VD: 10, AG: 8, FL: 999, unknown: 888 } },
    "2026-03": { bev: { ...zeros, BE: 2, ZH: 95 } },
    "2026-04": { bev: { ...zeros, VD: 30 } },
  } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Canton registrations"));
  const month = await screen.findByLabelText("Registration month");
  fireEvent.change(month, { target: { value: "2026-02" } });
  fireEvent.click(screen.getByText("BEV cars"));
  fireEvent.change(screen.getByLabelText(/One site per line/), { target: { value: "A,47.4,8.5" } });
  fireEvent.click(screen.getByText(/Unpinned cantons · Registrations · Top 3/));
  fireEvent.click(screen.getByLabelText("Rank by YoY increase"));
  fireEvent.click(screen.getByText("1. Vaud · 0 → 10 · +10"));
  expect(screen.getByLabelText("Vaud · 10").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText("2. Bern · 58 → 60 · +2")).toBeTruthy();
  expect(screen.queryByText(/^3\./)).toBeNull();
  fireEvent.click(screen.getByText("YTD"));
  expect(screen.getByText("1. Bern · 59 → 85 · +26")).toBeTruthy();
  expect(screen.getByText("2. Vaud · 70 → 80 · +10")).toBeTruthy();
  expect(screen.getByLabelText("Vaud · 80").getAttribute("aria-pressed")).toBe("true");
  fireEvent.change(month, { target: { value: "2026-04" } });
  expect(screen.getByText(/Missing current or prior-year data/)).toBeTruthy();
  expect(screen.queryByText(/^1\./)).toBeNull();
  fireEvent.click(screen.getByText("Month"));
  fireEvent.change(month, { target: { value: "2026-03" } });
  expect(screen.getByText("Unpinned cantons: no YoY increase.")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Rank by YoY increase"));
  expect(screen.getByText(/1\. Bern · 2/)).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(1);
});

it("compares BEV registrations without adding them twice or treating missing records as zero", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-11": {
      cars: { ...zeros, JU: 20, ZH: 80 }, lcv: { ...zeros, JU: 5 },
      bev: { ...zeros, JU: 5, ZH: 45, FL: 2, unknown: 3 },
    },
    "2026-10": { cars: { JU: 20 } },
    "2026-02": { cars: { JU: 30 }, bev: { JU: 10 } },
    "2026-01": { cars: { JU: 10 }, bev: { JU: 0 } },
    "2025-12": { cars: { JU: 50 }, bev: { JU: 45 } },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Registration month");
  fireEvent.click(screen.getByText("Nearby businesses"));
  fireEvent.click(await screen.findByRole("button", { name: "View Jura registrations" }));
  fireEvent.click(await screen.findByText("BEV cars"));
  expect(screen.getByText(/Canton BEV share 25.0%/)).toBeTruthy();
  expect(screen.getByText(/YTD BEV share: Missing months/)).toBeTruthy();
  expect(screen.getByText(/Canton share of Swiss BEV registrations: 10.0%/)).toBeTruthy();
  fireEvent.change(screen.getByLabelText(/One site per line/), { target: { value: "A,47.4,8.5" } });
  expect(screen.getByText(/45 BEV registrations · 90.0% of Swiss BEV registrations/)).toBeTruthy();
  fireEvent.click(screen.getByText("All vehicles"));
  expect(screen.getByLabelText("Jura · 25")).toBeTruthy();
  fireEvent.click(screen.getByText("BEV cars"));
  fireEvent.change(screen.getByLabelText("Registration month"), { target: { value: "2026-10" } });
  expect(screen.getByText(/BEV data unavailable for this month/)).toBeTruthy();
  expect(screen.getByLabelText("Jura · —")).toBeTruthy();
  expect(screen.queryByText(/Canton BEV share/)).toBeNull();
  fireEvent.change(screen.getByLabelText("Registration month"), { target: { value: "2026-02" } });
  expect(screen.getByText(/YTD BEV share: 25.0% \(10 \/ 40\)/)).toBeTruthy();
  fireEvent.change(screen.getByLabelText("Registration month"), { target: { value: "2026-01" } });
  expect(screen.queryByText(/YTD BEV share/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("compares BEV shares in points using matched canton totals rather than averaging monthly rates", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-02": { cars: { JU: 30, BE: 0 }, bev: { JU: 6, BE: 0 } },
    "2026-01": { cars: { JU: 10, BE: 20 }, bev: { JU: 8, BE: 4 } },
    "2025-02": { cars: { JU: 20, BE: 10 }, bev: { JU: 6, BE: 2 } },
    "2025-01": { cars: { JU: 80 }, bev: { JU: 0, BE: 0 } },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Registration month");
  fireEvent.click(screen.getByText("Nearby businesses"));
  fireEvent.click(await screen.findByRole("button", { name: "View Jura registrations" }));
  fireEvent.click(await screen.findByText("BEV cars"));
  expect(screen.getByText("Monthly YoY -10.0 pp · Prior year 30.0%")).toBeTruthy();
  expect(screen.getByText("YTD BEV share: 35.0% (14 / 40)")).toBeTruthy();
  expect(screen.getByText("Period YoY +29.0 pp · Prior year 6.0%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Bern · 0"));
  expect(screen.getByText("Monthly BEV share unavailable: no passenger cars")).toBeTruthy();
  expect(screen.getByText("YTD BEV share: 20.0% (4 / 20)")).toBeTruthy();
  expect(screen.getByText("Period YoY: prior year unavailable")).toBeTruthy();
  expect(screen.queryByText(/ pp/)).toBeNull();
  fireEvent.click(screen.getByLabelText("Jura · 6"));
  fireEvent.change(screen.getByLabelText("Registration month"), { target: { value: "2026-01" } });
  expect(screen.getByText("Monthly YoY +80.0 pp · Prior year 0.0%")).toBeTruthy();
  expect(screen.queryByText(/Period YoY/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("uses only the 26 cantons for nationwide volumes, growth and weighted BEV mix before selecting a canton", async () => {
  request.mockResolvedValueOnce({ months: {
    "2025-01": { cars: { ...zeros, JU: 100 }, bev: { ...zeros, JU: 10 } },
    "2025-02": { cars: { ...zeros, ZH: 100 }, bev: { ...zeros, ZH: 20 } },
    "2026-01": { cars: { ...zeros, JU: 30, ZH: 90 }, bev: { ...zeros, JU: 10, ZH: 10 } },
    "2026-02": { cars: { ...zeros, JU: 20, ZH: 60, FL: 100, unknown: 50 },
      bev: { ...zeros, ZH: 30, FL: 100, unknown: 50 }, lcv: { JU: 400 } },
  } });
  render(<SwissRegionsPage />);
  fireEvent.click(await screen.findByText("Canton registrations"));
  const trends = await screen.findByText("Registration trends");
  expect(trends.closest("details")?.open).toBe(false);
  fireEvent.click(trends);
  expect(trends.closest("details")?.open).toBe(true);
  expect(screen.getByText("2025-02: 100 · -20 · YoY -20.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("BEV cars"));
  expect(screen.getByText("2025-02: 20 · +10 · YoY +50.0%")).toBeTruthy();
  expect(screen.getByText("YTD: 50 · Prior year: 30 · +20 · YoY +66.7%")).toBeTruthy();
  expect(screen.getByText("National BEV share 37.5% (30 / 80)")).toBeTruthy();
  expect(screen.getByText("Monthly YoY +17.5 pp · Prior year 20.0%")).toBeTruthy();
  expect(screen.getByText("YTD BEV share: 25.0% (50 / 200)")).toBeTruthy();
  expect(screen.getByText("Period YoY +10.0 pp · Prior year 15.0%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Jura · 0"));
  expect(screen.queryByText(/National BEV share/)).toBeNull();
  expect(screen.getByText(/Canton BEV share 0.0%/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Jura · 0"));
  expect(screen.getByText(/National BEV share/)).toBeTruthy();
  fireEvent.click(screen.getByText("All vehicles"));
  expect(screen.getByText("National trend unavailable: incomplete canton data.")).toBeTruthy();
  expect(screen.queryByText(/YoY/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("keeps zero nationwide baselines distinct from missing canton-months", async () => {
  request.mockResolvedValueOnce({ months: {
    "2025-02": { cars: zeros, bev: zeros },
    "2026-01": { cars: zeros, bev: { JU: 0 } },
    "2026-02": { cars: { ...zeros, JU: 12 }, bev: { ...zeros, JU: 3 } },
  } });
  render(<SwissRegionsPage />);
  fireEvent.click(await screen.findByText("Canton registrations"));
  fireEvent.click(await screen.findByText("BEV cars"));
  expect(screen.getByText("2025-02: 0 · +3 · Zero prior-year base")).toBeTruthy();
  expect(screen.getByText("Monthly YoY: no prior-year passenger cars")).toBeTruthy();
  expect(screen.getByText("YTD: Missing months")).toBeTruthy();
  expect(screen.queryByText(/Period YoY/)).toBeNull();
  fireEvent.change(screen.getByLabelText("Registration month"), { target: { value: "2026-01" } });
  expect(screen.getByText("National trend unavailable: incomplete canton data.")).toBeTruthy();
  expect(screen.queryByText(/National BEV share/)).toBeNull();
});

it("compares monthly and cumulative canton BEV mix with matched 26-canton totals on both views", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-01": { cars: { ...zeros, JU: 30, ZH: 90 }, bev: { ...zeros, JU: 10, ZH: 10 } },
    "2026-02": {
      cars: { ...zeros, JU: 20, ZH: 60, FL: 100, unknown: 50 },
      bev: { ...zeros, ZH: 30, FL: 100, unknown: 50 }, lcv: { JU: 400 },
    },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Registration month");
  fireEvent.click(screen.getByText("Nearby businesses"));
  fireEvent.click(await screen.findByText("Local BEV demand"));
  const month = "Swiss monthly share 37.5% · 37.5 pp below";
  expect(await screen.findByText(month)).toBeTruthy();
  fireEvent.click(screen.getByText("View Jura registrations"));
  fireEvent.click(screen.getByText("BEV cars"));
  expect(screen.getByText(month)).toBeTruthy();
  expect(screen.getByText("Swiss period share 25.0% · 5.0 pp below")).toBeTruthy();
  fireEvent.change(screen.getByLabelText("Registration month"), { target: { value: "2026-01" } });
  expect(screen.getByText("Swiss monthly share 16.7% · 16.7 pp above")).toBeTruthy();
  expect(screen.queryByText(/Swiss period share/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("withholds only the affected Swiss benchmark when a canton is missing in an earlier month", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-01": { cars: { ...zeros, JU: 10 }, bev: { JU: 2 } },
    "2026-02": { cars: { ...zeros, JU: 10 }, bev: { ...zeros } },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Registration month");
  fireEvent.click(screen.getByText("Nearby businesses"));
  fireEvent.click(await screen.findByText("View Jura registrations"));
  fireEvent.click(await screen.findByText("BEV cars"));
  expect(screen.getByText("Swiss monthly share 0.0% · In line")).toBeTruthy();
  expect(screen.getByText("Swiss period share unavailable")).toBeTruthy();
  expect(screen.getByText("YTD BEV share: 10.0% (2 / 20)")).toBeTruthy();
});

it("keeps zero passenger baselines unavailable and rounds only the final change in BEV share", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-01": { cars: { JU: 30, BE: 10, VD: 10000 }, bev: { JU: 10, BE: 2, VD: 1999 } },
    "2025-01": { cars: { JU: 6, BE: 0, VD: 10000 }, bev: { JU: 1, BE: 0, VD: 2000 } },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Registration month");
  fireEvent.click(screen.getByText("Nearby businesses"));
  fireEvent.click(await screen.findByRole("button", { name: "View Jura registrations" }));
  fireEvent.click(await screen.findByText("BEV cars"));
  expect(screen.getByText("Monthly YoY +16.7 pp · Prior year 16.7%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Bern · 2"));
  expect(screen.getByText("Monthly YoY: no prior-year passenger cars")).toBeTruthy();
  expect(screen.queryByText(/ pp/)).toBeNull();
  fireEvent.click(screen.getByLabelText("Vaud · 1,999"));
  expect(screen.getByText("Monthly YoY 0.0 pp · Prior year 20.0%")).toBeTruthy();
});

it("compares the selected canton with the same month last year only for complete vehicle totals", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-11": { cars: { JU: 30, BE: 7 }, bev: { JU: 5 }, lcv: { JU: 0, BE: 2 } },
    "2026-10": { cars: { JU: 100 } },
    "2025-11": { cars: { JU: 20, BE: 5 }, bev: { JU: 0 }, lcv: { JU: 20 } },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Registration month");
  fireEvent.click(screen.getByText("Nearby businesses"));
  fireEvent.click(await screen.findByRole("button", { name: "View Jura registrations" }));
  await screen.findByText("2025-11: 20 · +10 · YoY +50.0%");
  fireEvent.click(screen.getByText("BEV cars"));
  expect(screen.getByText("2025-11: 0 · +5 · Zero prior-year base")).toBeTruthy();
  fireEvent.click(screen.getByText("LCVs"));
  expect(screen.getByText("2025-11: 20 · -20 · YoY -100.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("All vehicles"));
  expect(screen.getByText("2025-11: 40 · -10 · YoY -25.0%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Bern · 9"));
  expect(screen.getByText(/YoY unavailable: incomplete data/)).toBeTruthy();
  fireEvent.click(screen.getByText("Passenger cars"));
  fireEvent.change(screen.getByLabelText("Registration month"), { target: { value: "2026-10" } });
  expect(screen.getByText(/YoY unavailable: incomplete data/)).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(1);
});

it("compares matched year-to-date windows by canton without counting BEV twice or filling gaps", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-04": { cars: { JU: 50 } },
    "2026-02": { cars: { JU: 30, BE: 9 }, bev: { JU: 10 }, lcv: { JU: 0, BE: 1 } },
    "2026-01": { cars: { JU: 10, BE: 1 }, bev: { JU: 0 }, lcv: { JU: 5 } },
    "2025-12": { cars: { JU: 500 } },
    "2025-02": { cars: { JU: 20, BE: 6 }, bev: { JU: 0 }, lcv: { JU: 8 } },
    "2025-01": { cars: { JU: 12 }, bev: { JU: 0 }, lcv: { JU: 2 } },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Registration month");
  fireEvent.click(screen.getByText("Nearby businesses"));
  fireEvent.click(await screen.findByRole("button", { name: "View Jura registrations" }));
  await screen.findByText("YTD: Missing months");
  const month = screen.getByLabelText("Registration month");
  fireEvent.change(month, { target: { value: "2026-02" } });
  expect(screen.getByText("YTD: 40 · Prior year: 32 · +8 · YoY +25.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("BEV cars"));
  expect(screen.getByText("YTD: 10 · Prior year: 0 · +10 · Zero prior-year base")).toBeTruthy();
  fireEvent.click(screen.getByText("LCVs"));
  expect(screen.getByText("YTD: 5 · Prior year: 10 · -5 · YoY -50.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("All vehicles"));
  expect(screen.getByText("YTD: 45 · Prior year: 42 · +3 · YoY +7.1%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Bern · 10"));
  expect(screen.getByText("YTD: Missing months")).toBeTruthy();
  fireEvent.click(screen.getByText("Passenger cars"));
  expect(screen.getByText("YTD: 10 · Prior year unavailable")).toBeTruthy();
  fireEvent.change(month, { target: { value: "2026-01" } });
  expect(screen.queryByText(/YTD:/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("offers anonymous visitors a sign-in link back to SwissDeck without fetching the report", () => {
  session.signedIn = false;
  user.secondaryCountries = [];
  render(<MemoryRouter><SwissRegionsPage /></MemoryRouter>);
  const link = screen.getByRole<HTMLAnchorElement>("link", { name: "Sign in to SwissDeck" });
  const target = new URL(link.href);
  expect(target.pathname).toBe("/login");
  expect(target.searchParams.get("redirect")).toBe("/market/swiss-regions");
  expect(request).not.toHaveBeenCalled();
  expect(fetch).not.toHaveBeenCalled();
});

it("requires CH or administrator access on navigation and direct entry", () => {
  user.secondaryCountries = [];
  render(<SwissRegionsPage />);
  expect(screen.queryByRole("link", { name: "Sign in to SwissDeck" })).toBeNull();
  expect(screen.getByText(/contact your administrator/i)).toBeTruthy();
  expect(request).not.toHaveBeenCalled();
  expect(screen.queryByText("Nearby businesses")).toBeNull();
  expect(JSON.stringify(filterMenuByRole(MEGA_MENU_ITEMS, "viewer", ["DE"]))).not.toContain("/market/swiss-regions");
  expect(JSON.stringify(filterMenuByRole(MEGA_MENU_ITEMS, "viewer", ["CH"]))).toContain("/market/swiss-regions");
});

it("opens businesses from the national network and keeps addresses usable without WebGL or monthly data", async () => {
  request.mockRejectedValueOnce(new Error("No report"));
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [{
    type: "way", id: 12, center: { lat: 47.36, lon: 7.31 },
    tags: { name: "Garage A", shop: "car_repair", brand: "Škoda", "addr:street": "Rue du Test", "addr:housenumber": "2", website: "javascript:bad" },
  }] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("More map tools"));
  fireEvent.click(screen.getByText("Nearby businesses"));
  expect(screen.getByLabelText("City, postcode or address")).toBeTruthy();
  await screen.findByText("Garage A");
  expect(screen.getByText("Repairs · Škoda")).toBeTruthy();
  fireEvent.change(screen.getByLabelText(/One site per line/), { target: { value: "Local,47.36,7.31,Rue 3, Develier\nFar,47.4,8.5" } });
  expect(screen.getByText("Your sites · All distances (2)")).toBeTruthy();
  expect(screen.getByText("Within 3 km · Listed businesses (2)")).toBeTruthy();
  fireEvent.click(screen.getByText("Garage A"));
  expect(screen.getByLabelText("Business details").textContent).toContain("Brand: Škoda");
  expect(screen.getByLabelText("Business details").textContent).toContain("Rue du Test 2");
  expect(screen.queryByText(/Website/)).toBeNull();
  expect(screen.getByText(/Directions ↗/).getAttribute("href")).toContain("destination=47.360000%2C%207.310000");
  fireEvent.click(screen.getByText("Local"));
  expect(screen.getByLabelText("Business details").textContent).toContain("Rue 3, Develier");
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(fetch.mock.calls[0][0]).not.toContain("Local");
  fireEvent.click(screen.getByText("Network map"));
  expect(screen.getByLabelText("Map layers")).toBeTruthy();
});

it("shows canton BEV demand on request without losing the shop, filter or selected report month", async () => {
  request.mockResolvedValueOnce({ months: {
    "2025-01": { cars: { JU: 100 }, bev: { JU: 20 } },
    "2025-02": { cars: { JU: 80 }, bev: { JU: 10 } },
    "2026-01": { cars: { JU: 80 }, bev: { JU: 0 } },
    "2026-02": { cars: { JU: 100, ZH: 40 }, bev: { JU: 30 } },
  } });
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [{
    type: "node", id: 1, lat: 47.36, lon: 7.31,
    tags: { name: "Garage A", brand: "Toyota", shop: "car", "addr:full": "Test 1" },
  }] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  await screen.findByLabelText("Registration month");
  fireEvent.click(screen.getByText("Nearby businesses"));
  const filter = await screen.findByLabelText("Category or brand");
  fireEvent.change(filter, { target: { value: "brand:toyota" } });
  fireEvent.click(screen.getByText("Garage A"));
  expect(request).toHaveBeenCalledTimes(1);
  fireEvent.click(screen.getByText("Local BEV demand"));
  const demand = await screen.findByText(/Jura · 2026-02 · BEV registrations 30/);
  const card = screen.getByLabelText("Business details");
  expect(card.contains(demand)).toBe(true);
  expect(card.textContent).toContain("Canton BEV share 30.0%");
  expect(card.textContent).toContain("YoY +200.0%");
  expect(card.textContent).toContain("YTD: 30");
  expect(card.textContent).toContain("not dealer sales");
  expect(screen.getByDisplayValue("Toyota (1)")).toBe(filter);
  fireEvent.change(screen.getByLabelText(/One site per line/), { target: { value: "Zürich site,47.3769,8.5417" } });
  fireEvent.click(screen.getByText("Zürich site"));
  expect(screen.getByText(/Zürich · 2026-02 · BEV registrations unavailable/)).toBeTruthy();
  expect(screen.queryByText(/YoY \+200.0%/)).toBeNull();
  fireEvent.click(screen.getByText("Garage A"));
  fireEvent.click(screen.getByText("View Jura registrations"));
  fireEvent.change(screen.getByLabelText("Registration month"), { target: { value: "2026-01" } });
  fireEvent.click(screen.getByText("Nearby businesses"));
  expect(screen.getByText(/Jura · 2026-01 · BEV registrations 0/)).toBeTruthy();
  expect(screen.getByLabelText("Business details").textContent).toContain("Canton BEV share 0.0%");
  expect(request).toHaveBeenCalledTimes(1);
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("keeps the shop usable when the canton report fails and retries on reopening", async () => {
  request.mockResolvedValueOnce({ months: {} }).mockRejectedValueOnce(new Error("Report unavailable")).mockResolvedValueOnce({ months: {} });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  const toggle = await screen.findByText("Local BEV demand");
  fireEvent.click(toggle);
  expect(await screen.findByText(/Could not load the canton report/)).toBeTruthy();
  expect(screen.getByText("Directions ↗")).toBeTruthy();
  fireEvent.click(toggle);
  fireEvent.click(toggle);
  expect(await screen.findByText(/No canton reports published/)).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(3);
});

it("filters sales by mapped brands without counting workshops, repeated tags or local pins as sales", async () => {
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [
    { name: "Multi", shop: "car", brand: "Toyota; Škoda; TOYOTA", "addr:full": "Test 1" },
    { name: "Second", shop: "car", brand: "Skoda,Volkswagen" },
    { name: "Service", shop: "car_repair", brand: "Toyota" },
    { name: "Unknown", shop: "car" },
  ].map((tags, id) => ({ type: "node", id, lat: 47.36, lon: 7.31, tags })) }))
    .mockResolvedValueOnce(Response.json({ elements: [] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  const filter = await screen.findByLabelText("Category or brand");
  fireEvent.change(screen.getByLabelText(/One site per line/), { target: { value: "Local,47.4,8.5" } });
  expect(screen.getByText("Sales (3)")).toBeTruthy();
  expect(screen.getByText("Repairs (1)")).toBeTruthy();
  expect(screen.getByText("Toyota (1)")).toBeTruthy();
  expect(screen.getByText("Unbranded (1)")).toBeTruthy();
  fireEvent.change(filter, { target: { value: "brand:skoda" } });
  expect(screen.getByText("Within 3 km · Škoda (2)")).toBeTruthy();
  expect(screen.getByText("Local")).toBeTruthy();
  expect(screen.queryByText("Service")).toBeNull();
  expect(screen.queryByText("Unknown")).toBeNull();
  fireEvent.click(screen.getByText("Multi"));
  expect(screen.getByLabelText("Business details").textContent).toContain("Multi");
  fireEvent.change(filter, { target: { value: "repair" } });
  expect(screen.queryByLabelText("Business details")).toBeNull();
  expect(screen.getByText("Service")).toBeTruthy();
  expect(fetch).toHaveBeenCalledTimes(1);
  fireEvent.click(screen.getByRole("button", { name: "Charging stations" }));
  await screen.findByText(/No charging stations listed nearby/);
  expect(screen.queryByLabelText("Category or brand")).toBeNull();
});

it("compares just the selected sales brand sample without adding its residents to the local network", async () => {
  const site = { lat: 47.36, lon: 7.31 };
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [
    { name: "A", shop: "car", brand: "Toyota;Kia" }, { name: "B", shop: "car", brand: "Toyota" },
    { name: "C", shop: "car_repair", brand: "Toyota" }, { name: "D", shop: "car" },
  ].map((tags, id) => ({ type: "node", id, ...site, tags: { ...tags, "addr:full": "Test 1" } })) }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  const filter = await screen.findByLabelText("Category or brand");
  const pins = screen.getByLabelText(/One site per line/);
  fireEvent.change(filter, { target: { value: "brand:toyota" } });
  expect(screen.queryByLabelText("Population reach")).toBeNull();
  fireEvent.change(pins, { target: { value: "Remote,47.3769,8.5417" } });
  const sample = await screen.findByLabelText("Brand sample reach");
  const count = (radius: number) => populationReach(population, [site], radius).reached.toLocaleString("en-US");
  expect(sample.textContent).toMatch(/Toyota · Sample only: .*2 sales listings/);
  expect(sample.textContent).toContain("Sample only: " + count(20) + " people");
  expect(sample.textContent).toContain("Overlap 0 people");
  expect(sample.textContent).toContain("· 0.0%");
  const local = populationReach(population, [{ lat: 47.3769, lon: 8.5417 }], 20);
  expect(screen.getByText(local.reached.toLocaleString("en-US") + " people · " + (100 * local.reached / local.total).toFixed(2) + "%")).toBeTruthy();
  fireEvent.click(screen.getByText("10 km"));
  expect(sample.textContent).toContain("Sample only: " + count(10) + " people");
  fireEvent.change(pins, { target: { value: "Here,47.36,7.31" } });
  expect(sample.textContent).toContain("Overlap " + count(10) + " people");
  expect(sample.textContent).toContain("Sample only: 0 people");
  expect(sample.textContent).toContain("· 100.0%");
  fireEvent.click(screen.getByText("A"));
  fireEvent.click(screen.getByText("Estimate population reach"));
  expect(screen.queryByLabelText("Brand sample reach")).toBeNull();
  fireEvent.click(screen.getByText("End trial"));
  expect(screen.getByLabelText("Brand sample reach")).toBeTruthy();
  for (const value of ["brand:Unbranded", "repair", "sales", ""]) {
    fireEvent.change(filter, { target: { value } });
    expect(screen.queryByLabelText("Brand sample reach")).toBeNull();
  }
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("orders the selected sales sample by nearest local pin, recalculating privately and ignoring workshops", async () => {
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [
    { name: "Near", shop: "car" }, { name: "Far", shop: "car" }, { name: "Workshop", shop: "car_repair" },
  ].map((tags, id) => ({ type: "node", id, lat: 47.36 + id * 0.01, lon: 7.31,
    tags: { ...tags, brand: "Toyota", "addr:full": "Test 1" } })) }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  const filter = await screen.findByLabelText("Category or brand");
  const pins = screen.getByLabelText(/One site per line/);
  fireEvent.change(filter, { target: { value: "brand:toyota" } });
  expect(screen.queryByText(/Nearest site: /)).toBeNull();
  fireEvent.change(pins, { target: { value: "West,47.36,7.31\nEast,47.4,8.5" } });
  expect(screen.getByText("Nearest site: West · ~1.1 km").closest("button")?.textContent).toContain("Far");
  expect(screen.getByText("Nearest site: West · ~0 m")).toBeTruthy();
  expect(screen.getByText("Far").compareDocumentPosition(screen.getByText("Near")) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  expect(screen.getByText("Near").compareDocumentPosition(screen.getByText("West")) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  fireEvent.change(pins, { target: { value: "North,47.37,7.31" } });
  expect(screen.getByText("Nearest site: North · ~0 m").closest("button")?.textContent).toContain("Far");
  expect(screen.getByText("Near").compareDocumentPosition(screen.getByText("Far")) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  fireEvent.change(filter, { target: { value: "repair" } });
  expect(screen.queryByText(/Nearest site: /)).toBeNull();
  fireEvent.change(filter, { target: { value: "sales" } });
  expect(screen.getAllByText(/Nearest site: /)).toHaveLength(2);
  fireEvent.change(pins, { target: { value: "North,47.37,7.31\nBad,47.14,9.52" } });
  expect(screen.queryByText(/Nearest site: /)).toBeNull();
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("groups the current sales sample by tagged city and locates each city's widest gap", async () => {
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [
    ["Near", "Bern", "Toyota;Kia"], ["Far", " BERN ", "Toyota"], ["Another", "Köniz", "Kia"],
    ["Missing", "", "Toyota"], ["Service", "Bern", "Toyota"],
  ].map(([name, city, brand], id) => ({ type: "node", id, lat: 46.95 + id * 0.005, lon: 7.44,
    tags: { name, brand, shop: id === 4 ? "car_repair" : "car", "addr:city": city, "addr:full": "Rue 1, Bern" } })) }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  const filter = await screen.findByLabelText("Category or brand");
  fireEvent.change(filter, { target: { value: "sales" } });
  const cities = () => screen.getByLabelText("Sales by city");
  expect(cities().textContent).toContain("2 cities · 1 without city");
  expect(cities().textContent).toContain("Bern · 2");
  expect(cities().querySelector("button")).toBeNull();
  fireEvent.change(filter, { target: { value: "brand:toyota" } });
  fireEvent.change(screen.getByLabelText(/One site per line/), { target: { value: "Local,46.95,7.44" } });
  expect(cities().textContent).toContain("1 city · 1 without city");
  fireEvent.click(screen.getByText("Bern · 2 · Farthest 557 m"));
  expect(screen.getByLabelText("Business details").textContent).toContain("Far");
  fireEvent.change(filter, { target: { value: "repair" } });
  expect(screen.queryByLabelText("Sales by city")).toBeNull();
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("discloses the raw OSM limit even when filtering removes some or all records", async () => {
  const elements = Array.from({ length: 100 }, (_, id) => ({ type: "node", id, lat: 47.36, lon: 7.31,
    tags: { name: "Test " + id, shop: "car", amenity: "charging_station", access: "private" } }));
  vi.stubGlobal("fetch", vi.fn().mockResolvedValueOnce(Response.json({ elements: [...elements.slice(1), {}] }))
    .mockResolvedValueOnce(Response.json({ elements })));
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  await screen.findByText("Sales (99)");
  expect(screen.getByText(/100-result OSM limit reached/)).toBeTruthy();
  fireEvent.click(screen.getByRole("button", { name: "Charging stations" }));
  await screen.findByText("Within 3 km · Charging stations (0)");
  expect(screen.getByText(/100-result OSM limit reached/)).toBeTruthy();
  expect(screen.queryByText(/No charging stations listed nearby/)).toBeNull();
});

it("draws a closed 3 km search boundary using the same distance scale as the results", () => {
  for (const origin of [{ lat: 46.1, lon: 6.2 }, { lat: 47.7, lon: 9.2 }]) {
    const ring = nearbyBoundary(origin);
    expect(ring.length).toBeGreaterThan(20);
    expect(ring[0]).toEqual(ring.at(-1));
    for (const [lon, lat] of ring) expect(distanceM(origin, lat, lon)).toBeCloseTo(3000, 1);
  }
});

it("uses the selected public shop as the charging origin until a new location is searched", async () => {
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [
    { type: "node", id: 1, lat: 47.36, lon: 7.33, tags: { name: "Garage B", shop: "car", "addr:full": "Rue 2" } },
  ] })).mockResolvedValueOnce(Response.json({ elements: [
    { type: "node", id: 2, lat: 47.361, lon: 7.33, tags: { name: "Station B", amenity: "charging_station", "addr:full": "Rue 3" } },
  ] })).mockResolvedValueOnce(Response.json({ results: [{ attrs: { lat: 46.95, lon: 7.44 } }] }))
    .mockResolvedValueOnce(Response.json({ elements: [] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  fireEvent.click(await screen.findByText("Garage B"));
  expect(fetch).toHaveBeenCalledTimes(1);
  fireEvent.click(screen.getByText("Find nearby charging"));
  fireEvent.click(await screen.findByText("Station B"));
  expect(new URL(fetch.mock.calls[1][0]).searchParams.get("data")).toContain("around:3000,47.3600,7.3300");
  expect(screen.getByText("Distance from: Garage B")).toBeTruthy();
  expect(screen.getByText("Back to dealer")).toBeTruthy();
  expect(screen.getByText("From centre: ~111 m")).toBeTruthy();
  expect(screen.getByText("Public 0 · Customers only 0 · Unverified 1")).toBeTruthy();
  expect(screen.queryByText(/Nearest public station/)).toBeNull();
  fireEvent.change(screen.getByLabelText("City, postcode or address"), { target: { value: "Bern" } });
  fireEvent.click(screen.getByRole("button", { name: "Search location" }));
  await screen.findByText(/No charging stations listed nearby/);
  expect(screen.queryByText("Distance from: Garage B")).toBeNull();
  expect(screen.getByText("Distance from: Search: Bern")).toBeTruthy();
  fireEvent.change(screen.getByLabelText("City, postcode or address"), { target: { value: "Basel" } });
  expect(screen.getByText("Distance from: Search: Bern")).toBeTruthy();
  expect(fetch).toHaveBeenCalledTimes(4);
  expect(screen.queryByText("Back to dealer")).toBeNull();
  expect(screen.queryByText(/Public \d+ · Customers only/)).toBeNull();
  expect(new URL(fetch.mock.calls[3][0]).searchParams.get("data")).toContain("around:3000,46.9500,7.4400");
});

it("returns to the same filtered shop without searching again, including while a station request is pending", async () => {
  let finish!: (response: Response) => void;
  const pending = new Promise<Response>(resolve => { finish = resolve; });
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: ["Toyota", "Volvo"].map((brand, id) => ({
    type: "node", id, lat: 47.36, lon: 7.33, tags: { shop: "car", name: brand + " dealer", brand, "addr:full": "Rue 2" },
  })) })).mockResolvedValueOnce(Response.json({ elements: [{
    type: "node", id: 9, lat: 47.361, lon: 7.33, tags: { amenity: "charging_station", name: "Station", "addr:full": "Rue 3" },
  }] })).mockReturnValueOnce(pending).mockResolvedValueOnce(Response.json({ elements: [] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  fireEvent.change(await screen.findByLabelText("Category or brand"), { target: { value: "brand:toyota" } });
  fireEvent.click(screen.getByText("Toyota dealer"));
  fireEvent.click(screen.getByText("Find nearby charging"));
  fireEvent.click(await screen.findByText("Station"));
  fireEvent.click(screen.getByText("Back to dealer"));
  expect(fetch).toHaveBeenCalledTimes(2);
  expect(screen.getByDisplayValue("Toyota (1)")).toBeTruthy();
  expect(screen.queryByText("Volvo dealer")).toBeNull();
  expect(screen.getByLabelText("Business details").textContent).toContain("Toyota dealer");
  fireEvent.click(screen.getByText("Find nearby charging"));
  fireEvent.click(screen.getByText("Back to dealer"));
  expect(fetch.mock.calls[2][1].signal.aborted).toBe(true);
  await act(async () => { finish(Response.json({ elements: [] })); await pending; });
  expect(screen.getByLabelText("Business details").textContent).toContain("Toyota dealer");
  expect(screen.queryByText(/Finding charging stations/)).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Charging stations" }));
  await screen.findByText(/No charging stations listed nearby/);
  expect(new URL(fetch.mock.calls[3][0]).searchParams.get("data")).toContain("around:3000,47.3609,7.3072");
});

it("locates the closest explicitly public station, not the nearest restricted or uncertain record", async () => {
  const elements = ["yes", "customers", "yes", "yes", "permissive", "no", "private"].map((access, id) => ({
    type: "node", id, lat: [47.38, 47.361, 47.362, 47.363, 47.361, 47.361, 47.361][id], lon: 7.307206,
    tags: { amenity: "charging_station", name: "Station " + id, access, "addr:full": "Rue 1",
      "access:conditional": id === 2 ? "private @ (Mo-Fr)" : undefined },
  }));
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [] }))
    .mockResolvedValueOnce(Response.json({ elements })).mockResolvedValueOnce(Response.json({ elements: [] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  await screen.findByText(/No automotive businesses listed nearby/);
  fireEvent.click(screen.getByRole("button", { name: "Charging stations" }));
  await screen.findByText("Public 2 · Customers only 1 · Unverified 2");
  expect(screen.getByText("Station 1").closest("button")?.textContent).toContain("Customers only");
  fireEvent.click(screen.getByText("Station 2"));
  expect(screen.getByLabelText("Business details").textContent).toContain("private @ (Mo-Fr)");
  fireEvent.click(screen.getByText("Nearest public station · ~232 m"));
  expect(screen.getByLabelText("Business details").textContent).toContain("Station 3");
  expect(screen.getByText("Source ↗").getAttribute("href")).toMatch(/node\/3$/);
  expect(fetch).toHaveBeenCalledTimes(2);
  fireEvent.click(screen.getByText("Dealers"));
  await screen.findByText(/No automotive businesses listed nearby/);
  expect(screen.queryByText(/Nearest public station/)).toBeNull();
});

it("locates the nearest public 150 kW connector without adding sockets, using site totals or guessing missing power", async () => {
  const elements = [
    { "socket:type2:output": "80 kW", "socket:chademo:output": "80 kW", "charging_station:output": "500 kW" },
    { "socket:type2_combo:output": "300 kW", access: "customers" },
    { "socket:type2_combo:output": "350 kW", "access:conditional": "no @ (Su)" },
    { "socket:type2_combo:output": "50 kW;150000 W" },
    { "socket:type2_combo:output": "0.35 MW" },
    { "socket:type2:output": "0 kW;250 kWh;150 A;unknown" },
    { "charging_station:output": "600 kW", "socket:type2:output": "350" },
    { "socket:type2_combo:output": "350 kW", motorcar: "no", bicycle: "yes" },
    { "socket:type2_combo:output": "350 kW", motor_vehicle: "private" },
    { "socket:type2_combo:output": "350 kW", motorcar: "customers" },
    { "socket:type2_combo:output": "350 kW", "motorcar:conditional": "no @ (Su)" },
    { "socket:type2_combo:output": "350 kW", access: "customers", motorcar: "yes" },
    { "socket:type2_combo:output": "350 kW", access: "", motorcar: "yes" },
  ].map((tags, id) => ({ type: "node", id, lat: 47.361 + id / 1000, lon: 7.307206,
    tags: { name: "Charger " + id, amenity: "charging_station", access: "yes", "addr:full": "Route 1", ...tags } }));
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [] })).mockResolvedValueOnce(Response.json({ elements }))
    .mockResolvedValueOnce(Response.json({ elements: elements.slice(3) }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  await screen.findByText(/No automotive businesses listed nearby/);
  fireEvent.click(screen.getByRole("button", { name: "Charging stations" }));
  await screen.findByText("Public · ≥150 kW per socket 2 · Unknown power 2");
  expect(screen.queryByText("Charger 7")).toBeNull();
  expect(screen.queryByText("Charger 8")).toBeNull();
  expect(screen.getByText("Charger 9").closest("button")?.textContent).toContain("Customers only");
  expect(screen.getByText("Charger 10").closest("button")?.textContent).toContain("Unverified");
  expect(screen.getByText("Charger 11").closest("button")?.textContent).toContain("Customers only");
  expect(screen.getByText("Charger 12").closest("button")?.textContent).toContain("Unverified");
  expect(screen.getByText("Charger 0").closest("button")?.textContent).toContain("80 kW");
  expect(screen.getByText("Charger 4").closest("button")?.textContent).toContain("350 kW");
  fireEvent.click(screen.getByRole("button", { name: /Nearest public station ≥150 kW/ }));
  expect(screen.getByLabelText("Business details").textContent).toContain("Charger 3");
  expect(screen.getByLabelText("Business details").textContent).toContain("Max per socket: 150 kW");
  fireEvent.click(screen.getByText("Charger 6"));
  expect(screen.getByLabelText("Business details").textContent).toContain("Max per socket: Unknown");
  fireEvent.click(screen.getByRole("button", { name: "Charging stations" }));
  expect(fetch).toHaveBeenCalledTimes(2);
  fireEvent.click(screen.getByText("Refresh results"));
  await screen.findByText(/Nearest public station \(≥150 kW\)/);
  expect(screen.getAllByRole("button", { name: /Nearest public station/ })).toHaveLength(1);
});

it("loads chargers on demand, sorts by distance and keeps private pins separate", async () => {
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [] }))
    .mockResolvedValueOnce(Response.json({ elements: [
      { type: "way", id: 1, center: { lat: 47.38, lon: 7.31 }, tags: { amenity: "charging_station", brand: "Far" } },
      { type: "node", id: 2, lat: 47.361, lon: 7.307, tags: { amenity: "charging_station", operator: "Near", "addr:full": "Rue 1" } },
      { type: "node", id: 3, lat: 47.361, lon: 7.307, tags: { amenity: "charging_station", name: "Private", access: "private" } },
    ] })).mockResolvedValueOnce(Response.json({ elements: [] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  await screen.findByText(/No automotive businesses listed nearby/);
  expect(fetch).toHaveBeenCalledTimes(1);
  fireEvent.change(screen.getByLabelText(/One site per line/), { target: { value: "Local,47.4,8.5,Private address" } });
  fireEvent.click(screen.getByRole("button", { name: "Charging stations" }));
  await screen.findByText("Within 3 km · Charging stations (2)");
  const query = new URL(fetch.mock.calls[1][0]).searchParams.get("data");
  expect(query).toContain('["amenity"="charging_station"]');
  expect(query).not.toMatch(/Local|Private|47\.4000/);
  expect(screen.getByText("Near").compareDocumentPosition(screen.getByText("Far")) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  expect(screen.queryByText("Private")).toBeNull();
  expect(screen.getByText("Local")).toBeTruthy();
  fireEvent.click(screen.getByText("Near"));
  expect(screen.getByLabelText("Business details").textContent).toContain("Check on site");
  expect(screen.getByText("Source ↗").getAttribute("href")).toMatch(/node\/2$/);
  fireEvent.click(screen.getByText("Dealers"));
  await screen.findByText(/No automotive businesses listed nearby/);
  expect(screen.queryByText("Near")).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("retries only the failed lookup stage and keeps the original centre despite unsent input", async () => {
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [] }))
    .mockRejectedValueOnce(new Error("geocoder offline"))
    .mockResolvedValueOnce(Response.json({ results: [{ attrs: { lat: 46.95, lon: 7.44 } }] }))
    .mockResolvedValueOnce(new Response(null, { status: 503 }))
    .mockResolvedValueOnce(Response.json({ elements: [{
      type: "node", id: 7, lat: 46.95, lon: 7.44, tags: { shop: "car", name: "Garage", brand: "Toyota", "addr:full": "Rue 1" },
    }] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  await screen.findByText(/No automotive businesses listed nearby/);
  const input = screen.getByLabelText("City, postcode or address");
  fireEvent.change(input, { target: { value: "Bern" } });
  fireEvent.click(screen.getByRole("button", { name: "Search location" }));
  fireEvent.click(await screen.findByText("Retry location"));
  expect(fetch.mock.calls[2][0]).toBe(fetch.mock.calls[1][0]);
  await screen.findByText("Retry business search");
  fireEvent.change(input, { target: { value: "Zürich" } });
  fireEvent.click(screen.getByText("Retry business search"));
  fireEvent.change(await screen.findByLabelText("Category or brand"), { target: { value: "brand:toyota" } });
  fireEvent.click(screen.getByText("Dealers"));
  expect(screen.getByDisplayValue("Toyota (1)")).toBeTruthy();
  expect(screen.getByText("Distance from: Search: Bern")).toBeTruthy();
  expect(fetch.mock.calls[4][0]).toBe(fetch.mock.calls[3][0]);
  expect(fetch).toHaveBeenCalledTimes(5);
});

it("distinguishes a failed charging lookup from an empty result and ignores stale station responses", async () => {
  let finish!: (response: Response) => void;
  const late = new Promise<Response>(resolve => { finish = resolve; });
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [] }))
    .mockRejectedValueOnce(new Error("offline"))
    .mockResolvedValueOnce(Response.json({ elements: [] }))
    .mockReturnValueOnce(late).mockResolvedValueOnce(Response.json({ elements: [] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  await screen.findByText(/No automotive businesses listed nearby/);
  const stations = screen.getByRole("button", { name: "Charging stations" });
  fireEvent.click(stations);
  await screen.findByText(/Search unavailable/);
  expect(screen.queryByText(/Charging stations \(0\)/)).toBeNull();
  fireEvent.click(screen.getByText("Retry charging search"));
  await screen.findByText(/Charging stations \(0\)/);
  expect(screen.getByText(/No charging stations listed nearby/)).toBeTruthy();
  fireEvent.click(screen.getByText("Refresh results"));
  fireEvent.click(stations);
  expect(fetch).toHaveBeenCalledTimes(4);
  fireEvent.click(screen.getByText("Dealers"));
  await screen.findByText(/No automotive businesses listed nearby/);
  await act(async () => {
    finish(Response.json({ elements: [{ type: "node", id: 1, lat: 47.36, lon: 7.31,
      tags: { name: "Late", amenity: "charging_station" } }] }));
    await late;
  });
  expect(screen.getByText("Within 3 km · Listed businesses (1)")).toBeTruthy();
});

it("uses only a nearby street for public shops with no address and never looks up local pins", async () => {
  request.mockResolvedValueOnce({ months: {} });
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [{
    type: "node", id: 8, lat: 46.53, lon: 6.63, tags: { name: "Garage B" },
  }] })).mockResolvedValueOnce(Response.json({ results: [
    { geometry: { coordinates: [6.64, 46.54] }, properties: { stn_label: "Too far" } },
    { geometry: { coordinates: [6.6301, 46.53] }, properties: { stn_label: "Rue A", adr_number: "99", zip_label: "1018 Lausanne" } },
  ] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  fireEvent.click(await screen.findByText("Garage B"));
  await screen.findByText(/Nearby street: Rue A, 1018 Lausanne/);
  expect(screen.getByLabelText("Business details").textContent).not.toContain("99");
  fireEvent.change(screen.getByLabelText(/One site per line/), { target: { value: "Local,47.36,7.31" } });
  fireEvent.click(screen.getByText("Local"));
  expect(screen.queryByText(/Nearby street/)).toBeNull();
  expect(fetch).toHaveBeenCalledTimes(2);
});

it("handles lookup failure without claiming the business is an authorized dealership", async () => {
  request.mockResolvedValueOnce({ months: {} });
  vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new Error("offline")));
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("Nearby businesses"));
  await screen.findByText(/Search unavailable/);
  expect(screen.getByLabelText("Business details").textContent).toContain("Route de Delémont 63");
  expect(screen.getByText(/Blue: listed/)).toBeTruthy();
  fireEvent.click(screen.getByText("Canton registrations"));
  expect(await screen.findByText(/No canton reports published/)).toBeTruthy();
});

it("keeps monthly imports in Data Ops, without an extra map footer entry even for admins", async () => {
  user.role = "admin";
  render(<MemoryRouter><SwissRegionsPage /></MemoryRouter>);
  fireEvent.click(screen.getByText("Canton registrations"));
  await screen.findByText(/No canton reports published/);
  expect(screen.queryByRole("link", { name: /JATO Monthly Update/ })).toBeNull();
  expect(screen.queryByLabelText(/Upload Data Export/)).toBeNull();
});
