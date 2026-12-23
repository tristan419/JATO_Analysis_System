// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { useState } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { api } from "../../api/client";
import { MaterialTimelineBoard, monthIndex, monthIso, replacementChains, timelineBar } from "../../components/orderGenius/MaterialTimelineBoard";
import type { MaterialSkuMatrixRow, MaterialTimelineNode, MaterialTimelineResponse } from "../../types/orderGenius";
import type { MaterialIdentity } from "../../types/materialAssets";
const node = (base: string, values: Partial<MaterialTimelineNode> = {}): MaterialTimelineNode => ({
  bomTemplate: base, brand: "JAECOO", modelName: "J7", version: "FWD", powertrain: "PHEV", materialCodes: [base + "-CL"],
  lifecycleStatus: "active", effectiveFrom: "2026-10-15", effectiveTo: "2026-10-30", notes: [], issues: [], quoteDate: "2026-10-15", quotedSkuCount: 1, quoteReasons: [], ...values,
});
const data = (countryCode = "CH", nodes = [node("NEW**")]): MaterialTimelineResponse => ({ countryCode, today: "2026-10-12", windowFrom: "2026-09-12", windowTo: "2026-11-11", nodes, links: [], events: [], notices: [] });
const props = { countries: ["CH"], authorizationKey: "account1", onViewModel: vi.fn(), onOpenAssets: vi.fn(), onCompare: vi.fn() };
function Fixture({ override }: { override: Partial<Parameters<typeof MaterialTimelineBoard>[0]> }) {
  const [selected, setSelected] = useState<MaterialIdentity[]>([]);
  return <MaterialTimelineBoard {...props} comparisonMaterials={selected} onToggleComparison={({ brand, modelName, bomTemplate }) => setSelected(previous => previous.some(item => item.brand === brand && item.modelName === modelName && item.bomTemplate === bomTemplate)
    ? previous.filter(item => item.brand !== brand || item.modelName !== modelName || item.bomTemplate !== bomTemplate) : [...previous, { brand, modelName, bomTemplate }])} {...override} />;
}
function view(override: Partial<Parameters<typeof MaterialTimelineBoard>[0]> = {}) { return <MemoryRouter><Fixture override={override} /></MemoryRouter>; }
function renderExpanded(override: Partial<Parameters<typeof MaterialTimelineBoard>[0]> = {}) {
  const rendered = render(view(override));
  fireEvent.click(screen.getByRole("button", { name: "▸ Notice Board" }));
  return rendered;
}
beforeEach(() => { localStorage.clear(); props.onOpenAssets.mockReset(); props.onCompare.mockReset(); vi.spyOn(api, "getMaterialNotices").mockImplementation(async country => ({ countryCode: country, notices: [] })); });
afterEach(() => { cleanup(); vi.restoreAllMocks(); });
describe("Lightweight Notice Board", () => {
  it("uses one shared four-month window and groups Model, Trim, base", async () => {
    vi.spyOn(api, "getMaterialTimeline").mockResolvedValue(data("CH", [node("A**"), node("B**"), node("C**", { version: "AWD" })]));
    renderExpanded(); await screen.findByText("A**");
    expect(document.querySelectorAll(".mw-trim-line")).toHaveLength(2); expect(document.querySelectorAll(".mw-calendar-row")).toHaveLength(3);
    expect(document.querySelectorAll(".mw-range")).toHaveLength(1);
    const start = screen.getByLabelText<HTMLInputElement>("Window start"), end = screen.getByLabelText<HTMLInputElement>("Window end");
    expect(start.value).toBe("2026-07"); expect(end.value).toBe("2026-10"); expect(start.min).toBe("2023-10"); expect(end.max).toBe("2029-10");
    expect(screen.queryByText(/Edit.*BOM/)).toBeNull();
  });
  it("retains overlapping bars, unknown dates, and metadata conflicts without invented windows", async () => {
    vi.spyOn(api, "getMaterialTimeline").mockResolvedValue(data("CH", [node("A**"), node("B**"), node("MISSING**", { effectiveFrom: null, effectiveTo: null }), node("CONFLICT**", { issues: ["Conflicting dates"] })]));
    renderExpanded(); await screen.findByText("MISSING**");
    expect(document.querySelectorAll(".mw-bar")).toHaveLength(2); expect(screen.getAllByText(/ · Dates to review$/)).toHaveLength(2);
    expect(timelineBar(node("ENDONLY", { effectiveFrom: null }), monthIndex("2026-07"), monthIndex("2026-10"))).toBeNull();
  });
  it("uses day boundaries and open periods, without inventing an end date", () => {
    const bar = timelineBar(node("A", { effectiveFrom: "2026-10-16", effectiveTo: null }), monthIndex("2026-10"), monthIndex("2026-10"));
    expect(Number.parseFloat(String(bar?.left))).toBeCloseTo(15 / 31 * 100);
    expect(Number.parseFloat(String(bar?.width))).toBeCloseTo(16 / 31 * 100);
    expect(monthIso(monthIndex("2026-01"))).toBe("2026-01");
  });
  it("merges identical country lanes but not conflicting dates", async () => {
    vi.spyOn(api, "getMaterialTimeline").mockImplementation(async country => data(country, [node("A**", country === "SE" ? { effectiveFrom: "2026-09-01" } : {})]));
    renderExpanded({ countries: ["CH", "SE"] }); await waitFor(() => expect(document.querySelectorAll(".mw-calendar-row")).toHaveLength(2));
  });
  it("follows order selection automatically and keeps explicit replacements, not unrelated bases", async () => {
    const source = data("CH", [node("A**"), node("B**"), node("C**"), node("OTHER**")]); source.links = [{ from: "A**", to: "B**" }, { from: "B**", to: "C**" }];
    vi.spyOn(api, "getMaterialTimeline").mockResolvedValue(source);
    const row: MaterialSkuMatrixRow & { _countryCode: string } = { materialCode: "B**-CL", bomTemplate: "B**", brand: "JAECOO", modelName: "J7", version: "FWD", colour: "Black", colourCode: "CL", powertrain: "PHEV", fobEur: 20000, lifecycleStatus: "active", months: {}, _countryCode: "CH", editable: true, displayStyle: null, remark: null, ttl: 0 };
    const rendered = renderExpanded(); await screen.findByText("OTHER**"); rendered.rerender(view({ selectionRows: [row] }));
    expect(screen.queryByText("OTHER**")).toBeNull(); expect(document.querySelectorAll(".mw-calendar-row")).toHaveLength(1);
  });
  it("does not present unrelated materials when a filter has no rows", async () => {
    vi.spyOn(api, "getMaterialTimeline").mockResolvedValue(data()); const rendered = renderExpanded(); await screen.findByText("NEW**");
    rendered.rerender(view({ selectionRows: [] }));
    expect(screen.queryByText("NEW**")).toBeNull();
    rendered.rerender(view()); expect(screen.getByText("NEW**")).toBeTruthy();
  });
  it("searches all selected countries once while folded, intersects the selection and updates reminders", async () => {
    const get = vi.spyOn(api, "getMaterialTimeline").mockImplementation(async country => {
      const nodes = [node("A**"), node("B**", { modelName: "J8" })];
      return { ...data(country, nodes), notices: nodes.map(n => ({ ...n, key: country + n.bomTemplate,
        countryCode: country, kind: "start" as const, date: "2026-10-15", read: false, target: null, note: "" })) };
    });
    const search = vi.spyOn(api, "searchMaterialTimeline").mockResolvedValue({ materialCodes: ["B**-CL"] });
    const countries = ["GR", "CH", "CH"];
    const rendered = render(view({ countries }));
    await screen.findByText("2 materials");
    const field = screen.getByRole("searchbox", { name: "Search Notice Board" });
    fireEvent.change(field, { target: { value: "j" } });
    fireEvent.change(field, { target: { value: "J8，active" } });
    expect(search).not.toHaveBeenCalled();
    await screen.findByText("1 materials");
    expect(search).toHaveBeenCalledTimes(1);
    expect(search).toHaveBeenCalledWith("CH,GR", "J8，active", expect.any(AbortSignal));
    expect(document.querySelector(".mw-notices-compact")?.textContent).toContain("Reminders 1");
    fireEvent.click(screen.getByRole("button", { name: "▸ Notice Board" }));
    expect(screen.queryByText("A**")).toBeNull();
    expect(screen.getByText("B**")).toBeTruthy();
    rendered.rerender(view({ countries, selectionRows: [] }));
    expect(screen.getByText("0 materials")).toBeTruthy();
    expect(screen.queryByText("B**")).toBeNull();
    expect(document.querySelector(".mw-notices summary")?.textContent).toContain("Reminders 0");
    rendered.rerender(view({ countries }));
    fireEvent.change(field, { target: { value: "" } });
    expect(screen.getByText("2 materials")).toBeTruthy();
    expect(search).toHaveBeenCalledTimes(1);
    expect(get).toHaveBeenCalledTimes(2);
  });
  it("aborts a pending search when cleared and ignores late matches", async () => {
    vi.spyOn(api, "getMaterialTimeline").mockResolvedValue(data());
    let resolve: (value: { materialCodes: string[] }) => void = () => undefined;
    const search = vi.spyOn(api, "searchMaterialTimeline").mockImplementation(() => new Promise(done => { resolve = done; }));
    renderExpanded();
    await screen.findByText("NEW**");
    const input = screen.getByRole("searchbox");
    fireEvent.change(input, { target: { value: "other" } });
    await waitFor(() => expect(search).toHaveBeenCalledTimes(1));
    fireEvent.change(input, { target: { value: "" } });
    expect(search.mock.calls[0][2].aborted).toBe(true);
    await act(async () => resolve({ materialCodes: [] }));
    expect(screen.getByText("NEW**")).toBeTruthy();
  });
  it("clears old countries immediately and ignores late responses", async () => {
    let resolveOld: (value: MaterialTimelineResponse) => void = () => undefined;
    vi.spyOn(api, "getMaterialTimeline").mockImplementation(country => country === "CH" ? new Promise(resolve => { resolveOld = resolve; }) : Promise.resolve(data("SE", [node("SWEDEN**")])));
    const rendered = renderExpanded(); rendered.rerender(view({ countries: ["SE"], authorizationKey: "changed" })); await screen.findByText("SWEDEN**");
    await act(async () => resolveOld(data("CH", [node("OLDCH**")]))); expect(screen.queryByText("OLDCH**")).toBeNull();
  });
  it("does not present partial country success and supports retry", async () => {
    const get = vi.spyOn(api, "getMaterialTimeline").mockImplementation(country => country === "CH" ? Promise.resolve(data()) : Promise.reject(new Error("network")));
    renderExpanded({ countries: ["CH", "SE"] }); await screen.findByRole("alert"); expect(screen.queryByText("NEW**")).toBeNull();
    get.mockImplementation(async country => data(country)); fireEvent.click(screen.getByLabelText("Reload")); await screen.findByText("NEW**");
  });
  it("applies selected countries to reminders without marking them read", async () => {
    vi.spyOn(api, "getMaterialTimeline").mockResolvedValue(data()); const read = vi.spyOn(api, "readMaterialNotice");
    renderExpanded(); await screen.findByText("NEW**"); expect(api.getMaterialTimeline).toHaveBeenCalledWith("CH", false, true); expect(api.getMaterialNotices).not.toHaveBeenCalled(); expect(read).not.toHaveBeenCalled();
  });
  it("loads WVTA only after opt-in and rejects mixed reference snapshots", async () => {
    const get = vi.spyOn(api, "getMaterialTimeline").mockImplementation(async (country, reference) => ({ ...data(country), ...(reference ? { wvtaReference: { status: "ready", filename: "ref.pdf", sha256: country, updatedAt: null, records: [] } } : {}) }));
    renderExpanded({ countries: ["CH", "SE"] }); await screen.findByText("NEW**"); expect(get).toHaveBeenCalledWith("CH", false, true);
    fireEvent.click(screen.getByLabelText("Show reference")); await screen.findByRole("alert"); expect(screen.queryByText("NEW**")).toBeNull();
    fireEvent.click(screen.getByLabelText("Show reference")); await screen.findByText("NEW**");
  });
  it("reloads after BOM maintenance and permission changes", async () => {
    const get = vi.spyOn(api, "getMaterialTimeline").mockResolvedValue(data()); const rendered = renderExpanded(); await screen.findByText("NEW**");
    rendered.rerender(view({ bomEditing: true })); expect(screen.queryByText("NEW**")).toBeNull();
    rendered.rerender(view()); await waitFor(() => expect(get).toHaveBeenCalledTimes(2));
    rendered.rerender(view({ authorizationKey: "newRole" })); await waitFor(() => expect(get).toHaveBeenCalledTimes(3));
  });
  it("compares explicit bases across models and ignores the retired language preference", async () => {
    localStorage.setItem("jato:material-language", "zh");
    vi.spyOn(api, "getMaterialTimeline").mockResolvedValue(data("CH", [node("A**"), node("B**", { modelName: "J8" })]));
    renderExpanded(); await screen.findByText("A**"); fireEvent.click(screen.getByLabelText("Compare A** CH")); fireEvent.click(screen.getByLabelText("Compare B** CH"));
    fireEvent.click(screen.getByRole("button", { name: "Compare 2" }));
    expect(props.onCompare).toHaveBeenCalledWith([{ brand: "JAECOO", modelName: "J7", bomTemplate: "A**" }, { brand: "JAECOO", modelName: "J8", bomTemplate: "B**" }]);
    expect(screen.queryByRole("button", { name: "中文" })).toBeNull();
    expect(screen.getByRole("region", { name: "Notice Board" })).toBeTruthy();
    localStorage.removeItem("jato:material-language");
  });
  it("loads a single projection per country and only lays out the calendar on expansion", async () => {
    const get = vi.spyOn(api, "getMaterialTimeline").mockResolvedValue({ ...data(), notices: [{
      key: "ch-start", countryCode: "CH", brand: "JAECOO", modelName: "J7", bomTemplate: "NEW**",
      kind: "start", date: "2026-10-15", read: false, target: null, note: "",
    }] });
    render(view({ countries: ["CH", "CH"] }));
    await screen.findByText("1 materials");
    expect(document.querySelector(".mw-board.is-collapsed")).toBeTruthy();
    expect(screen.queryByLabelText("Window start")).toBeNull();
    expect(document.querySelector("details.mw-notices")).toBeNull();
    expect(document.querySelector(".mw-notices-compact")?.textContent).toContain("Reminders 1");
    expect(screen.queryByRole("link", { name: "Material Assets" })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "▸ Notice Board" }));
    expect(screen.getByLabelText("Window start")).toBeTruthy();
    expect(screen.getByText("NEW**")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "▾ Notice Board" }));
    expect(get).toHaveBeenCalledTimes(1);
    expect(api.getMaterialNotices).not.toHaveBeenCalled();
  });
  it("refreshes personal read state through the shared projection, including the folded count", async () => {
    const unmarked = { ...data(), notices: [{
      key: "ch-start", countryCode: "CH", brand: "JAECOO", modelName: "J7", bomTemplate: "NEW**",
      kind: "start" as const, date: "2026-10-15", read: false, target: null, note: "",
    }] };
    const get = vi.spyOn(api, "getMaterialTimeline").mockResolvedValueOnce(unmarked)
      .mockResolvedValue({ ...unmarked, notices: [{ ...unmarked.notices[0], read: true }] });
    const mark = vi.spyOn(api, "readMaterialNotice").mockResolvedValue({ read: true });
    renderExpanded();
    fireEvent.click(await screen.findByTitle("Personal reminders · ±30 days"));
    fireEvent.click(screen.getByRole("button", { name: "Mark read" }));
    await screen.findByRole("button", { name: "Mark unread" });
    fireEvent.click(screen.getByRole("button", { name: "▾ Notice Board" }));
    expect(document.querySelector(".mw-notices-compact")?.textContent).toContain("Reminders 0");
    expect(mark).toHaveBeenCalledWith("ch-start", "CH", true);
    expect(get).toHaveBeenCalledTimes(2);
    expect(api.getMaterialNotices).not.toHaveBeenCalled();
  });
  it("shows saved A → B → C replacements without changing their actual dates", async () => {
    const response = data("CH", [node("A**"), node("B**"), node("C**")]);
    response.links = [{ from: "A**", to: "B**" }, { from: "B**", to: "C**" }];
    vi.spyOn(api, "getMaterialTimeline").mockResolvedValue(response);
    const rendered = renderExpanded({ onCompare: undefined, onToggleComparison: undefined });
    const chain = await screen.findByLabelText("Replacement chain");
    expect(Array.from(chain.querySelectorAll(".mw-material-code")).map(item => item.textContent)).toEqual(["A**", "B**", "C**"]);
    expect(document.querySelectorAll(".mw-calendar-row")).toHaveLength(1);
    expect(document.querySelectorAll(".mw-bar")).toHaveLength(3);
    expect(screen.queryByRole("button", { name: "Compare B** → C**" })).toBeNull();
    rendered.rerender(view());
    fireEvent.click(screen.getByRole("button", { name: "Compare B** → C**" }));
    expect(props.onCompare).toHaveBeenCalledWith([expect.objectContaining({ bomTemplate: "B**" }), expect.objectContaining({ bomTemplate: "C**" })]);
    fireEvent.click(screen.getByRole("button", { name: "B**" }));
    expect(props.onOpenAssets).toHaveBeenCalledWith({ materials: [{ brand: "JAECOO", modelName: "J7", bomTemplate: "B**" }], compare: false });
  });
  it("shares a lane only for saved replacement links and stacks real overlapping periods", async () => {
    const response = data("CH", [node("A**", { effectiveFrom: "2026-07-01", effectiveTo: "2026-08-31" }), node("B**", { effectiveFrom: "2026-08-15", effectiveTo: null }), node("PARALLEL**")]);
    response.links = [{ from: "A**", to: "B**" }];
    vi.spyOn(api, "getMaterialTimeline").mockResolvedValue(response);
    renderExpanded(); await screen.findByText("PARALLEL**");
    expect(document.querySelectorAll(".mw-calendar-row")).toHaveLength(2);
    const bars = document.querySelectorAll<HTMLButtonElement>(".mw-calendar-row .mw-bar");
    expect(bars[0].style.top).not.toBe(bars[1].style.top);
    expect(bars[0].title).toContain("2026-08-31");
    expect(bars[1].title).toContain("2026-08-15 → ∞");
  });
  it("never stitches links from different countries/models, or infers links from dates", () => {
    const ch = data("CH", [node("A"), node("B"), node("C"), node("OTHER", { modelName: "J8" })]);
    ch.links = [{ from: "A", to: "B" }, { from: "C", to: "OTHER" }];
    const se = data("SE", [node("A"), node("B"), node("C")]); se.links = [{ from: "B", to: "C" }];
    expect(replacementChains([ch, se]).map(chain => [chain.countries, chain.materials])).toEqual([[["CH"], ["A", "B"]], [["SE"], ["B", "C"]]]);
    expect(replacementChains([data("CH", [node("A"), node("B")])])).toEqual([]);
  });
  it("keeps branches separate and invalid cycles finite", () => {
    const response = data("CH", [node("A"), node("B"), node("C")]);
    response.links = [{ from: "A", to: "B" }, { from: "A", to: "C" }];
    expect(replacementChains([response]).map(chain => chain.materials)).toEqual([["A", "B"], ["A", "C"]]);
    response.links = [{ from: "A", to: "B" }, { from: "B", to: "A" }];
    expect(replacementChains([response]).map(chain => chain.materials)).toEqual([["A", "B"], ["B", "A"]]);
  });
});
