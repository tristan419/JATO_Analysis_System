// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import SwissRegionsPage from "../../pages/SwissRegionsPage";
import { distanceM, nearbyBoundary } from "../../pages/swissBusinesses";
import { siteGrid } from "../../pages/swissPointLayers";
import { catchmentLoads, sampleReach, storeCapacity } from "../../pages/SwissRadiusCoverage";
import { contextPoints, districts, malls, samples } from "../../pages/swissContext";
import residents from "../../assets/swiss-residents-2025.json";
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
vi.mock("maplibre-gl", () => ({
  Map: class { constructor() { throw new Error("WebGL unavailable"); } },
}));
beforeEach(() => {
  request.mockResolvedValue({ months: {} });
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({ elements: [] })));
});
afterEach(() => {
  cleanup();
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
  await screen.findByText("461 个点");
  expect(document.querySelector(".swiss-presets")).toBeNull();
  fireEvent.click(screen.getByLabelText("O&J 规划网点"));
  fireEvent.click(screen.getByLabelText("竞品销售网点"));
  expect(screen.getByText("2 个点")).toBeTruthy();
  expect(screen.queryByLabelText("仅多品牌共址")).toBeNull();
  expect(screen.getByText(/GE · O&J · 计划 2027-02 · 近似位置/)).toBeTruthy();
  fireEvent.change(screen.getByLabelText("搜索规划门店"), { target: { value: "8001" } });
  expect(screen.getByText("1 个点")).toBeTruthy();
  const reach = populationReach(population, [{ lat: 47.37, lon: 8.54 }], 20);
  expect(await screen.findByText(new RegExp(reach.reached.toLocaleString("en-US") + " 人"))).toBeTruthy();
  fireEvent.change(screen.getByLabelText("网点所在州"), { target: { value: "GE" } });
  expect(screen.getByText("0 个点")).toBeTruthy();
  expect(screen.queryByLabelText("门店人口覆盖")).toBeNull();
  fireEvent.click(screen.getByText("重置视图"));
  fireEvent.click(screen.getByLabelText("竞品销售网点"));
  fireEvent.click(screen.getByLabelText("O&J 规划网点"));
  expect(screen.getByText("461 个点")).toBeTruthy();
  expect(screen.queryByText("Garage A")).toBeNull();
});

it("opens the verified national network, deduplicates addresses and links canton and brand filters", async () => {
  request.mockResolvedValue({ months: { "2026-11": { cars: { ZH: 15 } } } });
  render(<SwissRegionsPage />);
  await screen.findByText("461 个点");
  expect(screen.getByText("聚合").getAttribute("aria-pressed")).toBe("true");
  fireEvent.click(screen.getByLabelText("仅多品牌共址"));
  expect(screen.getByText("85 个点")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("仅多品牌共址"));
  fireEvent.click(screen.getByText("Tesla"));
  expect(screen.getByText("13 个点")).toBeTruthy();
  await screen.findByLabelText("Zürich · 15");
  expect(JSON.parse(request.mock.calls[1][1].body)).toEqual({ make: ["TESLA"] });
  fireEvent.click(screen.getByLabelText("Zürich · 15"));
  expect(screen.getByText("2 个点")).toBeTruthy();
  for (const name of ["散点", "网格", "热力图", "聚合"]) {
    fireEvent.click(screen.getByText(name));
    expect(screen.getByText("2 个点")).toBeTruthy();
  }
  fireEvent.click(screen.getByText("重置视图"));
  expect(screen.getByText("461 个点")).toBeTruthy();
  fireEvent.click(screen.getByText("网格"));
  const labels = screen.getByLabelText<HTMLInputElement>("显示数字");
  expect(labels.checked).toBe(false);
  fireEvent.click(labels);
  fireEvent.click(screen.getByText("聚合"));
  expect(screen.queryByLabelText("显示数字")).toBeNull();
  fireEvent.click(screen.getByText("网格"));
  expect(screen.getByLabelText<HTMLInputElement>("显示数字").checked).toBe(true);
  expect(fetch).not.toHaveBeenCalled();
});

it("saves a personal note on a selected dealership, retains failed edits and deletes after confirmation", async () => {
  const note = { id: "a".repeat(32), text: "复核展厅", lon: 7.31125, lat: 47.361427 };
  request.mockResolvedValueOnce({ months: {}, mapNotes: [] }).mockResolvedValueOnce([note]);
  render(<SwissRegionsPage />);
  fireEvent.change(await screen.findByLabelText("搜索竞品门店"), { target: { value: "Willemin" } });
  fireEvent.click(screen.getByText("Garage St-Christophe Willemin SA"));
  fireEvent.click(screen.getByText("地图备注 · 0"));
  fireEvent.click(screen.getByText("备注所选门店"));
  fireEvent.change(screen.getByLabelText("备注内容"), { target: { value: " 复核展厅 " } });
  fireEvent.click(screen.getByText("保存备注"));
  await screen.findByText("地图备注 · 1");
  expect(JSON.parse(request.mock.calls.at(-1)?.[1].body)).toEqual({ text: note.text, lat: note.lat, lon: note.lon });
  fireEvent.change(screen.getByLabelText("搜索竞品门店"), { target: { value: "Zürich" } });
  fireEvent.click(screen.getByText(note.text));
  request.mockRejectedValueOnce(new Error("offline"));
  fireEvent.change(screen.getByLabelText("备注内容"), { target: { value: "下周再看" } });
  fireEvent.click(screen.getByText("保存备注"));
  await screen.findByText(/未能保存更改/);
  expect(screen.getByLabelText<HTMLTextAreaElement>("备注内容").value).toBe("下周再看");
  vi.stubGlobal("confirm", vi.fn().mockReturnValueOnce(false).mockReturnValueOnce(true));
  fireEvent.click(screen.getByText("删除备注"));
  expect(screen.getByLabelText("备注内容")).toBeTruthy();
  request.mockResolvedValueOnce([]);
  fireEvent.click(screen.getByText("删除备注"));
  await screen.findByText("地图备注 · 0");
  expect(request).toHaveBeenLastCalledWith("/market-scan/swiss-regions/notes/" + note.id, { method: "DELETE" });
});

it("distinguishes verified sales addresses from brand listings and preserves each brand's pin", () => {
  const sites = salesSites([], "", "", false);
  expect(sites).toHaveLength(461);
  expect(sites.reduce((n, site) => n + site.points, 0)).toBe(570);
  expect(sites.filter(site => site.shared)).toHaveLength(85);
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
  const verdict = await screen.findByLabelText("竞品网络结论");
  expect(verdict.textContent).toContain("优先复核 Zürich");
  fireEvent.change(screen.getByLabelText("网点所在州"), { target: { value: "ZH" } });
  expect(verdict.querySelector("tbody tr")?.lastChild?.firstChild?.textContent).toBe("50");
  expect(request).toHaveBeenCalledTimes(2);
});

it("uses launch-to-date per site including zeros, switches basis locally and compares the last month to three previous months", async () => {
  const months = Object.fromEntries([0, 26, 0, 13, 65].map((ZH, i) => ["2026-0" + (i + 1), { cars: { ...zeros, ZH } }]));
  request.mockResolvedValueOnce({ months, options: { make: ["TESLA"] } }).mockResolvedValueOnce({ byMake: { TESLA: months } });
  render(<SwissRegionsPage />);
  const verdict = await screen.findByLabelText("竞品网络结论");
  const output = () => verdict.querySelector("td:last-child")?.firstChild?.textContent;
  expect(output()).toBe("2");
  expect(verdict.textContent).toContain("2026-02 起 · 4 个月");
  expect(verdict.textContent).toContain("Tesla · 2026-05 · 单月突增 +400% · 单店 5，此前三个月均 1");
  fireEvent.click(screen.getByText("年内累计"));
  fireEvent.click(screen.getByText("区间月均"));
  expect(output()).toBe("1.6");
  expect(verdict.textContent).toContain("2026-01 起 · 5 个月");
  fireEvent.click(screen.getByText("区间累计"));
  expect(output()).toBe("8");
  fireEvent.change(screen.getByLabelText("网点所在州"), { target: { value: "ZH" } });
  expect(output()).toBe("52");
  fireEvent.change(screen.getByLabelText("网点所在州"), { target: { value: "AI" } });
  expect(output()).toBe("—");
  expect(verdict.querySelector(".swiss-spike")).toBeNull();
  expect(request).toHaveBeenCalledTimes(2);
});

it.each([
  [[0, 0, 0, 26], "起量"],
  [[1, 1, 1, 2], ""],
  [[26, 26, 26, 38], ""],
  [[26, 26, 26, 39], "突增 +50%"],
  [[26, null, 26, 78], ""],
  [[26, 26, 26, 52, 52, 52], "近三月均突增 +100%"],
  [[0, 0, 0, 13, 13, 13], "近三月均起量"],
] as const)("distinguishes zero baseline, noise, threshold and missing data: %j", async (series, expected) => {
  const months = Object.fromEntries(series.map((ZH, i) => ["2026-0" + (i + 1), { cars: { ...zeros, ZH } }]));
  request.mockResolvedValueOnce({ months, options: { make: ["TESLA"] } }).mockResolvedValueOnce({ byMake: { TESLA: months } });
  render(<SwissRegionsPage />);
  const verdict = await screen.findByLabelText("竞品网络结论");
  const spike = verdict.querySelector("span.swiss-spike");
  if (expected) expect(spike?.textContent).toContain(expected);
  else expect(spike).toBeNull();
  if (series[1] == null) expect(verdict.textContent).toContain("缺少 2026-02");
});

it("ignores a cancelled report when switching from the network to a shop", async () => {
  let finish: (value: unknown) => void = () => {};
  request.mockReturnValueOnce(new Promise(resolve => { finish = resolve; }))
    .mockResolvedValueOnce({ months: { "2026-11": { cars: { JU: 50 } } } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.click(await screen.findByText("查看 Jura 州上牌"));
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
  fireEvent.click(screen.getByText("商家地图"));
  const filter = await screen.findByLabelText("商家类型与销售品牌");
  fireEvent.change(filter, { target: { value: "sales" } });
  for (const name of ["聚合", "热力图", "网格", "散点"]) {
    const button = screen.getByRole("button", { name });
    fireEvent.click(button);
    expect(button.getAttribute("aria-pressed")).toBe("true");
    expect(screen.getByText("1 个点")).toBeTruthy();
    if (name === "网格") fireEvent.change(screen.getByLabelText("网格边长"), { target: { value: "1000" } });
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
  for (const brand of network.brands) {
    const sites = salesSites([brand.make], undefined, "", false);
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
  fireEvent.click(screen.getByText("商家地图"));
  const input = screen.getByLabelText(/每行一个门店/);
  await screen.findByText("Garage B");
  fireEvent.click(screen.getByText("在此试算人口覆盖"));
  await screen.findByText(/仅此地点/);
  expect(screen.queryByText(/新增 .*人 · 重叠/)).toBeNull();
  fireEvent.click(screen.getByText("Garage B"));
  expect(screen.queryByLabelText("门店人口覆盖")).toBeNull();
  const list = "Local,47.36,7.31";
  fireEvent.change(input, { target: { value: list } });
  fireEvent.click(screen.getByText("在此试算人口覆盖"));
  await screen.findByText(/新增 0 人 · 重叠 [1-9]/);
  expect(screen.getByText("选址试算 · Garage B")).toBeTruthy();
  expect(screen.getByDisplayValue(list)).toBeTruthy();
  expect(fetch).toHaveBeenCalledTimes(1);
  fireEvent.click(screen.getByText("退出试算"));
  expect(screen.getByText("本页网点 · 瑞士人口覆盖估算")).toBeTruthy();
  fireEvent.click(screen.getByText("Local"));
  expect(screen.queryByText("在此试算人口覆盖")).toBeNull();
  expect(screen.queryByText("查本店附近充电站")).toBeNull();
  fireEvent.click(screen.getByText("充电站"));
  fireEvent.click(await screen.findByText("Test charger"));
  expect(screen.queryByText("在此试算人口覆盖")).toBeNull();
  expect(screen.queryByText("查本店附近充电站")).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("keeps shortlists separate from local pins and shows only the marginal reach of overlapping sites", async () => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValueOnce(Response.json({ elements: [
    { type: "node", id: 1, lat: 47.360916, lon: 7.307206, tags: { name: "Sales B", shop: "car", "addr:full": "Rue 2" } },
    { type: "node", id: 2, lat: 47.36, lon: 7.31, tags: { name: "Workshop C", shop: "car_repair", "addr:full": "Rue 3" } },
  ] })));
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("商家地图"));
  await screen.findByText("Sales B");
  fireEvent.click(screen.getByText("加入选址对比"));
  await screen.findByText(/选址对比 · 已选 1\/1/);
  fireEvent.click(screen.getByText("Sales B"));
  fireEvent.click(screen.getByText("加入选址对比"));
  expect(screen.getAllByText(/独有 0 人 · 重叠 [1-9]/)).toHaveLength(2);
  expect(screen.getByText(/未提供基线，仅比较候选点/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Sales B"));
  expect(screen.getByText(/未勾选地点均无新增覆盖/)).toBeTruthy();
  fireEvent.click(screen.getByText("10 km"));
  expect(screen.getByText(/已选 1\/2 · 10 km/)).toBeTruthy();
  fireEvent.click(screen.getByText("Workshop C"));
  expect(screen.queryByText("加入选址对比")).toBeNull();
  const input = screen.getByLabelText(/每行一个门店/);
  expect((input as HTMLTextAreaElement).value).toBe("");
  fireEvent.change(input, { target: { value: "Local,47.360916,7.307206" } });
  expect(screen.getByText(/较本页网点新增 0 人/)).toBeTruthy();
  fireEvent.click(screen.getAllByText("移除")[0]);
  expect(screen.getByText(/已选 0\/1/)).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(1);
});

it("estimates reach for valid hand-entered pins only, separately from registrations and shops", async () => {
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("商家地图"));
  const input = screen.getByLabelText(/每行一个门店/);
  expect(screen.queryByLabelText("门店人口覆盖")).toBeNull();
  const pin = "Zürich,47.3769,8.5417";
  fireEvent.change(input, { target: { value: pin } });
  const value = await screen.findByText(/人 · \d+\.\d+%/);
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
    expect(screen.queryByLabelText("门店人口覆盖")).toBeNull();
  }
  expect(request).toHaveBeenCalledTimes(1);
});

it("filters the CH map, keeps the selected canton and resets without reloading the report", async () => {
  const options = { make: ["A", "B"], powertrain: ["BEV", "HEV"] };
  request.mockResolvedValueOnce({ months: { "2026-11": { cars: { ZH: 105 } } }, options })
    .mockResolvedValueOnce({ months: { "2026-11": { cars: { ZH: 42 } } }, options });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("州级上牌"));
  const canton = await screen.findByRole("button", { name: "Zürich · 105" });
  fireEvent.click(canton);
  fireEvent.click(screen.getByLabelText("展开上牌筛选"));
  fireEvent.click(screen.getByLabelText("A"));
  fireEvent.click(screen.getByLabelText("BEV"));
  fireEvent.click(screen.getByLabelText("HEV"));
  expect((await screen.findByRole("button", { name: "Zürich · 42" })).getAttribute("aria-pressed")).toBe("true");
  expect(request).toHaveBeenCalledTimes(2);
  expect(request.mock.calls[1][0]).toBe("/market-scan/swiss-regions/query");
  expect(JSON.parse(request.mock.calls[1][1].body)).toEqual({ make: ["A"], powertrain: ["BEV", "HEV"] });
  fireEvent.click(screen.getByText("重置筛选"));
  expect(screen.getByRole("button", { name: "Zürich · 105" })).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(2);
});

it("shows 26 real cantons, keeps non-canton volumes separate, and updates locally", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-10": { cars: { BE: 0 } },
    "2026-11": { cars: { ZH: 7, FL: 3, unknown: 1 }, lcv: { ZH: 2, BE: 1 } },
  } });
  const { container } = render(<SwissRegionsPage />);
  expect(request).toHaveBeenCalledTimes(1);
  fireEvent.click(screen.getByText("州级上牌"));
  await screen.findByText("11");
  expect(screen.queryByText(/瑞士分州月更/)).toBeNull();
  expect(container.querySelectorAll(".swiss-ranking button").length).toBe(26);
  fireEvent.click(screen.getByLabelText("Zürich · 7"));
  expect(screen.getByText("Zürich · 7")).toBeTruthy();
  // Without a working map the report is still usable, but there is no point picker.
  expect(screen.queryByText(/州选点查商家/)).toBeNull();
  fireEvent.click(screen.getByText("全部车辆"));
  expect(screen.getByText(/合计仅含已提供的数据/)).toBeTruthy();
  expect(screen.getByText("Zürich · 9")).toBeTruthy();
  expect(screen.getByText("14")).toBeTruthy();
  fireEvent.click(screen.getByText("轻型商用车"));
  expect(screen.queryByText(/合计仅含已提供的数据/)).toBeNull();
  expect(screen.getByText("Zürich · 2")).toBeTruthy();
  fireEvent.click(screen.getByText("乘用车"));
  fireEvent.change(screen.getByLabelText("上牌月份"), { target: { value: "2026-10" } });
  expect(screen.getByLabelText("Bern · 0")).toBeTruthy();
  expect(screen.getByText("Zürich · —")).toBeTruthy();
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "店 A,47.4,8.5\n店 B,缺失,7" } });
  fireEvent.click(screen.getByText("商家地图"));
  expect(screen.getByText("店 A")).toBeTruthy();
  expect(screen.getByText(/1 行格式无效/)).toBeTruthy();
  fireEvent.click(screen.getByText("州级上牌"));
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
  const slider = await screen.findByLabelText("上牌截止月");
  expect(screen.getByText("Rolling 12").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText("2025-12 — 2026-11")).toBeTruthy();
  expect(screen.getByLabelText("Zürich · 90")).toBeTruthy();
  const verdict = await screen.findByLabelText("竞品网络结论");
  expect(verdict.querySelector("tbody tr td:nth-child(3)")?.textContent).toBe("90");
  fireEvent.change(slider, { target: { value: "11" } });
  expect(screen.getByLabelText("Zürich · 77")).toBeTruthy();
  const from = screen.getByLabelText("上牌起始月");
  fireEvent.change(from, { target: { value: "5" } });
  expect(screen.getByText("2026-04 — 2026-10")).toBeTruthy();
  expect(verdict.querySelector("tbody tr td:nth-child(3)")?.textContent).toBe("63");
  fireEvent.change(from, { target: { value: "12" } });
  expect(from.getAttribute("aria-valuetext")).toBe("2026-10");
  expect(screen.getByLabelText("Zürich · 12")).toBeTruthy();
  fireEvent.change(from, { target: { value: "0" } });
  fireEvent.change(slider, { target: { value: "10" } });
  fireEvent.click(screen.getByText("Rolling 12"));
  expect(screen.getByText(/缺少 2025-10/)).toBeTruthy();
  expect(screen.getByLabelText("Zürich · —")).toBeTruthy();
  fireEvent.click(screen.getByText("最新月"));
  fireEvent.click(screen.getByText("年内累计"));
  expect(screen.getByLabelText("Zürich · 88")).toBeTruthy();
  fireEvent.click(screen.getByText("当月"));
  expect(screen.getByLabelText("Zürich · 13")).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(2);
});

it("overlays plans without inflating rival counts, hides the top banner and keeps layers reversible", async () => {
  request.mockResolvedValue({ months: { "2026-11": { cars: { ...zeros, ZH: 15 } } },
    plannedDealers: [{ name: "Plan ZH", address: "Zürich", lat: 47.37, lon: 8.54, plannedMonth: "2027-01" }] });
  render(<SwissRegionsPage />);
  const plan = await screen.findByRole("checkbox", { name: /O&J 规划网点/ });
  fireEvent.click(screen.getByText("BYD"));
  fireEvent.click(plan);
  expect(document.querySelector(".swiss-head")).toBeNull();
  expect(screen.getByLabelText("地图图层").querySelectorAll("input")).toHaveLength(6);
  expect(screen.getByText("36 个点")).toBeTruthy();
  expect(screen.getByText("Plan ZH")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("叠加州级上牌量"));
  fireEvent.click(screen.getByLabelText("竞品销售网点"));
  expect(screen.getByText("1 个点")).toBeTruthy();
  expect(document.querySelector(".swiss-head")).toBeNull();
  fireEvent.click(screen.getByLabelText("叠加州级上牌量"));
  for (const title of ["人口密度", "公共充电", "商圈"]) fireEvent.click(screen.getByLabelText(title));
  fireEvent.click(plan);
  expect(screen.getByLabelText("地图图层").querySelectorAll("input:checked")).toHaveLength(3);
  expect(screen.queryByText("Plan ZH")).toBeNull();
  expect(screen.queryByText("36 个点")).toBeNull();
  expect(document.querySelector(".swiss-head")).toBeNull();
  expect(screen.getByLabelText("地图视图").closest("aside")).toBeTruthy();
});

it("deduplicates overlapping catchments, distinguishes an empty sample and verifies source geography", () => {
  expect(Object.values(residents).reduce((n, p) => n + p, 0)).toBe(network.population);
  expect(Object.keys(residents).sort()).toEqual(Object.keys(zeros).sort());
  expect(Object.keys(income.values).sort()).toEqual([...Object.keys(zeros), "CH"].sort());
  expect(Object.keys(samples.charging.official.locations).sort()).toEqual([...Object.keys(zeros), "CH"].sort());
  expect(samples.charging.official.locations.CH).toBe(9097);
  expect(malls).toHaveLength(292);
  expect(districts).toHaveLength(4);
  expect(new Set(contextPoints.retail.map(p => p.code)).size).toBe(26);
  for (const points of [contextPoints.charging, contextPoints.retail]) {
    expect(points.every(p => p.code in residents && p.position.every(Number.isFinite))).toBe(true);
    expect(new Set(points.map(p => p.position.join(","))).size).toBe(points.length);
    const [{ position: [lon, lat], code }, other] = points;
    const nearby = sampleReach([points[0], other], [{ lat, lon }, { lat, lon }], 0);
    const total = other.code === code ? 2 : 1;
    expect(nearby([code])).toContain("1 / " + total + " ·");
    expect(nearby(["FL"])).toBe("无样本");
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
  await screen.findByLabelText("竞品网络结论");
  fireEvent.click(screen.getByRole("button", { name: "BYD" }));
  fireEvent.change(await screen.findByLabelText("单车型销能"), { target: { value: "SEAL U" } });
  const row = (await screen.findByText("BYD · SEAL U")).closest("tr");
  expect(Array.from(row?.querySelectorAll("td") ?? [], cell => cell.firstChild?.textContent)).toEqual(["36", "108", "3"]);
  fireEvent.change(screen.getByLabelText("单车型销能"), { target: { value: "" } });
  expect((await screen.findByLabelText("竞品网络结论")).textContent).toContain("720");
});

it("prioritizes rival-only demand and keeps the radius on canton drilldown", async () => {
  const months = { "2026-11": { cars: { ...zeros, ZH: 120, FL: 5000 } } };
  const plannedDealers = [{ name: "Plan GE", address: "Genève", lat: 46.21, lon: 6.14, plannedMonth: "2027-02" }];
  request.mockResolvedValueOnce({ months, plannedDealers, options: { make: ["BYD"] } })
    .mockResolvedValueOnce({ market: months, byMake: { BYD: months } })
    .mockResolvedValueOnce({ months, options: { make: ["BYD"] } })
    .mockResolvedValueOnce({ market: months, byMake: { BYD: months } });
  render(<SwissRegionsPage />);
  const advice = await screen.findByLabelText("开网建议");
  expect(advice.hasAttribute("open")).toBe(false);
  expect(advice.dataset.priority).toBe("high");
  fireEvent.click(screen.getByText("Details"));
  expect(advice.textContent).toContain("优先复核 ZH · 对标 BYD");
  expect(screen.getByLabelText("网点容量试算").textContent).toContain("人 / 店");
  fireEvent.click(screen.getByText("15 km"));
  fireEvent.click(screen.getByText("查看 BYD · ZH ↗"));
  await screen.findByLabelText("开网建议");
  expect(screen.getByText("15 km").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText(/CHF 63,593/)).toBeTruthy();
  expect(screen.getByText(/ZH · 2026-11 月均公共充电站址 909 处/)).toBeTruthy();
  expect(screen.getAllByText(/覆盖常住人口 ·/)[0].textContent).toContain("0 / 1,632,918");
  fireEvent.click(screen.getByText("排除 AI 州复核（仅影响本对比）"));
  fireEvent.change(screen.getByLabelText("网点所在州"), { target: { value: "AI" } });
  expect(screen.queryByLabelText("开网建议")).toBeNull();
  expect(screen.getAllByText("购物中心商圈样本 · 无样本")).toHaveLength(2);
});

it("identifies partial networks and soft launches without mixing them into confirmed rankings", async () => {
  expect(salesSites(["BYD", "MG"], "", "", true)).toHaveLength(1);
  expect(network.addresses.flatMap(a => a.listings).filter(l => l.softLaunch)).toHaveLength(17);
  const months = { "2026-11": { cars: { ...zeros, BE: 22 } } };
  request.mockResolvedValue({ months, options: { make: ["KIA"] } });
  render(<SwissRegionsPage />);
  fireEvent.click(await screen.findByText("Kia"));
  expect(screen.getByText("85 个点")).toBeTruthy();
  expect(screen.getByText(/全国已核到 85 店，分布在 25 州/)).toBeTruthy();
  expect(screen.queryByText(/地图备注/)).toBeNull();
  const kia = salesSites(["KIA"], "", "", false);
  expect(populationReach(population, kia, 20).reached).toBe(network.brands.find(b => b.make === "KIA")?.residents20km);
  expect(salesSites(["KIA", "BYD"], "VD", "Saint-Sulpice", true)).toHaveLength(1);
  expect(await screen.findByText(/不计算全国匹配度/)).toBeTruthy();
  expect(screen.queryByLabelText("竞品网络结论")).toBeNull();
  expect(request.mock.calls.some(([url]) => url.includes("by_make=true"))).toBe(false);
});

it("keeps the radius market separate from selected-brand units and supports cross-canton coverage", async () => {
  const market = { "2026-11": { deck: { ...zeros, ZH: 100, FL: 30 }, bev: { ...zeros, ZH: 20 } } };
  const skoda = { "2026-11": { deck: { ...zeros, ZH: 12 } } };
  request.mockResolvedValueOnce({ months: market, options: { make: ["SKODA"] } })
    .mockResolvedValueOnce({ market, byMake: { SKODA: skoda } });
  render(<SwissRegionsPage />);
  fireEvent.click(await screen.findByRole("button", { name: "SwissDeck" }));
  fireEvent.click(await screen.findByText(/半径覆盖试算/));
  const radius = await screen.findByRole("spinbutton", { name: "自定义 km" });
  fireEvent.change(radius, { target: { value: "400" } });
  fireEvent.blur(radius);
  expect(screen.getByText("覆盖市场 / 市场上牌 · 100 / 100")).toBeTruthy();
  expect(screen.getByText("该品牌上牌 · 100.00% · 12 / 12")).toBeTruthy();
  expect(screen.getByText("BEV 乘用车 · 100.00% · 20 / 20")).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(2);
});

it("does not substitute passenger totals for a historical report with no vehicle class", async () => {
  request.mockResolvedValueOnce({ months: { "2026-11": { cars: { ...zeros, ZH: 100 } } } });
  render(<SwissRegionsPage />);
  fireEvent.click(await screen.findByRole("button", { name: "SwissDeck" }));
  expect(screen.getByText(/统一月更入口重新导入/)).toBeTruthy();
});

it("compares sales sites with complete brand YTD, excluding FL, unknown and incomplete brands", async () => {
  const months = { "2026-01": { cars: { ...zeros, ZH: 50, AI: 50, FL: 900, unknown: 10 } } };
  request.mockResolvedValueOnce({ months, options: { make: ["TESLA", "SKODA", "AUDI"] } })
    .mockResolvedValueOnce({ byMake: { TESLA: months, SKODA: months, AUDI: { "2026-01": { cars: { ZH: 2 } } } } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("州级上牌"));
  fireEvent.click(await screen.findByText(/品牌网络匹配/));
  expect(request.mock.calls[1][0]).toContain("by_make=true");
  expect(screen.getByText(/13 店 .*覆盖 50.0% .*100 辆/)).toBeTruthy();
  expect(screen.getByText(/全国单店上市月均 7.69 辆 .*20 km 人口覆盖 60.6%/)).toBeTruthy();
  expect(screen.getByText(/组内网点 14.9% · 上牌 50.0%/)).toBeTruthy();
  expect(screen.getByText(/87 个品牌网点 · 87 个独立地址 · 0 处多品牌共址/)).toBeTruthy();
  expect(screen.getByText(/未排名：AUDI/)).toBeTruthy();
  expect(screen.getByText(/Tesla 分布最接近/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText(/排除 AI 州复核/));
  expect(screen.getByText(/13 店 .*覆盖 100.0% .*50 辆/)).toBeTruthy();
  expect(screen.queryByText(/20 km 人口覆盖/)).toBeNull();
  expect(screen.queryByText(/独立地址/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(2);
});

it("counts a multi-brand address once and intersects co-location groups with the ranked brands", async () => {
  const months = { "2026-01": { cars: { ...zeros, ZH: 50 } } };
  const make = ["TESLA", "SKODA", "VOLKSWAGEN", "AUDI", "CUPRA"];
  request.mockResolvedValueOnce({ months, options: { make } })
    .mockResolvedValueOnce({ byMake: Object.fromEntries(make.map(code => [code, months])) });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("州级上牌"));
  fireEvent.click(await screen.findByText(/品牌网络匹配/));
  expect(screen.getByText(/288 个品牌网点 · 201 个独立地址 · 63 处多品牌共址/)).toBeTruthy();
  expect(screen.getByText(/Škoda × Volkswagen 共址最多（34 处）/)).toBeTruthy();
  expect(screen.getByText(/共址 45 \/ 74 店/)).toBeTruthy();
});

it("switches to monthly coverage without treating missing months as zero or reloading sales", async () => {
  const months = { "2026-11": { cars: { ...zeros, AI: 25, BE: 50, ZH: 25 } } };
  request.mockResolvedValueOnce({ months, options: { make: ["TESLA"] } })
    .mockResolvedValueOnce({ byMake: { TESLA: months } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("州级上牌"));
  fireEvent.click(await screen.findByText(/品牌网络匹配/));
  fireEvent.click(screen.getByText("年内累计"));
  expect(screen.getByText(/累计数据不足或无上牌/)).toBeTruthy();
  fireEvent.click(screen.getByText("当月"));
  expect(screen.getByText(/25 辆 \/ 0 店 · \+25.0 个百分点/)).toBeTruthy();
  expect(screen.getByRole("button", { name: /Bern · 50 辆 \/ 1 店 · \+42.3/ })).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(2);
});

it("keeps address evidence separate from sales when no monthly report is published", async () => {
  request.mockResolvedValueOnce({ months: {} });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("州级上牌"));
  fireEvent.click(await screen.findByText(/竞品销售网点 · 全国快照/));
  expect(screen.getByText(/Tesla · 全国 13 店 · 人口覆盖 60.6%/)).toBeTruthy();
  expect(screen.queryByText(/全国单店上市月均/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("keeps the selected canton in the ranking viewport when the segment reorders it", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-11": { cars: { JU: 100, ZH: 50 }, bev: { JU: 1, ZH: 40 } },
  } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("州级上牌"));
  const row = await screen.findByLabelText("Jura · 100");
  const list = row.parentElement!;
  vi.spyOn(list, "getBoundingClientRect").mockReturnValue(new DOMRect(0, 100, 300, 80));
  const bounds = vi.spyOn(row, "getBoundingClientRect").mockReturnValue(new DOMRect(0, 100, 300, 50));
  fireEvent.click(row);
  expect(list.scrollTop).toBe(0);
  bounds.mockReturnValue(new DOMRect(0, 150, 300, 50));
  const bev = screen.getByText("BEV 乘用车");
  bev.focus();
  fireEvent.click(bev);
  expect(list.scrollTop).toBe(20);
  expect(document.activeElement).toBe(bev);
  bounds.mockReturnValue(new DOMRect(0, 80, 300, 50));
  fireEvent.click(screen.getByText("乘用车"));
  expect(list.scrollTop).toBe(0);
  expect(request).toHaveBeenCalledTimes(1);
});

it("counts a canton once for local pins, excludes public shops and non-Swiss totals, and highlights a gap", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-11": { cars: { ...zeros, JU: 30, BE: 20, ZH: 50, FL: 3, unknown: 7 } },
    "2026-10": { cars: { ZH: 12 } },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("上牌月份");
  fireEvent.click(screen.getByText("商家地图"));
  const input = screen.getByLabelText(/每行一个门店/);
  const site = await screen.findByRole("button", { name: "查看 Jura 州上牌" });
  expect(request).toHaveBeenCalledTimes(1);
  fireEvent.click(site);
  await screen.findByLabelText("Zürich · 50");
  expect(screen.getByText(/本州占瑞士上牌的 30.0%/)).toBeTruthy();
  expect(screen.queryByLabelText("本页网点与上牌")).toBeNull();
  const pins = "A,47.4,8.5\nB,47.38,8.54\nC,46.95,7.45";
  fireEvent.change(input, { target: { value: pins } });
  expect(screen.getByText("本页网点所在州 · 2/26")).toBeTruthy();
  expect(screen.getByText("所在州上牌 70 辆，占瑞士 70.0%")).toBeTruthy();
  fireEvent.click(screen.getByText(/未标点州上牌前 1 名/));
  fireEvent.click(screen.getByText("1. Jura · 30 辆 · 30.0%"));
  expect(screen.getByLabelText("Jura · 30").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText(/占比将达 100.0%（增加 30.0 个百分点）/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Zürich · 50 · 有标点"));
  expect(screen.getByText(/本州已有标点/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Aargau · 0"));
  expect(screen.getByText(/占比将达 70.0%（增加 0.0 个百分点）/)).toBeTruthy();
  fireEvent.change(input, { target: { value: pins + "\nOutside,47.14,9.52" } });
  expect(screen.queryByText(/占比将达/)).toBeNull();
  expect(screen.getByText(/1 行无法唯一匹配/)).toBeTruthy();
  expect(screen.queryByText(/未标点州上牌前/)).toBeNull();
  fireEvent.change(input, { target: { value: pins } });
  fireEvent.change(screen.getByLabelText("上牌月份"), { target: { value: "2026-10" } });
  expect(screen.getByText(/暂不计算占比/)).toBeTruthy();
  expect(screen.queryByText(/占比将达/)).toBeNull();
  expect(screen.queryByText(/未标点州上牌前/)).toBeNull();
  fireEvent.click(screen.getByText("商家地图"));
  expect(screen.getByLabelText("商家详情").textContent).toContain("Route de Delémont 63");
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
  fireEvent.click(screen.getByText("州级上牌"));
  const month = await screen.findByLabelText("上牌月份");
  fireEvent.change(month, { target: { value: "2026-02" } });
  fireEvent.click(screen.getByText("BEV 乘用车"));
  fireEvent.click(screen.getByText(/当月 · 瑞士各州上牌前 3 名/));
  expect(screen.getByText("1. Bern · 60 辆 · 66.7%")).toBeTruthy();
  expect(screen.queryByLabelText("本页网点与上牌")).toBeNull();
  fireEvent.click(screen.getByText("年内累计"));
  expect(screen.getByText("1. Zürich · 110 辆 · 45.8%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("按同比净增排名"));
  fireEvent.click(screen.getByText("1. Vaud · 15 → 70 辆 · +55"));
  expect(screen.getByLabelText("Vaud · 70").getAttribute("aria-pressed")).toBe("true");
  const input = screen.getByLabelText(/每行一个门店/);
  fireEvent.change(input, { target: { value: "A,46.52,6.63" } });
  expect(screen.getByText(/未标点州上牌净增前 2 名/)).toBeTruthy();
  expect(screen.getByText("1. Zürich · 80 → 110 辆 · +30")).toBeTruthy();
  fireEvent.change(input, { target: { value: "" } });
  expect(screen.getByText(/瑞士各州上牌净增前 3 名/)).toBeTruthy();
  fireEvent.change(month, { target: { value: "2026-04" } });
  expect(screen.getByText(/缺少 2026-03，不计算区间合计/)).toBeTruthy();
  expect(screen.queryByText(/^1\./)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("ranks up to three unpinned cantons by the current segment, excluding FL and unknown", async () => {
  request.mockResolvedValueOnce({ months: { "2026-11": {
    cars: { ...zeros, ZH: 100, BE: 60, JU: 50, VD: 40, AG: 30 },
    bev: { ...zeros, ZH: 50, BE: 5, JU: 10, VD: 15, AG: 20, FL: 40, unknown: 10 },
  } } });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("州级上牌"));
  await screen.findByLabelText("Zürich · 100");
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "A,47.4,8.5" } });
  fireEvent.click(screen.getByText(/未标点州上牌前 3 名/));
  expect(screen.getByText("1. Bern · 60 辆 · 21.4%")).toBeTruthy();
  fireEvent.click(screen.getByText("BEV 乘用车"));
  expect(screen.getByText("1. Aargau · 20 辆 · 20.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("2. Vaud · 15 辆 · 15.0%"));
  expect(screen.getByLabelText("Vaud · 15").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText("3. Jura · 10 辆 · 10.0%")).toBeTruthy();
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
  fireEvent.click(screen.getByText("州级上牌"));
  const period = await screen.findByLabelText("上牌月份");
  fireEvent.change(period, { target: { value: "2026-02" } });
  fireEvent.click(screen.getByText("BEV 乘用车"));
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "A,47.4,8.5" } });
  fireEvent.click(screen.getByText(/未标点州上牌前 2 名/));
  expect(screen.getByText("1. Bern · 60 辆 · 60.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("年内累计"));
  fireEvent.click(screen.getByText("1. Vaud · 90 辆 · 45.0%"));
  expect(screen.getByLabelText("Vaud · 90").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText(/1–2 月累计 · 未标点州/)).toBeTruthy();
  fireEvent.change(period, { target: { value: "2026-04" } });
  expect(screen.getByText(/缺少 2026-03，不计算区间合计/)).toBeTruthy();
  expect(screen.queryByText(/1\. Bern/)).toBeNull();
  fireEvent.change(period, { target: { value: "2026-01" } });
  expect(screen.getByLabelText("Vaud · 80")).toBeTruthy();
  expect(screen.getByText("1. Vaud · 80 辆 · 80.0%")).toBeTruthy();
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
  fireEvent.click(screen.getByText("州级上牌"));
  const month = await screen.findByLabelText("上牌月份");
  fireEvent.change(month, { target: { value: "2026-02" } });
  fireEvent.click(screen.getByText("BEV 乘用车"));
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "A,47.4,8.5" } });
  fireEvent.click(screen.getByText(/未标点州上牌前 3 名/));
  fireEvent.click(screen.getByLabelText("按同比净增排名"));
  fireEvent.click(screen.getByText("1. Vaud · 0 → 10 辆 · +10"));
  expect(screen.getByLabelText("Vaud · 10").getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByText("2. Bern · 58 → 60 辆 · +2")).toBeTruthy();
  expect(screen.queryByText(/^3\./)).toBeNull();
  fireEvent.click(screen.getByText("年内累计"));
  expect(screen.getByText("1. Bern · 59 → 85 辆 · +26")).toBeTruthy();
  expect(screen.getByText("2. Vaud · 70 → 80 辆 · +10")).toBeTruthy();
  expect(screen.getByLabelText("Vaud · 80").getAttribute("aria-pressed")).toBe("true");
  fireEvent.change(month, { target: { value: "2026-04" } });
  expect(screen.getByText(/本期或去年同期不完整/)).toBeTruthy();
  expect(screen.queryByText(/^1\./)).toBeNull();
  fireEvent.click(screen.getByText("当月"));
  fireEvent.change(month, { target: { value: "2026-03" } });
  expect(screen.getByText("未标点州本期无同比净增。")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("按同比净增排名"));
  expect(screen.getByText(/1\. Bern · 2 辆/)).toBeTruthy();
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
  await screen.findByLabelText("上牌月份");
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.click(await screen.findByRole("button", { name: "查看 Jura 州上牌" }));
  fireEvent.click(await screen.findByText("BEV 乘用车"));
  expect(screen.getByText(/本州乘用车中 BEV 占 25.0%/)).toBeTruthy();
  expect(screen.getByText(/年初至今：缺月/)).toBeTruthy();
  expect(screen.getByText(/本州占瑞士 BEV 乘用车上牌的 10.0%/)).toBeTruthy();
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "A,47.4,8.5" } });
  expect(screen.getByText(/所在州 BEV 乘用车上牌 45 辆，占瑞士 BEV 乘用车 90.0%/)).toBeTruthy();
  fireEvent.click(screen.getByText("全部车辆"));
  expect(screen.getByLabelText("Jura · 25")).toBeTruthy();
  fireEvent.click(screen.getByText("BEV 乘用车"));
  fireEvent.change(screen.getByLabelText("上牌月份"), { target: { value: "2026-10" } });
  expect(screen.getByText(/本月没有 BEV/)).toBeTruthy();
  expect(screen.getByLabelText("Jura · —")).toBeTruthy();
  expect(screen.queryByText(/本州乘用车中 BEV/)).toBeNull();
  fireEvent.change(screen.getByLabelText("上牌月份"), { target: { value: "2026-02" } });
  expect(screen.getByText(/年初至今：25.0%（10 \/ 40）/)).toBeTruthy();
  fireEvent.change(screen.getByLabelText("上牌月份"), { target: { value: "2026-01" } });
  expect(screen.queryByText(/年初至今/)).toBeNull();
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
  await screen.findByLabelText("上牌月份");
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.click(await screen.findByRole("button", { name: "查看 Jura 州上牌" }));
  fireEvent.click(await screen.findByText("BEV 乘用车"));
  expect(screen.getByText("本月同比 -10.0 个百分点 · 去年同期 30.0%")).toBeTruthy();
  expect(screen.getByText("年初至今：35.0%（14 / 40）")).toBeTruthy();
  expect(screen.getByText("累计同比 +29.0 个百分点 · 去年同期 6.0%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Bern · 0"));
  expect(screen.getByText("本月乘用车为零，不计算 BEV 占比")).toBeTruthy();
  expect(screen.getByText("年初至今：20.0%（4 / 20）")).toBeTruthy();
  expect(screen.getByText("累计同比：去年同期数据不完整")).toBeTruthy();
  expect(screen.queryByText(/个百分点/)).toBeNull();
  fireEvent.click(screen.getByLabelText("Jura · 6"));
  fireEvent.change(screen.getByLabelText("上牌月份"), { target: { value: "2026-01" } });
  expect(screen.getByText("本月同比 +80.0 个百分点 · 去年同期 0.0%")).toBeTruthy();
  expect(screen.queryByText(/累计同比/)).toBeNull();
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
  fireEvent.click(await screen.findByText("州级上牌"));
  expect(await screen.findByText("2025-02：100 辆 · -20 辆 · 同比 -20.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("BEV 乘用车"));
  expect(screen.getByText("2025-02：20 辆 · +10 辆 · 同比 +50.0%")).toBeTruthy();
  expect(screen.getByText("1–2 月累计：50 辆 · 去年同期：30 辆 · +20 辆 · 同比 +66.7%")).toBeTruthy();
  expect(screen.getByText("全国乘用车中 BEV 占 37.5%（30 / 80）")).toBeTruthy();
  expect(screen.getByText("本月同比 +17.5 个百分点 · 去年同期 20.0%")).toBeTruthy();
  expect(screen.getByText("年初至今：25.0%（50 / 200）")).toBeTruthy();
  expect(screen.getByText("累计同比 +10.0 个百分点 · 去年同期 15.0%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Jura · 0"));
  expect(screen.queryByText(/全国乘用车中/)).toBeNull();
  expect(screen.getByText(/本州乘用车中 BEV 占 0.0%/)).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Jura · 0"));
  expect(screen.getByText(/全国乘用车中/)).toBeTruthy();
  fireEvent.click(screen.getByText("全部车辆"));
  expect(screen.getByText("瑞士 26 州数据不完整，暂不计算全国趋势。")).toBeTruthy();
  expect(screen.queryByText(/同比/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("keeps zero nationwide baselines distinct from missing canton-months", async () => {
  request.mockResolvedValueOnce({ months: {
    "2025-02": { cars: zeros, bev: zeros },
    "2026-01": { cars: zeros, bev: { JU: 0 } },
    "2026-02": { cars: { ...zeros, JU: 12 }, bev: { ...zeros, JU: 3 } },
  } });
  render(<SwissRegionsPage />);
  fireEvent.click(await screen.findByText("州级上牌"));
  fireEvent.click(await screen.findByText("BEV 乘用车"));
  expect(screen.getByText("2025-02：0 辆 · +3 辆 · 去年为零，不计算增幅")).toBeTruthy();
  expect(screen.getByText("本月同比：去年同期乘用车为零，不可比")).toBeTruthy();
  expect(screen.getByText("1–2 月累计：缺月，暂不计算")).toBeTruthy();
  expect(screen.queryByText(/累计同比/)).toBeNull();
  fireEvent.change(screen.getByLabelText("上牌月份"), { target: { value: "2026-01" } });
  expect(screen.getByText("瑞士 26 州数据不完整，暂不计算全国趋势。")).toBeTruthy();
  expect(screen.queryByText(/全国乘用车中/)).toBeNull();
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
  await screen.findByLabelText("上牌月份");
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.click(await screen.findByText("本州 BEV 需求"));
  const month = "本月瑞士 26 州 37.5% · 本州低 37.5 个百分点";
  expect(await screen.findByText(month)).toBeTruthy();
  fireEvent.click(screen.getByText("查看 Jura 州上牌"));
  fireEvent.click(screen.getByText("BEV 乘用车"));
  expect(screen.getByText(month)).toBeTruthy();
  expect(screen.getByText("累计瑞士 26 州 25.0% · 本州低 5.0 个百分点")).toBeTruthy();
  fireEvent.change(screen.getByLabelText("上牌月份"), { target: { value: "2026-01" } });
  expect(screen.getByText("本月瑞士 26 州 16.7% · 本州高 16.7 个百分点")).toBeTruthy();
  expect(screen.queryByText(/累计瑞士/)).toBeNull();
  expect(request).toHaveBeenCalledTimes(1);
});

it("withholds only the affected Swiss benchmark when a canton is missing in an earlier month", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-01": { cars: { ...zeros, JU: 10 }, bev: { JU: 2 } },
    "2026-02": { cars: { ...zeros, JU: 10 }, bev: { ...zeros } },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("上牌月份");
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.click(await screen.findByText("查看 Jura 州上牌"));
  fireEvent.click(await screen.findByText("BEV 乘用车"));
  expect(screen.getByText("本月瑞士 26 州 0.0% · 本州持平")).toBeTruthy();
  expect(screen.getByText("累计瑞士 26 州数据不完整，暂不对比")).toBeTruthy();
  expect(screen.getByText("年初至今：10.0%（2 / 20）")).toBeTruthy();
});

it("keeps zero passenger baselines unavailable and rounds only the final change in BEV share", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-01": { cars: { JU: 30, BE: 10, VD: 10000 }, bev: { JU: 10, BE: 2, VD: 1999 } },
    "2025-01": { cars: { JU: 6, BE: 0, VD: 10000 }, bev: { JU: 1, BE: 0, VD: 2000 } },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("上牌月份");
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.click(await screen.findByRole("button", { name: "查看 Jura 州上牌" }));
  fireEvent.click(await screen.findByText("BEV 乘用车"));
  expect(screen.getByText("本月同比 +16.7 个百分点 · 去年同期 16.7%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Bern · 2"));
  expect(screen.getByText("本月同比：去年同期乘用车为零，不可比")).toBeTruthy();
  expect(screen.queryByText(/个百分点/)).toBeNull();
  fireEvent.click(screen.getByLabelText("Vaud · 1,999"));
  expect(screen.getByText("本月同比 0.0 个百分点 · 去年同期 20.0%")).toBeTruthy();
});

it("compares the selected canton with the same month last year only for complete vehicle totals", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-11": { cars: { JU: 30, BE: 7 }, bev: { JU: 5 }, lcv: { JU: 0, BE: 2 } },
    "2026-10": { cars: { JU: 100 } },
    "2025-11": { cars: { JU: 20, BE: 5 }, bev: { JU: 0 }, lcv: { JU: 20 } },
  } });
  render(<SwissRegionsPage />);
  await screen.findByLabelText("上牌月份");
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.click(await screen.findByRole("button", { name: "查看 Jura 州上牌" }));
  await screen.findByText("2025-11：20 辆 · +10 辆 · 同比 +50.0%");
  fireEvent.click(screen.getByText("BEV 乘用车"));
  expect(screen.getByText("2025-11：0 辆 · +5 辆 · 去年为零，不计算增幅")).toBeTruthy();
  fireEvent.click(screen.getByText("轻型商用车"));
  expect(screen.getByText("2025-11：20 辆 · -20 辆 · 同比 -100.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("全部车辆"));
  expect(screen.getByText("2025-11：40 辆 · -10 辆 · 同比 -25.0%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Bern · 9"));
  expect(screen.getByText(/同比：当月或去年同期数据不完整/)).toBeTruthy();
  fireEvent.click(screen.getByText("乘用车"));
  fireEvent.change(screen.getByLabelText("上牌月份"), { target: { value: "2026-10" } });
  expect(screen.getByText(/同比：当月或去年同期数据不完整/)).toBeTruthy();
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
  await screen.findByLabelText("上牌月份");
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.click(await screen.findByRole("button", { name: "查看 Jura 州上牌" }));
  await screen.findByText("1–4 月累计：缺月，暂不计算");
  const month = screen.getByLabelText("上牌月份");
  fireEvent.change(month, { target: { value: "2026-02" } });
  expect(screen.getByText("1–2 月累计：40 辆 · 去年同期：32 辆 · +8 辆 · 同比 +25.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("BEV 乘用车"));
  expect(screen.getByText("1–2 月累计：10 辆 · 去年同期：0 辆 · +10 辆 · 去年为零，不计算增幅")).toBeTruthy();
  fireEvent.click(screen.getByText("轻型商用车"));
  expect(screen.getByText("1–2 月累计：5 辆 · 去年同期：10 辆 · -5 辆 · 同比 -50.0%")).toBeTruthy();
  fireEvent.click(screen.getByText("全部车辆"));
  expect(screen.getByText("1–2 月累计：45 辆 · 去年同期：42 辆 · +3 辆 · 同比 +7.1%")).toBeTruthy();
  fireEvent.click(screen.getByLabelText("Bern · 10"));
  expect(screen.getByText("1–2 月累计：缺月，暂不计算")).toBeTruthy();
  fireEvent.click(screen.getByText("乘用车"));
  expect(screen.getByText("1–2 月累计：10 辆 · 去年同期数据不完整")).toBeTruthy();
  fireEvent.change(month, { target: { value: "2026-01" } });
  expect(screen.queryByText(/月累计：/)).toBeNull();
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
  expect(screen.queryByText("商家地图")).toBeNull();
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
  fireEvent.click(screen.getByText("更多地图工具"));
  fireEvent.click(screen.getByText("商家地图"));
  expect(screen.getByLabelText("城市、邮编或地址")).toBeTruthy();
  await screen.findByText("Garage A");
  expect(screen.getByText("汽车维修 · Škoda")).toBeTruthy();
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "Local,47.36,7.31,Rue 3, Develier\nFar,47.4,8.5" } });
  expect(screen.getByText("本页网点 · 不限距离 (2)")).toBeTruthy();
  expect(screen.getByText("周边 3 km · 公开商家 (2)")).toBeTruthy();
  fireEvent.click(screen.getByText("Garage A"));
  expect(screen.getByLabelText("商家详情").textContent).toContain("公开标注品牌：Škoda");
  expect(screen.getByLabelText("商家详情").textContent).toContain("Rue du Test 2");
  expect(screen.queryByText(/官网/)).toBeNull();
  expect(screen.getByText(/导航 ↗/).getAttribute("href")).toContain("destination=47.360000%2C%207.310000");
  fireEvent.click(screen.getByText("Local"));
  expect(screen.getByLabelText("商家详情").textContent).toContain("Rue 3, Develier");
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(fetch.mock.calls[0][0]).not.toContain("Local");
  fireEvent.click(screen.getByText("返回网点地图"));
  expect(screen.getByLabelText("地图图层")).toBeTruthy();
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
  await screen.findByLabelText("上牌月份");
  fireEvent.click(screen.getByText("商家地图"));
  const filter = await screen.findByLabelText("商家类型与销售品牌");
  fireEvent.change(filter, { target: { value: "brand:toyota" } });
  fireEvent.click(screen.getByText("Garage A"));
  expect(request).toHaveBeenCalledTimes(1);
  fireEvent.click(screen.getByText("本州 BEV 需求"));
  const demand = await screen.findByText(/Jura · 2026-02 · BEV 上牌 30 辆/);
  const card = screen.getByLabelText("商家详情");
  expect(card.contains(demand)).toBe(true);
  expect(card.textContent).toContain("本州乘用车中 BEV 占 30.0%");
  expect(card.textContent).toContain("同比 +200.0%");
  expect(card.textContent).toContain("1–2 月累计：30 辆");
  expect(card.textContent).toContain("非门店销量");
  expect(screen.getByDisplayValue("Toyota (1)")).toBe(filter);
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "Zürich site,47.3769,8.5417" } });
  fireEvent.click(screen.getByText("Zürich site"));
  expect(screen.getByText(/Zürich · 2026-02 · BEV 上牌无记录/)).toBeTruthy();
  expect(screen.queryByText(/同比 \+200.0%/)).toBeNull();
  fireEvent.click(screen.getByText("Garage A"));
  fireEvent.click(screen.getByText("查看 Jura 州上牌"));
  fireEvent.change(screen.getByLabelText("上牌月份"), { target: { value: "2026-01" } });
  fireEvent.click(screen.getByText("商家地图"));
  expect(screen.getByText(/Jura · 2026-01 · BEV 上牌 0 辆/)).toBeTruthy();
  expect(screen.getByLabelText("商家详情").textContent).toContain("本州乘用车中 BEV 占 0.0%");
  expect(request).toHaveBeenCalledTimes(1);
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("keeps the shop usable when the canton report fails and retries on reopening", async () => {
  request.mockResolvedValueOnce({ months: {} }).mockRejectedValueOnce(new Error("Report unavailable")).mockResolvedValueOnce({ months: {} });
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("商家地图"));
  const toggle = await screen.findByText("本州 BEV 需求");
  fireEvent.click(toggle);
  expect(await screen.findByText(/Report unavailable/)).toBeTruthy();
  expect(screen.getByText("导航 ↗")).toBeTruthy();
  fireEvent.click(toggle);
  fireEvent.click(toggle);
  expect(await screen.findByText(/尚未发布瑞士分州月报/)).toBeTruthy();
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
  fireEvent.click(screen.getByText("商家地图"));
  const filter = await screen.findByLabelText("商家类型与销售品牌");
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "Local,47.4,8.5" } });
  expect(screen.getByText("汽车销售 (3)")).toBeTruthy();
  expect(screen.getByText("汽车维修 (1)")).toBeTruthy();
  expect(screen.getByText("Toyota (1)")).toBeTruthy();
  expect(screen.getByText("未标注品牌 (1)")).toBeTruthy();
  fireEvent.change(filter, { target: { value: "brand:skoda" } });
  expect(screen.getByText("周边 3 km · Škoda (2)")).toBeTruthy();
  expect(screen.getByText("Local")).toBeTruthy();
  expect(screen.queryByText("Service")).toBeNull();
  expect(screen.queryByText("Unknown")).toBeNull();
  fireEvent.click(screen.getByText("Multi"));
  expect(screen.getByLabelText("商家详情").textContent).toContain("Multi");
  fireEvent.change(filter, { target: { value: "repair" } });
  expect(screen.queryByLabelText("商家详情")).toBeNull();
  expect(screen.getByText("Service")).toBeTruthy();
  expect(fetch).toHaveBeenCalledTimes(1);
  fireEvent.click(screen.getByText("充电站"));
  await screen.findByText(/不代表没有充电设施/);
  expect(screen.queryByLabelText("商家类型与销售品牌")).toBeNull();
});

it("compares just the selected sales brand sample without adding its residents to the local network", async () => {
  const site = { lat: 47.36, lon: 7.31 };
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [
    { name: "A", shop: "car", brand: "Toyota;Kia" }, { name: "B", shop: "car", brand: "Toyota" },
    { name: "C", shop: "car_repair", brand: "Toyota" }, { name: "D", shop: "car" },
  ].map((tags, id) => ({ type: "node", id, ...site, tags: { ...tags, "addr:full": "Test 1" } })) }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("商家地图"));
  const filter = await screen.findByLabelText("商家类型与销售品牌");
  const pins = screen.getByLabelText(/每行一个门店/);
  fireEvent.change(filter, { target: { value: "brand:toyota" } });
  expect(screen.queryByLabelText("门店人口覆盖")).toBeNull();
  fireEvent.change(pins, { target: { value: "Remote,47.3769,8.5417" } });
  const sample = await screen.findByLabelText("品牌样本人口对比");
  const count = (radius: number) => populationReach(population, [site], radius).reached.toLocaleString("en-US");
  expect(sample.textContent).toContain("Toyota · 2 条销售记录");
  expect(sample.textContent).toContain("仅样本覆盖 " + count(20) + " 人");
  expect(sample.textContent).toContain("双方重叠 0 人");
  expect(sample.textContent).toContain("占样本 0.0%");
  const local = populationReach(population, [{ lat: 47.3769, lon: 8.5417 }], 20);
  expect(screen.getByText(local.reached.toLocaleString("en-US") + " 人 · " + (100 * local.reached / local.total).toFixed(2) + "%")).toBeTruthy();
  fireEvent.click(screen.getByText("10 km"));
  expect(sample.textContent).toContain("仅样本覆盖 " + count(10) + " 人");
  fireEvent.change(pins, { target: { value: "Here,47.36,7.31" } });
  expect(sample.textContent).toContain("双方重叠 " + count(10) + " 人");
  expect(sample.textContent).toContain("仅样本覆盖 0 人");
  expect(sample.textContent).toContain("占样本 100.0%");
  fireEvent.click(screen.getByText("A"));
  fireEvent.click(screen.getByText("在此试算人口覆盖"));
  expect(screen.queryByLabelText("品牌样本人口对比")).toBeNull();
  fireEvent.click(screen.getByText("退出试算"));
  expect(screen.getByLabelText("品牌样本人口对比")).toBeTruthy();
  for (const value of ["brand:未标注品牌", "repair", "sales", ""]) {
    fireEvent.change(filter, { target: { value } });
    expect(screen.queryByLabelText("品牌样本人口对比")).toBeNull();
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
  fireEvent.click(screen.getByText("商家地图"));
  const filter = await screen.findByLabelText("商家类型与销售品牌");
  const pins = screen.getByLabelText(/每行一个门店/);
  fireEvent.change(filter, { target: { value: "brand:toyota" } });
  expect(screen.queryByText(/最近网点：/)).toBeNull();
  fireEvent.change(pins, { target: { value: "West,47.36,7.31\nEast,47.4,8.5" } });
  expect(screen.getByText("最近网点：West · 直线约 1.1 km").closest("button")?.textContent).toContain("Far");
  expect(screen.getByText("最近网点：West · 直线约 0 米")).toBeTruthy();
  expect(screen.getByText("Far").compareDocumentPosition(screen.getByText("Near")) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  expect(screen.getByText("Near").compareDocumentPosition(screen.getByText("West")) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  fireEvent.change(pins, { target: { value: "North,47.37,7.31" } });
  expect(screen.getByText("最近网点：North · 直线约 0 米").closest("button")?.textContent).toContain("Far");
  expect(screen.getByText("Near").compareDocumentPosition(screen.getByText("Far")) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  fireEvent.change(filter, { target: { value: "repair" } });
  expect(screen.queryByText(/最近网点：/)).toBeNull();
  fireEvent.change(filter, { target: { value: "sales" } });
  expect(screen.getAllByText(/最近网点：/)).toHaveLength(2);
  fireEvent.change(pins, { target: { value: "North,47.37,7.31\nBad,47.14,9.52" } });
  expect(screen.queryByText(/最近网点：/)).toBeNull();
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
  fireEvent.click(screen.getByText("商家地图"));
  const filter = await screen.findByLabelText("商家类型与销售品牌");
  fireEvent.change(filter, { target: { value: "sales" } });
  const cities = () => screen.getByLabelText("销售点城市分布");
  expect(cities().textContent).toContain("2 个城市 · 1 条未标注城市");
  expect(cities().textContent).toContain("Bern · 2 条");
  expect(cities().querySelector("button")).toBeNull();
  fireEvent.change(filter, { target: { value: "brand:toyota" } });
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "Local,46.95,7.44" } });
  expect(cities().textContent).toContain("1 个城市 · 1 条未标注城市");
  fireEvent.click(screen.getByText("Bern · 2 条 · 最远 557 米"));
  expect(screen.getByLabelText("商家详情").textContent).toContain("Far");
  fireEvent.change(filter, { target: { value: "repair" } });
  expect(screen.queryByLabelText("销售点城市分布")).toBeNull();
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("discloses the raw OSM limit even when filtering removes some or all records", async () => {
  const elements = Array.from({ length: 100 }, (_, id) => ({ type: "node", id, lat: 47.36, lon: 7.31,
    tags: { name: "Test " + id, shop: "car", amenity: "charging_station", access: "private" } }));
  vi.stubGlobal("fetch", vi.fn().mockResolvedValueOnce(Response.json({ elements: [...elements.slice(1), {}] }))
    .mockResolvedValueOnce(Response.json({ elements })));
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("商家地图"));
  await screen.findByText("汽车销售 (99)");
  expect(screen.getByText(/OSM 已返回 100 条/)).toBeTruthy();
  fireEvent.click(screen.getByText("充电站"));
  await screen.findByText("周边 3 km · 充电站记录 (0)");
  expect(screen.getByText(/OSM 已返回 100 条/)).toBeTruthy();
  expect(screen.queryByText(/该区域暂无充电站记录/)).toBeNull();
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
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.click(await screen.findByText("Garage B"));
  expect(fetch).toHaveBeenCalledTimes(1);
  fireEvent.click(screen.getByText("查本店附近充电站"));
  fireEvent.click(await screen.findByText("Station B"));
  expect(new URL(fetch.mock.calls[1][0]).searchParams.get("data")).toContain("around:3000,47.3600,7.3300");
  expect(screen.getByText("直线距离起点：Garage B")).toBeTruthy();
  expect(screen.getByText("返回原门店")).toBeTruthy();
  expect(screen.getByText("距查询中心约 111 米")).toBeTruthy();
  expect(screen.getByText("本次记录：标注公开 0 · 仅限顾客 0 · 待核实 1")).toBeTruthy();
  expect(screen.queryByText(/定位最近公开站/)).toBeNull();
  fireEvent.change(screen.getByLabelText("城市、邮编或地址"), { target: { value: "Bern" } });
  fireEvent.click(screen.getByText("搜索地点"));
  await screen.findByText(/不代表没有充电设施/);
  expect(screen.queryByText("直线距离起点：Garage B")).toBeNull();
  expect(screen.getByText("直线距离起点：搜索「Bern」")).toBeTruthy();
  fireEvent.change(screen.getByLabelText("城市、邮编或地址"), { target: { value: "Basel" } });
  expect(screen.getByText("直线距离起点：搜索「Bern」")).toBeTruthy();
  expect(fetch).toHaveBeenCalledTimes(4);
  expect(screen.queryByText("返回原门店")).toBeNull();
  expect(screen.queryByText(/本次记录：标注公开/)).toBeNull();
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
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.change(await screen.findByLabelText("商家类型与销售品牌"), { target: { value: "brand:toyota" } });
  fireEvent.click(screen.getByText("Toyota dealer"));
  fireEvent.click(screen.getByText("查本店附近充电站"));
  fireEvent.click(await screen.findByText("Station"));
  fireEvent.click(screen.getByText("返回原门店"));
  expect(fetch).toHaveBeenCalledTimes(2);
  expect(screen.getByDisplayValue("Toyota (1)")).toBeTruthy();
  expect(screen.queryByText("Volvo dealer")).toBeNull();
  expect(screen.getByLabelText("商家详情").textContent).toContain("Toyota dealer");
  fireEvent.click(screen.getByText("查本店附近充电站"));
  fireEvent.click(screen.getByText("返回原门店"));
  expect(fetch.mock.calls[2][1].signal.aborted).toBe(true);
  await act(async () => { finish(Response.json({ elements: [] })); await pending; });
  expect(screen.getByLabelText("商家详情").textContent).toContain("Toyota dealer");
  expect(screen.queryByText(/查找附近充电站/)).toBeNull();
  fireEvent.click(screen.getByText("充电站"));
  await screen.findByText(/不代表没有充电设施/);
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
  fireEvent.click(screen.getByText("商家地图"));
  await screen.findByText(/暂无公开汽车商家记录/);
  fireEvent.click(screen.getByText("充电站"));
  await screen.findByText("本次记录：标注公开 2 · 仅限顾客 1 · 待核实 2");
  expect(screen.getByText("Station 1").closest("button")?.textContent).toContain("仅限顾客");
  fireEvent.click(screen.getByText("Station 2"));
  expect(screen.getByLabelText("商家详情").textContent).toContain("private @ (Mo-Fr)");
  fireEvent.click(screen.getByText("定位最近公开站 · 直线约 232 米"));
  expect(screen.getByLabelText("商家详情").textContent).toContain("Station 3");
  expect(screen.getByText("来源 ↗").getAttribute("href")).toMatch(/node\/3$/);
  expect(fetch).toHaveBeenCalledTimes(2);
  fireEvent.click(screen.getByText("汽车商家"));
  await screen.findByText(/暂无公开汽车商家记录/);
  expect(screen.queryByText(/定位最近公开站/)).toBeNull();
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
  fireEvent.click(screen.getByText("商家地图"));
  await screen.findByText(/暂无公开汽车商家记录/);
  fireEvent.click(screen.getByText("充电站"));
  await screen.findByText("公开站中：单接口 ≥150 kW 2 条 · 功率未知 2 条");
  expect(screen.queryByText("Charger 7")).toBeNull();
  expect(screen.queryByText("Charger 8")).toBeNull();
  expect(screen.getByText("Charger 9").closest("button")?.textContent).toContain("仅限顾客");
  expect(screen.getByText("Charger 10").closest("button")?.textContent).toContain("待核实");
  expect(screen.getByText("Charger 11").closest("button")?.textContent).toContain("仅限顾客");
  expect(screen.getByText("Charger 12").closest("button")?.textContent).toContain("待核实");
  expect(screen.getByText("Charger 0").closest("button")?.textContent).toContain("80 kW");
  expect(screen.getByText("Charger 4").closest("button")?.textContent).toContain("350 kW");
  fireEvent.click(screen.getByRole("button", { name: /定位最近 ≥150 kW 公开站/ }));
  expect(screen.getByLabelText("商家详情").textContent).toContain("Charger 3");
  expect(screen.getByLabelText("商家详情").textContent).toContain("单接口最高标注：150 kW");
  fireEvent.click(screen.getByText("Charger 6"));
  expect(screen.getByLabelText("商家详情").textContent).toContain("单接口最高标注：未知");
  fireEvent.click(screen.getByText("充电站"));
  expect(fetch).toHaveBeenCalledTimes(2);
  fireEvent.click(screen.getByText("刷新结果"));
  await screen.findByText(/定位最近公开站（≥150 kW）/);
  expect(screen.getAllByRole("button", { name: /定位最近/ })).toHaveLength(1);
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
  fireEvent.click(screen.getByText("商家地图"));
  await screen.findByText(/暂无公开汽车商家记录/);
  expect(fetch).toHaveBeenCalledTimes(1);
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "Local,47.4,8.5,Private address" } });
  fireEvent.click(screen.getByText("充电站"));
  await screen.findByText("周边 3 km · 充电站记录 (2)");
  const query = new URL(fetch.mock.calls[1][0]).searchParams.get("data");
  expect(query).toContain('["amenity"="charging_station"]');
  expect(query).not.toMatch(/Local|Private|47\.4000/);
  expect(screen.getByText("Near").compareDocumentPosition(screen.getByText("Far")) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  expect(screen.queryByText("Private")).toBeNull();
  expect(screen.getByText("Local")).toBeTruthy();
  fireEvent.click(screen.getByText("Near"));
  expect(screen.getByLabelText("商家详情").textContent).toContain("未标注，请现场确认");
  expect(screen.getByText("来源 ↗").getAttribute("href")).toMatch(/node\/2$/);
  fireEvent.click(screen.getByText("汽车商家"));
  await screen.findByText(/暂无公开汽车商家记录/);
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
  fireEvent.click(screen.getByText("商家地图"));
  await screen.findByText(/暂无公开汽车商家记录/);
  const input = screen.getByLabelText("城市、邮编或地址");
  fireEvent.change(input, { target: { value: "Bern" } });
  fireEvent.click(screen.getByText("搜索地点"));
  fireEvent.click(await screen.findByText("重试定位"));
  expect(fetch.mock.calls[2][0]).toBe(fetch.mock.calls[1][0]);
  await screen.findByText("重试商家查询");
  fireEvent.change(input, { target: { value: "Zürich" } });
  fireEvent.click(screen.getByText("重试商家查询"));
  fireEvent.change(await screen.findByLabelText("商家类型与销售品牌"), { target: { value: "brand:toyota" } });
  fireEvent.click(screen.getByText("汽车商家"));
  expect(screen.getByDisplayValue("Toyota (1)")).toBeTruthy();
  expect(screen.getByText("直线距离起点：搜索「Bern」")).toBeTruthy();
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
  fireEvent.click(screen.getByText("商家地图"));
  await screen.findByText(/暂无公开汽车商家记录/);
  const stations = screen.getByRole("button", { name: "充电站" });
  fireEvent.click(stations);
  await screen.findByText(/在线查询暂不可用/);
  expect(screen.queryByText(/充电站记录 \(0\)/)).toBeNull();
  fireEvent.click(screen.getByText("重试充电站查询"));
  await screen.findByText(/充电站记录 \(0\)/);
  expect(screen.getByText(/不代表没有充电设施/)).toBeTruthy();
  fireEvent.click(screen.getByText("刷新结果"));
  fireEvent.click(stations);
  expect(fetch).toHaveBeenCalledTimes(4);
  fireEvent.click(screen.getByText("汽车商家"));
  await screen.findByText(/暂无公开汽车商家记录/);
  await act(async () => {
    finish(Response.json({ elements: [{ type: "node", id: 1, lat: 47.36, lon: 7.31,
      tags: { name: "Late", amenity: "charging_station" } }] }));
    await late;
  });
  expect(screen.getByText("周边 3 km · 公开商家 (1)")).toBeTruthy();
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
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.click(await screen.findByText("Garage B"));
  await screen.findByText(/附近街道：Rue A, 1018 Lausanne/);
  expect(screen.getByLabelText("商家详情").textContent).not.toContain("99");
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "Local,47.36,7.31" } });
  fireEvent.click(screen.getByText("Local"));
  expect(screen.queryByText(/附近街道/)).toBeNull();
  expect(fetch).toHaveBeenCalledTimes(2);
});

it("handles lookup failure without claiming the business is an authorized dealership", async () => {
  request.mockResolvedValueOnce({ months: {} });
  vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new Error("offline")));
  render(<SwissRegionsPage />);
  fireEvent.click(screen.getByText("商家地图"));
  await screen.findByText(/在线查询暂不可用/);
  expect(screen.getByLabelText("商家详情").textContent).toContain("Route de Delémont 63");
  expect(screen.getByText(/公开商家不代表/)).toBeTruthy();
  fireEvent.click(screen.getByText("州级上牌"));
  expect(await screen.findByText(/尚未发布瑞士分州月报/)).toBeTruthy();
});

it("links admins to the shared monthly update page instead of a second uploader", async () => {
  user.role = "admin";
  render(<MemoryRouter><SwissRegionsPage /></MemoryRouter>);
  fireEvent.click(screen.getByText("州级上牌"));
  await screen.findByText(/尚未发布瑞士分州月报/);
  expect(screen.getByRole("link", { name: /瑞士分州月更/ }).getAttribute("href"))
    .toBe("/data/jato-monthly-update");
  expect(screen.queryByLabelText(/上传含 Data Export/)).toBeNull();
});
