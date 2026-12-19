// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import SwissRegionsPage from "../../pages/SwissRegionsPage";
import { filterMenuByRole, MEGA_MENU_ITEMS } from "../../utils/pageNavigation";

const { user, request } = vi.hoisted(() => ({
  user: { username: "tester", role: "viewer", primaryCountry: "DE", secondaryCountries: ["CH"] },
  request: vi.fn(),
}));
vi.mock("../../contexts/AuthContext", () => ({ useAuth: () => ({ user }) }));
vi.mock("../../api/core", () => ({ request }));
vi.mock("maplibre-gl", () => ({
  Map: class { constructor() { throw new Error("WebGL unavailable"); } },
}));
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  request.mockReset();
  user.role = "viewer";
  user.secondaryCountries = ["CH"];
});

it("shows 26 real cantons, keeps non-canton volumes separate, and updates locally", async () => {
  request.mockResolvedValueOnce({ months: {
    "2026-10": { cars: { BE: 0 } },
    "2026-11": { cars: { ZH: 7, FL: 3, unknown: 1 }, lcv: { ZH: 2, BE: 1 } },
  } });
  const { container } = render(<SwissRegionsPage />);
  await screen.findByText("11");
  expect(screen.queryByText(/瑞士分州月更/)).toBeNull();
  const paths = container.querySelectorAll("svg path");
  expect(paths.length).toBe(26);
  expect(Array.from(paths).every(path => !/NaN|undefined/.test(path.getAttribute("d") ?? ""))).toBe(true);
  expect(screen.getByText("Zürich · 7")).toBeTruthy();
  fireEvent.click(screen.getByText("全部车辆"));
  expect(screen.getByText(/合计仅含已提供的数据/)).toBeTruthy();
  expect(screen.getByText("Zürich · 9")).toBeTruthy();
  expect(screen.getByText("14")).toBeTruthy();
  fireEvent.click(screen.getByText("轻型商用车"));
  expect(screen.queryByText(/合计仅含已提供的数据/)).toBeNull();
  expect(screen.getByText("Zürich · 2")).toBeTruthy();
  fireEvent.click(screen.getByText("乘用车"));
  fireEvent.change(screen.getByLabelText("上牌月份"), { target: { value: "2026-10" } });
  expect(screen.getByText("Bern · 0")).toBeTruthy();
  expect(screen.getByText("Zürich · —")).toBeTruthy();
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "店 A,47.4,8.5\n店 B,缺失,7" } });
  expect(container.querySelectorAll("svg circle").length).toBe(1);
  expect(screen.getByText(/1 行格式无效/)).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(1);
});

it("requires CH or administrator access on navigation and direct entry", () => {
  user.secondaryCountries = [];
  render(<SwissRegionsPage />);
  expect(request).not.toHaveBeenCalled();
  expect(screen.queryByText("商家地图")).toBeNull();
  expect(JSON.stringify(filterMenuByRole(MEGA_MENU_ITEMS, "viewer", ["DE"]))).not.toContain("/market/swiss-regions");
  expect(JSON.stringify(filterMenuByRole(MEGA_MENU_ITEMS, "viewer", ["CH"]))).toContain("/market/swiss-regions");
});

it("only contacts public maps on demand and keeps addresses usable without WebGL or monthly data", async () => {
  request.mockRejectedValueOnce(new Error("No report"));
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ elements: [{
    type: "way", id: 12, center: { lat: 47.36, lon: 7.31 },
    tags: { name: "Garage A", "addr:street": "Rue du Test", "addr:housenumber": "2", website: "javascript:bad" },
  }] }));
  vi.stubGlobal("fetch", fetch);
  render(<SwissRegionsPage />);
  await screen.findByText("No report");
  expect(fetch).not.toHaveBeenCalled();
  fireEvent.change(screen.getByLabelText(/每行一个门店/), { target: { value: "Local,47.36,7.31,Rue 3, Develier" } });
  fireEvent.click(screen.getByText("商家地图"));
  fireEvent.click(await screen.findByText("Garage A"));
  expect(screen.getByLabelText("商家详情").textContent).toContain("Rue du Test 2");
  expect(screen.queryByText(/官网/)).toBeNull();
  expect(screen.getByText(/导航 ↗/).getAttribute("href")).toContain("destination=47.360000%2C%207.310000");
  fireEvent.click(screen.getByText("Local"));
  expect(screen.getByLabelText("商家详情").textContent).toContain("Rue 3, Develier");
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(fetch.mock.calls[0][0]).not.toContain("Local");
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
  expect(screen.getByText(/尚未发布瑞士分州月报/)).toBeTruthy();
});

it("publishes a separate Swiss preview only on explicit admin confirmation", async () => {
  user.role = "admin";
  request.mockResolvedValueOnce({ months: {} })
    .mockResolvedValueOnce({ id: "review", filename: "ch.xlsx", added: [], replaced: ["2026-11"] })
    .mockResolvedValueOnce({ months: { "2026-11": { cars: { GE: 3 } } } });
  render(<SwissRegionsPage />);
  const input = await screen.findByLabelText(/上传含 Data Export/);
  fireEvent.change(input, { target: { files: [new File(["test"], "ch.xlsx")] } });
  await screen.findByText("整月替换：2026-11");
  expect(request.mock.calls[1][0]).toBe("/msrp/swiss-regions/preview");
  expect(request).toHaveBeenCalledTimes(2);
  fireEvent.click(screen.getByText("确认发布"));
  await screen.findByText("Genève · 3");
  expect(request.mock.calls[2][0]).toBe("/msrp/swiss-regions/publish");
  expect(request.mock.calls[2][1].body.get("preview_id")).toBe("review");
});
