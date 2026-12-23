// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { SwissMarketShare } from "../../pages/SwissMarketShare";

const request = vi.hoisted(() => vi.fn());
vi.mock("../../api/core", () => ({ request }));
afterEach(() => { cleanup(); request.mockReset(); });

const filters = { model: ["X"], make: ["A"] };
const model = {
  make: "A", model: "X", units: 15, segments: [{
    segment: "SUV C及以上", units: 15, market: 50, powertrains: [
      { name: "BEV", units: 10, market: 20 }, { name: "PHEV", units: 5, market: 30 },
    ],
  }],
};

it("requests a single cross-year interval without changing the selected canton", async () => {
  request.mockResolvedValueOnce({ market: 100, shares: [model] });
  render(<SwissMarketShare period="2026-11" start="2025-12" canton="ZH" filters={filters} bev={false} />);
  expect(await screen.findByText(/2025-12 — 2026-11/)).toBeTruthy();
  expect(request).toHaveBeenCalledTimes(1);
  expect(request.mock.calls[0][0]).toContain("share_period=2026-11&share_start=2025-12&share_canton=ZH");
});

it("shows all three market levels, clearing old results on geography, month or BEV changes", async () => {
  request.mockResolvedValueOnce({ market: 100, shares: [model] }).mockResolvedValueOnce({ shares: null });
  const { rerender } = render(<SwissMarketShare period="2026-11" canton="ZH" filters={filters} bev={false} />);
  fireEvent.click(await screen.findByText(/A X · Overall 15.00% · 15 \/ 100/));
  expect(screen.getByText(/SUV C and above · Segment 30.00% · 15 \/ 50/)).toBeTruthy();
  expect(screen.getByText(/BEV · Within segment and powertrain 50.00% · 10 \/ 20/)).toBeTruthy();
  expect(screen.getByText(/PHEV · Within segment and powertrain 16.67% · 5 \/ 30/)).toBeTruthy();
  expect(request.mock.calls[0][0]).toContain("share_period=2026-11&share_canton=ZH");
  rerender(<SwissMarketShare period="2026-10" canton="" filters={filters} bev />);
  expect(screen.queryByText(/15.00%/)).toBeNull();
  expect(await screen.findByText(/Incomplete model/)).toBeTruthy();
  expect(request.mock.calls[1][0]).toMatch(/share_period=2026-10$/);
  expect(JSON.parse(request.mock.calls[1][1].body)).toEqual({ ...filters, powertrain: ["BEV"] });
});

it("separates explicit zero from zero denominators and incomplete canton coverage", async () => {
  request.mockResolvedValueOnce({ market: 100, shares: [{ ...model, units: 0, segments: [
    { segment: "SUV C", units: null, market: 5, powertrains: [{ name: "BEV", units: 0, market: 0 }] },
  ] }] });
  render(<SwissMarketShare period="2026-10" canton="" filters={filters} bev={false} />);
  expect(await screen.findByText(/Overall 0.00% · 0 \/ 100/)).toBeTruthy();
  expect(screen.getByText(/Segment — · Incomplete data/)).toBeTruthy();
  expect(screen.getByText(/Within segment and powertrain — · No registrations/)).toBeTruthy();
});
