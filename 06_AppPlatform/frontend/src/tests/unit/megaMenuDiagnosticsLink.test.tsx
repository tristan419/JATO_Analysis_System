// @vitest-environment jsdom

import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { MegaMenu } from "../../components/MegaMenu";
import { warmPage } from "../../pageImports";
import { MEGA_MENU_ITEMS } from "../../utils/pageNavigation";

const logoutMock = vi.fn();
vi.mock("../../pageImports", () => ({ warmPage: vi.fn() }));

vi.mock("../../contexts/AuthContext", () => ({
  useAuth: () => ({
    logout: logoutMock,
    user: {
      avatarUrl: null,
      displayName: "Test User",
      email: "test@example.com",
      primaryCountry: "SE",
      role: "editor",
      secondaryCountries: [],
      username: "test",
    },
  }),
}));

describe("MegaMenu route diagnostics entry", () => {
  it("keeps Material Assets out of Mega Menu", () => {
    expect(JSON.stringify(MEGA_MENU_ITEMS)).not.toContain("/product/order-genius/material-assets");
  });
  beforeEach(() => {
    Object.defineProperty(window, "matchMedia", {
      configurable: true,
      value: vi.fn(() => ({
        addEventListener: vi.fn(),
        addListener: vi.fn(),
        dispatchEvent: vi.fn(),
        matches: false,
        media: "(hover: hover)",
        onchange: null,
        removeEventListener: vi.fn(),
        removeListener: vi.fn(),
      })),
    });
  });

  afterEach(() => {
    cleanup();
    vi.useRealTimers();
    vi.clearAllMocks();
  });

  it("keeps English navigation when leaving SwissDeck", () => {
    const { container } = render(
      <MemoryRouter initialEntries={["/market/swiss-regions/?q=CH"]}><MegaMenu /></MemoryRouter>,
    );
    fireEvent.click(screen.getByRole("button", { name: "Market Scan" }));
    expect(screen.getByRole("menuitem", { name: "MSRP Monitor" }).getAttribute("href")).toBe("/market/msrp-monitor");
    expect(screen.queryByRole("menuitem", { name: "SwissDeck" })).toBeNull(); // SE-only editor
    expect(container.innerHTML).not.toMatch(/\p{Script=Han}/u);
    expect(container.querySelector("[class$='-sublabel']")).toBeNull();
    fireEvent.click(screen.getByRole("menuitem", { name: "Overview" }));
    expect(screen.getByRole("button", { name: "Market Scan" })).toBeTruthy();
  });

  it("warms just the intended page, not links passed over or a closed menu", () => {
    vi.useFakeTimers();
    render(<MemoryRouter initialEntries={["/dashboard"]}><MegaMenu /></MemoryRouter>);
    const trigger = screen.getByRole("button", { name: /Market Scan/i });
    fireEvent.click(trigger);
    const link = screen.getByRole("menuitem", { name: /Hero Product/i });
    fireEvent.mouseEnter(link);
    vi.advanceTimersByTime(80);
    fireEvent.mouseLeave(link);
    vi.advanceTimersByTime(200);
    expect(warmPage).not.toHaveBeenCalled();
    fireEvent.focus(link);
    vi.advanceTimersByTime(150);
    expect(warmPage).toHaveBeenCalledWith("/market/advanced-analysis");
    fireEvent.mouseEnter(link);
    fireEvent.click(trigger);
    vi.advanceTimersByTime(200);
    expect(warmPage).toHaveBeenCalledTimes(1);
  });

  it("exposes diagnostics from the profile popover and mobile drawer", () => {
    render(
      <MemoryRouter initialEntries={["/dashboard"]}>
        <MegaMenu />
      </MemoryRouter>,
    );

    fireEvent.click(screen.getByRole("button", { name: /Test User/ }));
    expect(
      screen.getByRole("link", { name: "Route Diagnostics" }).getAttribute("href"),
    ).toBe("/route-diagnostics");

    fireEvent.click(screen.getByRole("button", { name: "Open navigation" }));
    expect(
      within(screen.getByRole("complementary")).getByRole("link", { name: "Route Diagnostics" }).getAttribute("href"),
    ).toBe("/route-diagnostics");
  });
});
