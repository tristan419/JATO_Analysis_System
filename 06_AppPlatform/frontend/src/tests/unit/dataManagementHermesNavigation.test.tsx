// @vitest-environment jsdom

import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi, type Mock } from "vitest";
import { MemoryRouter, useLocation } from "react-router-dom";

import { api } from "../../api/client";
import { DataManagementPage } from "../../pages/DataManagementPage";

const user = vi.hoisted(() => ({ role: "editor" }));
vi.mock("../../contexts/AuthContext", () => ({ useAuth: () => ({ user }) }));

vi.mock("../../api/client", () => ({
  api: {
    getDataManagementOverview: vi.fn(),
    getVocManagementOverview: vi.fn(),
    hermesOverview: vi.fn(),
    hermesArchitecture: vi.fn(),
    hermesToolchain: vi.fn(),
    hermesDailySummary: vi.fn(),
    hermesSentinelStatus: vi.fn(),
    hermesActivityHeatmap: vi.fn(),
    hermesEvidenceLedger: vi.fn(),
    hermesPipelineHealth: vi.fn(),
    hermesPipelineStatuses: vi.fn(),
    hermesSourceQuality: vi.fn(),
    hermesMsrpCountryProgress: vi.fn(),
    hermesMsrpDryrunHistory: vi.fn(),
    hermesCost: vi.fn(),
    hermesCostHeatmap: vi.fn(),
    hermesCommandExecute: vi.fn(),
  },
}));

vi.mock("../../components/HermesHistoryMap", () => ({
  HermesHistoryMap: () => <div data-testid="history-map">Git History Cluster Panel</div>,
}));

vi.mock("../../components/HermesFeaturePmoBoard", () => ({
  HermesFeaturePmoBoard: () => <div data-testid="feature-pmo-board">Feature PMO Board</div>,
}));

vi.mock("../../components/HermesProgressSwimlane", () => ({
  HermesProgressSwimlane: () => <div data-testid="progress-swimlane">Progress Swimlane</div>,
}));

vi.mock("../../components/HermesWorkflowView", () => ({
  HermesWorkflowView: () => <div data-testid="workflow-view">Workflow View</div>,
}));

function mockedApiMethod(name: string): Mock {
  return (api as unknown as Record<string, Mock>)[name];
}

function LocationProbe() {
  const location = useLocation();
  return <div data-testid="location">{`${location.pathname}${location.search}${location.hash}`}</div>;
}

function renderDataManagementRoute(route: string) {
  return render(
    <MemoryRouter initialEntries={[route]}>
      <DataManagementPage />
      <LocationProbe />
    </MemoryRouter>,
  );
}

function setupApiMocks() {
  mockedApiMethod("getDataManagementOverview").mockResolvedValue({
    generatedAt: "2026-06-12T00:00:00Z",
    domains: [],
    fileInventory: [],
    databaseTables: [],
    database: { connected: false },
    activity: { days: [], sourceCounts: [], totalCount: 0, maxCount: 0 },
    airflow: null,
  });
  mockedApiMethod("getVocManagementOverview").mockResolvedValue({
    selectedCountryCode: "",
    availableCountries: [],
  });
  mockedApiMethod("hermesOverview").mockResolvedValue({
    registries: {},
    reports: {},
    proposals: { total: 0, implemented: 0, pending: 0, draft: 0 },
    gaps: { total: 0, open: 0, resolved: 0 },
  });
  mockedApiMethod("hermesArchitecture").mockResolvedValue({
    modules: [],
    dependencies: [],
    routing: [],
  });
  mockedApiMethod("hermesToolchain").mockResolvedValue({
    scripts: [],
    registries: [],
    reports: [],
    workflow: [],
    scriptCount: 0,
    registryCount: 0,
    reportCount: 0,
  });
  mockedApiMethod("hermesDailySummary").mockResolvedValue({
    date: "2026-06-12",
    activityCount: 0,
    costCny: 0,
    dailyBudgetCny: 20,
    monthlyBudgetCny: 500,
    costStatus: "ok",
  });
  mockedApiMethod("hermesSentinelStatus").mockResolvedValue({
    overall: "ok",
    unreadCount: 0,
    notifications: [],
    probes: [],
  });
  mockedApiMethod("hermesActivityHeatmap").mockResolvedValue({
    totalRecords: 0,
    days: [],
    byCommand: {},
    lastRun: null,
  });
  mockedApiMethod("hermesEvidenceLedger").mockResolvedValue({
    totalCount: 0,
    records: [],
    byType: {},
    rangeStart: "",
    rangeEnd: "",
  });
  mockedApiMethod("hermesPipelineHealth").mockResolvedValue({
    generatedAt: "2026-06-12T00:00:00Z",
    pipelines: [],
    summary: {},
  });
  mockedApiMethod("hermesPipelineStatuses").mockResolvedValue([]);
  mockedApiMethod("hermesSourceQuality").mockResolvedValue({
    generatedAt: "2026-06-12T00:00:00Z",
    sources: [],
    summary: {},
  });
  mockedApiMethod("hermesMsrpCountryProgress").mockResolvedValue({
    countries: [],
    summary: {},
  });
  mockedApiMethod("hermesMsrpDryrunHistory").mockResolvedValue({
    runs: [],
    latestRunId: null,
  });
  mockedApiMethod("hermesCost").mockResolvedValue({
    totalCny: 0,
    dailyBudgetCny: 20,
    monthlyBudgetCny: 500,
    monthlyStatus: "ok",
    byModelCny: {},
    bySourceCny: {},
    alerts: [],
    days: [],
  });
  mockedApiMethod("hermesCostHeatmap").mockResolvedValue({
    totalCny: 0,
    dailyBudgetCny: 20,
    monthlyBudgetCny: 500,
    monthlyStatus: "ok",
    byModelCny: {},
    bySourceCny: {},
    alerts: [],
    days: [],
  });
  mockedApiMethod("hermesCommandExecute").mockResolvedValue({});
}

async function expectHermesSubtabActive(label: string) {
  await waitFor(() => {
    expect(screen.getByRole("button", { name: label }).className).toContain("is-active");
  });
}

describe("DataManagementPage Hermes navigation", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    user.role = "editor";
    setupApiMocks();
  });

  afterEach(() => {
    cleanup();
  });

  it.each(["viewer", "order_filler"])("skips protected requests on legacy links for %s without blocking Hermes", async role => {
    user.role = role;
    renderDataManagementRoute("/data-management");
    expect(screen.getByText(/Editor access is required/)).toBeTruthy();
    expect(screen.queryByText("Loading data overview")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Refresh overview" }));
    fireEvent.click(screen.getByRole("button", { name: "Overview" }));
    expect(api.hermesOverview).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "VOC" }));
    expect(screen.queryByText("Refresh VOC Overview")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Hermes" }));
    await screen.findByTestId("history-map");
    expect(api.hermesOverview).toHaveBeenCalledTimes(1);
    expect(api.getDataManagementOverview).not.toHaveBeenCalled();
    expect(api.getVocManagementOverview).not.toHaveBeenCalled();
  });

  it.each(["editor", "admin", "developer"])("lets %s read VOC but limits syncing to administrators", async role => {
    user.role = role;
    renderDataManagementRoute("/data-management?view=voc");
    const sync = await screen.findByRole("button", { name: "Sync VOC to PostgreSQL" });
    expect(sync.hasAttribute("disabled")).toBe(role === "editor");
    fireEvent.click(screen.getByRole("button", { name: "Refresh VOC Overview" }));
    expect(api.getVocManagementOverview).toHaveBeenCalledTimes(1);
    expect(api.getDataManagementOverview).toHaveBeenCalledTimes(1);
  });

  it("loads just the summary on Overview and does not wait for it before mounting history", async () => {
    mockedApiMethod("hermesOverview").mockReturnValueOnce(new Promise(() => {}));
    renderDataManagementRoute("/data/overview");
    await screen.findByText("Ingestion activity");
    expect(screen.getByText("—/—")).toBeTruthy();
    expect(api.hermesOverview).toHaveBeenCalledTimes(1);
    expect(api.hermesDailySummary).toHaveBeenCalledTimes(1);
    expect(api.getVocManagementOverview).not.toHaveBeenCalled();
    expect(api.hermesSentinelStatus).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "Hermes" }));
    await screen.findByTestId("history-map");
    expect(api.hermesOverview).toHaveBeenCalledTimes(1);
    expect(api.hermesSentinelStatus).toHaveBeenCalledTimes(1);
    expect(api.hermesArchitecture).not.toHaveBeenCalled();
    expect(api.hermesToolchain).not.toHaveBeenCalled();
  });

  it("requests capability details on entry and retries only a failed toolchain", async () => {
    mockedApiMethod("hermesToolchain").mockRejectedValueOnce(new Error("Unavailable"));
    renderDataManagementRoute("/data/overview?view=hermes");
    fireEvent.click(await screen.findByRole("button", { name: "Capabilities" }));
    fireEvent.click(await screen.findByRole("button", { name: "Retry" }));
    await waitFor(() => expect(screen.queryByText("Loading capabilities…")).toBeNull());
    expect(api.hermesArchitecture).toHaveBeenCalledTimes(1);
    expect(api.hermesToolchain).toHaveBeenCalledTimes(2);
    expect(screen.queryByText(/Data load error/)).toBeNull();
  });

  it("does not refetch an empty pipeline list when sibling calls settle", async () => {
    renderDataManagementRoute("/data/overview?view=hermes&tab=activity");
    await expectHermesSubtabActive("Activity");
    expect(api.hermesPipelineStatuses).toHaveBeenCalledTimes(1);
    expect(api.hermesActivityHeatmap).toHaveBeenCalledTimes(1);
  });

  it("defaults view=hermes to Git History Cluster", async () => {
    renderDataManagementRoute("/data/overview?view=hermes");

    expect(await screen.findByTestId("history-map")).toBeTruthy();
    await expectHermesSubtabActive("Git History Cluster");
  });

  it("opens Hermes subtabs from URL tab query", async () => {
    renderDataManagementRoute("/data/overview?view=hermes&tab=capabilities");
    await expectHermesSubtabActive("Capabilities");
    cleanup();

    setupApiMocks();
    renderDataManagementRoute("/data/overview?view=hermes&tab=activity");
    await expectHermesSubtabActive("Activity");
    cleanup();

    setupApiMocks();
    renderDataManagementRoute("/data/overview?view=hermes&tab=cost");
    await expectHermesSubtabActive("Cost");
  });

  it("writes the Hermes subtab to the URL when clicked", async () => {
    renderDataManagementRoute("/data/overview?view=hermes");
    await expectHermesSubtabActive("Git History Cluster");

    fireEvent.click(screen.getByRole("button", { name: "Cost" }));

    await expectHermesSubtabActive("Cost");
    expect(screen.getByTestId("location").textContent).toBe("/data/overview?view=hermes&tab=cost");
  });
});
