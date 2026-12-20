import { describe, expect, it } from "vitest";

import advancedAnalysisSource from "../../pages/AdvancedAnalysisPage.tsx?raw";

describe("Advanced Analysis startup", () => {
  it("renders transfer results before the competitor analysis finishes", () => {
    const transferCommitIndex = advancedAnalysisSource.indexOf("setData(martResult);");
    const competitorLoadingIndex = advancedAnalysisSource.indexOf("setCompetitorLoading(true);");
    const competitorRequestIndex = advancedAnalysisSource.indexOf("apiClient.post<CompetitorSetResponse>");

    expect(transferCommitIndex).toBeGreaterThan(-1);
    expect(competitorLoadingIndex).toBeGreaterThan(transferCommitIndex);
    expect(competitorRequestIndex).toBeGreaterThan(transferCommitIndex);
    expect(advancedAnalysisSource).toContain("setCompetitorData(null);");
    expect(advancedAnalysisSource).toContain("advanced-analysis-competitor-loading");
  });

  it("keeps the full API client out of the route module until data requests start", () => {
    expect(advancedAnalysisSource).not.toContain('import { api } from "../api/client";');
    expect(advancedAnalysisSource).toContain('advancedAnalysisApiPromise ??= import("../api/client")');
    expect(advancedAnalysisSource).toContain("const apiClient = await loadAdvancedAnalysisApi();");
  });

  it("keeps the Hero Product grid runtime out of the transfer startup path", () => {
    expect(advancedAnalysisSource).toContain("const HeroProductAnalysisView = lazy(() =>");
    expect(advancedAnalysisSource).toContain("<Suspense fallback={<PageLoadingShell");
    expect(advancedAnalysisSource).not.toContain('import { HeroProductAnalysisView } from "./HeroProductAnalysisView";');
  });

  it("overlaps the first transfer query with Plotly and leaves rendering to viewport visibility", () => {
    expect(advancedAnalysisSource).toContain("LazyPlotlyChart as PlotlyChart");
    expect(advancedAnalysisSource).toContain("preloadPlotlyChartRuntime()");
    expect(advancedAnalysisSource).not.toContain("deferMs=");
    expect(advancedAnalysisSource).toContain("transferStarted.current ? 500 : 0");
  });

  it("loads export settings only when the export drawer is opened", () => {
    expect(advancedAnalysisSource).toContain("const AdvancedAnalysisExportPanel = lazy(() =>");
    expect(advancedAnalysisSource).toContain('import("../components/ExportPanel")');
    expect(advancedAnalysisSource).toContain('import("../components/ExportPanelHelpers").then((module) =>');
    expect(advancedAnalysisSource).toContain("<AdvancedAnalysisExportPanel value={exportSettings}");
    expect(advancedAnalysisSource).not.toContain("import { DEFAULT_EXPORT, ExportPanel, downloadPng");
    expect(advancedAnalysisSource).not.toContain('from "../components/ExportPanel";');
  });
});
