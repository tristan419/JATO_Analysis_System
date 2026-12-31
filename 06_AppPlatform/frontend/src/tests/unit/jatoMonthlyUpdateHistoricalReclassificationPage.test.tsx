// @vitest-environment jsdom

import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { api } from "../../api/client";
import { JatoMonthlyUpdatePage } from "../../pages/JatoMonthlyUpdatePage";
import type {
  JatoHistoricalReclassificationDecision,
  JatoHistoricalReclassificationReport,
  JatoMonthlyUpdateJob,
  JatoMonthlyUpdateMaintenanceStatus,
  JatoMonthlyUpdateReviewBundle,
  JatoMonthlyUpdateReviewFinding,
} from "../../types";

vi.mock("../../api/client", () => ({
  api: {
    listJatoMonthlyUpdateJobs: vi.fn(),
    getJatoMonthlyUpdateJob: vi.fn(),
    getJatoMonthlyUpdateMaintenanceStatus: vi.fn(),
    getJatoMonthlyUpdateReview: vi.fn(),
    resolveJatoMonthlyUpdateHistoricalReclassification: vi.fn(),
    smartMergeJatoMonthlyUpdateCandidate: vi.fn(),
    approveJatoMonthlyUpdateReview: vi.fn(),
    publishJatoMonthlyUpdateJob: vi.fn(),
    promoteCurrentActiveToJatoBaseline: vi.fn(),
    runJatoMonthlyUpdateCleanup: vi.fn(),
    createJatoMonthlyUpdateJob: vi.fn(),
    abandonJatoMonthlyUpdateUpload: vi.fn(),
  },
}));

function makeArtifacts(candidateScope: string) {
  return {
    candidateScope,
    baselinePath: null,
    stagedPatchPath: null,
    planPath: null,
    reviewDir: "04_Processed_data/reviews/jato-review-1",
    rawCompareReportPath: "04_Processed_data/reviews/jato-review-1/raw_compare_report.json",
    reviewBundlePath: null,
    refreshReportPath: null,
    partitionOutputPath: null,
    manifestPath: null,
    fingerprintPath: null,
  };
}

function makeJob(overrides: Partial<JatoMonthlyUpdateJob> = {}): JatoMonthlyUpdateJob {
  return {
    jobId: "jato-review-1",
    month: "2026-06",
    batchId: "2026-06-r1",
    jobType: "full_batch",
    countryScope: ["捷克", "丹麦"],
    status: "success",
    phase: "completed",
    triggeredBy: "admin",
    createdAt: "2026-07-20T09:00:00+00:00",
    updatedAt: "2026-07-20T09:05:00+00:00",
    startedAt: "2026-07-20T09:00:01+00:00",
    finishedAt: "2026-07-20T09:05:00+00:00",
    error: null,
    upload: null,
    plan: null,
    artifacts: makeArtifacts("full_candidate"),
    summaries: null,
    ...overrides,
  };
}

function makeMaintenanceStatus(): JatoMonthlyUpdateMaintenanceStatus {
  return {
    checkedAt: "2026-07-20T09:05:00+00:00",
    activeBaselinePath: "01_RAW_DATA/baseline/JATO-2026.5.xlsx",
    activeBaselineSource: "active",
    latestPatchBatch: "2026-06-r1",
    jobCount: 1,
    uploadSessionCount: 0,
    baselinePromotion: null,
    trackedStorageBytes: 0,
    storageMetrics: [],
  };
}

function makeCountryReport(
  country: string,
  mismatchCellCount: number,
  decision: JatoHistoricalReclassificationDecision | null = null,
  allowedDecisions: JatoHistoricalReclassificationDecision[] = ["use_latest", "keep_active"],
) {
  return {
    country,
    decision,
    comparedThrough: "2026-03",
    historicalMonthCount: 39,
    jointMismatchCellCount: mismatchCellCount,
    jointMovedSales: country === "捷克" ? 8035 : 6207,
    monthlyTotalsStable: true,
    decisionRequired: true,
    allowedDecisions,
    dimensionSummaries: [{
      dimension: "Powertrain",
      mismatchCellCount: 3,
      movedSales: 143,
      oldValues: [{ value: "MHEV", sales: 143, monthCount: 2 }],
      newValues: [{ value: "HEV", sales: 143, monthCount: 2 }],
    }],
    exactChanges: [{
      dimension: "Powertrain",
      make: "KIA",
      model: "Sportage",
      oldValue: "MHEV",
      newValue: "HEV",
      transferredSales: 143,
      affectedMonths: ["2026-01", "2026-02"],
      monthlyTransfers: [
        { month: "2026-01", sales: 70 },
        { month: "2026-02", sales: 73 },
      ],
      confidence: "exact",
    }],
    exactChangeCount: 1,
    complexChangeCount: 2,
    truncation: {
      truncated: false,
      exactChangeLimit: 20,
      valueLimitPerDirection: 8,
    },
  };
}

function makeReviewBundle(
  status: JatoHistoricalReclassificationReport["status"] = "decision_required"
): JatoMonthlyUpdateReviewBundle {
  return {
    jobId: "jato-review-1",
    reviewDir: "04_Processed_data/reviews/jato-review-1",
    compareId: "2026-05_vs_2026-06",
    decisionSuggestion: "manual_review_required",
    compareKeyColumns: ["国家", "Make", "Model"],
    checklistMarkdown: null,
    reviewFindings: [],
    sampledCountries: ["捷克", "丹麦"],
    conflictSampleCount: 0,
    conflictSamples: [],
    overlapChangeSummary: [],
    countryFreshnessSummary: [],
    countryCoverageSummary: [],
    countrySalesReferenceLabel: "Active",
    countryMonthlySalesSummary: [],
    countryMonthlySalesError: null,
    timeAxisCheck: {},
    countryScopeSummary: {},
    refreshSummary: null,
    candidateFingerprint: "candidate-sha",
    approval: null,
    historicalReclassificationReport: {
      status,
      countries: [
        makeCountryReport("捷克", 5217, status === "resolved" ? "use_latest" : null),
        makeCountryReport("丹麦", 1101, status === "resolved" ? "keep_active" : null),
      ],
      resolutionValidation: status === "resolved"
        ? [{
          country: "丹麦",
          decision: "keep_active",
          status: "pass",
          currentStabilityStatus: "pass",
          reason: null,
        }]
        : [],
    },
  };
}

function makeBlockerFinding(
  overrides: Partial<JatoMonthlyUpdateReviewFinding> = {},
): JatoMonthlyUpdateReviewFinding {
  return {
    severity: "blocker",
    scope: "country",
    target: "奥地利",
    ruleId: "SC004",
    message: "目标国家 candidate 存在完全相同的配置指纹。",
    metrics: {
      duplicateRows: 5987,
      keyColumnCount: 12,
    },
    suggestedAction: "修复重复配置后重新上传。",
    sourceFeedback: "奥地利存在 5,987 行重复配置，请恢复配置区分字段后重新导出。",
    ...overrides,
  };
}

describe("JATO historical reclassification review interaction", () => {
  const job = makeJob();

  beforeEach(() => {
    vi.resetAllMocks();
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({ rows: 1, items: [job] });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockResolvedValue({ item: job });
    vi.mocked(api.getJatoMonthlyUpdateMaintenanceStatus).mockResolvedValue({
      item: makeMaintenanceStatus(),
    });
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({
      item: makeReviewBundle(),
    });
    vi.mocked(api.resolveJatoMonthlyUpdateHistoricalReclassification).mockResolvedValue({
      item: makeJob({
        status: "queued",
        phase: "historical_reclassification_resolution",
      }),
    });
  });

  const planned = makeJob({
    jobType: "partial_country", artifacts: makeArtifacts("target_country_partitions_only"),
    ingestDigest: {
      countries: ["捷克", "丹麦"], countryPlan: { 捷克: "use_latest", 丹麦: "keep_active", 瑞士: "skip" },
      activeLatestMonths: { 捷克: "2026-06", 丹麦: "2026-05" },
      countryLatestMonths: { 捷克: "2026-06", 丹麦: "2026-06" },
      advancedCountries: ["丹麦"], unchangedCountries: ["捷克"], regressedCountries: [],
      sheetName: "Data Export", schemaVersion: 1, status: "ready", blockers: [], warnings: [],
      fileSha256: "abc", sizeBytes: 8, candidateScope: null, route: "partial_country",
      activeDatasetVersion: "v1", latestMonth: "2026-06", dataRowCount: 2,
    },
  });

  async function openPlannedReview(current: JatoMonthlyUpdateJob): Promise<void> {
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({ rows: 1, items: [current] });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockResolvedValue({ item: current });
    await act(async () => { render(<JatoMonthlyUpdatePage admin />); });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));
  }

  it("uses the same-month overwrite once, without another decision dialog or any publish", async () => {
    await openPlannedReview(planned);
    const prepare = await screen.findByRole("button", { name: "Prepare candidate" });
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).not.toHaveBeenCalled();
    await act(async () => { fireEvent.click(prepare); fireEvent.click(prepare); });
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).toHaveBeenCalledTimes(1);
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).toHaveBeenCalledWith(planned.jobId, [
      { country: "捷克", decision: "use_latest" }, { country: "丹麦", decision: "keep_active" },
    ]);
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(api.publishJatoMonthlyUpdateJob).not.toHaveBeenCalled();
  });

  it("prepares new months without a merge prompt and keeps errors visible", async () => {
    const review = makeReviewBundle("not_required");
    review.historicalReclassificationReport.countries = [];
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({ item: review });
    vi.mocked(api.smartMergeJatoMonthlyUpdateCandidate).mockRejectedValue(new Error("409 Active changed"));
    await openPlannedReview(planned);
    fireEvent.click(await screen.findByRole("button", { name: "Prepare candidate" }));
    expect(await screen.findByText("Active changed")).toBeTruthy();
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(api.publishJatoMonthlyUpdateJob).not.toHaveBeenCalled();
  });

  it("still requires one final confirmation before publishing a planned overwrite", async () => {
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({ item: makeReviewBundle("resolved") });
    await openPlannedReview({ ...planned, artifacts: makeArtifacts("full_smart_merge") });
    fireEvent.click(await screen.findByRole("button", { name: "Publish Candidate" }));
    expect(await screen.findByRole("dialog", { name: "Publish Candidate?" })).toBeTruthy();
    expect(screen.getByText("Use uploaded history")).toBeTruthy();
    expect(api.publishJatoMonthlyUpdateJob).not.toHaveBeenCalled();
  });

  it("allows a per-country mixed override and confirms only the overwrite impact", async () => {
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({
      item: {
        ...makeReviewBundle(),
        historicalReclassificationReport: {
          status: "decision_required",
          countries: [
            makeCountryReport("捷克", 5217),
            {
              ...makeCountryReport("丹麦", 1101),
              monthlyTotalsStable: false,
            },
          ],
          resolutionValidation: [],
        },
      },
    });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));

    expect(await screen.findByText(/Monthly totals differ from Active/)).toBeTruthy();
    const useLatestRadios = await screen.findAllByRole("radio", {
      name: /Replace history with this upload/,
    });
    expect(useLatestRadios).toHaveLength(2);
    const keepActiveRadios = screen.getAllByRole("radio", { name: /Keep Active history/ });
    expect(keepActiveRadios).toHaveLength(2);
    expect(useLatestRadios.every((radio) => !(radio as HTMLInputElement).checked)).toBe(true);
    expect(keepActiveRadios.every((radio) => (radio as HTMLInputElement).checked)).toBe(true);
    const unstableRiskId = useLatestRadios[1].getAttribute("aria-describedby");
    expect(unstableRiskId).toBeTruthy();
    expect(document.getElementById(unstableRiskId as string)?.textContent).toContain(
      "Past dashboards, year-over-year comparisons and shares will change",
    );
    expect(useLatestRadios[0].getAttribute("aria-describedby")).toBeNull();

    fireEvent.click(useLatestRadios[1]);
    fireEvent.click(screen.getByRole("button", { name: "Apply choices and generate Candidate" }));

    const dialog = await screen.findByRole("dialog", {
      name: "Generate the full Candidate?",
    });
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).not.toHaveBeenCalled();
    expect(dialog.textContent).toContain("Keep Active history1 country");
    expect(dialog.textContent).toContain("Replace history from upload1 country");
    expect(dialog.textContent).toContain("Czechia");
    expect(dialog.textContent).toContain("Keep Active history");
    expect(dialog.textContent).toContain("Denmark");
    expect(dialog.textContent).toContain("Through 2026-03, replace 39 historical months");
    expect(dialog.textContent).toContain("historical dashboards, year-over-year comparisons and market shares");
    expect(within(dialog).getByText("Replace supplied months without adding to Active")).toBeTruthy();
    expect(dialog.textContent).toContain("omitted months");
    expect(dialog.textContent).toContain("countries not uploaded");

    fireEvent.click(within(dialog).getByRole("button", {
      name: "Generate Candidate",
    }));

    await waitFor(() => {
      expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).toHaveBeenCalledWith(
        "jato-review-1",
        [
          { country: "捷克", decision: "keep_active" },
          { country: "丹麦", decision: "use_latest" },
        ],
      );
    });
  });

  afterEach(() => {
    cleanup();
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("defaults every country to keep_active and confirms the safe summary before submitting", async () => {
    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });

    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));
    expect(await screen.findByText("Historical Data Changes")).toBeTruthy();
    expect(screen.getByText("5,217")).toBeTruthy();
    expect(screen.getAllByText("KIA Sportage").length).toBeGreaterThan(0);

    expect(screen.queryByRole("button", { name: "Approve Review" })).toBeNull();

    const useLatestRadios = screen.getAllByRole("radio", {
      name: /Replace history with this upload/,
    });
    const keepActiveRadios = screen.getAllByRole("radio", { name: /Keep Active history/ });
    expect(useLatestRadios).toHaveLength(2);
    expect(keepActiveRadios).toHaveLength(2);
    expect(useLatestRadios.every((radio) => !(radio as HTMLInputElement).checked)).toBe(true);
    expect(keepActiveRadios.every((radio) => (radio as HTMLInputElement).checked)).toBe(true);
    expect(await screen.findByText("2/2")).toBeTruthy();

    expect(screen.getByRole("group", {
      name: "Set history choices for all countries",
    })).toBeTruthy();
    expect(screen.getByRole("button", {
      name: "Keep Active history for all",
    }).getAttribute("aria-pressed")).toBe("true");
    expect(screen.getByRole("button", {
      name: "High risk: replace history for all countries",
    }).getAttribute("aria-pressed")).toBe("false");

    const resolveButton = screen.getByRole("button", {
      name: "Keep Active history and generate Candidate",
    });
    expect((resolveButton as HTMLButtonElement).disabled).toBe(false);
    fireEvent.click(resolveButton);

    const dialog = await screen.findByRole("dialog", {
      name: "Generate the full Candidate?",
    });
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).not.toHaveBeenCalled();
    expect(dialog.textContent).toContain("Keep Active history2 countries");
    expect(dialog.textContent).toContain("Replace history from upload0 countries");
    expect(within(dialog).getByText("Keep Active history for this entire batch")).toBeTruthy();
    expect(dialog.textContent).toContain("Existing history will not be overwritten");
    expect(within(dialog).queryByText("Replace supplied months without adding to Active")).toBeNull();

    fireEvent.click(within(dialog).getByRole("button", {
      name: "Generate Candidate",
    }));

    await waitFor(() => {
      expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).toHaveBeenCalledWith(
        "jato-review-1",
        [
          { country: "捷克", decision: "keep_active" },
          { country: "丹麦", decision: "keep_active" },
        ],
      );
    });
    expect(api.approveJatoMonthlyUpdateReview).not.toHaveBeenCalled();
  });

  it("blocks candidate generation and surfaces non-resolvable Review feedback beside the action", async () => {
    const review = makeReviewBundle();
    review.reviewFindings = [makeBlockerFinding()];
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({ item: review });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));

    const lockedButton = await screen.findByRole("button", {
      name: "Resolve review blockers before creating Candidate",
    }) as HTMLButtonElement;
    expect(lockedButton.disabled).toBe(true);
    expect(lockedButton.getAttribute("aria-describedby"))
      .toBe("historical-reclassification-blockers");
    const blockerAlert = screen.getByRole("alert");
    expect(within(blockerAlert).getByText(/History choices cannot resolve the current review blockers/))
      .toBeTruthy();
    expect(within(blockerAlert).getByText("Rule SC004 · Target Austria")).toBeTruthy();
    expect(within(blockerAlert).getByText(/奥地利存在 5,987 行重复配置/)).toBeTruthy();

    fireEvent.click(lockedButton);
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).not.toHaveBeenCalled();
  });

  it("keeps SC011 historical_sales_changed eligible for keep_active or use_latest resolution", async () => {
    const review = makeReviewBundle();
    review.historicalReclassificationReport.countries[0] = {
      ...review.historicalReclassificationReport.countries[0],
      monthlyTotalsStable: false,
    };
    review.reviewFindings = [makeBlockerFinding({
      target: "捷克",
      ruleId: "SC011",
      message: "目标国家 candidate 改写了 active 已有历史销量。",
      metrics: {
        reason: "historical_sales_changed",
        countryMismatchCount: 27,
      },
      sourceFeedback: "请确认使用最新 washed 历史，或保留 active 历史。",
    })];
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({ item: review });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));

    expect(screen.queryByText(/History choices cannot resolve the current review blockers/)).toBeNull();
    const useLatestRadios = await screen.findAllByRole("radio", {
      name: /Replace history with this upload/,
    });
    fireEvent.click(useLatestRadios[0]);
    const resolveButton = screen.getByRole("button", {
      name: "Apply choices and generate Candidate",
    }) as HTMLButtonElement;
    expect(resolveButton.disabled).toBe(false);
    fireEvent.click(resolveButton);

    const dialog = await screen.findByRole("dialog", {
      name: "Generate the full Candidate?",
    });
    expect(dialog.textContent).toContain("Czechia");
    expect(dialog.textContent).toContain("Replace history with this upload");
    expect(within(dialog).getByText("Replace supplied months without adding to Active")).toBeTruthy();
    fireEvent.click(within(dialog).getByRole("button", {
      name: "Generate Candidate",
    }));

    await waitFor(() => {
      expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).toHaveBeenCalledWith(
        "jato-review-1",
        [
          { country: "捷克", decision: "use_latest" },
          { country: "丹麦", decision: "keep_active" },
        ],
      );
    });
  });

  it("honors top-level blockerType precedence and locks non-sales SC011 blockers", async () => {
    const review = makeReviewBundle();
    review.historicalReclassificationReport.countries[0] = {
      ...review.historicalReclassificationReport.countries[0],
      monthlyTotalsStable: false,
    };
    review.reviewFindings = [makeBlockerFinding({
      target: "捷克",
      ruleId: "SC011",
      blockerType: "historical_configuration_changed",
      message: "目标国家历史配置变化无法由销量历史选择消解。",
      metrics: {
        blockerType: "historical_sales_changed",
        reason: "historical_sales_changed",
        countryMismatchCount: 27,
      },
      sourceFeedback: "请先核对捷克历史配置变化后重新导出。",
    })];
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({ item: review });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));

    const lockedButton = await screen.findByRole("button", {
      name: "Resolve review blockers before creating Candidate",
    }) as HTMLButtonElement;
    expect(lockedButton.disabled).toBe(true);
    const blockerAlert = screen.getByRole("alert");
    expect(within(blockerAlert).getByText("Rule SC011 · Target Czechia")).toBeTruthy();
    expect(within(blockerAlert).getByText(/请先核对捷克历史配置变化后重新导出/))
      .toBeTruthy();
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).not.toHaveBeenCalled();
  });

  it("toggles every country between bulk use_latest and bulk keep_active", async () => {
    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });

    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));
    const keepAllButton = await screen.findByRole("button", {
      name: "Keep Active history for all",
    });
    const useLatestAllButton = screen.getByRole("button", {
      name: "High risk: replace history for all countries",
    });
    const useLatestRadios = screen.getAllByRole("radio", {
      name: /Replace history with this upload/,
    });
    const keepActiveRadios = screen.getAllByRole("radio", {
      name: /Keep Active history/,
    });

    expect(keepAllButton.getAttribute("aria-pressed")).toBe("true");
    expect(useLatestAllButton.getAttribute("aria-pressed")).toBe("false");

    fireEvent.click(useLatestAllButton);
    expect(keepAllButton.getAttribute("aria-pressed")).toBe("false");
    expect(useLatestAllButton.getAttribute("aria-pressed")).toBe("true");
    expect(useLatestRadios.every((radio) => (radio as HTMLInputElement).checked)).toBe(true);
    expect(keepActiveRadios.every((radio) => !(radio as HTMLInputElement).checked)).toBe(true);

    fireEvent.click(keepAllButton);
    expect(keepAllButton.getAttribute("aria-pressed")).toBe("true");
    expect(useLatestAllButton.getAttribute("aria-pressed")).toBe("false");
    expect(useLatestRadios.every((radio) => !(radio as HTMLInputElement).checked)).toBe(true);
    expect(keepActiveRadios.every((radio) => (radio as HTMLInputElement).checked)).toBe(true);

    fireEvent.click(useLatestAllButton);
    fireEvent.click(screen.getByRole("button", {
      name: "Apply choices and generate Candidate",
    }));

    const dialog = await screen.findByRole("dialog", {
      name: "Generate the full Candidate?",
    });
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).not.toHaveBeenCalled();
    expect(dialog.textContent).toContain("Keep Active history0 countries");
    expect(dialog.textContent).toContain("Replace history from upload2 countries");
    expect(dialog.textContent).toContain("Czechia");
    expect(dialog.textContent).toContain("Denmark");
    expect(dialog.textContent?.match(/Through 2026-03, replace 39 historical months/g)).toHaveLength(2);
    fireEvent.click(within(dialog).getByRole("button", {
      name: "Generate Candidate",
    }));

    await waitFor(() => {
      expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).toHaveBeenCalledWith(
        "jato-review-1",
        [
          { country: "捷克", decision: "use_latest" },
          { country: "丹麦", decision: "use_latest" },
        ],
      );
    });
  });

  it("locks bulk and individual choices while the candidate rebuild request is pending", async () => {
    let completeResolution!: (value: { item: JatoMonthlyUpdateJob }) => void;
    vi.mocked(api.resolveJatoMonthlyUpdateHistoricalReclassification).mockReturnValue(
      new Promise((resolve) => {
        completeResolution = resolve;
      }),
    );

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));
    fireEvent.click(await screen.findByRole("button", {
      name: "Keep Active history and generate Candidate",
    }));
    const dialog = await screen.findByRole("dialog", {
      name: "Generate the full Candidate?",
    });
    const confirmButton = within(dialog).getByRole("button", {
      name: "Generate Candidate",
    });
    fireEvent.click(confirmButton);
    fireEvent.click(confirmButton);

    await waitFor(() => {
      expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).toHaveBeenCalledTimes(1);
      expect((screen.getByRole("button", {
        name: "Keep Active history for all",
      }) as HTMLButtonElement).disabled).toBe(true);
    });
    expect((screen.getByRole("button", {
      name: "High risk: replace history for all countries",
    }) as HTMLButtonElement).disabled).toBe(true);
    expect(screen.getAllByRole("radio").every(
      (radio) => radio.matches(":disabled")
    )).toBe(true);
    expect((within(dialog).getByRole("button", {
      name: "Generating Candidate…",
    }) as HTMLButtonElement).disabled).toBe(true);

    await act(async () => {
      completeResolution({
        item: makeJob({
          status: "queued",
          phase: "historical_reclassification_resolution",
        }),
      });
    });
  });

  it("restores the safe default after closing and reopening Review", async () => {
    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));
    fireEvent.click(await screen.findByRole("button", {
      name: "High risk: replace history for all countries",
    }));
    expect(screen.getAllByRole("radio", {
      name: /Replace history with this upload/,
    }).every((radio) => (radio as HTMLInputElement).checked)).toBe(true);

    fireEvent.click(screen.getByRole("button", { name: "Hide review" }));
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));

    await waitFor(() => {
      expect(screen.getAllByRole("radio", {
        name: /Keep Active history/,
      }).every((radio) => (radio as HTMLInputElement).checked)).toBe(true);
    });
    expect(screen.getByRole("button", {
      name: "Keep Active history for all",
    }).getAttribute("aria-pressed")).toBe("true");
  });

  it("unlocks standard approval and publish after a partial job becomes full_smart_merge", async () => {
    const fullSmartMergeJob = makeJob({
      jobType: "partial_country",
      artifacts: {
        ...makeArtifacts("full_smart_merge"),
        rawCompareReportPath: null,
        reviewBundlePath: "04_Processed_data/reviews/jato-review-1/review_bundle.json",
      },
    });
    const approvedJob = makeJob({
      jobType: "partial_country",
      artifacts: {
        ...makeArtifacts("full_smart_merge"),
        rawCompareReportPath: null,
        reviewBundlePath: "04_Processed_data/reviews/jato-review-1/review_bundle.json",
      },
      reviewApproval: {
        decision: "approved",
        reviewedAt: "2026-07-20T09:10:00+00:00",
        reviewedBy: "admin",
        candidateFingerprint: "candidate-sha",
      },
    });
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({
      rows: 1,
      items: [fullSmartMergeJob],
    });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockResolvedValue({ item: fullSmartMergeJob });
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({
      item: makeReviewBundle("resolved"),
    });
    vi.mocked(api.approveJatoMonthlyUpdateReview).mockResolvedValue({ item: approvedJob });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));

    expect(screen.queryByRole("button", { name: "Approve Review" })).toBeNull();
    expect(await screen.findByText("2/2")).toBeTruthy();
    expect(screen.getByText(/Choice applied: Candidate uses the uploaded/)).toBeTruthy();
    expect(screen.getByText(/Candidate verified: Active history retained/)).toBeTruthy();
    expect(screen.queryByRole("button", { name: /Apply choices and generate Candidate/ })).toBeNull();
    const publishButton = screen.getByRole("button", { name: "Publish Candidate" });
    expect((publishButton as HTMLButtonElement).disabled).toBe(false);
    expect(screen.queryByText(/A partial-country Candidate/)).toBeNull();

    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({
      rows: 1,
      items: [approvedJob],
    });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockResolvedValue({ item: approvedJob });
    vi.mocked(api.publishJatoMonthlyUpdateJob).mockResolvedValue({ item: approvedJob });
    fireEvent.click(publishButton);

    const approvalDialog = await screen.findByRole("dialog", {
      name: "Publish Candidate?",
    });
    expect(api.approveJatoMonthlyUpdateReview).not.toHaveBeenCalled();
    expect(approvalDialog.textContent).toContain("This will change Active data");
    fireEvent.click(within(approvalDialog).getByRole("button", {
      name: "Confirm publication",
    }));

    await waitFor(() => {
      expect(api.publishJatoMonthlyUpdateJob).toHaveBeenCalledWith("jato-review-1", {
        expectedCandidateFingerprint: "candidate-sha", acceptedWarningRules: [],
      });
    });
    expect(api.approveJatoMonthlyUpdateReview).not.toHaveBeenCalled();
    const publishAfterApproval = await screen.findByRole("button", {
      name: "Publish Candidate",
    });
    expect((publishAfterApproval as HTMLButtonElement).disabled).toBe(false);
  });

  it("keeps unstable use_latest visibly high-risk after the candidate rebuild", async () => {
    const fullSmartMergeJob = makeJob({
      artifacts: {
        ...makeArtifacts("full_smart_merge"),
        reviewBundlePath: "04_Processed_data/reviews/jato-review-1/review_bundle.json",
      },
    });
    const resolvedReview = makeReviewBundle("resolved");
    resolvedReview.historicalReclassificationReport.countries[0] = {
      ...resolvedReview.historicalReclassificationReport.countries[0],
      monthlyTotalsStable: false,
      decision: "use_latest",
    };
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({
      rows: 1,
      items: [fullSmartMergeJob],
    });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockResolvedValue({
      item: fullSmartMergeJob,
    });
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({
      item: resolvedReview,
    });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));

    const warning = await screen.findByText(/High-risk choice applied/);
    expect(warning.className).toContain("alert-danger");
    expect(warning.textContent).toContain("Past dashboards, year-over-year comparisons and shares will change");
    expect(screen.getByRole("button", { name: "Publish Candidate" })).toBeTruthy();
    expect(screen.queryByRole("group", {
      name: "Set history choices for all countries",
    })).toBeNull();
    expect(screen.queryByRole("button", { name: "Keep Active history for all" })).toBeNull();
    expect(screen.queryByRole("button", {
      name: "High risk: replace history for all countries",
    })).toBeNull();
  });

  it("returns to the country choices without rebuilding when confirmation is cancelled", async () => {
    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));
    const useLatestRadios = await screen.findAllByRole("radio", {
      name: /Replace history with this upload/,
    });
    fireEvent.click(useLatestRadios[0]);
    fireEvent.click(useLatestRadios[1]);
    fireEvent.click(screen.getByRole("button", {
      name: "Apply choices and generate Candidate",
    }));

    const dialog = await screen.findByRole("dialog", {
      name: "Generate the full Candidate?",
    });
    fireEvent.click(within(dialog).getByRole("button", { name: "Edit choices" }));

    await waitFor(() => {
      expect(screen.queryByRole("dialog", {
        name: "Generate the full Candidate?",
      })).toBeNull();
    });
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).not.toHaveBeenCalled();
    expect(screen.getAllByRole("radio", {
      name: /Replace history with this upload/,
    }).every((radio) => (radio as HTMLInputElement).checked)).toBe(true);
  });

  it("keeps structured API failure feedback inside the confirmation dialog", async () => {
    vi.mocked(api.resolveJatoMonthlyUpdateHistoricalReclassification).mockRejectedValue(
      new Error(
        "409 {\"blockerType\":\"historical_configuration_changed\",\"message\":\"历史分类变化\",\"ruleId\":\"SC011\",\"target\":\"丹麦\",\"suggestedAction\":\"联系洗数人员\",\"sourceFeedback\":\"丹麦字段需修正\"}"
      ),
    );
    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));
    fireEvent.click(await screen.findByRole("button", {
      name: "Keep Active history and generate Candidate",
    }));
    const dialog = await screen.findByRole("dialog", {
      name: "Generate the full Candidate?",
    });
    const confirmButton = within(dialog).getByRole("button", {
      name: "Generate Candidate",
    }) as HTMLButtonElement;
    fireEvent.click(confirmButton);

    const alert = await within(dialog).findByRole("alert");
    expect(within(alert).getByText("A data check blocked this action")).toBeTruthy();
    expect(within(alert).getByText("历史分类变化")).toBeTruthy();
    expect(within(alert).getByText("HTTP status")).toBeTruthy();
    expect(within(alert).getByText("409")).toBeTruthy();
    expect(within(alert).getByText("Gate type")).toBeTruthy();
    expect(within(alert).getByText("historical_configuration_changed")).toBeTruthy();
    expect(within(alert).getByText("Rule")).toBeTruthy();
    expect(within(alert).getByText("SC011")).toBeTruthy();
    expect(within(alert).getByText("Target")).toBeTruthy();
    expect(within(alert).getByText("丹麦")).toBeTruthy();
    expect(within(alert).getByText("Suggested action")).toBeTruthy();
    expect(within(alert).getByText("联系洗数人员")).toBeTruthy();
    expect(within(alert).getByText("For data preparation")).toBeTruthy();
    expect(within(alert).getByText("丹麦字段需修正")).toBeTruthy();
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("dialog", {
      name: "Generate the full Candidate?",
    })).toBeTruthy();
    await waitFor(() => {
      expect(confirmButton.disabled).toBe(false);
    });
  });

  it("replaces a gateway HTML failure page with safe retry guidance", async () => {
    vi.mocked(api.resolveJatoMonthlyUpdateHistoricalReclassification).mockRejectedValue(
      new Error(
        "502 <html><head><title>502 Bad Gateway</title></head><body><h1>502 Bad Gateway</h1></body></html>"
      ),
    );
    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));
    fireEvent.click(await screen.findByRole("button", {
      name: "Keep Active history and generate Candidate",
    }));
    const dialog = await screen.findByRole("dialog", {
      name: "Generate the full Candidate?",
    });
    fireEvent.click(within(dialog).getByRole("button", {
      name: "Generate Candidate",
    }));

    const alert = await within(dialog).findByRole("alert");
    expect(alert.textContent).toContain("The service could not complete this action");
    expect(alert.textContent).toContain("HTTP status");
    expect(alert.textContent).toContain("502");
    expect(alert.textContent).toContain("The gateway returned no details");
    expect(alert.textContent).toContain("before resubmitting");
    expect(alert.textContent).toContain("Resubmission is locked");
    expect(alert.textContent).not.toContain("<html>");
    expect((within(dialog).getByRole("button", {
      name: "Generate Candidate",
    }) as HTMLButtonElement).disabled).toBe(true);
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).toHaveBeenCalledTimes(1);
  });

  it("fails closed when no common keep_active default strategy is available", async () => {
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({
      item: {
        ...makeReviewBundle(),
        historicalReclassificationReport: {
          status: "decision_required",
          countries: [
            {
              ...makeCountryReport("捷克", 5217, null, ["use_latest"]),
              defaultDecision: null,
            },
            {
              ...makeCountryReport("丹麦", 1101, null, ["keep_active"]),
              defaultDecision: "keep_active",
            },
          ],
          resolutionValidation: [],
        },
      },
    });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));

    expect(await screen.findByText(/keep_active is unavailable for/)).toBeTruthy();
    expect(screen.getByText(/Czechia. Fix the decision contract/)).toBeTruthy();
    const keepAllButton = screen.getByRole("button", {
      name: "Keep Active history for all",
    }) as HTMLButtonElement;
    const useLatestAllButton = screen.getByRole("button", {
      name: "High risk: replace history for all countries",
    }) as HTMLButtonElement;
    expect(keepAllButton.disabled).toBe(true);
    expect(useLatestAllButton.disabled).toBe(true);
    expect(keepAllButton.getAttribute("aria-pressed")).toBe("false");
    expect(useLatestAllButton.getAttribute("aria-pressed")).toBe("false");

    const useLatestRadio = screen.getByRole("radio", {
      name: /Replace history with this upload/,
    }) as HTMLInputElement;
    const keepActiveRadio = screen.getByRole("radio", {
      name: /Keep Active history/,
    }) as HTMLInputElement;
    expect(useLatestRadio.checked).toBe(false);
    expect(keepActiveRadio.checked).toBe(true);
    const lockedButton = screen.getByRole("button", { name: "Choices still needed: 1 country" });
    expect((lockedButton as HTMLButtonElement).disabled).toBe(true);
    expect(api.resolveJatoMonthlyUpdateHistoricalReclassification).not.toHaveBeenCalled();
  });

  it("keeps approval locked when resolved keep_active verification is missing", async () => {
    const fullSmartMergeJob = makeJob({
      jobType: "partial_country",
      artifacts: {
        ...makeArtifacts("full_smart_merge"),
        rawCompareReportPath: null,
        reviewBundlePath: "04_Processed_data/reviews/jato-review-1/review_bundle.json",
      },
    });
    const unresolvedVerification = makeReviewBundle("resolved");
    unresolvedVerification.historicalReclassificationReport.resolutionValidation = [];
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({
      rows: 1,
      items: [fullSmartMergeJob],
    });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockResolvedValue({ item: fullSmartMergeJob });
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({
      item: unresolvedVerification,
    });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));

    expect(await screen.findAllByText(/final verification is missing or failed/)).toHaveLength(1);
    expect((screen.getByRole("button", { name: "Publish Candidate" }) as HTMLButtonElement).disabled)
      .toBe(true);
    expect(screen.getByText(/Approval is blocked/)).toBeTruthy();
  });

  it("keeps a legacy partial job fail-closed when candidateScope is missing", async () => {
    const legacyPartialJob = makeJob({
      jobType: "partial_country",
      artifacts: {
        ...makeArtifacts(""),
        candidateScope: null,
      },
    });
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({
      rows: 1,
      items: [legacyPartialJob],
    });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockResolvedValue({ item: legacyPartialJob });
    vi.mocked(api.getJatoMonthlyUpdateReview).mockResolvedValue({
      item: makeReviewBundle("resolved"),
    });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", { name: "Review Candidate" }));

    expect(await screen.findByText(/A partial-country Candidate/)).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Approve Review" })).toBeNull();
    expect(screen.queryByRole("button", { name: /Publish/ })).toBeNull();
  });
});
