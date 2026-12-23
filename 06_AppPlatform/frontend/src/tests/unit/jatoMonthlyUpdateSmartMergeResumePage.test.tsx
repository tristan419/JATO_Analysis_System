// @vitest-environment jsdom

import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { api } from "../../api/client";
import { JatoMonthlyUpdatePage } from "../../pages/JatoMonthlyUpdatePage";
import type {
  JatoMonthlyUpdateJob,
  JatoMonthlyUpdateMaintenanceStatus,
  JatoMonthlyUpdateSmartMergeRecovery,
} from "../../types";

vi.mock("../../api/client", () => ({
  api: {
    listJatoMonthlyUpdateJobs: vi.fn(),
    getJatoMonthlyUpdateJob: vi.fn(),
    getJatoMonthlyUpdateMaintenanceStatus: vi.fn(),
    resumeJatoMonthlyUpdateSmartMerge: vi.fn(),
    retryFailedJatoMonthlyUpdateJob: vi.fn(),
  },
}));

const requestId = "5ebd4dba-09cb-4dfa-8bcc-d6d465caad0e";
const sourceCandidateFingerprint = "a".repeat(64);
const activeBaseFingerprint = "b".repeat(64);
const reportFingerprint = "c".repeat(64);
const resolutionFingerprint = "d".repeat(64);
const smartMergeRecovery: JatoMonthlyUpdateSmartMergeRecovery = {
  canResume: true,
  sourceCandidateFingerprint,
  activeBaseFingerprint,
  reportFingerprint,
  resolutionFingerprint,
};

function makeJob(overrides: Partial<JatoMonthlyUpdateJob> = {}): JatoMonthlyUpdateJob {
  return {
    jobId: "jato-update-171a8b20",
    month: "2026-06",
    batchId: "2026-06-r1",
    jobType: "partial_country",
    countryScope: ["丹麦", "德国"],
    status: "failed",
    phase: "smart_merge_failed",
    triggeredBy: "admin",
    createdAt: "2026-07-21T15:00:00+00:00",
    updatedAt: "2026-07-21T15:29:38+00:00",
    startedAt: "2026-07-21T15:01:00+00:00",
    finishedAt: "2026-07-21T15:29:38+00:00",
    error: "读取 Smart Merge active（德国）的德国分区失败。",
    activeBaseFingerprint,
    upload: {
      originalFilename: "jato-202606-16-countries.xlsx",
      storedPath: "04_Processed_data/ops/jato-update-171a8b20/uploads/jato.xlsx",
    },
    plan: null,
    artifacts: {
      candidateScope: "target_country_partitions_only",
    },
    summaries: null,
    smartMergeRecovery,
    ...overrides,
  };
}

function makeMaintenanceStatus(): JatoMonthlyUpdateMaintenanceStatus {
  return {
    checkedAt: "2026-07-21T15:30:00+00:00",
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

describe("JATO Smart Merge safe resume interaction", () => {
  const failedJob = makeJob();

  beforeEach(() => {
    vi.resetAllMocks();
    vi.stubGlobal("crypto", {
      randomUUID: vi.fn(() => requestId),
    });
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({
      rows: 1,
      items: [failedJob],
    });
    vi.mocked(api.getJatoMonthlyUpdateMaintenanceStatus).mockResolvedValue({
      item: makeMaintenanceStatus(),
    });
  });

  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("submits once and only reads job state after an ambiguous response", async () => {
    let submittedRequestId: string | null = null;
    const acceptedJob = makeJob({
      smartMergeRecovery: {
        ...smartMergeRecovery,
        canResume: false,
      },
      pendingOperation: {
        operationId: "jato-smart_merge_resume-1",
        type: "smart_merge_resume",
        status: "running",
        phase: "smart_merging",
        requestId,
        requestedAt: "2026-07-22T00:00:00+00:00",
        requestedBy: "admin",
        startedAt: "2026-07-22T00:00:01+00:00",
        finishedAt: null,
        error: null,
        failureDigest: null,
        expectedSourceCandidateFingerprint: sourceCandidateFingerprint,
        expectedActiveFingerprint: activeBaseFingerprint,
        expectedReportFingerprint: reportFingerprint,
        expectedResolutionFingerprint: resolutionFingerprint,
      },
    });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockImplementation(async () => ({
      item: submittedRequestId ? acceptedJob : failedJob,
    }));
    vi.mocked(api.resumeJatoMonthlyUpdateSmartMerge).mockImplementation(
      async (_jobId, payload) => {
        submittedRequestId = payload.requestId;
        throw new Error("502 Bad Gateway");
      },
    );

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });

    const resumeButton = await screen.findByRole("button", {
      name: "Resume Smart Merge only",
    });
    expect(screen.queryByRole("button", { name: "Retry Failed Job" })).toBeNull();
    fireEvent.click(resumeButton);

    const dialog = await screen.findByRole("dialog", {
      name: "Resume Smart Merge?",
    });
    expect(api.resumeJatoMonthlyUpdateSmartMerge).not.toHaveBeenCalled();
    expect(dialog.textContent).toContain("Only Smart Merge will resume");
    expect(dialog.textContent).toContain("No new upload");
    expect(dialog.textContent).toContain("ETL run");
    expect(dialog.textContent).toContain("Active changes");
    const confirmButton = screen.getByRole("button", {
      name: "Resume safely",
    });
    fireEvent.click(confirmButton);
    fireEvent.click(confirmButton);

    await waitFor(() => {
      expect(api.resumeJatoMonthlyUpdateSmartMerge).toHaveBeenCalledTimes(1);
      expect(screen.getByText(/Status will update without resubmitting/)).toBeTruthy();
    });
    expect(api.resumeJatoMonthlyUpdateSmartMerge).toHaveBeenCalledWith(
      failedJob.jobId,
      {
        requestId,
        expectedSourceCandidateFingerprint: sourceCandidateFingerprint,
        expectedActiveFingerprint: activeBaseFingerprint,
        expectedReportFingerprint: reportFingerprint,
        expectedResolutionFingerprint: resolutionFingerprint,
      },
    );
    expect(api.retryFailedJatoMonthlyUpdateJob).not.toHaveBeenCalled();
    expect(api.getJatoMonthlyUpdateJob).toHaveBeenCalledTimes(2);
    expect(screen.getByText(/Safe Smart Merge resume · running/)).toBeTruthy();
  });

  it("does not retry when both the resume response and the status readback fail", async () => {
    vi.mocked(api.getJatoMonthlyUpdateJob)
      .mockResolvedValueOnce({ item: failedJob })
      .mockRejectedValueOnce(new Error("status readback unavailable"));
    vi.mocked(api.resumeJatoMonthlyUpdateSmartMerge)
      .mockRejectedValue(new Error("502 Bad Gateway"));

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    fireEvent.click(await screen.findByRole("button", {
      name: "Resume Smart Merge only",
    }));
    const dialog = await screen.findByRole("dialog", {
      name: "Resume Smart Merge?",
    });
    const confirmButton = within(dialog).getByRole("button", {
      name: "Resume safely",
    });
    fireEvent.click(confirmButton);
    fireEvent.click(confirmButton);

    const alert = await within(dialog).findByRole("alert");
    expect(alert.textContent).toContain("Bad Gateway");
    expect(alert.textContent).toContain("HTTP status");
    expect(alert.textContent).toContain("502");
    expect(alert.textContent).toContain("Could not read the status");
    expect(alert.textContent).toContain("No automatic retry was made");
    expect(alert.textContent).toContain("Refresh the job to verify");
    expect(alert.textContent).toContain("Resubmission is locked");
    expect((within(dialog).getByRole("button", {
      name: "Resume safely",
    }) as HTMLButtonElement).disabled).toBe(true);
    expect(api.resumeJatoMonthlyUpdateSmartMerge).toHaveBeenCalledTimes(1);
    expect(api.getJatoMonthlyUpdateJob).toHaveBeenCalledTimes(2);
    expect(api.retryFailedJatoMonthlyUpdateJob).not.toHaveBeenCalled();
  });

  it("keeps the dedicated action visible but locked when recovery seals fail", async () => {
    const blockedJob = makeJob({
      smartMergeRecovery: {
        ...smartMergeRecovery,
        canResume: false,
      },
    });
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({
      rows: 1,
      items: [blockedJob],
    });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockResolvedValue({ item: blockedJob });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });

    const resumeButton = await screen.findByRole("button", {
      name: "Resume Smart Merge only",
    }) as HTMLButtonElement;
    expect(resumeButton.disabled).toBe(true);
    expect(screen.queryByRole("button", { name: "Retry Failed Job" })).toBeNull();
  });
});
