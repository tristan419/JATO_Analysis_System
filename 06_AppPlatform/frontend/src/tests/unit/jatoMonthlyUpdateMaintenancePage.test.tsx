// @vitest-environment jsdom

import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { api } from "../../api/client";
import JatoMonthlyUpdateRoute, { JatoMonthlyUpdatePage } from "../../pages/JatoMonthlyUpdatePage";
import type {
  JatoMonthlyUpdateBaselinePromotionResult,
  JatoMonthlyUpdateJob,
  JatoMonthlyUpdateMaintenanceStatus,
  JatoMonthlyUpdateActivityRecheck,
} from "../../types";

const { session, request } = vi.hoisted(() => ({
  session: { role: "admin", candidate: false },
  request: vi.fn(),
}));
vi.mock("../../contexts/AuthContext", () => ({ useAuth: () => ({ user: session }) }));
vi.mock("../../api/core", () => ({ request }));
vi.mock("../../utils/candidateRuntime", () => ({ isCandidatePreviewOrigin: () => session.candidate }));
vi.mock("../../api/client", () => ({
  api: {
    listJatoMonthlyUpdateJobs: vi.fn(),
    getJatoMonthlyUpdateJob: vi.fn(),
    getJatoMonthlyUpdateMaintenanceStatus: vi.fn(),
    promoteCurrentActiveToJatoBaseline: vi.fn(),
    runJatoMonthlyUpdateCleanup: vi.fn(),
    createJatoMonthlyUpdateJob: vi.fn(),
    abandonJatoMonthlyUpdateUpload: vi.fn(),
    recheckJatoMonthlyUpdateActivity: vi.fn(),
    recheckJatoMonthlyUpdateJob: vi.fn(),
    retryJatoMonthlyUpdateUploadDigest: vi.fn(),
  },
}));

function makePromotion(
  overrides: Partial<JatoMonthlyUpdateBaselinePromotionResult> = {}
): JatoMonthlyUpdateBaselinePromotionResult {
  return {
    operationId: "jato-baseline-123",
    status: "queued",
    requestedAt: "2026-07-20T09:00:00+00:00",
    requestedBy: "admin",
    startedAt: null,
    finishedAt: null,
    error: null,
    failureDigest: null,
    sourceActiveFingerprint: "active-sha",
    promotedAt: null,
    triggeredBy: null,
    sourceParquetPath: null,
    baselinePath: null,
    detectedLatestMonth: null,
    countryCount: 0,
    rowCount: 0,
    archivedBaselineCount: 0,
    archivedBaselines: [],
    ...overrides,
  };
}

function makeMaintenanceStatus(
  promotion: JatoMonthlyUpdateBaselinePromotionResult | null
): JatoMonthlyUpdateMaintenanceStatus {
  return {
    checkedAt: "2026-07-20T09:00:00+00:00",
    activeBaselinePath: "01_RAW_DATA/baseline/JATO-2026.5.xlsx",
    activeBaselineSource: "active",
    latestPatchBatch: "2026-06-r1",
    jobCount: 18,
    uploadSessionCount: 0,
    baselinePromotion: promotion,
    trackedStorageBytes: 4096,
    storageMetrics: [],
  };
}

function makeActivity(overrides: Partial<JatoMonthlyUpdateActivityRecheck> = {}): JatoMonthlyUpdateActivityRecheck {
  return {
    checkedAt: "2026-11-30T09:00:00Z", checkedBy: "admin", busy: false,
    busyJobs: [], busyUploads: [], baselineStatus: "", repairedUploads: [],
    uploads: [], message: null, ...overrides,
  };
}

function makeJob(jobId: string): JatoMonthlyUpdateJob {
  return {
    jobId, month: "2026-10", status: "success", phase: "completed", triggeredBy: "admin",
    createdAt: "2026-11-30T00:00:00Z", updatedAt: "2026-11-30T00:00:00Z", startedAt: null,
    finishedAt: null, error: null, upload: { originalFilename: `${jobId}.xlsx`, storedPath: `uploads/${jobId}` },
    plan: null, artifacts: null, summaries: null,
  };
}

function deferred<T>(): { promise: Promise<T>; resolve: (value: T) => void; reject: (reason: Error) => void } {
  let resolve!: (value: T) => void;
  let reject!: (reason: Error) => void;
  const promise = new Promise<T>((done, fail) => { resolve = done; reject = fail; });
  return { promise, resolve, reject };
}

describe("JATO monthly data scope", () => {
  function open(scope = ""): void {
    render(<MemoryRouter initialEntries={["/data/jato-monthly-update" + scope]}>
      <Routes>
        <Route path="/data/jato-monthly-update" element={<JatoMonthlyUpdateRoute />} />
        <Route path="/market/swiss-regions" element={<p>SwissDeck</p>} />
      </Routes>
    </MemoryRouter>);
  }
  beforeEach(() => {
    vi.resetAllMocks();
    session.role = "admin";
    session.candidate = false;
  });
  afterEach(cleanup);

  it("defaults same-month countries to Skip and permits explicit Overwrite", async () => {
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({ rows: 0, items: [] });
    vi.mocked(api.getJatoMonthlyUpdateMaintenanceStatus).mockResolvedValue({ item: makeMaintenanceStatus(null) });
    const chosen = vi.fn();
    vi.mocked(api.createJatoMonthlyUpdateJob).mockImplementation(async (file, onProgress, choose) => {
      expect(file.name).toBe("2 workbooks.jato-batch");
      onProgress?.({ stage: "choosing", uploadId: "upload", uploadedBytes: 8, totalBytes: 8, uploadedChunks: 1, totalChunks: 1, chunkSize: 8 });
      chosen(await choose?.({
        countries: ["CH", "DK", "NO"], activeLatestMonths: { CH: "2026-09", DK: "2026-10", NO: "2026-11" },
        countryLatestMonths: { CH: "2026-10", DK: "2026-10", NO: "2026-10" },
        countrySources: { CH: "a.xlsx", DK: "b.xlsx", NO: "b.xlsx" },
        advancedCountries: ["CH"], unchangedCountries: ["DK"], regressedCountries: ["NO"],
        sheetName: "Data Export", schemaVersion: 1, status: "ready", blockers: [], warnings: [],
        fileSha256: "abc", sizeBytes: 8, candidateScope: null, route: "partial_country",
        activeDatasetVersion: "v1", latestMonth: "2026-10", dataRowCount: 3,
      }));
      return new Promise<never>(() => {});
    });
    await act(async () => open());
    fireEvent.change(screen.getByLabelText("JATO Excel"), {
      target: { files: [new File(["rows"], "a.xlsx"), new File(["rows"], "b.xlsx")] },
    });
    fireEvent.click(screen.getByText("Upload and check countries"));
    expect(await screen.findByText("Start review (1)")).toBeTruthy();
    expect(screen.getByLabelText("Update NO").hasAttribute("disabled")).toBe(true);
    expect(screen.getByDisplayValue("New months only")).toBe(screen.getByLabelText("Update CH"));
    const sameMonth = screen.getByLabelText<HTMLSelectElement>("Update DK");
    expect(sameMonth.value).toBe("skip");
    expect(Array.from(sameMonth.options, option => option.text)).toEqual(["Skip", "Overwrite"]);
    fireEvent.click(screen.getByText("Skip all"));
    expect(screen.getByText("Start review (0)").hasAttribute("disabled")).toBe(true);
    fireEvent.change(sameMonth, { target: { value: "use_latest" } });
    expect(screen.getByText(/1 to overwrite/)).toBeTruthy();
    expect(chosen).not.toHaveBeenCalled();
    await act(async () => fireEvent.click(screen.getByText("Start review (1)")));
    expect(chosen).toHaveBeenCalledWith({ CH: "skip", DK: "use_latest", NO: "skip" });
  });

  it("uses a single dropzone and publishes the detected Swiss preview without re-uploading", async () => {
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({ rows: 0, items: [] });
    vi.mocked(api.getJatoMonthlyUpdateMaintenanceStatus).mockResolvedValue({ item: makeMaintenanceStatus(null) });
    vi.mocked(api.createJatoMonthlyUpdateJob).mockResolvedValue({
      swissPreview: { id: "review", filename: "national.xlsx", added: ["2026-12"], replaced: ["2026-11"] },
    });
    await act(async () => open("?scope=swiss-regions"));
    expect(api.listJatoMonthlyUpdateJobs).toHaveBeenCalledTimes(1);
    expect(document.querySelectorAll('input[type="file"]')).toHaveLength(1);
    expect(screen.queryByRole("group", { name: "Monthly data scope" })).toBeNull();
    const file = new File(["rows"], "national.xlsx");
    fireEvent.drop(screen.getByRole("button", { name: /Drop a JATO Excel/ }), { dataTransfer: { files: [file] } });
    fireEvent.click(screen.getByRole("button", { name: "Upload and check countries" }));
    await screen.findByText("New months: 2026-12");
    expect(screen.getByText("Months replaced in full: 2026-11")).toBeTruthy();
    expect(api.createJatoMonthlyUpdateJob).toHaveBeenCalledTimes(1);
    expect(api.createJatoMonthlyUpdateJob).toHaveBeenCalledWith(file, expect.any(Function), expect.any(Function));
    expect(request).not.toHaveBeenCalled();
    fireEvent.click(screen.getByText("Confirm publication"));
    await screen.findByText("SwissDeck");
    expect(request).toHaveBeenCalledTimes(1);
    expect(request.mock.calls[0][0]).toBe("/msrp/swiss-regions/publish");
    expect(request.mock.calls[0][1].body.get("preview_id")).toBe("review");
  });

  it("previews multiple national workbooks on Candidate without creating a monthly job", async () => {
    session.candidate = true;
    session.role = "editor";
    request.mockResolvedValueOnce({
      countries: ["CH", "DK"], activeLatestMonths: { CH: "2026-09", DK: "2026-10" },
      countryLatestMonths: { CH: "2026-10", DK: "2026-10" },
      countrySources: { CH: "ch.xlsx", DK: "dk.xlsx" }, advancedCountries: ["CH"], regressedCountries: [],
    });
    open();
    const input = screen.getByLabelText<HTMLInputElement>("JATO Excel");
    expect(input.multiple).toBe(true);
    fireEvent.change(input, { target: { files: [new File(["a"], "ch.xlsx"), new File(["b"], "dk.xlsx")] } });
    fireEvent.click(await screen.findByText("Preview selection (1)"));
    expect(screen.getByText("DK · 2026-10 · Skip")).toBeTruthy();
    fireEvent.click(screen.getByText("Edit selection"));
    fireEvent.change(screen.getByLabelText("Update DK"), { target: { value: "use_latest" } });
    fireEvent.click(screen.getByText("Preview selection (2)"));
    expect(screen.getByText("DK · 2026-10 · Overwrite")).toBeTruthy();
    expect(request.mock.calls[0][0]).toBe("/msrp/swiss-regions/preview");
    expect(request.mock.calls[0][1].body.get("scope")).toBe("national");
    expect(request.mock.calls[0][1].body.get("file").name).toBe("2 workbooks.jato-batch");
    expect(request).toHaveBeenCalledTimes(1);
    expect(api.createJatoMonthlyUpdateJob).not.toHaveBeenCalled();
    expect(api.listJatoMonthlyUpdateJobs).not.toHaveBeenCalled();
  });

  it("keeps national jobs locked on Candidate and publishes only the confirmed Swiss preview", async () => {
    session.candidate = true;
    request.mockResolvedValueOnce({ id: "old", filename: "ch.xlsx", added: [], replaced: ["2026-11"] })
      .mockResolvedValueOnce({ id: "review", filename: "ch.xlsx", added: ["2026-12"], replaced: [] })
      .mockResolvedValueOnce({ months: {} });
    open();
    fireEvent.click(screen.getByRole("link", { name: "Swiss cantons" }));
    const input = screen.getByLabelText("JATO Excel");
    const file = new File(["test"], "ch.xlsx");
    fireEvent.change(input, { target: { files: [file] } });
    await screen.findByText("Months replaced in full: 2026-11");
    expect(request.mock.calls[0][0]).toBe("/msrp/swiss-regions/preview");
    expect(request.mock.calls[0][1].body.get("file")).toBe(file);
    fireEvent.click(screen.getByText("Cancel"));
    expect(request).toHaveBeenCalledTimes(1);
    fireEvent.change(input, { target: { files: [file] } });
    await screen.findByText("New months: 2026-12");
    fireEvent.click(screen.getByText("Update Candidate"));
    await screen.findByText("SwissDeck");
    expect(request.mock.calls[2][0]).toBe("/msrp/swiss-regions/publish");
    expect(request.mock.calls[2][1].body.get("preview_id")).toBe("review");
    expect(api.listJatoMonthlyUpdateJobs).not.toHaveBeenCalled();
    expect(api.getJatoMonthlyUpdateMaintenanceStatus).not.toHaveBeenCalled();
    expect(api.createJatoMonthlyUpdateJob).not.toHaveBeenCalled();
  });

  it("never attempts a national job when the Candidate preview rejects a workbook", async () => {
    session.candidate = true;
    request.mockRejectedValueOnce(new Error("Data Export 缺少分州列"));
    open("?scope=swiss-regions");
    fireEvent.change(screen.getByLabelText("JATO Excel"), { target: { files: [new File(["rows"], "patch.xlsx")] } });
    await screen.findByText("Data Export 缺少分州列");
    expect(request).toHaveBeenCalledTimes(1);
    expect(request.mock.calls[0][0]).toBe("/msrp/swiss-regions/preview");
    expect(api.createJatoMonthlyUpdateJob).not.toHaveBeenCalled();
    expect(api.listJatoMonthlyUpdateJobs).not.toHaveBeenCalled();
    expect(screen.queryByText("Update Candidate")).toBeNull();
  });

  it("does not open either upload flow for a non-admin using the Swiss link", () => {
    session.role = "editor";
    open("?scope=swiss-regions");
    expect(screen.getByRole("alert").textContent).toContain("Only administrators");
    expect(screen.queryByLabelText("JATO Excel")).toBeNull();
    expect(api.listJatoMonthlyUpdateJobs).not.toHaveBeenCalled();
    expect(request).not.toHaveBeenCalled();
  });
});

describe("JATO web activity recheck", () => {
  beforeEach(() => {
    vi.resetAllMocks();
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({ rows: 0, items: [] });
    vi.mocked(api.getJatoMonthlyUpdateMaintenanceStatus).mockResolvedValue({ item: makeMaintenanceStatus(null) });
    vi.mocked(api.recheckJatoMonthlyUpdateActivity).mockResolvedValue({ item: makeActivity() });
  });
  afterEach(cleanup);

  it("rechecks only on click, reconciles exits, and does not wake maintenance", async () => {
    vi.mocked(api.recheckJatoMonthlyUpdateActivity).mockResolvedValue({ item: makeActivity({ repairedUploads: ["old-upload"] }) });
    await act(async () => { render(<JatoMonthlyUpdatePage />); });
    expect(api.recheckJatoMonthlyUpdateActivity).not.toHaveBeenCalled();
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Refresh status" })); });
    expect(screen.getByText("Idle")).toBeTruthy();
    expect(screen.getByText(/Finished uploads reconciled: 1/)).toBeTruthy();
    expect(api.getJatoMonthlyUpdateMaintenanceStatus).toHaveBeenCalledTimes(1);
    expect(api.abandonJatoMonthlyUpdateUpload).not.toHaveBeenCalled();
    expect(api.retryJatoMonthlyUpdateUploadDigest).not.toHaveBeenCalled();
  });

  it("never renders unknown or failed recheck as idle", async () => {
    vi.mocked(api.recheckJatoMonthlyUpdateActivity)
      .mockResolvedValueOnce({ item: makeActivity({ busy: null, message: "State cannot be verified" }) })
      .mockRejectedValueOnce(new Error("network failed"));
    await act(async () => { render(<JatoMonthlyUpdatePage />); });
    const refresh = screen.getByRole("button", { name: "Refresh status" });
    await act(async () => { fireEvent.click(refresh); });
    expect(screen.getByText("Unknown")).toBeTruthy();
    expect(screen.queryByText("Idle")).toBeNull();
    await act(async () => { fireEvent.click(refresh); });
    expect(screen.getByText("network failed")).toBeTruthy();
    expect(screen.queryByText("Idle")).toBeNull();
  });

  it("keeps an older selected job when polling the recent list", async () => {
    vi.useFakeTimers();
    const latest: JatoMonthlyUpdateJob = {
      jobId: "jato-update-latest", month: "2026-10", status: "success", phase: "completed",
      triggeredBy: "admin", createdAt: "2026-11-30T00:00:00Z", updatedAt: "2026-11-30T00:00:00Z", startedAt: null, finishedAt: null,
      error: null, upload: null, plan: null, artifacts: null, summaries: null,
    };
    const older: JatoMonthlyUpdateJob = { ...latest, jobId: "jato-update-older", status: "running" };
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({ rows: 1, items: [latest] });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockImplementation(async (id) => ({ item: id === older.jobId ? older : latest }));
    vi.mocked(api.recheckJatoMonthlyUpdateActivity).mockResolvedValue({ item: makeActivity({ busy: true, busyJobs: [older.jobId] }) });
    try {
      await act(async () => { render(<JatoMonthlyUpdatePage />); });
      await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Refresh status" })); });
      await act(async () => { fireEvent.click(screen.getByRole("button", { name: `${older.jobId} · View job` })); });
      const focus = screen.getByText("Current focus").parentElement;
      expect(focus?.textContent).toContain(older.jobId);
      await act(async () => { await vi.advanceTimersByTimeAsync(5500); });
      expect(focus?.textContent).toContain(older.jobId);
    } finally {
      cleanup();
      vi.useRealTimers();
    }
  });

  it.each([true, null])("does not offer retry when admission is %s", async (busy) => {
    vi.mocked(api.recheckJatoMonthlyUpdateActivity).mockResolvedValue({ item: makeActivity({ busy, uploads: [{
      uploadId: "blocked", filename: "Blocked.xlsx", status: "invalid", activity: "failed",
      updatedAt: null, elapsedSeconds: null, jobId: null, message: null, canAbandon: false, canRetry: false,
    }] }) });
    await act(async () => { render(<JatoMonthlyUpdatePage />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Refresh status" })); });
    expect(screen.queryByRole("button", { name: "Retry parsing" })).toBeNull();
  });

  it.each([false, true])("requires confirmation for upload action (retry=%s), preserves unrelated selected file", async (retry) => {
    vi.mocked(api.recheckJatoMonthlyUpdateActivity).mockResolvedValue({ item: makeActivity({
      busy: !retry, busyUploads: retry ? [] : ["old-upload"], uploads: [{
        uploadId: "old-upload", filename: "old.xlsx", status: retry ? "invalid" : "digesting",
        activity: retry ? "failed" : "stalled", updatedAt: null, elapsedSeconds: 3600,
        jobId: null, message: null, canAbandon: !retry, canRetry: retry,
      }],
    }) });
    await act(async () => { render(<JatoMonthlyUpdatePage />); });
    const file = new File(["data"], "another.xlsx");
    const input = document.querySelector<HTMLInputElement>(".monthly-update-file-input");
    if (!input) throw new Error("file input missing");
    await act(async () => { fireEvent.change(input, { target: { files: [file] } }); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Refresh status" })); });
    const label = retry ? "Retry parsing" : "Cancel upload";
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: label })); });
    expect(api.abandonJatoMonthlyUpdateUpload).not.toHaveBeenCalled();
    expect(api.retryJatoMonthlyUpdateUploadDigest).not.toHaveBeenCalled();
    expect(screen.getByRole("dialog").textContent).toContain("old.xlsx");
    await act(async () => { fireEvent.click(within(screen.getByRole("dialog")).getByRole("button", { name: label })); });
    expect(retry ? api.retryJatoMonthlyUpdateUploadDigest : api.abandonJatoMonthlyUpdateUpload).toHaveBeenCalledWith("old-upload");
    expect(input.files?.[0]).toBe(file);
    expect(api.createJatoMonthlyUpdateJob).not.toHaveBeenCalled();
    expect(api.recheckJatoMonthlyUpdateActivity).toHaveBeenCalledTimes(2);
  });

  it.each([false, true])("ignores late A detail/error after selecting B (error=%s)", async (fail) => {
    const A = makeJob("A"), B = makeJob("B");
    const old = deferred<{ item: JatoMonthlyUpdateJob }>();
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({ rows: 2, items: [A, B] });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockImplementation((id) => id === "A" ? old.promise : Promise.resolve({ item: B }));
    await act(async () => { render(<JatoMonthlyUpdatePage />); });
    await act(async () => { fireEvent.click(screen.getAllByRole("button", { name: "Details" })[1]); });
    await act(async () => { if (fail) old.reject(new Error("STALE A ERROR")); else old.resolve({ item: A }); });
    expect(screen.getByText("Current focus").parentElement?.textContent).toContain("B");
    expect(screen.queryByText("STALE A ERROR")).toBeNull();
    expect(document.querySelector("tr.is-selected")?.textContent).toContain("B.xlsx");
  });

  it("a slow refresh neither restores A nor fetches A after the user selects B", async () => {
    const A = makeJob("A"), B = makeJob("B");
    const old = deferred<{ rows: number; items: JatoMonthlyUpdateJob[] }>();
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValueOnce({ rows: 2, items: [A, B] }).mockImplementation(() => old.promise);
    vi.mocked(api.getJatoMonthlyUpdateJob).mockImplementation(async (id) => ({ item: id === "A" ? A : B }));
    await act(async () => { render(<JatoMonthlyUpdatePage />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Refresh status" })); });
    await act(async () => { fireEvent.click(screen.getAllByRole("button", { name: "Details" })[1]); });
    await act(async () => { old.resolve({ rows: 2, items: [A, B] }); });
    expect(screen.getByText("Current focus").parentElement?.textContent).toContain("B");
    expect(vi.mocked(api.getJatoMonthlyUpdateJob).mock.calls.filter(([id]) => id === "A")).toHaveLength(1);
  });

  it("removes previous job details while the newly selected job loads", async () => {
    const A = makeJob("A"), B = makeJob("B"), loadingB = deferred<{ item: JatoMonthlyUpdateJob }>();
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({ rows: 2, items: [A, B] });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockImplementation((id) => id === "B" ? loadingB.promise : Promise.resolve({ item: A }));
    await act(async () => { render(<JatoMonthlyUpdatePage />); });
    expect(screen.getByText("Current focus").parentElement?.textContent).toContain("A");
    await act(async () => { fireEvent.click(screen.getAllByRole("button", { name: "Details" })[1]); });
    expect(screen.getByText("Current focus").parentElement?.textContent).not.toContain("A");
    expect(screen.queryByRole("button", { name: "Refresh job status" })).toBeNull();
    await act(async () => { loadingB.resolve({ item: B }); });
    expect(screen.getByText("Current focus").parentElement?.textContent).toContain("B");
  });

  it("ignores an older list response and clears its loading indicator", async () => {
    const old = deferred<{ rows: number; items: JatoMonthlyUpdateJob[] }>();
    const B = makeJob("B");
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockImplementationOnce(() => old.promise).mockResolvedValue({ rows: 1, items: [B] });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockResolvedValue({ item: B });
    await act(async () => { render(<JatoMonthlyUpdatePage />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Refresh status" })); });
    await act(async () => { old.resolve({ rows: 1, items: [makeJob("A")] }); });
    expect(screen.getByText("Current focus").parentElement?.textContent).toContain("B");
    expect(screen.queryByText("A.xlsx")).toBeNull();
    expect(screen.queryByText("Loading jobs")).toBeNull();
  });

  it("keeps one ordinary detail read pending without restarting slow polling", async () => {
    const A = makeJob("A");
    const old = deferred<{ item: JatoMonthlyUpdateJob }>();
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({ rows: 1, items: [A] });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockImplementation(() => old.promise);
    await act(async () => { render(<JatoMonthlyUpdatePage />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Refresh status" })); });
    expect(api.getJatoMonthlyUpdateJob).toHaveBeenCalledTimes(1);
    expect(vi.mocked(api.getJatoMonthlyUpdateJob).mock.calls[0][1]?.aborted).toBe(false);
    await act(async () => { old.resolve({ item: A }); });
    expect(screen.getByText("Current focus").parentElement?.textContent).toContain("A");
  });

  it("aborts pre-refresh running details so they cannot restore busy after confirmed completion", async () => {
    vi.useFakeTimers();
    const running: JatoMonthlyUpdateJob = { ...makeJob("A"), status: "running" };
    const finished = { ...makeJob("A"), phase: "latest-phase" };
    const old = deferred<{ item: JatoMonthlyUpdateJob }>();
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValueOnce({ rows: 1, items: [running] })
      .mockResolvedValue({ rows: 1, items: [finished] });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockResolvedValueOnce({ item: running })
      .mockImplementationOnce(() => old.promise).mockResolvedValue({ item: finished });
    vi.mocked(api.recheckJatoMonthlyUpdateJob).mockResolvedValue({ item: finished });
    try {
      await act(async () => { render(<JatoMonthlyUpdatePage />); });
      await act(async () => { await vi.advanceTimersByTimeAsync(5500); });
      const signal = vi.mocked(api.getJatoMonthlyUpdateJob).mock.calls[1][1];
      expect(signal?.aborted).toBe(false);
      await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Refresh job status" })); });
      expect(signal?.aborted).toBe(true);
      expect(screen.getByText("latest-phase", { selector: "strong" })).toBeTruthy();
      await act(async () => { old.resolve({ item: running }); });
      expect(screen.getByText("latest-phase", { selector: "strong" })).toBeTruthy();
      expect(document.querySelector<HTMLInputElement>(".monthly-update-file-input")?.disabled).toBe(false);
      expect(api.createJatoMonthlyUpdateJob).not.toHaveBeenCalled();
    } finally {
      cleanup();
      vi.useRealTimers();
    }
  });

  it("shows waiting work and restores retry only after explicit cancellation", async () => {
    vi.mocked(api.recheckJatoMonthlyUpdateActivity).mockResolvedValueOnce({ item: makeActivity({ message: "Finish or cancel the pending upload", uploads: [{
      uploadId: "waiting", filename: "Waiting.xlsx", status: "ready", activity: "waiting", updatedAt: null,
      elapsedSeconds: null, jobId: null, message: null, canAbandon: true, canRetry: false,
    }] }) }).mockResolvedValue({ item: makeActivity({ uploads: [{
      uploadId: "failed", filename: "Failed.xlsx", status: "invalid", activity: "failed", updatedAt: null,
      elapsedSeconds: null, jobId: null, message: null, canAbandon: false, canRetry: true,
    }] }) });
    await act(async () => { render(<JatoMonthlyUpdatePage />); });
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Refresh status" })); });
    expect(screen.getByText("Action needed")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry parsing" })).toBeNull();
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Cancel upload" })); });
    expect(api.abandonJatoMonthlyUpdateUpload).not.toHaveBeenCalled();
    await act(async () => { fireEvent.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Cancel upload" })); });
    expect(api.abandonJatoMonthlyUpdateUpload).toHaveBeenCalledWith("waiting");
    expect(screen.getByRole("button", { name: "Retry parsing" })).toBeTruthy();
    expect(api.retryJatoMonthlyUpdateUploadDigest).not.toHaveBeenCalled();
  });
});

describe("JATO monthly update baseline promotion status", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.resetAllMocks();
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({
      rows: 0,
      items: [],
    });
  });

  afterEach(() => {
    cleanup();
    vi.useRealTimers();
  });

  it("keeps the action disabled while queued and polls until success", async () => {
    const queued = makeMaintenanceStatus(makePromotion());
    const success = makeMaintenanceStatus(makePromotion({
      status: "success",
      startedAt: "2026-07-20T09:00:01+00:00",
      finishedAt: "2026-07-20T09:00:03+00:00",
      promotedAt: "2026-07-20T09:00:03+00:00",
      triggeredBy: "admin",
      sourceParquetPath: "04_Processed_data/jato_full_archive.parquet",
      baselinePath: "01_RAW_DATA/baseline/JATO-2026.6.xlsx",
      detectedLatestMonth: "2026-06",
      countryCount: 21,
      rowCount: 123456,
    }));
    vi.mocked(api.getJatoMonthlyUpdateMaintenanceStatus)
      .mockResolvedValueOnce({ item: queued })
      .mockResolvedValueOnce({ item: success });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });

    const queuedButton = screen.getByRole("button", { name: "Save queued…" });
    expect((queuedButton as HTMLButtonElement).disabled).toBe(true);
    expect((document.querySelector(".monthly-update-file-input") as HTMLInputElement).disabled).toBe(true);
    expect(screen.queryByText(/Expected month/)).toBeNull();
    expect(screen.getByRole("button", { name: /Drop a JATO Excel file here/ }).getAttribute("aria-disabled")).toBe("true");
    expect(screen.getByText("status: Queued")).toBeTruthy();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(5000);
    });

    expect(api.getJatoMonthlyUpdateMaintenanceStatus).toHaveBeenCalledTimes(2);
    expect(screen.getByText("status: Completed")).toBeTruthy();
    expect(screen.getByText("baseline: 01_RAW_DATA/baseline/JATO-2026.6.xlsx")).toBeTruthy();
    expect((
      screen.getByRole("button", { name: "Save Active as baseline" }) as HTMLButtonElement
    ).disabled).toBe(false);
  });

  it("shows structured source feedback for a failed worker operation", async () => {
    const failed = makeMaintenanceStatus(makePromotion({
      status: "failed",
      startedAt: "2026-07-20T09:00:01+00:00",
      finishedAt: "2026-07-20T09:00:03+00:00",
      error: "export failed",
      failureDigest: {
        code: "BASELINE_EXPORT_FAILED",
        category: "resource",
        phase: "baseline_promotion",
        retryable: true,
        message: "导出 baseline 失败",
        sourceFeedback: "请确认 active parquet 完整后重试。",
        technicalDetail: null,
        nextAction: "retry",
      },
    }));
    vi.mocked(api.getJatoMonthlyUpdateMaintenanceStatus).mockResolvedValue({
      item: failed,
    });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });

    expect(screen.getByText("status: Failed")).toBeTruthy();
    expect(screen.getByText("error: export failed")).toBeTruthy();
    expect(screen.getByText("source feedback: 请确认 active parquet 完整后重试。")).toBeTruthy();
  });

  it("locks upload and maintenance controls while a monthly update job is active", async () => {
    const activeJob = {
      jobId: "jato-update-active",
      status: "running",
      phase: "candidate_refresh",
    } as JatoMonthlyUpdateJob;
    vi.mocked(api.listJatoMonthlyUpdateJobs).mockResolvedValue({
      rows: 1,
      items: [activeJob],
    });
    vi.mocked(api.getJatoMonthlyUpdateJob).mockResolvedValue({ item: activeJob });
    vi.mocked(api.getJatoMonthlyUpdateMaintenanceStatus).mockResolvedValue({
      item: makeMaintenanceStatus(null),
    });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });

    expect((document.querySelector(".monthly-update-file-input") as HTMLInputElement).disabled).toBe(true);
    expect(screen.queryByText(/Expected month/)).toBeNull();
    expect(screen.getByText(/No month is required/)).toBeTruthy();
    expect(screen.getByRole("button", { name: /Drop a JATO Excel file here/ }).getAttribute("aria-disabled")).toBe("true");
    expect((screen.getByRole("button", { name: "Save Active as baseline" }) as HTMLButtonElement).disabled).toBe(true);
    expect((screen.getByRole("button", { name: /Run safe cleanup/ }) as HTMLButtonElement).disabled).toBe(true);
  });

  it("lets the user abandon an unconsumed digest without touching active", async () => {
    vi.mocked(api.getJatoMonthlyUpdateMaintenanceStatus).mockResolvedValue({
      item: makeMaintenanceStatus(null),
    });
    vi.mocked(api.createJatoMonthlyUpdateJob).mockImplementation((_file, onProgress) => {
      onProgress?.({
        uploadId: "upload-123",
        stage: "digesting",
        uploadedBytes: 4,
        totalBytes: 4,
        uploadedChunks: 1,
        totalChunks: 1,
        chunkSize: 4,
        detail: "正在识别国家",
      });
      return new Promise<never>(() => {});
    });
    vi.mocked(api.abandonJatoMonthlyUpdateUpload).mockResolvedValue({
      uploadId: "upload-123",
      status: "abandoned",
    } as Awaited<ReturnType<typeof api.abandonJatoMonthlyUpdateUpload>>);

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    const fileInput = document.querySelector(".monthly-update-file-input") as HTMLInputElement;
    fireEvent.change(fileInput, {
      target: { files: [new File([new Uint8Array([1, 2, 3, 4])], "patch.xlsx")] },
    });
    fireEvent.click(screen.getByRole("button", { name: "Upload and check countries" }));

    await act(async () => {});
    expect(api.createJatoMonthlyUpdateJob).toHaveBeenCalledWith(
      expect.any(File),
      expect.any(Function),
      expect.any(Function),
    );
    fireEvent.click(screen.getByRole("button", { name: "Discard upload" }));

    await act(async () => {});
    expect(api.abandonJatoMonthlyUpdateUpload).toHaveBeenCalledWith("upload-123");
    expect(screen.getByText("Upload discarded and local resume information cleared. Candidate and Active are unchanged.")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Discard upload" })).toBeNull();
  });

  it("hides abandon once task creation may have consumed the upload", async () => {
    vi.mocked(api.getJatoMonthlyUpdateMaintenanceStatus).mockResolvedValue({
      item: makeMaintenanceStatus(null),
    });
    vi.mocked(api.createJatoMonthlyUpdateJob).mockImplementation((_file, onProgress) => {
      onProgress?.({
        uploadId: "upload-creating",
        stage: "creating_job",
        uploadedBytes: 4,
        totalBytes: 4,
        uploadedChunks: 1,
        totalChunks: 1,
        chunkSize: 4,
        detail: "准备创建月更任务",
      });
      return new Promise<never>(() => {});
    });

    await act(async () => {
      render(<JatoMonthlyUpdatePage />);
    });
    const fileInput = document.querySelector(".monthly-update-file-input") as HTMLInputElement;
    fireEvent.change(fileInput, {
      target: { files: [new File([new Uint8Array([1, 2, 3, 4])], "patch.xlsx")] },
    });
    fireEvent.click(screen.getByRole("button", { name: "Upload and check countries" }));

    await act(async () => {});
    expect(screen.queryByRole("button", { name: "Discard upload" })).toBeNull();
  });
});
