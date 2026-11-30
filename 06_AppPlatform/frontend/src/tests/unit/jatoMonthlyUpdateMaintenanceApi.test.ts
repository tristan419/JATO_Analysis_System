// @vitest-environment jsdom

import { afterEach, describe, expect, it, vi } from "vitest";

import { api } from "../../api/client";

describe("JATO monthly update maintenance API", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("posts an explicit activity recheck and preserves unknown admission", async () => {
    const item = { busy: null, busyJobs: [], busyUploads: [], uploads: [], message: "unknown" };
    const fetchMock = vi.fn(async () => Response.json({ item }));
    vi.stubGlobal("fetch", fetchMock);
    expect((await api.recheckJatoMonthlyUpdateActivity()).item).toEqual(item);
    expect(fetchMock.mock.calls[0]).toEqual([
      expect.stringContaining("/msrp/monthly-update-maintenance/recheck"),
      expect.objectContaining({ method: "POST" }),
    ]);
  });

  it("forwards detail cancellation and does not reuse the aborted running read", async () => {
    const first = new AbortController(), next = new AbortController();
    const fetchMock = vi.fn<typeof fetch>()
      .mockImplementationOnce((_url, init) => new Promise<Response>((_resolve, reject) => {
        init?.signal?.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")));
      }))
      .mockResolvedValue(Response.json({ item: { jobId: "A", status: "success", phase: "completed" } }));
    vi.stubGlobal("fetch", fetchMock);
    const pending = api.getJatoMonthlyUpdateJob("A", first.signal);
    const rejected = expect(pending).rejects.toMatchObject({ name: "AbortError" });
    first.abort();
    const response = await api.getJatoMonthlyUpdateJob("A", next.signal);
    await rejected;
    expect(response.item.status).toBe("success");
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(fetchMock.mock.calls[0][1]?.signal).toBe(first.signal);
    expect(fetchMock.mock.calls[1][1]?.signal).toBe(next.signal);
  });

  it("maps the asynchronous baseline promotion embedded in maintenance status", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({
      item: {
        checkedAt: "2026-07-20T09:00:00+00:00",
        activeBaselinePath: "01_RAW_DATA/baseline/JATO-2026.6.xlsx",
        activeBaselineSource: "active",
        latestPatchBatch: "2026-06-r1",
        jobCount: 18,
        uploadSessionCount: 1,
        trackedStorageBytes: 4096,
        storageMetrics: [],
        baselinePromotion: {
          operationId: "jato-baseline-123",
          status: "running",
          requestedAt: "2026-07-20T08:58:00+00:00",
          requestedBy: "admin",
          startedAt: "2026-07-20T08:59:00+00:00",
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
        },
      },
    })));

    const response = await api.getJatoMonthlyUpdateMaintenanceStatus();

    expect(response.item.baselinePromotion).toMatchObject({
      operationId: "jato-baseline-123",
      status: "running",
      requestedBy: "admin",
      sourceActiveFingerprint: "active-sha",
      promotedAt: null,
      baselinePath: null,
    });
  });

  it("maps structured failure feedback from a failed promotion", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({
      item: {
        operationId: "jato-baseline-456",
        status: "failed",
        requestedAt: "2026-07-20T09:00:00+00:00",
        requestedBy: "admin",
        startedAt: "2026-07-20T09:00:01+00:00",
        finishedAt: "2026-07-20T09:00:02+00:00",
        error: "export failed",
        failureDigest: {
          code: "BASELINE_EXPORT_FAILED",
          category: "resource",
          phase: "baseline_promotion",
          retryable: true,
          message: "导出 baseline 失败",
          sourceFeedback: "请确认 active parquet 完整后重试。",
          technicalDetail: { exitCode: -9 },
          nextAction: "retry",
        },
        sourceActiveFingerprint: "active-sha",
      },
    })));

    const response = await api.promoteCurrentActiveToJatoBaseline();

    expect(response.item.status).toBe("failed");
    expect(response.item.failureDigest).toMatchObject({
      code: "BASELINE_EXPORT_FAILED",
      retryable: true,
      sourceFeedback: "请确认 active parquet 完整后重试。",
    });
    expect(response.item.promotedAt).toBeNull();
  });
});
