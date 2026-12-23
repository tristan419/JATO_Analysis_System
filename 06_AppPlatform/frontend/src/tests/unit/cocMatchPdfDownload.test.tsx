// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { api } from "../../api/client";
import { CocMatchPage } from "../../pages/CocMatchPage";
import type { CocMatchJob } from "../../types";

vi.mock("../../contexts/AuthContext", () => ({ useAuth: () => ({ user: { role: "admin" } }) }));
vi.mock("../../components/CocLibraryPanel", () => ({ CocLibraryPanel: () => null }));
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllGlobals(); });

it("shows English actions and messages for a failed legacy match without changing the job", async () => {
  const files = { country: "CH", month: "2026-09", fileExt: ".pdf", excelFilename: "vin.xlsx", archiveFilename: "nested.zip" };
  const job: CocMatchJob = {
    ...files, jobId: "legacy-match", status: "failed", triggeredBy: "admin", createdAt: "2026-10-04T00:00:00Z",
    failureResult: {
      ...files, stage: "listing_archive", stageLabel: "压缩包读取", failedAt: "2026-10-04T00:00:01Z",
      message: "Cannot read ZIP: check corruption/password / 无法读取 ZIP，请检查损坏或密码",
      suggestion: "请确认压缩包格式正确，并且包内存在所选后缀的 COC 文件。", retryable: false, actionLabel: "重新上传",
    },
  };
  vi.spyOn(api, "cocMatchListJobs").mockResolvedValue({ items: [job] });
  vi.spyOn(api, "cocFillListJobs").mockResolvedValue({ items: [] });
  render(<CocMatchPage />);
  fireEvent.click(screen.getByRole("tab", { name: /COC comparison/ }));
  await screen.findAllByText("Reading archive");
  expect(screen.getAllByText("Cannot read ZIP: check corruption/password").length).toBeGreaterThan(0);
  expect(screen.getByText(/Check the archive format/)).toBeTruthy();
  expect(screen.getAllByRole("button", { name: "Upload again" })[0].hasAttribute("disabled")).toBe(true);
  expect(job.failureResult?.actionLabel).toBe("重新上传");
});

it("downloads a completed one-off job PDF package without a library write", async () => {
  const job: CocMatchJob = { jobId: "coc-match-1234abcd", status: "success", country: "CH", month: "2026-09",
    fileExt: ".pdf", excelFilename: "vin.xlsx", archiveFilename: "nested.zip", pdfDownloadCount: 2,
    totalRows: 3, matchedCount: 2, missingCount: 1, triggeredBy: "admin", createdAt: "2026-10-04T00:00:00Z" };
  vi.spyOn(api, "cocMatchListJobs").mockResolvedValue({ items: [job] });
  vi.spyOn(api, "cocFillListJobs").mockResolvedValue({ items: [] });
  const download = vi.spyOn(api, "cocMatchGetPdfPackage").mockResolvedValue(new Blob(["pdf zip"]));
  const importSource = vi.spyOn(api, "cocLibraryImport");
  vi.stubGlobal("URL", { createObjectURL: vi.fn(() => "blob:test"), revokeObjectURL: vi.fn() });
  vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
  render(<CocMatchPage />);
  fireEvent.click(screen.getByRole("tab", { name: /COC comparison/ }));
  fireEvent.click((await screen.findAllByRole("button", { name: "Download PDFs (2)" }))[0]);
  await waitFor(() => expect(download).toHaveBeenCalledWith(job.jobId));
  expect(importSource).not.toHaveBeenCalled();
  expect(screen.getByText(/PDF package: 2 VINs · Missing: 1/)).toBeTruthy();
  download.mockRejectedValueOnce(new Error("500 Internal Server Error"));
  await waitFor(() => expect(screen.getAllByRole("button", { name: "Download PDFs (2)" })[0].hasAttribute("disabled")).toBe(false));
  fireEvent.click(screen.getAllByRole("button", { name: "Download PDFs (2)" })[0]);
  await screen.findByText(/PDF download unavailable/);
  expect(screen.queryByText(/500 Internal/)).toBeNull();
});
