import { englishLabel } from "../utils/englishLabel";
import {
  useCallback,
  useEffect,
  useRef,
  useState,
  type CSSProperties,
} from "react";
import { api } from "../api/client";
import { CocLibraryPanel } from "../components/CocLibraryPanel";
import { useAuth } from "../contexts/AuthContext";
import {
  EmptyState,
  FileDropzone,
  SheetGroupedPreview,
  StatusMetricCard,
  type SheetGroupedPreviewColumn,
  type SheetGroupedPreviewGroup,
} from "../components";
import {
  DeckControlTabs,
  DeckFloatingDrawer,
  type DeckControlTabItem,
} from "../components/deckControls";
import type {
  CocFillDecision,
  CocFillJob,
  CocFillPreviewGroup,
  CocFillRecord,
  CocMatchFailureResult,
  CocMatchJob,
} from "../types";
import { downloadBlob } from "../utils/download";
import { formatDateTime } from "../utils/timeFormatting";

type CocWorkspaceMode = "match" | "fill";
type FillPreviewStatusFilter = "all" | "filled" | "not_found" | "ambiguous" | "skipped_existing";
type PendingFillSelection =
  | { kind: "candidate"; decision: CocFillDecision; candidate: CocFillRecord }
  | { kind: "manual"; decision: CocFillDecision; wvtaNo: string; cocNo: string };

type ManualFillDraft = {
  wvtaNo: string;
  cocNo: string;
};

type CocFillSheetPreviewGroup = SheetGroupedPreviewGroup<CocFillDecision> & {
  sheetName: string;
};

const WORKSPACE_TABS: Array<DeckControlTabItem<CocWorkspaceMode>> = [
  { key: "match", label: "COC comparison", caption: "VINs and archives" },
  { key: "fill", label: "COC autofill", caption: "Fill by material group" },
];

const FILL_PREVIEW_COLUMNS: SheetGroupedPreviewColumn[] = [
  { key: "status", label: "Status" },
  { key: "row", label: "Row" },
  { key: "material", label: "Material group" },
  { key: "wvta", label: "WVTA" },
  { key: "coc", label: "COC" },
  { key: "candidate", label: "Candidate" },
  { key: "reason", label: "Reason" },
];

function statusLabel(status: string): string {
  const labels: Record<string, string> = {
    queued: "Queued",
    running: "Running",
    success: "Completed",
    failed: "Failed",
  };
  return labels[status] ?? status;
}

function statusColor(status: string): string {
  if (status === "success") return "#16a34a";
  if (status === "failed") return "#dc2626";
  if (status === "running") return "#2563eb";
  return "#6b7280";
}

function cocDifferenceLabel(type: string | null | undefined): string {
  const labels: Record<string, string> = {
    matched: "Exact match",
    missing_archive_files: "In Excel only",
    archive_only_files: "In archive only",
    bidirectional_mismatch: "Mismatch in both directions",
  };
  return type ? (labels[type] ?? type) : "-";
}

// Existing COC jobs store localized text, including the reason used by Undo.
const manualPdfReason = "人工选择 PDF 候选。";
const manualEntryReason = "人工填写 WVTA/COC。";
const cocLabels = new Map([
  [manualPdfReason, "PDF match chosen manually."],
  [manualEntryReason, "WVTA/COC entered manually."],
  ["源行已作废或待核对，未自动采用。", "Source row withdrawn or awaiting review. No value applied."],
  ["PDF 已解析，但未找到精确物料号组；可能 PDF 中不存在该物料号，或物料号写法不一致。", "No exact material group in the PDF. Check the material code and its format."],
  ["目标单元格已有值，当前策略为只填空白。", "Only blank cells are filled. Existing value kept."],
  ["物料号有候选，但没有适用于该国家的 WVTA/COC；保留候选供人工检查。", "No match valid for this country. Review the candidates manually."],
  ["物料号有候选，但生产日期不在任何 WVTA/COC 有效期内；未回退旧候选。", "No WVTA/COC valid on the production date. No older match used."],
  ["精确物料号匹配", "Exact material code match."],
  ["多候选经日期/国家规则收敛。", "One match after checking the date and country."],
  ["PDF 存在多个 WVTA/COC 候选，无法唯一确定。", "Multiple WVTA/COC matches in the PDF."],
  ["等待处理", "Pending"], ["任务初始化", "Initializing"], ["Excel 读取", "Reading Excel"],
  ["压缩包读取", "Reading archive"], ["VIN 文件名比对", "Matching VINs to filenames"],
  ["历史记录保存", "Saving history"], ["报告生成", "Building report"], ["任务失败", "Job failed"],
  ["重试", "Retry"], ["重新上传", "Upload again"],
  ["任务可能被服务重启或后台进程中断，请直接重试；如再次卡住，请联系管理员查看任务日志。", "The job may have been interrupted. Retry, then ask an administrator to check the logs if it stalls again."],
  ["请确认 Excel 包含 VIN / Chassis / 车架号表头，或使用单列 17 位 VIN 清单。", "Use a VIN or Chassis column header, or a single column of 17-character VINs."],
  ["请确认 Excel 文件未损坏，且工作簿中存在可读取的 VIN 数据。", "Check that the workbook opens and contains readable VINs."],
  ["请确认 RAR 未损坏或加密；如仍失败，可改用 ZIP 后重新上传。", "Check the RAR for damage or encryption, or upload a ZIP instead."],
  ["请确认压缩包格式正确，并且包内存在所选后缀的 COC 文件。", "Check the archive format and the selected COC file extension."],
  ["请检查 Excel VIN 与 COC 文件名是否使用同一套 VIN/Chassis 编码。", "Check that the VINs in Excel match those in the COC filenames."],
  ["比对已完成但历史保存失败，请稍后重试或联系管理员检查任务存储。", "Matching finished but history could not be saved. Retry later or ask an administrator to check storage."],
  ["比对已完成但报告生成失败，请稍后重试或联系管理员检查报告输出目录。", "Matching finished but the report failed. Retry later or ask an administrator to check the report folder."],
  ["请根据失败原因调整文件后重试；若多次失败，请联系管理员查看任务日志。", "Correct the files and retry. If the issue persists, ask an administrator to check the logs."],
]);

function cocLabel(value: string): string {
  return cocLabels.get(value) ?? value.replace(/^([A-Za-z][^\n]*?) \/ (?=[^\n]*\p{Script=Han}).*$/u, "$1");
}

function compactJobError(error: string | null | undefined): string {
  const text = String(error ?? "").trim();
  if (!text) return "-";
  return cocLabel(text.replace(/^\d{3}:\s*/, ""));
}

function fallbackFailureResult(job: CocMatchJob): CocMatchFailureResult | null {
  if (job.status !== "failed") return null;
  if (job.failureResult) return job.failureResult;
  const message = compactJobError(job.error);
  if (message === "-") return null;
  return {
    stage: job.phase || "failed",
    stageLabel: "Job failed",
    message,
    suggestion: "Review the error, correct the files and try again. If it persists, ask an administrator to check the job logs.",
    excelFilename: job.excelFilename,
    archiveFilename: job.archiveFilename,
    fileExt: job.fileExt,
    country: job.country,
    month: job.month,
    failedAt: job.finishedAt || "",
  };
}

function fillStrategyLabel(strategy: string): string {
  if (strategy === "strict") return "Unique match only";
  if (strategy === "date_country") return "Date / country";
  return strategy;
}

function fillDecisionStatusLabel(status: string): string {
  const labels: Record<string, string> = {
    filled: "Filled",
    skipped_existing: "Existing values skipped",
    not_found: "Unmatched",
    ambiguous: "Conflict",
    invalid_source: "Invalid source",
  };
  return labels[status] ?? status;
}

function fillDecisionStatusColor(status: string): string {
  if (status === "filled") return "#16a34a";
  if (status === "not_found" || status === "invalid_source") return "#dc2626";
  if (status === "ambiguous") return "#b45309";
  return "#64748b";
}

function fillPreviewFilterLabel(filter: FillPreviewStatusFilter): string {
  const labels: Record<FillPreviewStatusFilter, string> = {
    all: "Detected",
    filled: "Fill",
    not_found: "Unmatched",
    ambiguous: "Conflict",
    skipped_existing: "Skipped",
  };
  return labels[filter];
}

function fillPreviewFilterButtonLabel(filter: FillPreviewStatusFilter): string {
  return filter === "all" ? "All" : fillPreviewFilterLabel(filter);
}

function buildFallbackPreviewGroups(job: CocFillJob): CocFillPreviewGroup[] {
  const groups = new Map<string, CocFillPreviewGroup>();
  for (const decision of job.decisions || []) {
    const group = groups.get(decision.sheetName) || {
      sheetName: decision.sheetName,
      totalRows: 0,
      filledCount: 0,
      notFoundCount: 0,
      ambiguousCount: 0,
      skippedExistingCount: 0,
      invalidSourceCount: 0,
      statusCounts: {},
      decisions: [],
      truncated: false,
    };
    group.totalRows += 1;
    group.statusCounts = {
      ...(group.statusCounts || {}),
      [decision.status]: (group.statusCounts?.[decision.status] || 0) + 1,
    };
    if (decision.status === "filled") group.filledCount += 1;
    if (decision.status === "not_found") group.notFoundCount += 1;
    if (decision.status === "ambiguous") group.ambiguousCount += 1;
    if (decision.status === "skipped_existing") group.skippedExistingCount += 1;
    if (decision.status === "invalid_source") group.invalidSourceCount += 1;
    group.decisions.push(decision);
    groups.set(decision.sheetName, group);
  }
  return Array.from(groups.values());
}

function getFillPreviewGroups(job: CocFillJob): CocFillPreviewGroup[] {
  return job.previewGroups?.length ? job.previewGroups : buildFallbackPreviewGroups(job);
}

function fillDecisionKey(jobId: string, decision: CocFillDecision): string {
  return `${jobId}:${decision.sheetName}:${decision.rowNumber}:${decision.materialGroup}`;
}

function fillDecisionKeyFromParts(jobId: string, sheetName: string, rowNumber: number, materialGroup: string): string {
  return `${jobId}:${sheetName}:${rowNumber}:${materialGroup}`;
}

function isManualFillDecision(decision: CocFillDecision): boolean {
  return decision.status === "filled" && (
    decision.reason === manualPdfReason || decision.reason === manualEntryReason
  );
}

function manualFillPasteParts(value: string): ManualFillDraft {
  const wvtaMatch = value.match(/e\d+\*2018\/858\*[^\s,，;；]+/i);
  const cocMatch = value.match(/\d{5}-\d{2}&[^\s,，;；]*C[O0]C[^\s,，;；]*/i);
  if (wvtaMatch || cocMatch) {
    return {
      wvtaNo: wvtaMatch?.[0] ?? "",
      cocNo: cocMatch?.[0] ?? "",
    };
  }
  const [wvtaNo = "", cocNo = ""] = value.split(/[\t\n\r,，;；]+/).map((part) => part.trim()).filter(Boolean);
  return { wvtaNo, cocNo };
}

function pendingFillSelectionValues(selection: PendingFillSelection | undefined): { wvtaNo: string; cocNo: string } | null {
  if (!selection) return null;
  if (selection.kind === "candidate") {
    return { wvtaNo: selection.candidate.wvtaNo, cocNo: selection.candidate.cocNo };
  }
  return { wvtaNo: selection.wvtaNo, cocNo: selection.cocNo };
}

function candidateOptionKey(record: CocFillRecord, index: number): string {
  return `${record.wvtaNo}:${record.cocNo}:${record.pageNumber}:${record.tableRowNumber}:${index}`;
}

function candidateMainText(record: CocFillRecord): string {
  return `${record.wvtaNo || "-"} / ${record.cocNo || "-"}`;
}

function candidateMetaText(record: CocFillRecord): string {
  const parts = [`PDF page ${record.pageNumber || "-"}`, `Row ${record.tableRowNumber || "-"}`];
  const validRange = [record.validFrom, record.validTo].filter(Boolean).join(" ~ ");
  if (validRange) parts.push(validRange);
  if (record.comments) parts.push(record.comments);
  return parts.join(" · ");
}

function MatchMetaItem({ label, value }: { label: string; value: string | number }) {
  return (
    <div style={matchMetaItemStyle}>
      <span style={{ color: "#64748b", fontSize: 11, fontWeight: 700 }}>{label}</span>
      <strong style={matchMetaValueStyle}>{value}</strong>
    </div>
  );
}

export function CocMatchPage() {
  const { user } = useAuth();
  const [matchSource, setMatchSource] = useState<"upload" | "library" | "both">("upload");
  const [activeMode, setActiveMode] = useState<CocWorkspaceMode>("fill");
  const [controlOpen, setControlOpen] = useState(true);

  const [matchExcelFile, setMatchExcelFile] = useState<File | null>(null);
  const [archiveFile, setArchiveFile] = useState<File | null>(null);
  const [country, setCountry] = useState("");
  const [month, setMonth] = useState(() => {
    const d = new Date();
    return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}`;
  });
  const [fileExt, setFileExt] = useState<".pdf" | ".xml">(".pdf");
  const [matchUploading, setMatchUploading] = useState(false);
  const [matchError, setMatchError] = useState<string | null>(null);
  const [matchUploadDetail, setMatchUploadDetail] = useState<string | null>(null);
  const [currentMatchJob, setCurrentMatchJob] = useState<CocMatchJob | null>(null);
  const [matchJobList, setMatchJobList] = useState<CocMatchJob[]>([]);
  const [matchPollId, setMatchPollId] = useState<string | null>(null);
  const [reportAction, setReportAction] = useState<string | null>(null);
  const matchPollingRef = useRef(false);

  const [fillExcelFile, setFillExcelFile] = useState<File | null>(null);
  const [fillPdfFile, setFillPdfFile] = useState<File | null>(null);
  const [overwriteExisting, setOverwriteExisting] = useState(false);
  const [includeResultSheet, setIncludeResultSheet] = useState(false);
  const [conflictStrategy, setConflictStrategy] = useState<"date_country" | "strict">("date_country");
  const [fillUploading, setFillUploading] = useState(false);
  const [fillError, setFillError] = useState<string | null>(null);
  const [fillUploadDetail, setFillUploadDetail] = useState<string | null>(null);
  const [currentFillJob, setCurrentFillJob] = useState<CocFillJob | null>(null);
  const [fillJobList, setFillJobList] = useState<CocFillJob[]>([]);
  const [fillPollId, setFillPollId] = useState<string | null>(null);
  const [fillDownloadAction, setFillDownloadAction] = useState<string | null>(null);
  const [confirmedFillJobIds, setConfirmedFillJobIds] = useState<Set<string>>(() => new Set());
  const [expandedFillPreviewSheets, setExpandedFillPreviewSheets] = useState<Set<string>>(() => new Set());
  const [touchedFillPreviewJobIds, setTouchedFillPreviewJobIds] = useState<Set<string>>(() => new Set());
  const [fillPreviewStatusFilter, setFillPreviewStatusFilter] = useState<FillPreviewStatusFilter>("all");
  const [openCandidatePickerKey, setOpenCandidatePickerKey] = useState<string | null>(null);
  const [fillOverrideAction, setFillOverrideAction] = useState<string | null>(null);
  const [pendingFillCandidateSelections, setPendingFillCandidateSelections] = useState<Record<string, PendingFillSelection>>({});
  const [manualFillDrafts, setManualFillDrafts] = useState<Record<string, ManualFillDraft>>({});
  const fillPollingRef = useRef(false);

  const jobsCountryFilter = country.trim().toUpperCase();

  const refreshMatchJobs = useCallback(() => {
    api.cocMatchListJobs(20, jobsCountryFilter || undefined)
      .then((res) => setMatchJobList(res.items))
      .catch(() => {});
  }, [jobsCountryFilter]);

  const refreshFillJobs = useCallback(() => {
    api.cocFillListJobs(50)
      .then((res) => setFillJobList(res.items))
      .catch(() => {});
  }, []);

  useEffect(() => {
    refreshMatchJobs();
  }, [refreshMatchJobs]);

  useEffect(() => {
    refreshFillJobs();
  }, [refreshFillJobs]);

  useEffect(() => {
    if (!matchPollId) return;
    matchPollingRef.current = true;
    let cancelled = false;

    const poll = async () => {
      while (matchPollingRef.current && !cancelled) {
        await new Promise((resolve) => setTimeout(resolve, 3000));
        if (cancelled || !matchPollingRef.current) break;
        try {
          const res = await api.cocMatchGetJob(matchPollId);
          setCurrentMatchJob(res.item);
          if (res.item.status === "success" || res.item.status === "failed") {
            matchPollingRef.current = false;
            setMatchPollId(null);
            refreshMatchJobs();
          }
        } catch {
          matchPollingRef.current = false;
          setMatchPollId(null);
        }
      }
    };
    void poll();

    return () => {
      cancelled = true;
      matchPollingRef.current = false;
    };
  }, [matchPollId, refreshMatchJobs]);

  useEffect(() => {
    if (!fillPollId) return;
    fillPollingRef.current = true;
    let cancelled = false;

    const poll = async () => {
      while (fillPollingRef.current && !cancelled) {
        await new Promise((resolve) => setTimeout(resolve, 3000));
        if (cancelled || !fillPollingRef.current) break;
        try {
          const res = await api.cocFillGetJob(fillPollId);
          setCurrentFillJob(res.item);
          if (res.item.status === "success" || res.item.status === "failed") {
            fillPollingRef.current = false;
            setFillPollId(null);
            refreshFillJobs();
          }
        } catch {
          fillPollingRef.current = false;
          setFillPollId(null);
        }
      }
    };
    void poll();

    return () => {
      cancelled = true;
      fillPollingRef.current = false;
    };
  }, [fillPollId, refreshFillJobs]);

  useEffect(() => {
    setPendingFillCandidateSelections({});
    setManualFillDrafts({});
    setOpenCandidatePickerKey(null);
  }, [currentFillJob?.jobId]);

  const handleMatchUpload = async () => {
    if (!matchExcelFile || (matchSource !== "library" && !archiveFile)) return;
    if (!country.trim()) {
      setMatchError("Enter a country code");
      return;
    }

    setMatchUploading(true);
    setMatchError(null);
    setCurrentMatchJob(null);
    setMatchUploadDetail(
      matchExcelFile.size >= 50 * 1024 * 1024 || (archiveFile?.size ?? 0) >= 50 * 1024 * 1024
        ? "This large file will upload in parts."
        : null,
    );

    try {
      const res = await api.cocMatchUploadAndCreateJob(
        matchExcelFile,
        matchSource === "library" ? null : archiveFile,
        country.toUpperCase(),
        fileExt,
        month || undefined,
        matchSource !== "upload",
      );
      setCurrentMatchJob(res.item);
      setMatchPollId(res.item.jobId);
      setMatchUploadDetail(null);
    } catch (err: unknown) {
      setMatchError(err instanceof Error ? err.message : "Upload failed");
      setMatchUploadDetail(null);
    } finally {
      setMatchUploading(false);
    }
  };

  const handleFillUpload = async () => {
    if (!fillExcelFile || !fillPdfFile) return;
    setFillUploading(true);
    setFillError(null);
    setCurrentFillJob(null);
    setFillUploadDetail(
      fillExcelFile.size >= 50 * 1024 * 1024 || fillPdfFile.size >= 50 * 1024 * 1024
        ? "This large file will upload in parts."
        : null,
    );

    try {
      const res = await api.cocFillUploadAndCreateJob(fillExcelFile, fillPdfFile, {
        overwriteExisting,
        conflictStrategy,
        includeResultSheet,
      });
      setCurrentFillJob(res.item);
      setFillPollId(res.item.jobId);
      setFillUploadDetail(null);
    } catch (err: unknown) {
      setFillError(err instanceof Error ? err.message : "Could not start autofill");
      setFillUploadDetail(null);
    } finally {
      setFillUploading(false);
    }
  };

  const handlePreviewFillJob = (job: CocFillJob) => {
    setCurrentFillJob(job);
  };

  const handleConfirmFillPreview = (jobId: string) => {
    setConfirmedFillJobIds((previous) => {
      const next = new Set(previous);
      next.add(jobId);
      return next;
    });
  };

  const handleFillPreviewFilterClick = (filter: FillPreviewStatusFilter) => {
    setFillPreviewStatusFilter((current) => current === filter ? "all" : filter);
  };

  const toggleFillPreviewSheet = (jobId: string, sheetName: string, expanded: boolean) => {
    const key = `${jobId}:${sheetName}`;
    setTouchedFillPreviewJobIds((previous) => {
      const next = new Set(previous);
      next.add(jobId);
      return next;
    });
    setExpandedFillPreviewSheets((previous) => {
      const next = new Set(previous);
      if (expanded) {
        next.delete(key);
      } else {
        next.add(key);
      }
      return next;
    });
  };

  const pendingCandidateCountForJob = (jobId: string) =>
    Object.keys(pendingFillCandidateSelections).filter((key) => key.startsWith(`${jobId}:`)).length;

  const handleSelectFillCandidate = (
    job: CocFillJob,
    decision: CocFillDecision,
    candidate: CocFillRecord,
  ) => {
    const selectionKey = fillDecisionKey(job.jobId, decision);
    setPendingFillCandidateSelections((previous) => ({
      ...previous,
      [selectionKey]: { kind: "candidate", decision, candidate },
    }));
    setConfirmedFillJobIds((previous) => {
      const next = new Set(previous);
      next.delete(job.jobId);
      return next;
    });
    setOpenCandidatePickerKey(null);
  };

  const handleManualFillDraftChange = (
    job: CocFillJob,
    decision: CocFillDecision,
    field: keyof ManualFillDraft,
    value: string,
  ) => {
    const selectionKey = fillDecisionKey(job.jobId, decision);
    setManualFillDrafts((previous) => ({
      ...previous,
      [selectionKey]: {
        wvtaNo: previous[selectionKey]?.wvtaNo ?? "",
        cocNo: previous[selectionKey]?.cocNo ?? "",
        [field]: value,
      },
    }));
  };

  const handleManualFillPaste = (
    job: CocFillJob,
    decision: CocFillDecision,
    value: string,
  ) => {
    const parsed = manualFillPasteParts(value);
    if (!parsed.wvtaNo && !parsed.cocNo) return;
    const selectionKey = fillDecisionKey(job.jobId, decision);
    setManualFillDrafts((previous) => ({
      ...previous,
      [selectionKey]: {
        wvtaNo: parsed.wvtaNo || previous[selectionKey]?.wvtaNo || "",
        cocNo: parsed.cocNo || previous[selectionKey]?.cocNo || "",
      },
    }));
  };

  const handleStageManualFill = (job: CocFillJob, decision: CocFillDecision) => {
    const selectionKey = fillDecisionKey(job.jobId, decision);
    const draft = manualFillDrafts[selectionKey] || { wvtaNo: "", cocNo: "" };
    const wvtaNo = draft.wvtaNo.trim();
    const cocNo = draft.cocNo.trim();
    if (!wvtaNo || !cocNo) {
      setFillError("Enter both WVTA and COC for a manual entry.");
      return;
    }
    setFillError(null);
    setPendingFillCandidateSelections((previous) => ({
      ...previous,
      [selectionKey]: { kind: "manual", decision, wvtaNo, cocNo },
    }));
    setConfirmedFillJobIds((previous) => {
      const next = new Set(previous);
      next.delete(job.jobId);
      return next;
    });
  };

  const clearPendingFillCandidateSelection = (job: CocFillJob, decision: CocFillDecision) => {
    const selectionKey = fillDecisionKey(job.jobId, decision);
    setPendingFillCandidateSelections((previous) => {
      const next = { ...previous };
      delete next[selectionKey];
      return next;
    });
  };

  const clearPendingFillCandidateSelections = (jobId: string) => {
    setPendingFillCandidateSelections((previous) => {
      const next = { ...previous };
      for (const key of Object.keys(next)) {
        if (key.startsWith(`${jobId}:`)) delete next[key];
      }
      return next;
    });
  };

  const handleConfirmFillCandidates = async (job: CocFillJob) => {
    const selections = Object.entries(pendingFillCandidateSelections)
      .filter(([key]) => key.startsWith(`${job.jobId}:`))
      .map(([, selection]) => selection);
    if (selections.length === 0) return;

    setFillOverrideAction(`${job.jobId}:batch`);
    setFillError(null);
    try {
      const res = await api.cocFillApplyOverrides(
        job.jobId,
        selections.map((selection) => {
          if (selection.kind === "candidate") {
            return {
              sheetName: selection.decision.sheetName,
              rowNumber: selection.decision.rowNumber,
              materialGroup: selection.decision.materialGroup,
              wvtaNo: selection.candidate.wvtaNo,
              cocNo: selection.candidate.cocNo,
              pageNumber: selection.candidate.pageNumber,
              tableRowNumber: selection.candidate.tableRowNumber,
            };
          }
          return {
            sheetName: selection.decision.sheetName,
            rowNumber: selection.decision.rowNumber,
            materialGroup: selection.decision.materialGroup,
            wvtaNo: selection.wvtaNo,
            cocNo: selection.cocNo,
          };
        }),
      );
      setCurrentFillJob(res.item);
      setFillJobList((previous) => {
        const next = previous.map((item) => item.jobId === res.item.jobId ? res.item : item);
        return next.some((item) => item.jobId === res.item.jobId) ? next : [res.item, ...next];
      });
      clearPendingFillCandidateSelections(job.jobId);
      setConfirmedFillJobIds((previous) => {
        const next = new Set(previous);
        next.delete(res.item.jobId);
        return next;
      });
    } catch (err: unknown) {
      setFillError(err instanceof Error ? err.message : "Could not confirm the selection");
    } finally {
      setFillOverrideAction(null);
    }
  };

  const handleRevertFillCandidate = async (
    job: CocFillJob,
    decision: CocFillDecision,
  ) => {
    const actionKey = fillDecisionKey(job.jobId, decision);
    setFillOverrideAction(actionKey);
    setFillError(null);
    try {
      const res = await api.cocFillRevertOverrides(job.jobId, [
        {
          sheetName: decision.sheetName,
          rowNumber: decision.rowNumber,
          materialGroup: decision.materialGroup,
        },
      ]);
      setCurrentFillJob(res.item);
      setFillJobList((previous) => {
        const next = previous.map((item) => item.jobId === res.item.jobId ? res.item : item);
        return next.some((item) => item.jobId === res.item.jobId) ? next : [res.item, ...next];
      });
      setConfirmedFillJobIds((previous) => {
        const next = new Set(previous);
        next.delete(res.item.jobId);
        return next;
      });
      setOpenCandidatePickerKey(null);
    } catch (err: unknown) {
      setFillError(err instanceof Error ? err.message : "Could not undo manual selection");
    } finally {
      setFillOverrideAction(null);
    }
  };

  const handleRetryMatch = async (jobId: string) => {
    try {
      const res = await api.cocMatchRetryJob(jobId);
      setCurrentMatchJob(res.item);
      setMatchPollId(res.item.jobId);
    } catch (err: unknown) {
      setMatchError(err instanceof Error ? err.message : "Retry failed");
    }
  };

  const handleOpenReport = async (jobId: string) => {
    const actionId = `${jobId}:view`;
    const reportWindow = window.open("", "_blank");
    if (!reportWindow) {
      setMatchError("Allow pop-ups and try again.");
      return;
    }
    setReportAction(actionId);
    setMatchError(null);
    try {
      const blob = await api.cocMatchGetReport(jobId);
      const url = URL.createObjectURL(blob);
      reportWindow.location.href = url;
      window.setTimeout(() => URL.revokeObjectURL(url), 60_000);
    } catch (err: unknown) {
      reportWindow.close();
      setMatchError(err instanceof Error ? err.message : "Could not open report");
    } finally {
      setReportAction(null);
    }
  };

  const handleDownloadReport = async (jobId: string) => {
    const actionId = `${jobId}:download`;
    setReportAction(actionId);
    setMatchError(null);
    try {
      const blob = await api.cocMatchGetReport(jobId, true);
      downloadBlob(blob, `coc_report_${jobId}.html`);
    } catch (err: unknown) {
      setMatchError(err instanceof Error ? err.message : "Could not download report");
    } finally {
      setReportAction(null);
    }
  };

  const handleDownloadPdfs = async (jobId: string) => {
    setReportAction(`${jobId}:pdfs`);
    setMatchError(null);
    try {
      downloadBlob(await api.cocMatchGetPdfPackage(jobId), `COC_${jobId}.zip`);
    } catch {
      setMatchError("PDF download unavailable. Run the PDF comparison again.");
    } finally {
      setReportAction(null);
    }
  };

  function renderPdfDownload(job: CocMatchJob) {
    if (!job.pdfDownloadCount) return null;
    return <button className="btn btn-sm btn-secondary" type="button" disabled={reportAction !== null} onClick={() => void handleDownloadPdfs(job.jobId)}>
      {reportAction === `${job.jobId}:pdfs` ? "Downloading…" : `Download PDFs (${job.pdfDownloadCount})`}
    </button>;
  }

  const handleDownloadFillWorkbook = async (job: CocFillJob) => {
    setFillDownloadAction(job.jobId);
    setFillError(null);
    try {
      const blob = await api.cocFillGetWorkbook(job.jobId);
      downloadBlob(blob, fillWorkbookDownloadName(job));
    } catch (err: unknown) {
      setFillError(err instanceof Error ? err.message : "Could not download the completed file");
    } finally {
      setFillDownloadAction(null);
    }
  };

  const matchReady = Boolean(matchExcelFile && (matchSource === "library" || archiveFile) && country.trim());
  const fillReady = Boolean(fillExcelFile && fillPdfFile);
  const displayMatchJob = currentMatchJob ?? matchJobList[0] ?? null;
  const displayFillJob = currentFillJob ?? fillJobList[0] ?? null;

  return (
    <section className="crud-shell" style={{ padding: 24, maxWidth: 1180, margin: "0 auto" }}>
      <DeckFloatingDrawer
        open={controlOpen}
        onOpenChange={setControlOpen}
        triggerPrimary={activeMode === "match" ? "COC comparison" : "COC autofill"}
        triggerSecondaryOpen="Hide controls"
        triggerSecondaryClosed="Show controls"
        eyebrow="COC Workbench"
        title="COC workspace controls"
        ariaLabel="COC workspace controls"
        footer={(
          <>
            <span className="market-scan-toolbar-chip">{activeMode === "match" ? "Compare" : "Fill"}</span>
            <span className="market-scan-toolbar-chip">
              {activeMode === "match" ? `${matchJobList.length} comparisons` : `${fillJobList.length} autofill jobs`}
            </span>
            {activeMode === "fill" ? (
              <span className="market-scan-toolbar-chip">{fillStrategyLabel(conflictStrategy)}</span>
            ) : null}
            {activeMode === "fill" ? (
              <span className="market-scan-toolbar-chip">Scan all sheets automatically</span>
            ) : null}
          </>
        )}
      >
        <DeckControlTabs
          tabs={WORKSPACE_TABS}
          activeKey={activeMode}
          onChange={setActiveMode}
          ariaLabel="COC workspace tabs"
        />
        {activeMode === "match" ? renderMatchControls() : renderFillControls()}
      </DeckFloatingDrawer>

      <header style={heroStyle}>
        <div>
          <span className="market-scan-panel-eyebrow">Product Deck</span>
          <h1 style={{ margin: "4px 0", fontSize: 28 }}>COC workspace</h1>
          <p style={{ margin: 0, color: "#64748b", fontSize: 14 }}>
            Compare COC files and fill WVTA and COC numbers in shipping lists using the WVTA reference table.
          </p>
        </div>
      </header>

      {user?.role === "admin" || user?.role === "editor" ? <details style={{ ...panelStyle, marginBottom: 16 }}>
        <summary>COC online library · Manage source archives</summary>
        <CocLibraryPanel />
      </details> : null}

      {activeMode === "match" && matchError ? (
        <div className="alert alert-error" style={{ marginBottom: 14 }}>{matchError} <button className="btn btn-sm btn-secondary" type="button" onClick={() => setControlOpen(true)}>Review inputs</button></div>
      ) : null}
      {activeMode === "fill" && fillError ? (
        <div className="alert alert-error" style={{ marginBottom: 14 }}>{fillError}</div>
      ) : null}

      <section style={dashboardGridStyle}>
        {activeMode === "match" ? (
          <div style={panelStyle}>
            <div style={panelHeaderStyle}>
              <strong>COC comparison status</strong>
              {displayMatchJob ? <span style={{ color: statusColor(displayMatchJob.status) }}>{statusLabel(displayMatchJob.status)}</span> : null}
            </div>
            {displayMatchJob ? renderMatchSummary(displayMatchJob) : <EmptyState text="No comparisons yet" />}
          </div>
        ) : (
          <div style={panelStyle}>
            <div style={panelHeaderStyle}>
              <strong>COC autofill status</strong>
              {displayFillJob ? <span style={{ color: statusColor(displayFillJob.status) }}>{statusLabel(displayFillJob.status)}</span> : null}
            </div>
            {displayFillJob ? renderFillSummary(displayFillJob) : <EmptyState text="No autofill jobs yet" />}
          </div>
        )}
      </section>

      <section style={historyGridStyle}>
        {activeMode === "match" ? renderMatchHistory() : renderFillHistory()}
      </section>
    </section>
  );

  function renderMatchControls() {
    return (
      <div style={controlPanelStyle}>
        <label style={fieldStyle}><span>PDF source</span><select value={matchSource} onChange={(event) => {
          const value = event.target.value;
          if (value === "upload" || value === "library" || value === "both") { setMatchSource(value); if (value !== "upload") setFileExt(".pdf"); }
        }}>
          <option value="upload">Uploaded ZIP/RAR</option><option value="library">Online library only</option><option value="both">Upload + library</option>
        </select></label>
        <div style={dropGridStyle}>
          <FileDropzone
            accept=".xlsx,.xlsm,.xls"
            label="Excel register"
            hint="Drop or select an Excel file"
            file={matchExcelFile}
            onFile={setMatchExcelFile}
            onClear={() => setMatchExcelFile(null)}
          />
          {matchSource !== "library" ? <FileDropzone
            accept=".zip,.rar"
            label="ZIP/RAR archive"
            hint="Drop or select an archive"
            file={archiveFile}
            onFile={setArchiveFile}
            onClear={() => setArchiveFile(null)}
          /> : null}
        </div>
        <label style={fieldStyle}>
          <span>Country code</span>
          <input
            type="text"
            placeholder="CZ / SK / HU"
            value={country}
            maxLength={10}
            onChange={(event) => setCountry(event.target.value.toUpperCase())}
          />
        </label>
        <label style={fieldStyle}>
          <span>Month</span>
          <input type="month" value={month} onChange={(event) => setMonth(event.target.value)} />
        </label>
        <div style={segmentedStyle} role="group" aria-label="COC file type">
          {([".pdf", ".xml"] as const).map((ext) => (
            <button
              key={ext}
              type="button"
              disabled={matchSource !== "upload" && ext === ".xml"}
              className={`btn btn-sm ${fileExt === ext ? "btn-primary" : "btn-secondary"}`}
              onClick={() => setFileExt(ext)}
            >
              {ext.toUpperCase().slice(1)}
            </button>
          ))}
        </div>
        <button className="btn btn-primary" type="button" disabled={!matchReady || matchUploading} onClick={() => void handleMatchUpload()}>
          {matchUploading ? "Uploading…" : "Start comparison"}
        </button>
        {matchUploadDetail ? <small style={hintStyle}>{matchUploadDetail}</small> : null}
      </div>
    );
  }

  function renderFillControls() {
    return (
      <div style={controlPanelStyle}>
        <div style={dropGridStyle}>
          <FileDropzone
            accept=".xlsx,.xlsm"
            label="Shipping list (Excel)"
            hint="Drop or select a shipping list"
            file={fillExcelFile}
            onFile={setFillExcelFile}
            onClear={() => setFillExcelFile(null)}
          />
          <FileDropzone
            accept=".pdf"
            label="WVTA reference PDF"
            hint="Drop or select a PDF"
            file={fillPdfFile}
            onFile={setFillPdfFile}
            onClear={() => setFillPdfFile(null)}
          />
        </div>
        <label style={fieldStyle}>
          <span>Conflict policy</span>
          <select value={conflictStrategy} onChange={(event) => setConflictStrategy(event.target.value as "date_country" | "strict")}>
            <option value="date_country">Narrow by production date and country</option>
            <option value="strict">Require a unique match or flag a conflict</option>
          </select>
        </label>
        <label style={checkboxStyle}>
          <input
            type="checkbox"
            checked={overwriteExisting}
            onChange={(event) => setOverwriteExisting(event.target.checked)}
          />
          <span>Overwrite existing WVTA / COC values</span>
        </label>
        <label style={checkboxStyle}>
          <input
            type="checkbox"
            checked={includeResultSheet}
            onChange={(event) => setIncludeResultSheet(event.target.checked)}
          />
          <span>Include the autofill results sheet</span>
        </label>
        <button className="btn btn-primary" type="button" disabled={!fillReady || fillUploading} onClick={() => void handleFillUpload()}>
          {fillUploading ? "Uploading…" : "Start autofill"}
        </button>
        {fillUploadDetail ? <small style={hintStyle}>{fillUploadDetail}</small> : null}
      </div>
    );
  }

  function renderMatchSummary(job: CocMatchJob) {
    const running = job.status !== "success" && job.status !== "failed";
    const failureResult = fallbackFailureResult(job);
    return (
      <div style={matchSummaryBodyStyle}>
        <div style={matchMetricsGridStyle}>
          <StatusMetricCard label="Total rows" value={job.totalRows ?? "-"} />
          <StatusMetricCard label="Matched" value={job.matchedCount ?? "-"} tone="success" />
          <StatusMetricCard label="Missing" value={job.missingCount ?? "-"} tone="danger" />
          <StatusMetricCard label="Coverage" value={job.coverageRate != null ? `${job.coverageRate}%` : "-"} tone="info" />
        </div>
        <div style={matchDetailStyle}>
          <div style={matchDetailHeaderStyle}>
            <strong>Current job</strong>
            <span style={{ color: statusColor(job.status), fontWeight: 700 }}>{statusLabel(job.status)}</span>
          </div>
          <div style={matchMetaGridStyle}>
            <MatchMetaItem label="Country / month" value={`${englishLabel(job.country || "-")} / ${job.month || "-"}`} />
            <MatchMetaItem label="File type" value={(job.fileExt || "-").replace(".", "").toUpperCase()} />
            <MatchMetaItem label="Difference" value={running ? "Processing" : cocDifferenceLabel(job.differenceType)} />
            <MatchMetaItem label="Extra in archive" value={job.extraFileCount ?? "-"} />
            <MatchMetaItem label="Excel" value={job.excelFilename || "-"} />
            <MatchMetaItem label="Archive" value={job.archiveFilename || "-"} />
          </div>
          <div style={matchActionRowStyle}>
            {job.status === "success" ? (
              <>
                <button className="btn btn-sm btn-primary" type="button" disabled={reportAction !== null} onClick={() => void handleOpenReport(job.jobId)}>
                  {reportAction === `${job.jobId}:view` ? "Opening…" : "View report"}
                </button>
                <button className="btn btn-sm btn-secondary" type="button" disabled={reportAction !== null} onClick={() => void handleDownloadReport(job.jobId)}>
                  {reportAction === `${job.jobId}:download` ? "Downloading…" : "Download report"}
                </button>
                {renderPdfDownload(job)}
              </>
            ) : null}
            {job.status === "failed" ? (
              renderMatchRetryControl(job, "btn btn-sm btn-danger")
            ) : null}
            <span style={hintStyle}>Created: {formatDateTime(job.createdAt)}</span>
          </div>
          {job.inputWarning ? <div style={matchWarningPanelStyle}>Input notice: {job.inputWarning.startsWith("压缩包内没有找到 ")
            ? `No ${job.fileExt.toUpperCase()} COC files found. All VINs will be reported as missing. Check the file type.`
            : job.inputWarning}</div> : null}
          {job.pdfDownloadCount ? <div style={hintStyle}>PDF package: {job.pdfDownloadCount} VINs · Missing: {job.missingCount ?? 0} · No library import required</div> : null}
          {job.status === "success" && job.fileExt === ".pdf" && !job.pdfDownloadCount ? <div style={hintStyle}>No matching PDF package retained. Check VINs and files, then run the comparison again.</div> : null}
          {failureResult ? renderMatchFailurePanel(failureResult) : null}
        </div>
      </div>
    );
  }

  function renderMatchFailurePanel(failure: CocMatchFailureResult) {
    return (
      <div style={matchFailurePanelStyle}>
        <div style={matchFailureHeaderStyle}>
          <strong>Failure details</strong>
          <span>{cocLabel(failure.stageLabel || failure.stage || "Job failed")}</span>
        </div>
        <div style={matchFailureMessageStyle}>{cocLabel(failure.message || "Job failed.")}</div>
        <div style={matchFailureSuggestionStyle}>Suggested action: {cocLabel(failure.suggestion || "Correct the files and try again.")}</div>
        <div style={matchMetaGridStyle}>
          <MatchMetaItem label="Excel" value={failure.excelFilename || "-"} />
          <MatchMetaItem label="Archive" value={failure.archiveFilename || "-"} />
          <MatchMetaItem label="Country / month" value={`${englishLabel(failure.country || "-")} / ${failure.month || "-"}`} />
          <MatchMetaItem label="Failed at" value={failure.failedAt ? formatDateTime(failure.failedAt) : "-"} />
        </div>
      </div>
    );
  }

  function renderFillSummary(job: CocFillJob) {
    const running = job.status !== "success" && job.status !== "failed";
    const previewConfirmed = confirmedFillJobIds.has(job.jobId);
    const pendingCandidateCount = pendingCandidateCountForJob(job.jobId);
    return (
      <div style={{ display: "grid", gap: 12 }}>
        <div style={metricsGridStyle}>
          <StatusMetricCard
            label="Detected"
            value={job.totalRows ?? "-"}
            active={fillPreviewStatusFilter === "all"}
            onClick={() => handleFillPreviewFilterClick("all")}
          />
          <StatusMetricCard
            label="Fill"
            value={job.filledCount ?? "-"}
            tone="success"
            active={fillPreviewStatusFilter === "filled"}
            onClick={() => handleFillPreviewFilterClick("filled")}
          />
          <StatusMetricCard
            label="Unmatched"
            value={job.notFoundCount ?? "-"}
            tone="danger"
            active={fillPreviewStatusFilter === "not_found"}
            onClick={() => handleFillPreviewFilterClick("not_found")}
          />
          <StatusMetricCard
            label="Conflict"
            value={job.ambiguousCount ?? "-"}
            tone="warning"
            active={fillPreviewStatusFilter === "ambiguous"}
            onClick={() => handleFillPreviewFilterClick("ambiguous")}
          />
          <StatusMetricCard
            label="Skipped"
            value={job.skippedExistingCount ?? "-"}
            active={fillPreviewStatusFilter === "skipped_existing"}
            onClick={() => handleFillPreviewFilterClick("skipped_existing")}
          />
        </div>
        <div style={{ color: "#64748b", fontSize: 13 }}>
          {running
            ? `Stage: ${job.phase || "pending"}`
            : `Unique materials: ${job.uniqueMaterialCount ?? "-"} · Existing values skipped: ${job.skippedExistingCount ?? "-"} · PDF records: ${job.pdfRecordCount ?? "-"}`}
        </div>
        {job.status === "success" ? (
          <>
            {renderFillPreview(job)}
            <div style={{ display: "flex", gap: 8, flexWrap: "wrap", alignItems: "center" }}>
              {pendingCandidateCount > 0 ? (
                <>
                  <button
                    className="btn btn-sm btn-primary"
                    type="button"
                    disabled={fillOverrideAction !== null}
                    onClick={() => void handleConfirmFillCandidates(job)}
                  >
                    {fillOverrideAction === `${job.jobId}:batch` ? "Confirming…" : `Confirm selections (${pendingCandidateCount})`}
                  </button>
                  <button
                    className="btn btn-sm btn-secondary"
                    type="button"
                    disabled={fillOverrideAction !== null}
                    onClick={() => clearPendingFillCandidateSelections(job.jobId)}
                  >
                    Clear pending choices
                  </button>
                </>
              ) : null}
              {previewConfirmed ? (
                <button
                  className="btn btn-sm btn-primary"
                  type="button"
                  disabled={fillDownloadAction !== null}
                  onClick={() => void handleDownloadFillWorkbook(job)}
                >
                  {fillDownloadAction === job.jobId ? "Downloading…" : "Download completed Excel"}
                </button>
              ) : (
                <button
                  className="btn btn-sm btn-primary"
                  type="button"
                  disabled={pendingCandidateCount > 0}
                  onClick={() => handleConfirmFillPreview(job.jobId)}
                >
                  Confirm preview
                </button>
              )}
              <span style={hintStyle}>
                {pendingCandidateCount > 0 ? "Confirm selections before confirming the preview" : previewConfirmed ? "Preview confirmed" : "Confirm to download"}
              </span>
            </div>
          </>
        ) : null}
        {job.status === "failed" && job.error ? <small style={{ color: "#dc2626" }}>{cocLabel(job.error)}</small> : null}
      </div>
    );
  }

  function renderFillPreview(job: CocFillJob) {
    const groups = getFillPreviewGroups(job);
    const filteredGroups: CocFillSheetPreviewGroup[] = groups
      .map((group) => ({
        key: `${job.jobId}:${group.sheetName}`,
        sheetName: group.sheetName,
        title: group.sheetName,
        metrics: [
          { label: "Detected", value: group.totalRows },
          { label: "Fill", value: group.filledCount },
          { label: "Unmatched", value: group.notFoundCount },
          { label: "Conflict", value: group.ambiguousCount },
          { label: "Skipped", value: group.skippedExistingCount },
        ],
        rows: fillPreviewStatusFilter === "all"
          ? group.decisions
          : group.decisions.filter((decision) => decision.status === fillPreviewStatusFilter),
        truncated: group.truncated,
        previewLimit: group.previewLimit,
      }))
      .filter((group) => group.rows.length > 0);
    const previewTouched = touchedFillPreviewJobIds.has(job.jobId);
    return (
      <SheetGroupedPreview<CocFillDecision, CocFillSheetPreviewGroup>
        title="Autofill preview"
        groups={filteredGroups}
        columns={FILL_PREVIEW_COLUMNS}
        expandedGroupKeys={expandedFillPreviewSheets}
        previewTouched={previewTouched}
        emptyText="No preview rows match the filters"
        onToggleGroup={(group, expanded) => toggleFillPreviewSheet(job.jobId, group.sheetName, expanded)}
        toolbar={(
          <>
            <span>{fillPreviewFilterLabel(fillPreviewStatusFilter)} · {filteredGroups.length} / {groups.length} sheets</span>
            {(["all", "filled", "not_found", "ambiguous", "skipped_existing"] as FillPreviewStatusFilter[]).map((filter) => (
              <button
                key={filter}
                type="button"
                style={{
                  ...previewFilterButtonStyle,
                  ...(fillPreviewStatusFilter === filter ? previewFilterButtonActiveStyle : null),
                }}
                onClick={() => handleFillPreviewFilterClick(filter)}
              >
                {fillPreviewFilterButtonLabel(filter)}
              </button>
            ))}
          </>
        )}
        renderTruncated={(group) => (
          job.includeResultSheet
            ? `This sheet previews the first ${group.previewLimit ?? group.rows.length} rows only. See the autofill results sheet in the downloaded file for all rows.`
            : `This sheet previews the first ${group.previewLimit ?? group.rows.length} rows only.`
        )}
        renderRow={(decision, index, group) => {
                            const pickerKey = fillDecisionKey(job.jobId, decision);
                            const candidates = decision.candidateRecords || [];
                            const pickerOpen = openCandidatePickerKey === pickerKey;
                            const pickerBusy = fillOverrideAction === pickerKey;
                            const pendingSelection = pendingFillCandidateSelections[pickerKey];
                            const pendingValues = pendingFillSelectionValues(pendingSelection);
                            const displayedWvta = pendingValues?.wvtaNo || decision.writtenWvta || "-";
                            const displayedCoc = pendingValues?.cocNo || decision.writtenCoc || "-";
                            const manualDraft = manualFillDrafts[pickerKey] || { wvtaNo: "", cocNo: "" };
                            return (
                              <tr key={`${group.sheetName}-${decision.rowNumber}-${decision.materialGroup}-${index}`}>
                                <td style={{ ...tdStyle, color: pendingSelection ? "#2563eb" : fillDecisionStatusColor(decision.status), fontWeight: 700 }}>
                                  {pendingSelection ? "Pending confirmation" : fillDecisionStatusLabel(decision.status)}
                                </td>
                                <td style={tdStyle}>{decision.rowNumber}</td>
                                <td style={tdStyle}>{decision.materialGroup}</td>
                                <td style={tdStyle}>{displayedWvta}</td>
                                <td style={tdStyle}>{displayedCoc}</td>
                                <td style={{ ...tdStyle, position: "relative" }}>
                                  {decision.status === "ambiguous" && candidates.length > 0 ? (
                                    <div style={candidatePickerWrapStyle}>
                                      <span style={candidateActionRowStyle}>
                                        <button
                                          className="btn btn-sm btn-secondary"
                                          type="button"
                                          disabled={fillOverrideAction !== null}
                                          onClick={() => setOpenCandidatePickerKey(pickerOpen ? null : pickerKey)}
                                        >
                                          {pendingSelection ? "Change selection" : `Select candidate (${candidates.length})`}
                                        </button>
                                        {pendingSelection ? (
                                          <button
                                            className="btn btn-sm btn-secondary"
                                            type="button"
                                            disabled={fillOverrideAction !== null}
                                            onClick={() => clearPendingFillCandidateSelection(job, decision)}
                                          >
                                            Clear selection
                                          </button>
                                        ) : null}
                                      </span>
                                      {pickerOpen ? (
                                        <div style={candidateMenuStyle}>
                                          {candidates.map((candidate, candidateIndex) => (
                                            <button
                                              key={candidateOptionKey(candidate, candidateIndex)}
                                              type="button"
                                              style={candidateOptionStyle}
                                              disabled={fillOverrideAction !== null}
                                              onClick={() => handleSelectFillCandidate(job, decision, candidate)}
                                            >
                                              <strong style={candidateOptionMainStyle}>{candidateMainText(candidate)}</strong>
                                              <span style={candidateOptionMetaStyle}>{candidateMetaText(candidate)}</span>
                                            </button>
                                          ))}
                                        </div>
                                      ) : null}
                                    </div>
                                  ) : decision.status === "not_found" ? (
                                    <div style={manualFillWrapStyle}>
                                      <input
                                        type="text"
                                        placeholder="Paste or enter WVTA"
                                        value={manualDraft.wvtaNo}
                                        onChange={(event) => handleManualFillDraftChange(job, decision, "wvtaNo", event.target.value)}
                                        onPaste={(event) => {
                                          const text = event.clipboardData.getData("text");
                                          const parsed = manualFillPasteParts(text);
                                          if (parsed.wvtaNo || parsed.cocNo) {
                                            event.preventDefault();
                                            handleManualFillPaste(job, decision, text);
                                          }
                                        }}
                                        style={manualFillInputStyle}
                                      />
                                      <input
                                        type="text"
                                        placeholder="Enter COC"
                                        value={manualDraft.cocNo}
                                        onChange={(event) => handleManualFillDraftChange(job, decision, "cocNo", event.target.value)}
                                        style={manualFillInputStyle}
                                      />
                                      <span style={candidateActionRowStyle}>
                                        <button
                                          className="btn btn-sm btn-secondary"
                                          type="button"
                                          disabled={fillOverrideAction !== null}
                                          onClick={() => handleStageManualFill(job, decision)}
                                        >
                                          Save manual entry for review
                                        </button>
                                        {pendingSelection ? (
                                          <button
                                            className="btn btn-sm btn-secondary"
                                            type="button"
                                            disabled={fillOverrideAction !== null}
                                            onClick={() => clearPendingFillCandidateSelection(job, decision)}
                                          >
                                            Clear selection
                                          </button>
                                        ) : null}
                                      </span>
                                    </div>
                                  ) : isManualFillDecision(decision) ? (
                                    <button
                                      className="btn btn-sm btn-secondary"
                                      type="button"
                                      disabled={fillOverrideAction !== null}
                                      onClick={() => void handleRevertFillCandidate(job, decision)}
                                    >
                                      {pickerBusy ? "Undoing…" : "Undo manual selection"}
                                    </button>
                                  ) : "-"}
                                </td>
                                <td style={{ ...tdStyle, whiteSpace: "normal", minWidth: 180 }}>
                                  {pendingSelection ? "Selection pending batch confirmation." : cocLabel(decision.reason)}
                                </td>
                              </tr>
                            );
        }}
      />
    );
  }

  function renderMatchHistory() {
    return (
      <div style={panelStyle}>
        <div style={panelHeaderStyle}>
          <strong>Comparison history</strong>
          <button className="btn btn-sm btn-secondary" type="button" onClick={refreshMatchJobs}>Refresh</button>
        </div>
        {matchJobList.length === 0 ? <EmptyState text="No comparisons yet" /> : (
          <div style={{ overflowX: "auto" }}>
            <table style={tableStyle}>
              <thead>
                <tr>
                  <th style={thStyle}>Country</th>
                  <th style={thStyle}>Month</th>
                  <th style={thStyle}>Status</th>
                  <th style={thStyle}>Matched</th>
                  <th style={thStyle}>Missing</th>
                  <th style={thStyle}>Coverage</th>
                  <th style={thStyle}>Failure details</th>
                  <th style={thStyle}>Actions</th>
                </tr>
              </thead>
              <tbody>
                {matchJobList.map((job) => (
                  <tr key={job.jobId}>
                    <td style={tdStyle}>{englishLabel(job.country)}</td>
                    <td style={tdStyle}>{job.month}</td>
                    <td style={{ ...tdStyle, color: statusColor(job.status), fontWeight: 700 }}>{statusLabel(job.status)}</td>
                    <td style={tdStyle}>{job.matchedCount ?? "-"}</td>
                    <td style={tdStyle}>{job.missingCount ?? "-"}</td>
                    <td style={tdStyle}>{job.coverageRate != null ? `${job.coverageRate}%` : "-"}</td>
                    <td style={{ ...tdStyle, whiteSpace: "normal", minWidth: 260 }}>
                      {renderMatchFailureCell(job)}
                    </td>
                    <td style={tdStyle}>{renderMatchActions(job)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    );
  }

  function renderMatchFailureCell(job: CocMatchJob) {
    const failure = fallbackFailureResult(job);
    if (!failure) return "-";
    return (
      <span style={{ display: "grid", gap: 2 }}>
        <strong style={{ color: "#991b1b", fontSize: 12 }}>{cocLabel(failure.stageLabel || failure.stage || "Job failed")}</strong>
        <span style={{ color: "#b91c1c", fontSize: 12, lineHeight: 1.35 }}>
          {cocLabel(failure.message || compactJobError(job.error))}
        </span>
      </span>
    );
  }

  function renderFillHistory() {
    return (
      <div style={panelStyle}>
        <div style={panelHeaderStyle}>
          <strong>Autofill history</strong>
          <button className="btn btn-sm btn-secondary" type="button" onClick={refreshFillJobs}>Refresh</button>
        </div>
        {fillJobList.length === 0 ? <EmptyState text="No autofill jobs yet" /> : (
          <div style={{ overflowX: "auto" }}>
            <table style={tableStyle}>
              <thead>
                <tr>
                  <th style={thStyle}>Status</th>
                  <th style={thStyle}>Detected rows</th>
                  <th style={thStyle}>Fill</th>
                  <th style={thStyle}>Unmatched</th>
                  <th style={thStyle}>Conflict</th>
                  <th style={thStyle}>Policy</th>
                  <th style={thStyle}>Created</th>
                  <th style={thStyle}>Actions</th>
                </tr>
              </thead>
              <tbody>
                {fillJobList.map((job) => (
                  <tr key={job.jobId}>
                    <td style={{ ...tdStyle, color: statusColor(job.status), fontWeight: 700 }}>{statusLabel(job.status)}</td>
                    <td style={tdStyle}>{job.totalRows ?? "-"}</td>
                    <td style={tdStyle}>{job.filledCount ?? "-"}</td>
                    <td style={tdStyle}>{job.notFoundCount ?? "-"}</td>
                    <td style={tdStyle}>{job.ambiguousCount ?? "-"}</td>
                    <td style={tdStyle}>{fillStrategyLabel(job.conflictStrategy)}</td>
                    <td style={tdStyle}>{formatDateTime(job.createdAt)}</td>
                    <td style={tdStyle}>{renderFillActions(job)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    );
  }

  function renderMatchActions(job: CocMatchJob) {
    if (job.status === "success") {
      return (
        <span style={{ display: "inline-flex", gap: 6 }}>
          <button className="btn btn-sm btn-secondary" type="button" disabled={reportAction !== null} onClick={() => void handleOpenReport(job.jobId)}>View</button>
          <button className="btn btn-sm btn-secondary" type="button" disabled={reportAction !== null} onClick={() => void handleDownloadReport(job.jobId)}>Download</button>
          {renderPdfDownload(job)}
        </span>
      );
    }
    if (job.status === "failed") {
      return renderMatchRetryControl(job, "btn btn-sm btn-secondary");
    }
    return "-";
  }

  function renderMatchRetryControl(job: CocMatchJob, className: string) {
    const failure = fallbackFailureResult(job);
    const retryable = failure?.retryable !== false;
    const label = cocLabel(failure?.actionLabel || (retryable ? "Retry" : "Upload again"));
    if (!retryable) {
      return (
        <button className="btn btn-sm btn-secondary" type="button" disabled title="Correct the source file and upload again.">
          {label}
        </button>
      );
    }
    return (
      <button className={className} type="button" onClick={() => void handleRetryMatch(job.jobId)}>
        {label}
      </button>
    );
  }

  function renderFillActions(job: CocFillJob) {
    if (job.status !== "success") return "-";
    if (!confirmedFillJobIds.has(job.jobId)) {
      return (
        <button
          className="btn btn-sm btn-secondary"
          type="button"
          onClick={() => handlePreviewFillJob(job)}
        >
          Preview
        </button>
      );
    }
    return (
      <button
        className="btn btn-sm btn-secondary"
        type="button"
        disabled={fillDownloadAction !== null}
        onClick={() => void handleDownloadFillWorkbook(job)}
      >
        Download
      </button>
    );
  }
}

function fillWorkbookDownloadName(job: CocFillJob): string {
  const filename = job.excelFilename.trim();
  return filename || `coc_fill_${job.jobId}.xlsx`;
}

const heroStyle: CSSProperties = {
  display: "flex",
  justifyContent: "space-between",
  alignItems: "flex-start",
  gap: 16,
  marginBottom: 18,
};

const dashboardGridStyle: CSSProperties = {
  display: "grid",
  gridTemplateColumns: "repeat(auto-fit, minmax(320px, 1fr))",
  gap: 16,
  marginBottom: 16,
};

const historyGridStyle: CSSProperties = {
  display: "grid",
  gap: 16,
};

const panelStyle: CSSProperties = {
  background: "white",
  border: "1px solid #e2e8f0",
  borderRadius: 8,
  overflow: "hidden",
  boxShadow: "0 1px 3px rgba(15, 23, 42, 0.08)",
};

const panelHeaderStyle: CSSProperties = {
  display: "flex",
  alignItems: "center",
  justifyContent: "space-between",
  gap: 10,
  padding: "14px 16px",
  borderBottom: "1px solid #e2e8f0",
};

const metricsGridStyle: CSSProperties = {
  display: "grid",
  gridTemplateColumns: "repeat(auto-fit, minmax(110px, 1fr))",
  gap: 8,
  padding: 12,
};

const matchSummaryBodyStyle: CSSProperties = {
  display: "grid",
  gridTemplateColumns: "repeat(auto-fit, minmax(300px, 1fr))",
  gap: 12,
  padding: 12,
  alignItems: "stretch",
};

const matchMetricsGridStyle: CSSProperties = {
  display: "grid",
  gridTemplateColumns: "repeat(2, minmax(0, 1fr))",
  gap: 8,
  alignContent: "start",
};

const matchDetailStyle: CSSProperties = {
  display: "grid",
  gap: 10,
  minWidth: 0,
  padding: 12,
  border: "1px solid #e2e8f0",
  borderRadius: 6,
  background: "#f8fafc",
};

const matchDetailHeaderStyle: CSSProperties = {
  display: "flex",
  justifyContent: "space-between",
  alignItems: "center",
  gap: 10,
  color: "#111827",
};

const matchMetaGridStyle: CSSProperties = {
  display: "grid",
  gridTemplateColumns: "repeat(auto-fit, minmax(138px, 1fr))",
  gap: 8,
};

const matchMetaItemStyle: CSSProperties = {
  display: "grid",
  gap: 3,
  minWidth: 0,
};

const matchMetaValueStyle: CSSProperties = {
  color: "#111827",
  fontSize: 13,
  lineHeight: 1.35,
  minWidth: 0,
  overflowWrap: "anywhere",
};

const matchActionRowStyle: CSSProperties = {
  display: "flex",
  alignItems: "center",
  gap: 8,
  flexWrap: "wrap",
  paddingTop: 2,
};

const matchFailurePanelStyle: CSSProperties = {
  display: "grid",
  gap: 8,
  padding: 10,
  border: "1px solid rgba(220, 38, 38, 0.22)",
  borderRadius: 6,
  background: "rgba(254, 242, 242, 0.86)",
};

const matchWarningPanelStyle: CSSProperties = {
  padding: 10,
  border: "1px solid rgba(217, 119, 6, 0.24)",
  borderRadius: 6,
  background: "rgba(255, 251, 235, 0.9)",
  color: "#92400e",
  fontSize: 12,
  lineHeight: 1.45,
  overflowWrap: "anywhere",
};

const matchFailureHeaderStyle: CSSProperties = {
  display: "flex",
  alignItems: "center",
  justifyContent: "space-between",
  gap: 8,
  color: "#991b1b",
  fontSize: 12,
  fontWeight: 800,
};

const matchFailureMessageStyle: CSSProperties = {
  color: "#b91c1c",
  fontSize: 12,
  lineHeight: 1.45,
  overflowWrap: "anywhere",
};

const matchFailureSuggestionStyle: CSSProperties = {
  color: "#7f1d1d",
  fontSize: 12,
  lineHeight: 1.45,
  overflowWrap: "anywhere",
};

const previewFilterButtonStyle: CSSProperties = {
  border: "1px solid #cbd5e1",
  borderRadius: 6,
  background: "#ffffff",
  color: "#475569",
  padding: "4px 8px",
  fontSize: 12,
  fontWeight: 700,
  cursor: "pointer",
};

const previewFilterButtonActiveStyle: CSSProperties = {
  borderColor: "#2563eb",
  background: "#eff6ff",
  color: "#1d4ed8",
};

const candidatePickerWrapStyle: CSSProperties = {
  position: "relative",
  display: "inline-block",
};

const candidateActionRowStyle: CSSProperties = {
  display: "inline-flex",
  gap: 6,
  alignItems: "center",
  flexWrap: "wrap",
};

const candidateMenuStyle: CSSProperties = {
  position: "absolute",
  top: "calc(100% + 6px)",
  left: 0,
  zIndex: 20,
  width: 520,
  maxWidth: "70vw",
  maxHeight: 420,
  overflowY: "auto",
  border: "1px solid #bfdbfe",
  borderRadius: 8,
  background: "#ffffff",
  boxShadow: "0 18px 36px rgba(15, 23, 42, 0.18)",
  padding: 6,
};

const candidateOptionStyle: CSSProperties = {
  width: "100%",
  display: "grid",
  gap: 3,
  padding: "7px 8px",
  border: 0,
  borderRadius: 6,
  background: "#ffffff",
  color: "#111827",
  cursor: "pointer",
  textAlign: "left",
  font: "inherit",
};

const candidateOptionMainStyle: CSSProperties = {
  fontSize: 12,
  lineHeight: 1.25,
  color: "#111827",
  whiteSpace: "normal",
};

const candidateOptionMetaStyle: CSSProperties = {
  color: "#64748b",
  fontSize: 11,
  lineHeight: 1.25,
  whiteSpace: "normal",
};

const manualFillWrapStyle: CSSProperties = {
  display: "grid",
  gap: 6,
  width: 300,
  maxWidth: "38vw",
};

const manualFillInputStyle: CSSProperties = {
  width: "100%",
  minWidth: 0,
  border: "1px solid #cbd5e1",
  borderRadius: 6,
  padding: "5px 7px",
  fontSize: 12,
};

const controlPanelStyle: CSSProperties = {
  display: "grid",
  gap: 12,
};

const dropGridStyle: CSSProperties = {
  display: "grid",
  gridTemplateColumns: "repeat(auto-fit, minmax(160px, 1fr))",
  gap: 10,
};

const fieldStyle: CSSProperties = {
  display: "grid",
  gap: 5,
  color: "#475569",
  fontSize: 12,
  fontWeight: 700,
};

const checkboxStyle: CSSProperties = {
  display: "flex",
  alignItems: "center",
  gap: 8,
  color: "#475569",
  fontSize: 12,
  fontWeight: 700,
};

const segmentedStyle: CSSProperties = {
  display: "flex",
  gap: 8,
  flexWrap: "wrap",
};

const hintStyle: CSSProperties = {
  color: "#64748b",
  fontSize: 12,
};

const tableStyle: CSSProperties = {
  width: "100%",
  borderCollapse: "collapse",
};

const thStyle: CSSProperties = {
  textAlign: "left",
  padding: "10px 12px",
  fontSize: 11,
  fontWeight: 700,
  color: "#64748b",
  background: "#f8fafc",
  textTransform: "uppercase",
  whiteSpace: "nowrap",
};

const tdStyle: CSSProperties = {
  padding: "10px 12px",
  borderTop: "1px solid #f1f5f9",
  fontSize: 13,
  whiteSpace: "nowrap",
};
