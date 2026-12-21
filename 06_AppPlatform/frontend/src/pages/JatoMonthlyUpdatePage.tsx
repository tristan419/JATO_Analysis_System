import {
  ChangeEvent,
  DragEvent,
  FormEvent,
  KeyboardEvent,
  type ReactElement,
  ReactNode,
  useCallback,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
} from "react";
import { Link, useNavigate, useSearchParams } from "react-router-dom";

import { api } from "../api/client";
import { request } from "../api/core";
import { useAuth } from "../contexts/AuthContext";
import { isCandidatePreviewOrigin } from "../utils/candidateRuntime";
import { isAdminRole } from "../utils/pageNavigation";
import { CollapsibleDeckHero } from "../components/CollapsibleDeckHero";
import {
  ConfirmDialog,
  type ConfirmDialogError,
  type ConfirmDialogTone,
} from "../components/ConfirmDialog";
import { LoadingSurface } from "../components/LoadingSurface";
import { TaskFilm } from "../components/TaskFilm";
import type {
  JatoHistoricalReclassificationDecision,
  JatoHistoricalReclassificationDecisionInput,
  JatoHistoricalReclassificationCountryReport,
  JatoHistoricalReclassificationReport,
  JatoMonthlyUpdateBaselinePromotionResult,
  JatoMonthlyUpdateConflictSample,
  JatoMonthlyUpdateCleanupResult,
  JatoMonthlyUpdateJob,
  JatoMonthlyUpdateMaintenanceStatus,
  JatoMonthlyUpdateActivityRecheck,
  JatoMonthlyUpdateActivityUpload,
  JatoMonthlyUpdateReviewBundle,
  JatoMonthlyUpdateReviewFinding,
  JatoMonthlyUpdateReviewIssue,
  JatoMonthlyUpdateStorageMetric,
  JatoMonthlyUpdateUploadProgress,
  PublishBlocker,
} from "../types";
import {
  buildMonthlyUpdateArtifactEntries,
  formatMonthlyUpdateFileSize,
  formatMonthlyUpdateNumber,
  formatMonthlyUpdatePhase,
  formatMonthlyUpdateSeconds,
  formatMonthlyUpdateTimestamp,
  getMonthlyUpdateStatusBadgeClass,
  getMonthlyUpdateUploadStageLabel,
  isMonthlyUpdateUploadFilenameAccepted,
  shouldPollMonthlyUpdateJobs,
} from "../utils/jatoMonthlyUpdate";

type ReviewIssueState = {
  jobId: string;
  issue: JatoMonthlyUpdateReviewIssue;
};

type JatoConfirmationAction =
  | "cancel_job"
  | "abandon_upload"
  | "retry_upload"
  | "resume_smart_merge"
  | "resolve_historical_reclassification"
  | "publish_candidate"
  | "rollback_publish"
  | "smart_merge";

type JatoConfirmationRequest = {
  action: JatoConfirmationAction;
  title: string;
  description: ReactNode;
  content: ReactNode;
  cancelLabel: string;
  confirmLabel: string;
  loadingLabel: string;
  tone?: ConfirmDialogTone;
  execute: () => Promise<void>;
};

type ConfirmationFact = {
  label: string;
  value: string;
};

function ConfirmationFacts({ items }: { items: ConfirmationFact[] }) {
  return (
    <dl className="confirm-dialog-facts">
      {items.map((item) => (
        <div key={`${item.label}-${item.value}`}>
          <dt>{item.label}</dt>
          <dd>{item.value}</dd>
        </div>
      ))}
    </dl>
  );
}

function recordString(
  record: Record<string, unknown>,
  key: string,
): string | undefined {
  const value = record[key];
  return typeof value === "string" && value.trim() ? value.trim() : undefined;
}

function parseConfirmationError(error: unknown): ConfirmDialogError {
  const rawMessage = error instanceof Error ? error.message : String(error);
  const statusMatch = rawMessage.match(/^(\d{3})\s+([\s\S]+)$/);
  const statusCode = statusMatch ? Number(statusMatch[1]) : undefined;
  const detailText = statusMatch?.[2]?.trim() || rawMessage;
  let detail: Record<string, unknown> | null = null;
  try {
    const parsed: unknown = JSON.parse(detailText);
    if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
      detail = parsed as Record<string, unknown>;
    }
  } catch {
    detail = null;
  }

  const blockerType = detail ? recordString(detail, "blockerType") : undefined;
  const ruleId = detail ? recordString(detail, "ruleId") : undefined;
  const target = detail ? recordString(detail, "target") : undefined;
  const suggestedAction = detail ? recordString(detail, "suggestedAction") : undefined;
  const sourceFeedback = detail ? recordString(detail, "sourceFeedback") : undefined;
  const structuredMessage = detail ? recordString(detail, "message") : undefined;
  const containsHtmlDocument = /<(?:!doctype|html|head|body)\b/i.test(
    structuredMessage || detailText
  );
  const message = containsHtmlDocument
    ? "网关未返回结构化失败原因。请先刷新任务状态确认操作是否已受理，不要立即重复提交。"
    : structuredMessage || detailText;
  const details = [
    statusCode ? { label: "HTTP 状态", value: String(statusCode) } : null,
    blockerType ? { label: "门禁类型", value: blockerType } : null,
    ruleId ? { label: "规则", value: ruleId } : null,
    target ? { label: "对象", value: target } : null,
    suggestedAction ? { label: "建议处理", value: suggestedAction } : null,
  ].filter((item): item is { label: string; value: string } => item !== null);

  let title = "操作未完成";
  if (statusCode === 401 || statusCode === 403) {
    title = "当前账号无权执行";
  } else if (statusCode === 409 || blockerType) {
    title = "数据门禁阻止了本次操作";
  } else if (statusCode !== undefined && statusCode >= 500) {
    title = "服务暂时未完成操作";
  }
  return {
    title,
    message,
    details: details.length > 0 ? details : undefined,
    sourceFeedback,
    retryBlocked: (
      (statusCode !== undefined && statusCode >= 500)
      || rawMessage.startsWith("网络请求失败：")
    ),
  };
}

function reviewIssueFromError(error: unknown): JatoMonthlyUpdateReviewIssue | null {
  if (typeof error !== "object" || error === null || !("reviewIssue" in error)) {
    return null;
  }
  const issue = error.reviewIssue;
  return typeof issue === "object" && issue !== null
    ? issue as JatoMonthlyUpdateReviewIssue
    : null;
}

const historicalReclassificationDecisionCopy: Record<
  JatoHistoricalReclassificationDecision,
  { title: string; description: string }
> = {
  use_latest: {
    title: "使用本次上传覆盖历史",
    description: "明确修订该国家上传中提供的历史月份；未提供的旧月份仍保留 active，不会累加。",
  },
  keep_active: {
    title: "保留当前 active 历史",
    description: "截至 active latest 的历史月份保持不变，只采用上传中的后续新月份。",
  },
};

const defaultHistoricalReclassificationDecision:
  JatoHistoricalReclassificationDecision = "keep_active";

function isAllowedHistoricalReclassificationDecision(
  countryReport: JatoHistoricalReclassificationCountryReport,
  decision: JatoHistoricalReclassificationDecision | undefined,
): decision is JatoHistoricalReclassificationDecision {
  return decision !== undefined && countryReport.allowedDecisions.includes(decision);
}

function effectiveHistoricalReclassificationDecision(
  countryReport: JatoHistoricalReclassificationCountryReport,
  overrides: Record<string, JatoHistoricalReclassificationDecision>,
): JatoHistoricalReclassificationDecision | undefined {
  const explicitDecision = overrides[countryReport.country];
  if (isAllowedHistoricalReclassificationDecision(
    countryReport,
    explicitDecision,
  )) {
    return explicitDecision;
  }
  const reportDefault = countryReport.defaultDecision
    ?? defaultHistoricalReclassificationDecision;
  return countryReport.allowedDecisions.includes(reportDefault)
    ? reportDefault
    : undefined;
}

function hasValidHistoricalReclassificationScope(
  report: JatoHistoricalReclassificationReport,
): boolean {
  const countryKeys = report.countries.map(
    (countryReport) => countryReport.country.trim().toLocaleLowerCase()
  );
  const requiredCountryCount = report.countries.filter(
    (countryReport) => countryReport.decisionRequired
  ).length;
  return (
    !countryKeys.some((country) => !country)
    && new Set(countryKeys).size === countryKeys.length
    && (
      report.status === "not_required"
        ? requiredCountryCount === 0
        : requiredCountryCount > 0
    )
  );
}

function reviewFindingBlockerType(
  finding: JatoMonthlyUpdateReviewFinding,
): string {
  const candidates = [
    finding.blockerType,
    finding.metrics.blockerType,
    finding.metrics.reason,
  ];
  for (const candidate of candidates) {
    if (typeof candidate === "string" && candidate.trim()) {
      return candidate.trim();
    }
  }
  return "";
}

function isBlockerResolvableByHistoricalReclassification(
  finding: JatoMonthlyUpdateReviewFinding,
  report: JatoHistoricalReclassificationReport,
): boolean {
  const countryMismatchCount = finding.metrics.countryMismatchCount;
  const targetKey = finding.target.trim().toLocaleLowerCase();
  if (
    finding.severity !== "blocker"
    || finding.scope !== "country"
    || finding.ruleId !== "SC011"
    || reviewFindingBlockerType(finding) !== "historical_sales_changed"
    || typeof countryMismatchCount !== "number"
    || !Number.isFinite(countryMismatchCount)
    || countryMismatchCount <= 0
    || !targetKey
  ) {
    return false;
  }
  return report.countries.some((countryReport) => (
    countryReport.decisionRequired
    && !countryReport.monthlyTotalsStable
    && countryReport.country.trim().toLocaleLowerCase() === targetKey
  ));
}

function historicalReclassificationBlockingFindings(
  findings: JatoMonthlyUpdateReviewFinding[],
  report: JatoHistoricalReclassificationReport,
): JatoMonthlyUpdateReviewFinding[] {
  return findings.filter((finding) => (
    finding.severity === "blocker"
    && !isBlockerResolvableByHistoricalReclassification(finding, report)
  ));
}

function isResolvedHistoricalReclassificationReady(
  report: JatoHistoricalReclassificationReport,
): boolean {
  if (
    report.status !== "resolved"
    || !hasValidHistoricalReclassificationScope(report)
  ) {
    return false;
  }
  const requiredCountries = report.countries.filter(
    (countryReport) => countryReport.decisionRequired
  );
  if (
    requiredCountries.length === 0
    || requiredCountries.some((countryReport) => (
      !isAllowedHistoricalReclassificationDecision(
        countryReport,
        countryReport.decision ?? undefined,
      )
    ))
  ) {
    return false;
  }
  const keepActiveCountries = requiredCountries.filter(
    (countryReport) => countryReport.decision === "keep_active"
  );
  if (report.resolutionValidation.length !== keepActiveCountries.length) {
    return false;
  }
  const validationByCountry = new Map(
    report.resolutionValidation.map(
      (validation) => [validation.country.trim().toLocaleLowerCase(), validation]
    )
  );
  return (
    validationByCountry.size === keepActiveCountries.length
    && keepActiveCountries.every((countryReport) => (
      validationByCountry.get(
        countryReport.country.trim().toLocaleLowerCase()
      )?.status === "pass"
    ))
  );
}

function formatReviewMetricValue(value: unknown): string {
  if (value === null || value === undefined || value === "") {
    return "-";
  }
  if (Array.isArray(value)) {
    return value.map((item) => formatReviewMetricValue(item)).join(", ");
  }
  if (typeof value === "object") {
    return Object.entries(value as Record<string, unknown>)
      .map(([key, item]) => `${key}: ${formatReviewMetricValue(item)}`)
      .join(" · ");
  }
  return String(value);
}

function formatReviewMetrics(metrics: Record<string, unknown>): string {
  const entries = Object.entries(metrics);
  if (entries.length === 0) {
    return "-";
  }
  return entries
    .map(([key, value]) => `${key}: ${formatReviewMetricValue(value)}`)
    .join(" · ");
}

async function copySourceFeedback(value: string): Promise<boolean> {
  if (!navigator.clipboard?.writeText) {
    return false;
  }
  try {
    await navigator.clipboard.writeText(value);
    return true;
  } catch {
    return false;
  }
}

function formatConflictSampleBusinessKey(
  businessKey: JatoMonthlyUpdateConflictSample["businessKey"]
): string {
  const entries = Object.entries(businessKey);
  if (entries.length === 0) {
    return "-";
  }
  return entries.map(([key, value]) => `${key}: ${formatReviewMetricValue(value)}`).join(" · ");
}

function formatDigestPreview(value: string | null | undefined): string {
  if (!value) {
    return "-";
  }
  return value.length > 24 ? `${value.slice(0, 10)}...${value.slice(-8)}` : value;
}

function formatUploadRoute(value: string | null | undefined): string {
  switch (value) {
    case "single_country":
      return "单国分区 Review";
    case "partial_country":
      return "多国分区 Review";
    case "full_batch":
      return "完整批次";
    default:
      return "待识别";
  }
}

function formatSampleKeyRecord(item: Record<string, unknown>): string {
  const entries = Object.entries(item);
  if (entries.length === 0) {
    return "-";
  }
  return entries.map(([key, value]) => `${key}: ${formatReviewMetricValue(value)}`).join(" · ");
}

function formatSampleKeyRecords(items: Record<string, unknown>[]): string {
  if (items.length === 0) {
    return "-";
  }
  return items.map((item) => `- ${formatSampleKeyRecord(item)}`).join("\n");
}

function formatSignedNumber(value: number): string {
  if (!Number.isFinite(value)) {
    return "0";
  }
  if (value > 0) {
    return `+${formatMonthlyUpdateNumber(value)}`;
  }
  if (value < 0) {
    return `-${formatMonthlyUpdateNumber(Math.abs(value))}`;
  }
  return "0";
}

function formatMonthlySalesChangeStatus(value: string): string {
  switch (value) {
    case "unchanged":
      return "持平";
    case "changed":
      return "变动";
    case "added":
      return "新增月份";
    case "removed":
      return "候选缺失";
    default:
      return value || "-";
  }
}

function sumStorageMetricBytes(metrics: JatoMonthlyUpdateStorageMetric[]): number {
  return metrics.reduce((total, metric) => total + metric.bytes, 0);
}

function formatCleanupTierLabel(tier: "safe" | "cautious"): string {
  return tier === "cautious" ? "谨慎删" : "安全删";
}

function isBaselinePromotionActive(
  promotion: JatoMonthlyUpdateBaselinePromotionResult | null
): boolean {
  return promotion?.status === "queued" || promotion?.status === "running";
}

function formatBaselinePromotionStatus(
  status: JatoMonthlyUpdateBaselinePromotionResult["status"]
): string {
  switch (status) {
    case "queued":
      return "排队中";
    case "running":
      return "保存中";
    case "success":
      return "已完成";
    case "failed":
      return "失败";
  }
}

function formatBaselinePromotionSuccess(
  promotion: JatoMonthlyUpdateBaselinePromotionResult
): string {
  return `已保存新的 baseline：${promotion.baselinePath ?? "-"}；latest month ${promotion.detectedLatestMonth ?? "-"}；自动归档旧 baseline ${promotion.archivedBaselineCount} 个。`;
}

function formatBaselinePromotionFailure(
  promotion: JatoMonthlyUpdateBaselinePromotionResult
): string {
  return (
    promotion.failureDigest?.sourceFeedback
    || promotion.failureDigest?.message
    || promotion.error
    || "baseline 保存失败，请查看 worker 日志后重试。"
  );
}

type PendingMaintenanceAction =
  | { kind: "promote-baseline" }
  | { kind: "cleanup"; cleanupTier: "safe" | "cautious" };

function UpdateScope({ disabled = false }: { disabled?: boolean }): ReactElement {
  const [params, setParams] = useSearchParams();
  const swiss = params.get("scope") === "swiss-regions";
  return <div className="tab-bar" role="group" aria-label="月更数据范围">
    <button type="button" aria-pressed={!swiss} className={swiss ? "tab-btn" : "tab-btn active"}
      disabled={disabled || !swiss} onClick={() => setParams({})}>全国 JATO</button>
    <button type="button" aria-pressed={swiss} className={swiss ? "tab-btn active" : "tab-btn"}
      disabled={disabled || swiss} onClick={() => setParams({ scope: "swiss-regions" })}>瑞士分州</button>
  </div>;
}

export default function JatoMonthlyUpdateRoute(): ReactElement {
  const { user } = useAuth();
  const admin = isAdminRole(user?.role);
  const [params] = useSearchParams();
  const sandbox = isCandidatePreviewOrigin(window.location);
  if (params.get("scope") === "swiss-regions") {
    return admin ? <SwissUpdate key={user?.username} sandbox={sandbox} />
      : <p className="alert" role="alert">瑞士分州月更仅限管理员。<Link to="/data/jato-monthly-update">返回全国月更</Link></p>;
  }
  if (sandbox) return <section className="crud-shell">
    {admin && <UpdateScope />}
    <h1>JATO Monthly Update</h1>
    <p className="alert">Candidate 已锁定全国月更，请到正式站操作。{admin && "瑞士分州可在此单独验证。"}</p>
  </section>;
  return <JatoMonthlyUpdatePage admin={admin} />;
}

type SwissPreview = { id: string; filename: string; added: string[]; replaced: string[] };

function SwissUpdate({ sandbox }: { sandbox: boolean }): ReactElement {
  const navigate = useNavigate();
  useLayoutEffect(() => {
    document.documentElement.scrollTop = 0;
  }, []);
  const [preview, setPreview] = useState<SwissPreview | null>(null);
  const [busy, setBusy] = useState<boolean>(false);
  const [error, setError] = useState<string>("");
  async function upload(file: File | SwissPreview): Promise<void> {
    setBusy(true);
    setError("");
    const body = new FormData();
    try {
      if (file instanceof File) {
        body.append("file", file);
        setPreview(await request<SwissPreview>("/msrp/swiss-regions/preview", { method: "POST", body }));
      } else {
        body.append("preview_id", file.id);
        await request("/msrp/swiss-regions/publish", { method: "POST", body });
        navigate("/market/swiss-regions", { replace: true });
      }
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "瑞士分州数据更新失败");
    } finally {
      setBusy(false);
    }
  }
  return <section className="crud-shell">
    <UpdateScope disabled={busy} />
    <header className="header-card dashboard-hero crud-hero">
      <div className="dashboard-hero-copy crud-hero-copy">
        <span className="page-kicker">06 / MSRP Admin</span>
        <h1>JATO Monthly Update</h1>
        <p>瑞士分州 · 上传后先核对新增和整月替换的月份，确认后更新地图，不计入全国销量。</p>
        {sandbox && <strong>仅在 Candidate 生效，不会同步至正式站。</strong>}
      </div>
    </header>
    <label className="card monthly-update-field">
      <span>上传含 Data Export 的瑞士分州完整月表（.xlsx）</span>
      <input type="file" accept=".xlsx" disabled={busy} onChange={event => {
        const file = event.target.files?.[0];
        if (file) void upload(file);
        event.target.value = "";
      }} />
    </label>
    {busy && !preview && <p role="status">正在上传并解析月度数据，请保持页面打开…</p>}
    {!preview && error && <p role="alert">{error}</p>}
    {preview && <ConfirmDialog title={sandbox ? "仅更新 Candidate 瑞士分州月报？" : "发布瑞士分州月报？"} description={preview.filename}
      cancelLabel="取消" confirmLabel={sandbox ? "确认更新 Candidate" : "确认发布"} loadingLabel="正在发布" submitting={busy}
      error={error ? { title: "发布失败", message: error } : null}
      onCancel={() => { setPreview(null); setError(""); }} onConfirm={() => void upload(preview)}>
      <p>新增月份：{preview.added.join("、") || "无"}</p>
      <p>整月替换：{preview.replaced.join("、") || "无"}</p>
      <p>保留未列出的月份，不修改全国 JATO 数据。</p>
    </ConfirmDialog>}
  </section>;
}

export function JatoMonthlyUpdatePage({ admin = false }: { admin?: boolean }): ReactElement {
  const [jobs, setJobs] = useState<JatoMonthlyUpdateJob[]>([]);
  const [selectedJobId, setSelectedJobIdState] = useState<string | null>(null);
  const [selectedJob, setSelectedJobState] = useState<JatoMonthlyUpdateJob | null>(null);
  const [jobsLoading, setJobsLoading] = useState(false);
  const [detailLoading, setDetailLoading] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [cleanupRunning, setCleanupRunning] = useState(false);
  const [maintenanceLoading, setMaintenanceLoading] = useState(false);
  const [activityLoading, setActivityLoading] = useState(false);
  const [activityResult, setActivityResult] = useState<JatoMonthlyUpdateActivityRecheck | null>(null);
  const [activityError, setActivityError] = useState("");
  const [retryingJobId, setRetryingJobId] = useState<string | null>(null);
  const [recheckingJobId, setRecheckingJobId] = useState<string | null>(null);
  const [cancellingJobId, setCancellingJobId] = useState<string | null>(null);
  const [publishingJobId, setPublishingJobId] = useState<string | null>(null);
  const [rollingBackJobId, setRollingBackJobId] = useState<string | null>(null);
  const [baselinePromotionSubmitting, setBaselinePromotionSubmitting] = useState(false);
  const [reviewLoadingJobId, setReviewLoadingJobId] = useState<string | null>(null);
  const [reviewRefreshSubmittingJobId, setReviewRefreshSubmittingJobId] = useState<string | null>(null);
  const [reviewIssue, setReviewIssue] = useState<ReviewIssueState | null>(null);
  const [
    resolvingHistoricalReclassificationJobId,
    setResolvingHistoricalReclassificationJobId,
  ] = useState<string | null>(null);
  const [copiedSourceFeedbackKey, setCopiedSourceFeedbackKey] = useState<string | null>(null);
  const [reviewBundle, setReviewBundle] = useState<JatoMonthlyUpdateReviewBundle | null>(null);
  const [
    historicalReclassificationDecisions,
    setHistoricalReclassificationDecisions,
  ] = useState<Record<string, JatoHistoricalReclassificationDecision>>({});
  const [selectedReviewCountry, setSelectedReviewCountry] = useState<string | null>(null);
  const [dragActive, setDragActive] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [cleanupResult, setCleanupResult] =
    useState<JatoMonthlyUpdateCleanupResult | null>(null);
  const [pendingMaintenanceAction, setPendingMaintenanceAction] =
    useState<PendingMaintenanceAction | null>(null);
  const [maintenanceNotice, setMaintenanceNotice] = useState("");
  const [maintenanceError, setMaintenanceError] = useState("");
  const [selectedCleanupTier, setSelectedCleanupTier] =
    useState<"safe" | "cautious">("safe");
  const [maintenanceStatus, setMaintenanceStatus] =
    useState<JatoMonthlyUpdateMaintenanceStatus | null>(null);
  const [baselinePromotion, setBaselinePromotion] =
    useState<JatoMonthlyUpdateBaselinePromotionResult | null>(null);
  const [uploadProgress, setUploadProgress] =
    useState<JatoMonthlyUpdateUploadProgress | null>(null);
  const [uploadFile, setUploadFile] = useState<File | null>(null);
  const [abandoningUpload, setAbandoningUpload] = useState(false);
  const [heroCollapsed, setHeroCollapsed] = useState(false);
  const [publishBlocker, setPublishBlocker] = useState<PublishBlocker | null>(null);
  const [smartMergingJobId, setSmartMergingJobId] = useState<string | null>(null);
  const [smartMergeResumeSubmittingJobId, setSmartMergeResumeSubmittingJobId] =
    useState<string | null>(null);
  const [confirmationRequest, setConfirmationRequest] =
    useState<JatoConfirmationRequest | null>(null);
  const [confirmationSubmitting, setConfirmationSubmitting] = useState(false);
  const [confirmationError, setConfirmationError] =
    useState<ConfirmDialogError | null>(null);
  const [infoCollapsed, setInfoCollapsed] = useState(true);
  const reviewRefreshRequestRef = useRef<{ jobId: string; requestId: string } | null>(null);
  const smartMergeResumeRequestRef = useRef<{ jobId: string; requestId: string } | null>(null);
  const confirmationSubmittingRef = useRef(false);
  const handledReviewRefreshOperationIdRef = useRef<string | null>(null);
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const watchedBaselinePromotionIdRef = useRef<string | null>(null);
  const abandonedUploadIdRef = useRef<string | null>(null);
  const selectedJobIdRef = useRef<string | null>(null);
  const jobListRequestRef = useRef(0);
  const jobDetailRequestRef = useRef<AbortController | null>(null);

  const selectJob = useCallback((jobId: string | null): void => {
    if (selectedJobIdRef.current === jobId) return;
    selectedJobIdRef.current = jobId;
    jobDetailRequestRef.current?.abort();
    jobDetailRequestRef.current = null;
    setSelectedJobIdState(jobId);
    setSelectedJobState((current) => current?.jobId === jobId ? current : null);
    setDetailLoading(jobId !== null);
  }, []);

  const applyJob = useCallback((job: JatoMonthlyUpdateJob | null): void => {
    if (job && job.jobId !== selectedJobIdRef.current) return;
    jobDetailRequestRef.current?.abort();
    jobDetailRequestRef.current = null;
    setSelectedJobState(job);
    setDetailLoading(false);
  }, []);

  function openConfirmation(request: JatoConfirmationRequest) {
    if (confirmationSubmittingRef.current) {
      return;
    }
    setConfirmationError(null);
    setConfirmationRequest(request);
  }

  function closeConfirmation() {
    if (confirmationSubmittingRef.current) {
      return;
    }
    setConfirmationError(null);
    setConfirmationRequest(null);
  }

  async function submitConfirmation() {
    if (!confirmationRequest || confirmationSubmittingRef.current) {
      return;
    }
    const request = confirmationRequest;
    confirmationSubmittingRef.current = true;
    setConfirmationSubmitting(true);
    setConfirmationError(null);
    try {
      await request.execute();
      setConfirmationRequest(null);
    } catch (err) {
      setConfirmationError(parseConfirmationError(err));
    } finally {
      confirmationSubmittingRef.current = false;
      setConfirmationSubmitting(false);
    }
  }

  function reviewRefreshBlocksMutation(job: JatoMonthlyUpdateJob): boolean {
    const operation = job.pendingOperation;
    return reviewRefreshSubmittingJobId === job.jobId
      || reviewRefreshRequestRef.current?.jobId === job.jobId
      || (
        operation?.type === "review_refresh"
        && (operation.status === "queued" || operation.status === "running")
      );
  }

  function guardReviewRefreshMutation(job: JatoMonthlyUpdateJob): boolean {
    if (!reviewRefreshBlocksMutation(job)) {
      return false;
    }
    setError("Review 正在隔离重建；完成并重新核对前不能修改 Candidate、审批或 active。");
    return true;
  }

  const refreshJobs = useCallback(async (preferredJobId?: string, silent = false) => {
    const requestId = ++jobListRequestRef.current;
    if (!silent) {
      setJobsLoading(true);
    }
    try {
      const response = await api.listJatoMonthlyUpdateJobs(30);
      if (requestId !== jobListRequestRef.current) return;
      setJobs(response.items);
      if (!selectedJobIdRef.current) {
        selectJob(preferredJobId ?? response.items[0]?.jobId ?? null);
      }
    } catch (err) {
      if (requestId === jobListRequestRef.current) setError((err as Error).message);
    } finally {
      if (requestId === jobListRequestRef.current) setJobsLoading(false);
    }
  }, [selectJob]);

  const loadJobDetail = useCallback(async (jobId: string, silent = false) => {
    if (jobId !== selectedJobIdRef.current || jobDetailRequestRef.current) return;
    const controller = new AbortController();
    jobDetailRequestRef.current = controller;
    if (!silent) {
      setDetailLoading(true);
    }
    try {
      const response = await api.getJatoMonthlyUpdateJob(jobId, controller.signal);
      if (controller === jobDetailRequestRef.current && jobId === selectedJobIdRef.current) {
        setSelectedJobState(response.item);
      }
    } catch (err) {
      if (!controller.signal.aborted && controller === jobDetailRequestRef.current && jobId === selectedJobIdRef.current) {
        setError((err as Error).message);
      }
    } finally {
      if (controller === jobDetailRequestRef.current && jobId === selectedJobIdRef.current) {
        jobDetailRequestRef.current = null;
        setDetailLoading(false);
      }
    }
  }, []);

  const refreshMaintenanceStatus = useCallback(async (silent = false) => {
    if (!silent) {
      setMaintenanceLoading(true);
    }
    try {
      const response = await api.getJatoMonthlyUpdateMaintenanceStatus();
      setMaintenanceStatus(response.item);
      setBaselinePromotion(response.item.baselinePromotion);
    } catch (err) {
      setError((err as Error).message);
    } finally {
      if (!silent) {
        setMaintenanceLoading(false);
      }
    }
  }, []);

  useEffect(() => {
    void refreshJobs();
  }, [refreshJobs]);

  useEffect(() => {
    void refreshMaintenanceStatus();
  }, [refreshMaintenanceStatus]);

  useEffect(() => {
    if (!selectedJobId) {
      applyJob(null);
      return;
    }
    void loadJobDetail(selectedJobId);
    return () => {
      jobDetailRequestRef.current?.abort();
      jobDetailRequestRef.current = null;
    };
  }, [applyJob, loadJobDetail, selectedJobId]);

  useEffect(() => {
    setReviewBundle(null);
    setHistoricalReclassificationDecisions({});
    setReviewLoadingJobId(null);
    setReviewRefreshSubmittingJobId(null);
    setReviewIssue(null);
    setSelectedReviewCountry(null);
    setPublishBlocker(null);
  }, [selectedJobId]);

  const hasActiveJob = shouldPollMonthlyUpdateJobs(jobs)
    || Boolean(selectedJob && shouldPollMonthlyUpdateJobs([selectedJob]));
  const baselinePromotionActive = isBaselinePromotionActive(baselinePromotion);
  const promotingBaseline = baselinePromotionSubmitting || baselinePromotionActive;
  const uploadOrJobBusy = submitting || hasActiveJob;
  const maintenanceBusy = cleanupRunning || promotingBaseline;
  const monthlyUpdateBusy = uploadOrJobBusy || maintenanceBusy;
  const abandonableUploadId = uploadProgress?.uploadId && [
    "verifying",
    "resuming",
    "uploading",
    "retrying",
    "assembling",
    "digesting",
  ].includes(uploadProgress.stage)
    ? uploadProgress.uploadId
    : null;

  useEffect(() => {
    if (!hasActiveJob) {
      return undefined;
    }
    const timer = window.setInterval(() => {
      void refreshJobs(selectedJobId ?? undefined, true);
      if (selectedJobId) {
        void loadJobDetail(selectedJobId, true);
      }
    }, 5000);
    return () => window.clearInterval(timer);
  }, [hasActiveJob, loadJobDetail, refreshJobs, selectedJobId]);

  useEffect(() => {
    if (!baselinePromotionActive) {
      return undefined;
    }
    const timer = window.setInterval(() => {
      void refreshMaintenanceStatus(true);
    }, 5000);
    return () => window.clearInterval(timer);
  }, [baselinePromotionActive, refreshMaintenanceStatus]);

  useEffect(() => {
    if (!baselinePromotion) {
      return;
    }
    const operationId = baselinePromotion.operationId;
    if (baselinePromotion.status === "queued") {
      watchedBaselinePromotionIdRef.current = operationId;
      setMaintenanceError("");
      setMaintenanceNotice(
        `baseline 保存任务 ${operationId || "-"} 已进入隔离队列，页面会自动刷新状态。`
      );
      return;
    }
    if (baselinePromotion.status === "running") {
      watchedBaselinePromotionIdRef.current = operationId;
      setMaintenanceError("");
      setMaintenanceNotice(
        `baseline 保存任务 ${operationId || "-"} 正在隔离 worker 中导出，页面会自动刷新状态。`
      );
      return;
    }
    if (watchedBaselinePromotionIdRef.current !== operationId) {
      return;
    }
    watchedBaselinePromotionIdRef.current = null;
    if (baselinePromotion.status === "success") {
      const successMessage = formatBaselinePromotionSuccess(baselinePromotion);
      setMaintenanceError("");
      setMaintenanceNotice(successMessage);
      setNotice(successMessage);
      return;
    }
    setMaintenanceNotice("");
    setMaintenanceError(formatBaselinePromotionFailure(baselinePromotion));
  }, [baselinePromotion]);

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (monthlyUpdateBusy) {
      return;
    }
    if (!uploadFile) {
      setError("请选择一个 JATO Excel 文件后再启动月更任务。");
      return;
    }
    setSubmitting(true);
    abandonedUploadIdRef.current = null;
    setError("");
    setNotice("");
    setUploadProgress(null);
    try {
      const response = await api.createJatoMonthlyUpdateJob(
        uploadFile,
        (progress) => {
          if (!abandonedUploadIdRef.current || progress.uploadId !== abandonedUploadIdRef.current) {
            setUploadProgress(progress);
          }
        },
      );
      setNotice(
        `已创建任务 ${response.item.jobId}，自动识别最新数据月 ${response.item.month || "-"}，批次 ${response.item.batchId || "-"}；系统会按国家范围选择分区 Review 或完整批次管线。`
      );
      selectJob(response.item.jobId);
      applyJob(response.item);
      setUploadFile(null);
      setDragActive(false);
      if (fileInputRef.current) {
        fileInputRef.current.value = "";
      }
      await refreshJobs(response.item.jobId, true);
      await refreshMaintenanceStatus(true);
    } catch (err) {
      if (!abandonedUploadIdRef.current) {
        setError((err as Error).message);
      }
    } finally {
      setSubmitting(false);
    }
  }

  function applySelectedFile(nextFile: File | null) {
    if (monthlyUpdateBusy) {
      return;
    }
    if (!nextFile) {
      setUploadFile(null);
      return;
    }
    if (!isMonthlyUpdateUploadFilenameAccepted(nextFile.name)) {
      setError("只支持 .xlsx / .xlsm / .xls 文件。");
      setUploadFile(null);
      if (fileInputRef.current) {
        fileInputRef.current.value = "";
      }
      return;
    }
    setError("");
    setNotice("");
    setUploadProgress(null);
    setUploadFile(nextFile);
  }

  function handleFileChange(event: ChangeEvent<HTMLInputElement>) {
    if (monthlyUpdateBusy) {
      event.target.value = "";
      return;
    }
    applySelectedFile(event.target.files?.[0] ?? null);
  }

  function handleDropzoneKeyboard(event: KeyboardEvent<HTMLDivElement>) {
    if (monthlyUpdateBusy) {
      return;
    }
    if (event.key !== "Enter" && event.key !== " ") {
      return;
    }
    event.preventDefault();
    fileInputRef.current?.click();
  }

  function handleDragState(event: DragEvent<HTMLDivElement>) {
    event.preventDefault();
    event.stopPropagation();
    if (monthlyUpdateBusy) {
      setDragActive(false);
      return;
    }
    if (event.type === "dragenter" || event.type === "dragover") {
      setDragActive(true);
      return;
    }
    if (event.type === "dragleave") {
      setDragActive(false);
    }
  }

  function handleDrop(event: DragEvent<HTMLDivElement>) {
    event.preventDefault();
    event.stopPropagation();
    setDragActive(false);
    if (monthlyUpdateBusy) {
      return;
    }
    const files = event.dataTransfer?.files;
    if (!files || files.length === 0) {
      return;
    }
    if (files.length > 1) {
      setError("月更入口一次只接受一个 JATO Excel 文件。");
      return;
    }
    applySelectedFile(files[0]);
  }

  async function handleRecheckActivity(): Promise<void> {
    setActivityLoading(true);
    setActivityResult(null);
    setActivityError("");
    try {
      const response = await api.recheckJatoMonthlyUpdateActivity();
      setActivityResult(response.item);
      await refreshJobs(selectedJobId ?? undefined, true);
      if (selectedJobId) await loadJobDetail(selectedJobId, true);
    } catch (err) {
      setActivityError(err instanceof Error ? err.message : String(err));
    } finally {
      setActivityLoading(false);
    }
  }

  function requestUploadAction(upload: JatoMonthlyUpdateActivityUpload, retry: boolean): void {
    openConfirmation({
      action: retry ? "retry_upload" : "abandon_upload",
      title: retry ? "Retry parsing / 重试解析" : "Cancel upload / 取消上传",
      description: retry
        ? "重新解析保留的文件；不会创建月更任务或 Publish 数据。 Reparse the retained file only; no job creation or Publish."
        : "停止本次上传／解析，保留审计记录；继续处理需重新上传。已发布数据不变。 Stop this upload/parser; re-upload to continue. Published data is unchanged.",
      content: <ConfirmationFacts items={[{ label: "File / 文件", value: upload.filename }, { label: "Upload", value: upload.uploadId }]} />,
      cancelLabel: "Back / 返回",
      confirmLabel: retry ? "Retry parsing / 重试解析" : "Cancel upload / 取消上传",
      loadingLabel: "Processing / 处理中…",
      tone: retry ? undefined : "danger",
      execute: async () => {
        if (retry) {
          await api.retryJatoMonthlyUpdateUploadDigest(upload.uploadId);
        } else {
          await api.abandonJatoMonthlyUpdateUpload(upload.uploadId);
          if (uploadProgress?.uploadId === upload.uploadId) {
            abandonedUploadIdRef.current = upload.uploadId;
            setUploadProgress(null);
          }
        }
        await handleRecheckActivity();
      },
    });
  }

  async function handleAbandonUpload(): Promise<void> {
    if (!abandonableUploadId || abandoningUpload) {
      return;
    }
    setAbandoningUpload(true);
    abandonedUploadIdRef.current = abandonableUploadId;
    setError("");
    try {
      await api.abandonJatoMonthlyUpdateUpload(abandonableUploadId);
      setUploadProgress(null);
      setNotice("已放弃本次上传并清除本地续传信息；candidate 与 active 均未修改。");
      await refreshMaintenanceStatus(true);
    } catch (err) {
      abandonedUploadIdRef.current = null;
      setError((err as Error).message);
    } finally {
      setAbandoningUpload(false);
    }
  }

  function requestCleanup() {
    if (uploadOrJobBusy) {
      setMaintenanceError("上传、digest 或月更任务进行中，请等待完成后再执行一键清理。");
      setMaintenanceNotice("");
      return;
    }
    if (maintenanceBusy) {
      setMaintenanceNotice("");
      return;
    }
    setError("");
    setMaintenanceError("");
    setMaintenanceNotice(`${formatCleanupTierLabel(selectedCleanupTier)}已就绪，请在下方确认执行。`);
    setPendingMaintenanceAction({ kind: "cleanup", cleanupTier: selectedCleanupTier });
  }

  async function executeCleanup(cleanupTier: "safe" | "cautious") {
    if (uploadOrJobBusy) {
      setMaintenanceError("上传、digest 或月更任务进行中，请等待完成后再执行一键清理。");
      return;
    }
    if (maintenanceBusy) {
      return;
    }
    setCleanupRunning(true);
    setError("");
    setNotice("");
    setMaintenanceError("");
    setMaintenanceNotice(`${formatCleanupTierLabel(cleanupTier)}执行中，请等待结果返回。`);
    setPendingMaintenanceAction(null);
    try {
      const response = await api.runJatoMonthlyUpdateCleanup(cleanupTier);
      setCleanupResult(response.item);
      const successMessage =
        `${formatCleanupTierLabel(response.item.cleanupTier)}完成：释放 ${formatMonthlyUpdateFileSize(response.item.freedBytes)}，归档 baseline ${response.item.archivedBaselineCount} 个，归档 patch 目录 ${response.item.archivedPatchDirCount} 个，清理 upload session ${response.item.removedUploadSessionDirCount} 个，清理上传副本 ${response.item.removedJobUploadDirCount} 个。`
      setMaintenanceNotice(successMessage);
      setNotice(successMessage);
      await refreshJobs(selectedJobId ?? undefined, true);
      await refreshMaintenanceStatus(true);
      if (selectedJobId) {
        await loadJobDetail(selectedJobId, true);
      }
    } catch (err) {
      setMaintenanceError((err as Error).message);
    } finally {
      setCleanupRunning(false);
    }
  }

  function requestPromoteBaseline() {
    if (uploadOrJobBusy) {
      setMaintenanceError("上传、digest 或月更任务进行中，请等待完成后再保存新的 baseline。");
      setMaintenanceNotice("");
      return;
    }
    if (maintenanceBusy) {
      setMaintenanceNotice("");
      return;
    }
    setError("");
    setMaintenanceError("");
    setMaintenanceNotice("保存当前 active 为 baseline 已就绪，请在下方确认执行。");
    setPendingMaintenanceAction({ kind: "promote-baseline" });
  }

  async function executePromoteBaseline() {
    if (uploadOrJobBusy) {
      setMaintenanceError("上传、digest 或月更任务进行中，请等待完成后再保存新的 baseline。");
      return;
    }
    if (maintenanceBusy) {
      return;
    }
    setBaselinePromotionSubmitting(true);
    setError("");
    setNotice("");
    setMaintenanceError("");
    setMaintenanceNotice("正在提交 baseline 保存任务。");
    setPendingMaintenanceAction(null);
    try {
      const response = await api.promoteCurrentActiveToJatoBaseline();
      setBaselinePromotion(response.item);
      watchedBaselinePromotionIdRef.current = response.item.operationId;
      if (response.item.status === "success") {
        const successMessage = formatBaselinePromotionSuccess(response.item);
        setMaintenanceNotice(successMessage);
        setNotice(successMessage);
      } else if (response.item.status === "failed") {
        setMaintenanceNotice("");
        setMaintenanceError(formatBaselinePromotionFailure(response.item));
      } else {
        setMaintenanceNotice(
          response.item.status === "queued"
            ? `baseline 保存任务 ${response.item.operationId || "-"} 已进入隔离队列，页面会自动刷新状态。`
            : `baseline 保存任务 ${response.item.operationId || "-"} 正在隔离 worker 中导出，页面会自动刷新状态。`
        );
      }
      await refreshMaintenanceStatus(true);
    } catch (err) {
      setMaintenanceError((err as Error).message);
    } finally {
      setBaselinePromotionSubmitting(false);
    }
  }

  async function handleRecheckJob(job: JatoMonthlyUpdateJob) {
    setRecheckingJobId(job.jobId);
    setError("");
    setNotice("");
    try {
      const response = await api.recheckJatoMonthlyUpdateJob(job.jobId);
      applyJob(response.item);
      const runtime = response.item.runtimeCheck;
      setNotice(
        runtime?.resolvedAs === "stale_failed"
          ? `刷新查验完成：任务 ${job.jobId} 已标记为 stale_failed。`
          : `刷新查验完成：任务 ${job.jobId} 状态已更新。`
      );
      await refreshJobs(response.item.jobId, true);
      await loadJobDetail(response.item.jobId, true);
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setRecheckingJobId(null);
    }
  }

  function handleCancelJob(job: JatoMonthlyUpdateJob) {
    const operation = job.pendingOperation;
    const stoppingOperation = operation?.status === "queued" || operation?.status === "running";
    openConfirmation({
      action: "cancel_job",
      title: "确认终止月更任务",
      description: stoppingOperation
        ? "终止当前子操作，不会发布任何临时产物。"
        : "终止会停止当前后台任务，但不会发布任何临时产物。",
      tone: "danger",
      cancelLabel: "返回",
      confirmLabel: "确认终止任务",
      loadingLabel: "正在终止...",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              { label: "当前阶段", value: formatMonthlyUpdatePhase(stoppingOperation ? operation.phase || operation.type : job.phase) },
              { label: "批次", value: job.batchId || job.plan?.batchId || "-" },
            ]}
          />
          <div className="confirm-dialog-risk">
            <strong>后台任务将被中断</strong>
            <span>已生成的 staging / review 临时产物仍不会自动 Publish，active 数据不会因终止动作改变。</span>
          </div>
        </>
      ),
      execute: async () => {
        setCancellingJobId(job.jobId);
        setError("");
        setNotice("");
        try {
          const response = await api.cancelJatoMonthlyUpdateJob(job.jobId);
          selectJob(response.item.jobId);
          applyJob(response.item);
          setNotice(stoppingOperation ? `已终止任务 ${job.jobId} 的当前子操作。` : `已终止任务 ${job.jobId}。`);
          await handleRecheckActivity();
          await refreshMaintenanceStatus(true);
        } finally {
          setCancellingJobId(null);
        }
      },
    });
  }

  async function handleRetryFailedJob(job: JatoMonthlyUpdateJob) {
    setRetryingJobId(job.jobId);
    setError("");
    setNotice("");
    try {
      const response = await api.retryFailedJatoMonthlyUpdateJob(job.jobId);
      setNotice(`已基于失败任务 ${job.jobId} 重新创建任务 ${response.item.jobId}，直接复用原上传副本，无需重新上传。`);
      if (selectedJobIdRef.current === job.jobId) {
        selectJob(response.item.jobId);
        applyJob(response.item);
      }
      await refreshJobs(response.item.jobId, true);
      await loadJobDetail(response.item.jobId, true);
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setRetryingJobId(null);
    }
  }

  function handleResumeSmartMerge(job: JatoMonthlyUpdateJob) {
    const recovery = job.smartMergeRecovery;
    if (
      job.status !== "failed"
      || job.phase !== "smart_merge_failed"
      || !recovery?.canResume
      || !recovery.sourceCandidateFingerprint
      || !recovery.activeBaseFingerprint
      || !recovery.reportFingerprint
      || !recovery.resolutionFingerprint
    ) {
      setError("当前 Smart Merge 失败任务未通过安全续跑校验，请刷新任务状态后再检查。");
      return;
    }
    if (smartMergeResumeRequestRef.current?.jobId === job.jobId) {
      return;
    }
    const sourceCandidateFingerprint = recovery.sourceCandidateFingerprint;
    const activeBaseFingerprint = recovery.activeBaseFingerprint;
    const reportFingerprint = recovery.reportFingerprint;
    const resolutionFingerprint = recovery.resolutionFingerprint;
    openConfirmation({
      action: "resume_smart_merge",
      title: "确认续跑 Smart Merge",
      description: "只复用失败任务现有 Candidate 与已保存决策，从 Smart Merge 断点继续。",
      tone: "warning",
      cancelLabel: "返回",
      confirmLabel: "确认安全续跑",
      loadingLabel: "正在提交续跑...",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              { label: "Candidate 校验", value: formatDigestPreview(sourceCandidateFingerprint) },
              { label: "Active 校验", value: formatDigestPreview(activeBaseFingerprint) },
              { label: "决策报告校验", value: formatDigestPreview(reportFingerprint) },
              { label: "选择结果校验", value: formatDigestPreview(resolutionFingerprint) },
            ]}
          />
          <div className="confirm-dialog-note">
            <strong>本次只续跑 Smart Merge</strong>
            <span>不会重新上传、不重跑 ETL、不会修改 active。完成后仍需重新 Review、批准并手动 Publish。</span>
          </div>
        </>
      ),
      execute: async () => {
        const requestId = crypto.randomUUID();
        smartMergeResumeRequestRef.current = { jobId: job.jobId, requestId };
        setSmartMergeResumeSubmittingJobId(job.jobId);
        setError("");
        setNotice("");
        setReviewBundle(null);
        setReviewIssue(null);
        setHistoricalReclassificationDecisions({});
        setPublishBlocker(null);
        try {
          const response = await api.resumeJatoMonthlyUpdateSmartMerge(job.jobId, {
            requestId,
            expectedSourceCandidateFingerprint: sourceCandidateFingerprint,
            expectedActiveFingerprint: activeBaseFingerprint,
            expectedReportFingerprint: reportFingerprint,
            expectedResolutionFingerprint: resolutionFingerprint,
          });
          selectJob(response.item.jobId);
          applyJob(response.item);
          setNotice(
            `任务 ${job.jobId} 已进入 Smart Merge 安全续跑队列；页面只读轮询，不会重新上传或重跑 ETL。`
          );
          await refreshJobs(job.jobId, true);
          await loadJobDetail(job.jobId, true);
        } catch (err) {
          const originalMessage = err instanceof Error ? err.message : String(err);
          let jobResponse: Awaited<
            ReturnType<typeof api.getJatoMonthlyUpdateJob>
          >;
          try {
            jobResponse = await api.getJatoMonthlyUpdateJob(job.jobId);
          } catch {
            throw new Error(
              `${originalMessage}；状态回读失败，未自动重试写请求，请刷新任务状态后确认。`
            );
          }
          applyJob(jobResponse.item);
          setJobs((current) => [
            jobResponse.item,
            ...current.filter((item) => item.jobId !== jobResponse.item.jobId),
          ]);
          const operation = jobResponse.item.pendingOperation;
          if (
            operation?.type === "smart_merge_resume"
            && operation.requestId === requestId
          ) {
            if (operation.status === "failed") {
              throw new Error(
                operation.failureDigest?.message
                || operation.error
                || "Smart Merge 安全续跑已受理，但隔离 worker 执行失败。"
              );
            }
            if (operation.status === "success") {
              setNotice("Smart Merge 安全续跑已完成，请重新打开并核对 Review。");
            } else {
              setNotice(
                "Smart Merge 安全续跑请求已被服务端受理；页面将只读轮询状态，不会重复提交。"
              );
            }
            return;
          }
          throw new Error(`${originalMessage}；未自动重试写请求，请刷新任务状态后确认。`);
        } finally {
          setSmartMergeResumeSubmittingJobId(null);
          smartMergeResumeRequestRef.current = null;
        }
      },
    });
  }

  async function handleReviewJob(job: JatoMonthlyUpdateJob) {
    if (reviewRefreshBlocksMutation(job)) {
      return;
    }
    if (reviewBundle?.jobId === job.jobId) {
      setReviewBundle(null);
      setHistoricalReclassificationDecisions({});
      return;
    }
    setReviewLoadingJobId(job.jobId);
    setError("");
    try {
      const response = await api.getJatoMonthlyUpdateReview(job.jobId);
      setReviewBundle(response.item);
      setReviewIssue(null);
      setHistoricalReclassificationDecisions({});
    } catch (err) {
      const issue = reviewIssueFromError(err);
      setReviewBundle(null);
      setHistoricalReclassificationDecisions({});
      setSelectedReviewCountry(null);
      setPublishBlocker(null);
      if (issue) {
        setReviewIssue({ jobId: job.jobId, issue });
        setError("");
      } else {
        setReviewIssue(null);
        setError((err as Error).message);
      }
    } finally {
      setReviewLoadingJobId(null);
    }
  }

  async function handleRefreshReview(job: JatoMonthlyUpdateJob) {
    const issue = reviewIssue?.jobId === job.jobId ? reviewIssue.issue : null;
    if (!issue?.canRebuild || isReviewRefreshPending) {
      return;
    }
    if (reviewRefreshRequestRef.current?.jobId === job.jobId) {
      return;
    }
    const requestId = `review-${job.jobId}-${Date.now().toString(36)}`;
    reviewRefreshRequestRef.current = { jobId: job.jobId, requestId };
    setReviewRefreshSubmittingJobId(job.jobId);
    setReviewBundle(null);
    setHistoricalReclassificationDecisions({});
    setSelectedReviewCountry(null);
    setPublishBlocker(null);
    setError("");
    setNotice("");
    try {
      const response = await api.refreshJatoMonthlyUpdateReview(
        job.jobId,
        requestId,
        issue.candidateFingerprint,
      );
      applyJob(response.item);
      setNotice(
        `Review 已进入隔离重建队列；Candidate 与 active 均不会改变。`
      );
      await refreshJobs(job.jobId, true);
      await loadJobDetail(job.jobId, true);
    } catch (err) {
      const originalMessage = err instanceof Error ? err.message : String(err);
      try {
        const jobResponse = await api.getJatoMonthlyUpdateJob(job.jobId);
        applyJob(jobResponse.item);
        setJobs((current) => [
          jobResponse.item,
          ...current.filter((item) => item.jobId !== jobResponse.item.jobId),
        ]);
        const operation = jobResponse.item.pendingOperation;
        if (
          operation?.type === "review_refresh"
          && operation.requestId === requestId
          && (operation.status === "queued" || operation.status === "running")
        ) {
          setNotice("Review 重建请求已被服务端受理；页面将只读轮询状态，不会重复提交。");
        } else {
          const reviewResponse = await api.getJatoMonthlyUpdateReview(job.jobId);
          if (
            issue.candidateFingerprint
            && reviewResponse.item.candidateFingerprint !== issue.candidateFingerprint
          ) {
            throw new Error("重建后的 Review 未绑定原 Candidate 指纹。");
          }
          setReviewBundle(reviewResponse.item);
          setHistoricalReclassificationDecisions({});
          setReviewIssue(null);
          setNotice("Review 已重建完成。请重新核对后再执行任何决策或批准。");
        }
      } catch {
        setError(`${originalMessage}；未自动重试写请求，请刷新任务状态后确认。`);
      }
    } finally {
      setReviewRefreshSubmittingJobId(null);
      reviewRefreshRequestRef.current = null;
    }
  }

  function handleResolveHistoricalReclassification(job: JatoMonthlyUpdateJob) {
    if (guardReviewRefreshMutation(job)) {
      return;
    }
    if (!reviewBundle || reviewBundle.jobId !== job.jobId) {
      setError("请先打开 Review Candidate，再处理历史数据变化。");
      return;
    }
    const blockingFindings = historicalReclassificationBlockingFindings(
      reviewBundle.reviewFindings,
      reviewBundle.historicalReclassificationReport,
    );
    if (blockingFindings.length > 0) {
      const blockerSummary = blockingFindings
        .map((finding) => `${finding.ruleId || "未知规则"}（${finding.target || "未指定目标"}）`)
        .join("、");
      setError(
        `Review 仍有无法通过历史处理选择解决的 blocker：${blockerSummary}。请先按反馈修复上传文件并重新生成 Review。`
      );
      return;
    }
    const requiredCountries = reviewBundle.historicalReclassificationReport.countries
      .filter((countryReport) => countryReport.decisionRequired);
    if (requiredCountries.length === 0) {
      setError("Review 没有有效的逐国决策范围，已拒绝生成 Candidate。");
      return;
    }
    const decisions: JatoHistoricalReclassificationDecisionInput[] = [];
    for (const countryReport of requiredCountries) {
      const decision = effectiveHistoricalReclassificationDecision(
        countryReport,
        historicalReclassificationDecisions,
      );
      if (!isAllowedHistoricalReclassificationDecision(countryReport, decision)) {
        setError(`请先为所有历史数据变化国家选择后端允许的处理方式：${countryReport.country}。`);
        return;
      }
      decisions.push({ country: countryReport.country, decision });
    }
    const decisionsByCountry = new Map(
      decisions.map((decision) => [decision.country, decision.decision])
    );
    const keepActiveCount = decisions.filter(
      (decision) => decision.decision === "keep_active"
    ).length;
    const useLatestCountries = requiredCountries.filter(
      (countryReport) => decisionsByCountry.get(countryReport.country) === "use_latest"
    );
    openConfirmation({
      action: "resolve_historical_reclassification",
      title: "确认生成完整 Candidate",
      description: "请核对本批次逐国历史处理方式。默认保留 active 历史；只有明确选择 use_latest 的国家会改用本次上传历史。",
      tone: useLatestCountries.length > 0 ? "warning" : "default",
      cancelLabel: "返回修改",
      confirmLabel: "确认并生成 Candidate",
      loadingLabel: "正在生成 Candidate...",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              {
                label: "保留 active 历史",
                value: `${formatMonthlyUpdateNumber(keepActiveCount)} 个国家`,
              },
              {
                label: "使用上传覆盖历史",
                value: `${formatMonthlyUpdateNumber(useLatestCountries.length)} 个国家`,
              },
            ]}
          />
          <div className="confirm-dialog-choice-list">
            <strong>逐国选择</strong>
            {requiredCountries.map((countryReport) => {
              const decision = decisionsByCountry.get(countryReport.country);
              const useLatest = decision === "use_latest";
              return (
                <div
                  key={countryReport.country}
                  className="confirm-dialog-choice"
                  data-decision={decision}
                >
                  <span className="confirm-dialog-choice-country">
                    {countryReport.country}
                  </span>
                  <span className="confirm-dialog-choice-copy">
                    <strong>
                      {useLatest ? "使用本次上传覆盖历史" : "保留当前 active 历史"}
                    </strong>
                    <span>
                      {useLatest
                        ? `覆盖至 ${countryReport.comparedThrough || "active latest"} 的 ${formatMonthlyUpdateNumber(countryReport.historicalMonthCount)} 个历史月份；${countryReport.monthlyTotalsStable ? "逐月总销量保持一致，分析分类按新值" : "销量和分析分类均按新值，历史 Dashboard、同比与份额会变化"}。`
                        : "已发布历史保持不变，只让本次上传中的后续新月份进入 Candidate。"}
                    </span>
                  </span>
                </div>
              );
            })}
          </div>
          {useLatestCountries.length > 0 ? (
            <div className="confirm-dialog-risk">
              <strong>仅替换明确提供的历史月份，不与 active 累加</strong>
              <span>
                use_latest 仅替换该国本次提供的历史月份；文件未提供的旧月份、未上传国家及选择 keep_active 的国家历史均保留 active。
              </span>
            </div>
          ) : (
            <div className="confirm-dialog-note">
              <strong>本批次全部保留 active 历史</strong>
              <span>现有历史不会被上传文件覆盖；正常新增月份仍按月更规则写入 Candidate。</span>
            </div>
          )}
          <div className="confirm-dialog-note">
            <strong>当前只重建 staging</strong>
            <span>这一步不会修改 active；完成后核对完整结果，再确认发布。</span>
          </div>
        </>
      ),
      execute: async () => {
        setResolvingHistoricalReclassificationJobId(job.jobId);
        setError("");
        setNotice("");
        try {
          const response = await api.resolveJatoMonthlyUpdateHistoricalReclassification(
            job.jobId,
            decisions,
          );
          selectJob(response.item.jobId);
          applyJob(response.item);
          setJobs((current) => [
            response.item,
            ...current.filter((item) => item.jobId !== response.item.jobId),
          ]);
          setReviewBundle(null);
          setReviewIssue(null);
          setHistoricalReclassificationDecisions({});
          setNotice(
            `已应用 ${decisions.length} 个国家的历史处理选择，完整 Candidate 正在隔离重建；active 尚未改变。`
          );
        } finally {
          setResolvingHistoricalReclassificationJobId(null);
        }
      },
    });
  }

  function parsePublishBlocker(error: unknown): PublishBlocker | null {
    const msg = error instanceof Error ? error.message : String(error);
    const spaceIndex = msg.indexOf(" ");
    if (spaceIndex < 0) return null;
    const detailStr = msg.slice(spaceIndex + 1).trim();
    if (!detailStr) return null;
    try {
      const parsed = JSON.parse(detailStr) as Record<string, unknown>;
      if (
        typeof parsed.blockerType === "string"
        && [
          "country_regression",
          "sales_doubling",
          "historical_sales_changed",
          "historical_configuration_changed",
          "historical_configuration_guard_unavailable",
          "ambiguous_logical_country",
          "stale_candidate",
          "candidate_bundle_invalid",
          "rollback_target_stale",
        ].includes(parsed.blockerType)
        && typeof parsed.message === "string"
      ) {
        return parsed as unknown as PublishBlocker;
      }
    } catch {
      // not a structured blocker — generic error
    }
    return null;
  }

  function handlePublishJob(job: JatoMonthlyUpdateJob) {
    if (guardReviewRefreshMutation(job)) {
      return;
    }
    if (
      !reviewBundle || reviewBundle.jobId !== job.jobId
      || !reviewBundle.candidateFingerprint
      || !hasValidHistoricalReclassificationReport
      || historicalReclassificationReport?.status === "decision_required"
      || !hasRecordedResolvedHistoricalReclassificationDecisions
      || !hasVerifiedResolvedKeepActiveDecisions
      || reviewBundle.reviewFindings.some((finding) => finding.severity === "blocker")
    ) {
      setError("请先核对完整 Review，并解决历史选择或 blocker。 / Review the complete candidate first.");
      return;
    }
    const candidateFingerprint = reviewBundle.candidateFingerprint;
    const warnings = reviewBundle.reviewFindings.filter((finding) => finding.severity === "review");
    const historyChoices = reviewBundle.historicalReclassificationReport.countries
      .filter((country) => country.decisionRequired);
    openConfirmation({
      action: "publish_candidate",
      title: "确认发布 Candidate",
      description: "确认本次 Review 并发布当前候选。系统会先备份 Active。 / Approve this review and publish this candidate.",
      tone: "danger",
      cancelLabel: "返回检查",
      confirmLabel: warnings.length > 0 ? "接受警告并发布 / Accept & publish" : "确认发布",
      loadingLabel: "正在发布...",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              { label: "数据月份", value: job.month || "-" },
              {
                label: "国家范围",
                value: job.countryScope?.length
                  ? job.countryScope.join("、")
                  : job.country || "完整数据集",
              },
              {
                label: "Candidate",
                value: formatDigestPreview(candidateFingerprint),
              },
            ]}
          />
          {historyChoices.length > 0 && (
            <div className="confirm-dialog-choice-list">
              {historyChoices.map((country) => (
                <div key={country.country} className="confirm-dialog-choice">
                  <strong>{country.country}</strong>
                  <span>{country.decision === "use_latest" ? "使用上传历史 / Use uploaded history" : "保留 Active 历史 / Keep Active history"}</span>
                </div>
              ))}
            </div>
          )}
          {warnings.length > 0 && (
            <div className="confirm-dialog-risk">
              <strong>本次接受的警告 / Warnings accepted for this candidate</strong>
              {warnings.map((finding, index) => (
                <details key={`${finding.ruleId}-${finding.target}-${index}`}>
                  <summary>{finding.ruleId} · {finding.target} · {finding.message}</summary>
                  <pre>{formatReviewMetrics(finding.metrics)}</pre>
                </details>
              ))}
            </div>
          )}
          <div className="confirm-dialog-risk">
            <strong>确认后会改变 active 数据</strong>
            <span>发布前会自动备份 active parquet、manifest、partitioned_dataset_v1 与 fingerprint；发布失败时旧 active 保持运行。</span>
          </div>
        </>
      ),
      execute: async () => {
        setPublishingJobId(job.jobId);
        setError("");
        setNotice("");
        setPublishBlocker(null);
        try {
          const response = await api.publishJatoMonthlyUpdateJob(job.jobId, {
            expectedCandidateFingerprint: candidateFingerprint,
            acceptedWarningRules: Array.from(new Set(warnings.map((finding) => finding.ruleId))),
          });
          selectJob(response.item.jobId);
          applyJob(response.item);
          const operation = response.item.pendingOperation;
          setNotice(operation?.status === "queued" || operation?.status === "running"
            ? `任务 ${job.jobId} 已进入隔离 Publish 队列；active 尚未改变，页面会自动刷新结果。`
            : `已将任务 ${job.jobId} 的 staging candidate promote 到 active 数据集。备份目录：${response.item.publication?.backupDir ?? "-"}`);
          await refreshJobs(response.item.jobId, true);
          await refreshMaintenanceStatus(true);
          await loadJobDetail(response.item.jobId, true);
        } catch (err) {
          const blocker = parsePublishBlocker(err);
          if (blocker) {
            setPublishBlocker(blocker);
          }
          throw err;
        } finally {
          setPublishingJobId(null);
        }
      },
    });
  }

  function handleRollbackJob(job: JatoMonthlyUpdateJob) {
    if (guardReviewRefreshMutation(job)) {
      return;
    }
    openConfirmation({
      action: "rollback_publish",
      title: "确认回滚 active",
      description: "回滚会把生产 active 恢复到本次 Publish 前的备份，并额外保存回滚前快照。",
      tone: "danger",
      cancelLabel: "返回",
      confirmLabel: "确认回滚",
      loadingLabel: "正在回滚...",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              {
                label: "原发布时间",
                value: formatMonthlyUpdateTimestamp(job.publication?.publishedAt ?? null),
              },
              { label: "原发布人", value: job.publication?.publishedBy || "-" },
              { label: "恢复来源", value: job.publication?.backupDir || "-" },
            ]}
          />
          <div className="confirm-dialog-risk">
            <strong>确认后会改变 active 数据</strong>
            <span>系统会先保留当前 active 的回滚前快照，再恢复指定备份；不会使用未验证的临时产物。</span>
          </div>
        </>
      ),
      execute: async () => {
        setRollingBackJobId(job.jobId);
        setError("");
        setNotice("");
        try {
          const response = await api.rollbackJatoMonthlyUpdateJob(job.jobId);
          selectJob(response.item.jobId);
          applyJob(response.item);
          const operation = response.item.pendingOperation;
          setNotice(operation?.status === "queued" || operation?.status === "running"
            ? `任务 ${job.jobId} 已进入隔离 Rollback 队列；active 尚未改变，页面会自动刷新结果。`
            : `已回滚任务 ${job.jobId} 的 publish。恢复来源：${response.item.publication?.backupDir ?? "-"}；回滚前快照：${response.item.publication?.rollbackBackupDir ?? "-"}`);
          await refreshJobs(response.item.jobId, true);
          await refreshMaintenanceStatus(true);
          await loadJobDetail(response.item.jobId, true);
        } finally {
          setRollingBackJobId(null);
        }
      },
    });
  }

  const hasSmartMerge = Boolean(selectedJob?.summaries?.smartMerge);
  const isSmartMerging = smartMergingJobId === selectedJob?.jobId;

  function handleSmartMerge(job: JatoMonthlyUpdateJob) {
    if (guardReviewRefreshMutation(job)) {
      return;
    }
    const regressions = publishBlocker?.blockerType === "country_regression"
      ? publishBlocker.regressions ?? []
      : [];
    openConfirmation({
      action: "smart_merge",
      title: "确认生成 Smart-Merged Candidate",
      description: "回归国家将继续使用 active 最新数据，前进或持平国家使用本次 patch，随后重建完整 staging。",
      tone: "warning",
      cancelLabel: "返回检查",
      confirmLabel: "确认 Smart Merge",
      loadingLabel: "正在合并...",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              {
                label: "回归国家",
                value: regressions.length > 0
                  ? regressions.map((item) => item.country).join("、")
                  : formatMonthlyUpdateNumber(
                    job.summaries?.rawCompare?.regressedCountryCount ?? 0
                  ),
              },
              {
                label: "重建产物",
                value: "分区 / manifest / fingerprint",
              },
            ]}
          />
          {regressions.length > 0 ? (
            <div className="confirm-dialog-choice-list">
              <strong>回归国家月份</strong>
              {regressions.map((regression) => (
                <div key={regression.country} className="confirm-dialog-choice">
                  <span className="confirm-dialog-choice-country">
                    {regression.country}
                  </span>
                  <span className="confirm-dialog-choice-copy">
                    <span>
                      Candidate {regression.candidateLatestMonth || "-"}；保留 active {regression.activeLatestMonth || "-"}
                    </span>
                  </span>
                </div>
              ))}
            </div>
          ) : null}
          <div className="confirm-dialog-note">
            <strong>active 不会在此步骤改变</strong>
            <span>合并后核对完整 Review，再确认发布；不会自动改动 Active。</span>
          </div>
        </>
      ),
      execute: async () => {
        setSmartMergingJobId(job.jobId);
        setError("");
        setNotice("");
        setPublishBlocker(null);
        try {
          const response = await api.smartMergeJatoMonthlyUpdateCandidate(job.jobId);
          selectJob(response.item.jobId);
          applyJob(response.item);
          setReviewBundle(null);
          setReviewIssue(null);
          setHistoricalReclassificationDecisions({});
          setNotice(`已触发任务 ${job.jobId} 的 Smart Merge，后台合并中，请稍候刷新查看进度。`);
          await refreshJobs(response.item.jobId, true);
          await loadJobDetail(response.item.jobId, true);
        } finally {
          setSmartMergingJobId(null);
        }
      },
    });
  }

  const successCount = jobs.filter((job) => job.status === "success").length;
  const failedCount = jobs.filter((job) => job.status === "failed").length;
  const runningCount = jobs.filter((job) => (
    job.status === "running"
    || job.status === "queued"
    || job.pendingOperation?.status === "queued"
    || job.pendingOperation?.status === "running"
  )).length;

  const artifactEntries = buildMonthlyUpdateArtifactEntries(selectedJob);

  const rawCompare = selectedJob?.summaries?.rawCompare;
  const refresh = selectedJob?.summaries?.refresh;
  const candidateScope = selectedJob?.artifacts?.candidateScope;
  const isOriginallyPartitionScoped = (
    selectedJob?.jobType === "single_country"
    || selectedJob?.jobType === "partial_country"
  );
  const isPartitionScopedReview = (
    candidateScope === "target_country_partition_only"
    || candidateScope === "target_country_partitions_only"
    || (
      isOriginallyPartitionScoped
      && candidateScope !== "full_smart_merge"
    )
  );
  const canReviewSelectedJob = Boolean(
    selectedJob?.artifacts?.rawCompareReportPath
    || selectedJob?.artifacts?.reviewBundlePath
    || (isPartitionScopedReview && selectedJob?.status === "success")
    || (
      candidateScope === "full_smart_merge"
      && selectedJob?.status === "success"
      && selectedJob?.phase === "completed"
    )
  );
  const canPublishSelectedJob = Boolean(
    selectedJob
    && selectedJob.status === "success"
    && selectedJob.phase === "completed"
    && !isPartitionScopedReview
  );
  const operationToStop = selectedJob?.pendingOperation;
  const canCancelSelectedJob = operationToStop?.status === "queued" || operationToStop?.status === "running"
    ? operationToStop.type === "review_refresh" || operationToStop.type === "smart_merge_resume"
    : selectedJob?.status === "queued" || selectedJob?.status === "running";
  const selectedRuntimeLog = selectedJob?.runtimeCheck?.log;
  const selectedRuntimeLogUpdatedAt = selectedRuntimeLog && typeof selectedRuntimeLog.updatedAt === "string"
    ? selectedRuntimeLog.updatedAt
    : null;
  const selectedRuntimeLogAge = selectedRuntimeLog && typeof selectedRuntimeLog.ageSeconds === "number"
    ? selectedRuntimeLog.ageSeconds
    : null;
  const hasSelectedJobBeenRolledBack = Boolean(selectedJob?.publication?.rolledBackAt);
  const isSelectedSmartMergeFailure = Boolean(
    selectedJob?.status === "failed" && selectedJob.phase === "smart_merge_failed"
  );
  const canResumeSelectedSmartMerge = Boolean(
    selectedJob?.smartMergeRecovery?.canResume
    && selectedJob.smartMergeRecovery.sourceCandidateFingerprint
    && selectedJob.smartMergeRecovery.activeBaseFingerprint
    && selectedJob.smartMergeRecovery.reportFingerprint
    && selectedJob.smartMergeRecovery.resolutionFingerprint
  );
  const selectedSmartMergeResume = selectedJob?.pendingOperation?.type === "smart_merge_resume"
    ? selectedJob.pendingOperation
    : null;
  const isSmartMergeResumePending = selectedSmartMergeResume?.status === "queued"
    || selectedSmartMergeResume?.status === "running";
  const selectedReviewRefresh = selectedJob?.pendingOperation?.type === "review_refresh"
    ? selectedJob.pendingOperation
    : null;
  const isReviewRefreshPending = selectedReviewRefresh?.status === "queued"
    || selectedReviewRefresh?.status === "running";
  const isReviewRefreshActionLocked = Boolean(
    selectedJob && reviewRefreshBlocksMutation(selectedJob)
  );
  const selectedReviewIssue = reviewIssue && selectedJob
    && reviewIssue.jobId === selectedJob.jobId
    ? reviewIssue.issue
    : null;
  useEffect(() => {
    if (!selectedReviewRefresh) {
      return;
    }
    if (
      selectedReviewRefresh.status === "queued"
      || selectedReviewRefresh.status === "running"
    ) {
      setReviewBundle(null);
      setHistoricalReclassificationDecisions({});
      setPublishBlocker(null);
      return;
    }
    if (handledReviewRefreshOperationIdRef.current === selectedReviewRefresh.operationId) {
      return;
    }
    setReviewBundle(null);
    setHistoricalReclassificationDecisions({});
    setPublishBlocker(null);
    if (selectedReviewRefresh.status === "success") {
      handledReviewRefreshOperationIdRef.current = selectedReviewRefresh.operationId;
      setReviewIssue(null);
      setError("");
      setNotice("Review 重建完成；请重新打开并核对 Review，旧审批不会沿用。");
      return;
    }
    if (selectedReviewRefresh.status === "failed") {
      handledReviewRefreshOperationIdRef.current = selectedReviewRefresh.operationId;
      setError(
        selectedReviewRefresh.failureDigest?.message
        || selectedReviewRefresh.error
        || "Review 重建失败；Candidate 与 active 均未修改。"
      );
    }
  }, [selectedReviewRefresh]);
  const isSelectedJobPublished = Boolean(
    selectedJob?.publication?.publishedAt && !selectedJob?.publication?.rolledBackAt
  );
  const canRollbackSelectedJob = Boolean(
    selectedJob?.publication?.publishedAt && !selectedJob?.publication?.rolledBackAt
  );
  const hasReviewedSelectedJob = reviewBundle?.jobId === selectedJob?.jobId;
  const needsCandidateMerge = isPartitionScopedReview || Boolean(
    !hasSmartMerge && Array.isArray(reviewBundle?.timeAxisCheck.removedMonths)
    && reviewBundle.timeAxisCheck.removedMonths.length > 0
  );
  const availableReviewCountries = reviewBundle
    ? Array.from(
      new Set(
        [
          ...reviewBundle.overlapChangeSummary.map((item) => item.country),
          ...reviewBundle.countryFreshnessSummary.map((item) => item.country),
          ...reviewBundle.countryCoverageSummary.map((item) => item.country),
          ...reviewBundle.sampledCountries
        ].filter((item) => Boolean(item))
      )
    )
    : [];
  const activeReviewCountry = availableReviewCountries.includes(selectedReviewCountry ?? "")
    ? selectedReviewCountry
    : (availableReviewCountries[0] ?? null);
  const activeOverlapSummary = activeReviewCountry
    ? reviewBundle?.overlapChangeSummary.find((item) => item.country === activeReviewCountry) ?? null
    : null;
  const activeFreshnessSummary = activeReviewCountry
    ? reviewBundle?.countryFreshnessSummary.find((item) => item.country === activeReviewCountry) ?? null
    : null;
  const activeCoverageSummary = activeReviewCountry
    ? reviewBundle?.countryCoverageSummary.find((item) => item.country === activeReviewCountry) ?? null
    : null;
  const activeMonthlySalesSummary = activeReviewCountry
    ? reviewBundle?.countryMonthlySalesSummary.find((item) => item.country === activeReviewCountry) ?? null
    : null;
  const activeConflictSamples = activeReviewCountry
    ? (reviewBundle?.conflictSamples.filter((item) => item.country === activeReviewCountry) ?? [])
    : (reviewBundle?.conflictSamples ?? []);
  const historicalReclassificationReport = reviewBundle?.historicalReclassificationReport ?? null;
  const unresolvedHistoricalReclassificationBlockers = (
    reviewBundle
    && historicalReclassificationReport?.status === "decision_required"
      ? historicalReclassificationBlockingFindings(
        reviewBundle.reviewFindings,
        historicalReclassificationReport,
      )
      : []
  );
  const hasValidHistoricalReclassificationReport = Boolean(
    historicalReclassificationReport
    && hasValidHistoricalReclassificationScope(
      historicalReclassificationReport
    )
  );
  const historicalReclassificationDecisionCountries = (
    historicalReclassificationReport?.countries.filter(
      (countryReport) => countryReport.decisionRequired
    ) ?? []
  );
  const requiredHistoricalReclassificationCountries = (
    historicalReclassificationReport?.status === "decision_required"
      ? historicalReclassificationDecisionCountries
      : []
  );
  const missingHistoricalReclassificationCountries = requiredHistoricalReclassificationCountries
    .filter((countryReport) => !isAllowedHistoricalReclassificationDecision(
      countryReport,
      effectiveHistoricalReclassificationDecision(
        countryReport,
        historicalReclassificationDecisions,
      ),
    ))
    .map((countryReport) => countryReport.country);
  const hasCompletedHistoricalReclassificationDecisions = (
    requiredHistoricalReclassificationCountries.length > 0
    && missingHistoricalReclassificationCountries.length === 0
  );
  const canBulkKeepActiveHistoricalReclassification = (
    requiredHistoricalReclassificationCountries.length > 0
    && requiredHistoricalReclassificationCountries.every(
      (countryReport) => countryReport.allowedDecisions.includes("keep_active")
    )
  );
  const canBulkUseLatestHistoricalReclassification = (
    requiredHistoricalReclassificationCountries.length > 0
    && requiredHistoricalReclassificationCountries.every(
      (countryReport) => countryReport.allowedDecisions.includes("use_latest")
    )
  );
  const allHistoricalReclassificationDecisionsAreKeepActive = (
    canBulkKeepActiveHistoricalReclassification
    && requiredHistoricalReclassificationCountries.every(
      (countryReport) => effectiveHistoricalReclassificationDecision(
        countryReport,
        historicalReclassificationDecisions,
      ) === "keep_active"
    )
  );
  const allHistoricalReclassificationDecisionsUseLatest = (
    canBulkUseLatestHistoricalReclassification
    && requiredHistoricalReclassificationCountries.every(
      (countryReport) => effectiveHistoricalReclassificationDecision(
        countryReport,
        historicalReclassificationDecisions,
      ) === "use_latest"
    )
  );
  const appliedHistoricalReclassificationDecisionCount = (
    historicalReclassificationReport?.status === "resolved"
      ? historicalReclassificationDecisionCountries.filter(
        (countryReport) => isAllowedHistoricalReclassificationDecision(
          countryReport,
          countryReport.decision ?? undefined,
        )
      ).length
      : historicalReclassificationDecisionCountries.length
        - missingHistoricalReclassificationCountries.length
  );
  const hasRecordedResolvedHistoricalReclassificationDecisions = (
    historicalReclassificationReport?.status !== "resolved"
    || (
      historicalReclassificationDecisionCountries.length > 0
      && appliedHistoricalReclassificationDecisionCount
        === historicalReclassificationDecisionCountries.length
    )
  );
  const keepActiveValidationByCountry = new Map(
    (historicalReclassificationReport?.resolutionValidation ?? []).map(
      (validation) => [validation.country.trim().toLocaleLowerCase(), validation]
    )
  );
  const hasVerifiedResolvedKeepActiveDecisions = (
    historicalReclassificationReport?.status !== "resolved"
    || isResolvedHistoricalReclassificationReady(
      historicalReclassificationReport
    )
  );

  function handleSetAllHistoricalReclassificationDecisions(
    decision: JatoHistoricalReclassificationDecision,
  ): void {
    const canApplyToEveryCountry = requiredHistoricalReclassificationCountries.every(
      (countryReport) => countryReport.allowedDecisions.includes(decision)
    );
    if (
      requiredHistoricalReclassificationCountries.length === 0
      || !canApplyToEveryCountry
      || resolvingHistoricalReclassificationJobId === selectedJob?.jobId
    ) {
      return;
    }
    if (decision === defaultHistoricalReclassificationDecision) {
      setHistoricalReclassificationDecisions({});
      return;
    }
    setHistoricalReclassificationDecisions(Object.fromEntries(
      requiredHistoricalReclassificationCountries.map(
        (countryReport) => [countryReport.country, decision]
      )
    ));
  }
  const safeCleanupMetrics = maintenanceStatus?.storageMetrics.filter((metric) => metric.cleanupTier === "safe") ?? [];
  const cautiousCleanupMetrics = maintenanceStatus?.storageMetrics.filter((metric) => metric.cleanupTier === "cautious") ?? [];
  const protectedCleanupMetrics = maintenanceStatus?.storageMetrics.filter((metric) => metric.cleanupTier === "protected") ?? [];
  const pendingMaintenanceTitle = pendingMaintenanceAction?.kind === "promote-baseline"
    ? "确认保存当前 active 为 baseline"
    : pendingMaintenanceAction
      ? `确认执行${formatCleanupTierLabel(pendingMaintenanceAction.cleanupTier)}`
      : "";
  const pendingMaintenanceDescription = pendingMaintenanceAction?.kind === "promote-baseline"
    ? "系统会读取当前 active parquet，导出新的 baseline xlsx，并把旧 active baseline 自动归档。"
    : pendingMaintenanceAction?.cleanupTier === "cautious"
      ? "谨慎删会在安全删之外删除 raw compare reviews、staging outputs、refresh backups 和 archived baselines/patches；当前 active baseline、active dataset 和最新 patch batch 会保留。"
      : "安全删会归档旧 baseline/patch，删除 upload session cache 和已结束任务的临时上传副本；当前 active baseline、最新 patch batch、staging、refresh backups 和报告会保留。";

  const taskLabel = submitting
    ? uploadProgress
      ? `${getMonthlyUpdateUploadStageLabel(uploadProgress.stage)} · ${formatMonthlyUpdateFileSize(uploadProgress.uploadedBytes)} / ${formatMonthlyUpdateFileSize(uploadProgress.totalBytes)}`
      : "Preparing upload…"
    : selectedJob?.status === "running" || selectedJob?.status === "queued"
      ? `JATO · ${formatMonthlyUpdatePhase(selectedJob.phase)}` : null;

  return (
    <section className="crud-shell">
      {admin && <UpdateScope disabled={submitting || maintenanceBusy} />}
      {taskLabel && <TaskFilm clip="apex" label={taskLabel} />}
      <CollapsibleDeckHero
        collapsed={heroCollapsed}
        onToggle={() => setHeroCollapsed((current) => !current)}
        expandedLabel="展开 JATO 月更概览"
        collapsedLabel="收起 JATO 月更概览"
        expandedTitle="Expand JATO monthly update overview"
        collapsedTitle="Collapse JATO monthly update overview"
        className="header-card dashboard-hero crud-hero"
        head={(
          <>
            <div className="dashboard-hero-copy crud-hero-copy">
              <span className="page-kicker">06 / MSRP Admin</span>
              <h1>JATO Monthly Update</h1>
              <p>
                隐藏在 MSRP 管理工具里的管理员入口。上传每月 JATO patch xlsx 后，后端会自动串行复用现有
                prepare、raw compare 和 candidate refresh 脚本。
              </p>
              <div className="dashboard-hero-inline-summary">
                <span className="selection-ribbon-label">Publish</span>
                <span className="selection-ribbon-value">保留人工确认，现已支持网页 review / promote / cleanup</span>
              </div>
            </div>
            <div className="dashboard-hero-actions crud-hero-actions">
              <div className="hero-meta-block hero-meta-block-immersive">
                <span className="hero-meta-label">Total jobs</span>
                <strong className="hero-meta-value">{jobs.length}</strong>
                <span className="hero-meta-subvalue">保留最近 30 条</span>
              </div>
              <div className="hero-meta-block hero-meta-block-immersive">
                <span className="hero-meta-label">Running</span>
                <strong className="hero-meta-value">{runningCount}</strong>
                <span className="hero-meta-subvalue">自动轮询中</span>
              </div>
              <div className="hero-meta-block hero-meta-block-immersive">
                <span className="hero-meta-label">Success</span>
                <strong className="hero-meta-value">{successCount}</strong>
                <span className="hero-meta-subvalue">candidate refresh 完成</span>
              </div>
              <div className="hero-meta-block hero-meta-block-immersive">
                <span className="hero-meta-label">Failed</span>
                <strong className="hero-meta-value">{failedCount}</strong>
                <span className="hero-meta-subvalue">显式保留错误日志</span>
              </div>
            </div>
          </>
        )}
        body={(
          <div className="dashboard-hero-rail">
            <div className="dashboard-hero-chip-row">
              <span className="dashboard-hero-chip">Auto batch</span>
              <span className="dashboard-hero-chip">{uploadFile?.name ?? "No file selected"}</span>
            </div>
            <div className="dashboard-hero-rail-actions">
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={() => {
                  setUploadFile(null);
                  setUploadProgress(null);
                  setDragActive(false);
                  setNotice("");
                  setError("");
                  if (fileInputRef.current) {
                    fileInputRef.current.value = "";
                  }
                }}
              >
                重置
              </button>
              <button
                type="button"
                className="btn btn-sm btn-secondary"
                disabled={activityLoading || confirmationSubmitting}
                onClick={() => void handleRecheckActivity()}
              >
                {activityLoading ? "Checking / 核对中…" : "Refresh status / 刷新状态"}
              </button>
            </div>
          </div>
        )}
      />

      {error && <div className="alert alert-error">{error}</div>}
      {notice && <div className="alert">{notice}</div>}
      {activityError && <div className="alert alert-error" role="alert">{activityError}</div>}
      {activityResult && (
        <section className="card crud-card" aria-label="JATO activity / 活动核对" aria-live="polite">
          <div className="detail-section-head">
            <strong>{activityResult.busy === null ? "Unknown / 状态未确认"
              : activityResult.busy ? "Busy / 有任务未结束"
                : activityResult.message ? "Action needed / 需处理" : "Idle / 当前空闲"}</strong>
            <time>{formatMonthlyUpdateTimestamp(activityResult.checkedAt)}</time>
          </div>
          {activityResult.message && <p role="alert">{activityResult.message}</p>}
          {activityResult.repairedUploads.length > 0 && <p>Reconciled finished uploads / 已收口结束记录：{activityResult.repairedUploads.length}</p>}
          {activityResult.busyJobs.map((jobId) => (
            <button key={jobId} className="btn btn-sm btn-secondary" onClick={() => selectJob(jobId)}>{jobId} · View job / 查看任务</button>
          ))}
          {["queued", "running"].includes(activityResult.baselineStatus) && <p>Baseline · {activityResult.baselineStatus}</p>}
          {activityResult.uploads.length > 0 && (
            <div className="table-wrapper"><table className="data-table">
              <thead><tr><th>File / 文件</th><th>State / 状态</th><th>Updated / 更新</th><th>Elapsed / 耗时</th><th>Actions / 操作</th></tr></thead>
              <tbody>{activityResult.uploads.map((upload) => (
                <tr key={upload.uploadId}>
                  <td title={upload.filename}>{upload.filename}<br /><small>{upload.uploadId}</small></td>
                  <td title={upload.message ?? undefined}>{({ running: "Parsing / 解析中", stalled: "Possibly stalled / 可能停滞", unknown: "Unknown / 待核验", failed: "Failed / 失败", finished: "Finished / 已结束", waiting: "Waiting / 待处理" })[upload.activity]} · {upload.status}{upload.message && <p>{upload.message}</p>}</td>
                  <td>{formatMonthlyUpdateTimestamp(upload.updatedAt)}</td>
                  <td>{upload.elapsedSeconds === null ? "—" : formatMonthlyUpdateSeconds(upload.elapsedSeconds)}</td>
                  <td>
                    {upload.jobId && <button className="btn btn-sm btn-secondary" onClick={() => selectJob(upload.jobId)}>View job / 查看任务</button>}
                    {upload.canAbandon && <button className="btn btn-sm btn-secondary" disabled={confirmationSubmitting} onClick={() => requestUploadAction(upload, false)}>Cancel upload / 取消上传</button>}
                    {upload.canRetry && <button className="btn btn-sm btn-secondary" disabled={confirmationSubmitting} onClick={() => requestUploadAction(upload, true)}>Retry parsing / 重试解析</button>}
                  </td>
                </tr>
              ))}</tbody>
            </table></div>
          )}
        </section>
      )}

      <div className="card crud-card">
        <div className="detail-section-head">
          <div>
            <div className="card-title">Create Monthly Update Job</div>
            <p className="section-note">
              第一期仅执行 candidate 流程并回传日志 / 关键产物；正式 release promote 仍然保留人工确认步骤。
              上传后会自动识别文件里的最新有效月份，并自动生成批次号；仍允许 mixed freshness，只要没有国家回退。
              默认保留已发布历史，只接入上传中的新月份；未提供的旧月份和未上传国家保持不变。修订重叠历史须另行确认，不会累加销量。 / New months advance; existing history stays unless explicitly revised.
            </p>
          </div>
          <div className="table-status-chip">
            <span>Current focus</span>
            <strong>{selectedJob?.jobId ?? "Idle"}</strong>
          </div>
        </div>

        <p>此处仅接收全国 JATO 补丁。瑞士分州表请{admin ? "切换到上方「瑞士分州」" : "交由管理员上传"}。</p>
        <form className="monthly-update-upload-form" onSubmit={handleSubmit}>
          <div className="monthly-update-field-grid">
            <label className="monthly-update-field">
              <span>JATO patch xlsx</span>
              <input
                ref={fileInputRef}
                type="file"
                accept=".xlsx,.xlsm,.xls"
                onChange={handleFileChange}
                className="monthly-update-file-input"
                disabled={monthlyUpdateBusy}
              />
              <div
                className={`monthly-update-dropzone${dragActive ? " is-dragging" : ""}${uploadFile ? " has-file" : ""}${monthlyUpdateBusy ? " is-disabled" : ""}`}
                role="button"
                tabIndex={monthlyUpdateBusy ? -1 : 0}
                aria-disabled={monthlyUpdateBusy}
                onClick={() => {
                  if (!monthlyUpdateBusy) {
                    fileInputRef.current?.click();
                  }
                }}
                onKeyDown={handleDropzoneKeyboard}
                onDragEnter={handleDragState}
                onDragOver={handleDragState}
                onDragLeave={handleDragState}
                onDrop={handleDrop}
              >
                <strong>
                  {uploadFile ? uploadFile.name : "拖拽 JATO Excel 到这里，或点击选择文件"}
                </strong>
                <span>
                  {uploadFile
                    ? `${formatMonthlyUpdateFileSize(uploadFile.size)} · 自动分片上传，支持失败重试与刷新后续传。`
                    : "支持 .xlsx / .xlsm / .xls；上传时会自动分片、失败重试，并在刷新后按已收分片继续。"}
                </span>
              </div>
            </label>
          </div>

          <div className="monthly-update-form-actions">
            <p className="monthly-update-note">
              无需填写月份。系统会先从 Data Export 自动识别每个国家的真实最新月份和国家范围：只覆盖 active 中部分国家时走低内存分区 Review（跳过全量 baseline Raw Compare），覆盖全部国家时才走完整批次管线。分区路径会逐国检查月份回退、字段缺失、历史销量和未上传分区指纹。
            </p>
            <button
              type="submit"
              className="btn btn-primary"
              disabled={monthlyUpdateBusy || uploadFile === null}
            >
              {submitting ? "上传并启动中..." : maintenanceBusy ? "维护进行中..." : "上传并启动月更"}
            </button>
          </div>
          {uploadProgress && (
            <div className="monthly-update-upload-progress">
              <div className="monthly-update-upload-progress-head">
                <strong>{getMonthlyUpdateUploadStageLabel(uploadProgress.stage)}</strong>
                <span>
                  {formatMonthlyUpdateFileSize(uploadProgress.uploadedBytes)} / {formatMonthlyUpdateFileSize(uploadProgress.totalBytes)}
                </span>
              </div>
              <div className="monthly-update-upload-progress-bar">
                <span
                  style={{
                    width: `${uploadProgress.totalBytes > 0
                      ? Math.min((uploadProgress.uploadedBytes / uploadProgress.totalBytes) * 100, 100)
                      : 0}%`
                  }}
                />
              </div>
              <div className="monthly-update-upload-progress-meta">
                <span>
                  chunks {uploadProgress.uploadedChunks}/{uploadProgress.totalChunks || "-"}
                </span>
                <span>chunk size {formatMonthlyUpdateFileSize(uploadProgress.chunkSize)}</span>
              </div>
              {abandonableUploadId && (
                <div className="monthly-update-upload-progress-detail">
                  <button
                    type="button"
                    className="btn btn-sm btn-secondary"
                    disabled={abandoningUpload}
                    onClick={() => {
                      void handleAbandonUpload();
                    }}
                  >
                    {abandoningUpload ? "正在放弃上传..." : "放弃本次上传"}
                  </button>
                  <span> 放弃后只结束上传会话；candidate 与 active 不会修改。</span>
                </div>
              )}
              {uploadProgress.detail && (
                <div className="monthly-update-upload-progress-detail">
                  {uploadProgress.detail}
                </div>
              )}
              {uploadProgress.ingestDigest && (
                <div className="monthly-update-upload-progress-detail">
                  <strong>
                    {formatUploadRoute(uploadProgress.ingestDigest.route)}
                    {" · "}
                    {formatMonthlyUpdateNumber(uploadProgress.ingestDigest.dataRowCount)} rows
                  </strong>
                  <div>
                    {uploadProgress.ingestDigest.countries.map((country) => (
                      <span key={country} style={{ display: "inline-block", marginRight: 12 }}>
                        {country}: {uploadProgress.ingestDigest?.activeLatestMonths[country] || "-"}
                        {" → "}
                        {uploadProgress.ingestDigest?.countryLatestMonths[country] || "-"}
                      </span>
                    ))}
                  </div>
                  {[
                    ...uploadProgress.ingestDigest.blockers,
                    ...uploadProgress.ingestDigest.warnings,
                  ].map((issue) => (
                    <div key={`${issue.code}-${issue.countries.join(",")}`}>
                      {issue.code}: {issue.message}
                      {issue.sourceFeedback ? `｜给洗数人员：${issue.sourceFeedback}` : ""}
                    </div>
                  ))}
                </div>
              )}
              {uploadProgress.failureDigest && (
                <div className="monthly-update-upload-progress-detail">
                  {uploadProgress.failureDigest.code}: {uploadProgress.failureDigest.message}
                </div>
              )}
            </div>
          )}
        </form>
      </div>

      <div className="card crud-card">
        <div className="detail-section-head">
          <div>
            <div className="card-title">How JATO Monthly Update Works</div>
            <p className="section-note">
              月更前向递增原则、严格 Publish 规则和 Smart Merge 选项的简要说明。
            </p>
          </div>
          <button
            type="button"
            className="btn btn-sm btn-secondary"
            onClick={() => setInfoCollapsed((c) => !c)}
          >
            {infoCollapsed ? "展开说明" : "收起说明"}
          </button>
        </div>
        {!infoCollapsed && (
          <div className="monthly-update-info-body">
            <section>
              <h4>Forward-Only Principle（前向递增原则）</h4>
              <p>
                每次 JATO 月更上传的数据只会推进国家的 latest month，不会回退。如果 candidate 中某个国家的最新数据月比 active 更早，视为 <strong>regression</strong>，普通 Publish 会被阻止。
              </p>
            </section>
            <section>
              <h4>Country Regression Check（国家回退检查）</h4>
              <p>
                Publish 前系统逐国家比较 active 与 candidate 的 latest month。如果 candidate 的 latest month 早于 active 的 latest month，Publish 被阻止。此时需要重新上传包含该国家正确月份的 Excel，或使用 Smart Merge。
              </p>
            </section>
            <section>
              <h4>Smart-Merged Candidate（Smart Merge 候选）</h4>
              <p>
                Smart Merge 保留未上传国家和回退国家；推进国家默认保留 active 历史，只接入新月份。若明确选择修订历史，仅替换上传提供的月份，缺失旧月份仍保留。Smart Merge 创建完整 candidate，<em>仍需要 Review → Publish，不直接修改 active。</em>
              </p>
            </section>
            <section>
              <h4>Sales Doubling Protection（2x 重复销量防护）</h4>
              <p>
                Publish 前还会检查 candidate 中重叠月份的销量是否接近 active 的 2x。如果多个重叠月份疑似翻倍，说明可能存在分区文件重复合并或 active/staging 状态不一致。<strong>这种情况 Smart Merge 不可用。</strong>必须重建 candidate 或回滚到正确 active。
              </p>
            </section>
            <section>
              <h4>Worked Example（示例）</h4>
              <pre className="monthly-update-pre">
{`Active:       [SE:2026-03] [DE:2026-03] [FR:2026-03] [NL:2026-01]
Upload:       [SE:2026-02] [DE:2026-03] [NL:2026-02] (FR not in upload)
Candidate:    [SE:2026-02] [DE:2026-03] [NL:2026-02] [FR:(active)2026-03]
→ SE regression (2026-03 → 2026-02) → Publish blocked
Smart Merge:  [SE:keep active 2026-03] [DE:patch 2026-03] [NL:patch 2026-02] [FR:active 2026-03]
→ SE stays at active, all others advance → Review → Publish`}
              </pre>
            </section>
          </div>
        )}
      </div>

      <div className="card crud-card">
        <div className="detail-section-head">
          <div>
            <div className="card-title">Cleanup Reminder</div>
            <p className="section-note">
              这块会固定显示，作为你每次月更前后的清理提醒、baseline 固化入口和磁盘占用概览。
            </p>
          </div>
          <div className="monthly-update-cleanup-actions">
	            <button
	              type="button"
	              className="btn btn-secondary"
	              onClick={requestPromoteBaseline}
              disabled={monthlyUpdateBusy}
	            >
	              {baselinePromotion?.status === "queued"
	                ? "保存排队中..."
	                : promotingBaseline
	                  ? "保存中..."
	                  : "保存当前 active 为 baseline"}
	            </button>
            <div className="filter-group" style={{ minWidth: 180 }}>
              <label>一键清理级别</label>
              <select
	                value={selectedCleanupTier}
	                onChange={(event) => setSelectedCleanupTier(event.target.value as "safe" | "cautious")}
                disabled={monthlyUpdateBusy}
	              >
	                <option value="safe">安全删（推荐）</option>
	                <option value="cautious">谨慎删</option>
              </select>
            </div>
            <button
	              type="button"
	              className="btn btn-secondary"
	              onClick={requestCleanup}
              disabled={monthlyUpdateBusy}
	            >
	              {cleanupRunning ? "清理中..." : `执行${formatCleanupTierLabel(selectedCleanupTier)}`}
	            </button>
          </div>
        </div>
	        <div className="alert alert-warning monthly-update-reminder">
	          <strong>建议保留策略：</strong> baseline 目录只保留一个当前激活最新 baseline；旧 baseline 和旧 patch 做归档，
	          不要继续堆在 active 目录里；job 目录中的已结束任务临时上传副本可清理。
	        </div>
	        {maintenanceError && (
	          <div className="alert alert-error monthly-update-maintenance-feedback">
	            {maintenanceError}
	          </div>
	        )}
	        {maintenanceNotice && !maintenanceError && (
	          <div className="alert alert-info monthly-update-maintenance-feedback">
	            {maintenanceNotice}
	          </div>
	        )}
	        {pendingMaintenanceAction && (
	          <div className="monthly-update-maintenance-confirm">
	            <div>
	              <strong>{pendingMaintenanceTitle}</strong>
	              <span>{pendingMaintenanceDescription}</span>
	            </div>
	            <div className="crud-row-actions">
	              <button
	                type="button"
	                className="btn btn-primary"
                disabled={monthlyUpdateBusy}
	                onClick={() => {
	                  if (pendingMaintenanceAction.kind === "promote-baseline") {
	                    void executePromoteBaseline();
	                    return;
	                  }
	                  void executeCleanup(pendingMaintenanceAction.cleanupTier);
	                }}
	              >
	                确认执行
	              </button>
	              <button
	                type="button"
	                className="btn btn-secondary"
	                disabled={maintenanceBusy}
	                onClick={() => {
	                  setPendingMaintenanceAction(null);
	                  setMaintenanceNotice("");
	                  setMaintenanceError("");
	                }}
	              >
	                取消
	              </button>
	            </div>
	          </div>
	        )}
	        {maintenanceStatus && (
	          <div className="monthly-update-cleanup-result">
            <div className="monthly-update-cleanup-result-head">
              <span className="card-title">Runtime Snapshot</span>
              <span className="section-note">
                {formatMonthlyUpdateTimestamp(maintenanceStatus.checkedAt)}
                {maintenanceLoading ? " · 刷新中" : ""}
              </span>
            </div>
            <div className="monthly-update-cleanup-summary">
              <span>active baseline: {maintenanceStatus.activeBaselinePath ?? "-"}</span>
              <span>baseline source: {maintenanceStatus.activeBaselineSource ?? "-"}</span>
              <span>latest patch batch: {maintenanceStatus.latestPatchBatch ?? "-"}</span>
              <span>tracked disk: {formatMonthlyUpdateFileSize(maintenanceStatus.trackedStorageBytes)}</span>
              <span>jobs: {formatMonthlyUpdateNumber(maintenanceStatus.jobCount)}</span>
              <span>upload sessions: {formatMonthlyUpdateNumber(maintenanceStatus.uploadSessionCount)}</span>
            </div>
          </div>
        )}
        {baselinePromotion && (
          <div className="monthly-update-cleanup-result">
            <div className="monthly-update-cleanup-result-head">
              <span className="card-title">Baseline Save</span>
              <span className="section-note">
                {formatMonthlyUpdateTimestamp(
                  baselinePromotion.finishedAt
                  ?? baselinePromotion.startedAt
                  ?? baselinePromotion.requestedAt
                )}
              </span>
            </div>
            <div className="monthly-update-cleanup-summary">
              <span>status: {formatBaselinePromotionStatus(baselinePromotion.status)}</span>
              <span>operation: {baselinePromotion.operationId || "-"}</span>
              <span>requested by: {baselinePromotion.requestedBy ?? "-"}</span>
              <span>source fingerprint: {formatDigestPreview(baselinePromotion.sourceActiveFingerprint)}</span>
              {baselinePromotion.status === "success" && (
                <>
                  <span>baseline: {baselinePromotion.baselinePath ?? "-"}</span>
                  <span>latest month: {baselinePromotion.detectedLatestMonth ?? "-"}</span>
                  <span>countries: {formatMonthlyUpdateNumber(baselinePromotion.countryCount)}</span>
                  <span>rows: {formatMonthlyUpdateNumber(baselinePromotion.rowCount)}</span>
                  <span>archived baselines: {formatMonthlyUpdateNumber(baselinePromotion.archivedBaselineCount)}</span>
                </>
              )}
              {baselinePromotion.status === "failed" && (
                <>
                  <span>error: {baselinePromotion.error ?? baselinePromotion.failureDigest?.message ?? "-"}</span>
                  <span>source feedback: {baselinePromotion.failureDigest?.sourceFeedback ?? "-"}</span>
                </>
              )}
            </div>
          </div>
        )}
        {cleanupResult && (
          <div className="monthly-update-cleanup-result">
            <div className="monthly-update-cleanup-result-head">
              <span className="card-title">Last Cleanup</span>
              <span className="section-note">
                {formatMonthlyUpdateTimestamp(cleanupResult.cleanedAt)}
              </span>
            </div>
            <div className="monthly-update-cleanup-summary">
              <span>cleanup tier: {formatCleanupTierLabel(cleanupResult.cleanupTier)}</span>
              <span>freed: {formatMonthlyUpdateFileSize(cleanupResult.freedBytes)}</span>
              <span>active baseline: {cleanupResult.activeBaselinePath ?? "-"}</span>
              <span>active patch batch: {cleanupResult.activePatchMonth ?? "-"}</span>
              <span>archived baselines: {formatMonthlyUpdateNumber(cleanupResult.archivedBaselineCount)}</span>
              <span>archived patch dirs: {formatMonthlyUpdateNumber(cleanupResult.archivedPatchDirCount)}</span>
              <span>removed upload sessions: {formatMonthlyUpdateNumber(cleanupResult.removedUploadSessionDirCount)}</span>
              <span>removed upload dirs: {formatMonthlyUpdateNumber(cleanupResult.removedJobUploadDirCount)}</span>
              <span>deleted staging dirs: {formatMonthlyUpdateNumber(cleanupResult.deletedStagingDirCount)}</span>
              <span>deleted backup dirs: {formatMonthlyUpdateNumber(cleanupResult.deletedRefreshBackupDirCount)}</span>
            </div>
          </div>
        )}
        {maintenanceStatus && (
          <div className="monthly-update-summary-grid" style={{ marginBottom: 16 }}>
            {maintenanceStatus.storageMetrics.map((metric) => (
              <article key={metric.key} className="monthly-update-summary-card">
                <span>{metric.label}</span>
                <strong>{formatMonthlyUpdateFileSize(metric.bytes)}</strong>
                <small>
                  {formatMonthlyUpdateNumber(metric.fileCount)} files · {metric.paths[0] ?? "-"}
                </small>
              </article>
            ))}
          </div>
        )}
        <div className="monthly-update-cleanup-grid">
          <article className="monthly-update-cleanup-card">
            <span>安全删</span>
            <strong>{formatMonthlyUpdateFileSize(sumStorageMetricBytes(safeCleanupMetrics))}</strong>
            <small>
              {safeCleanupMetrics.map((metric) => metric.label).join(" / ") || "upload session cache / job upload copies"}
              。会归档旧 baseline / patch，并删除 upload session 与已结束任务上传副本。
            </small>
          </article>
          <article className="monthly-update-cleanup-card">
            <span>谨慎删</span>
            <strong>{formatMonthlyUpdateFileSize(sumStorageMetricBytes(cautiousCleanupMetrics))}</strong>
            <small>
              {cautiousCleanupMetrics.map((metric) => metric.label).join(" / ") || "archived baselines / raw compare reviews / staging outputs / refresh backups"}
              。可明显降盘，但会影响回看、重建和 rollback。
            </small>
          </article>
          <article className="monthly-update-cleanup-card">
            <span>不要删</span>
            <strong>{formatMonthlyUpdateFileSize(sumStorageMetricBytes(protectedCleanupMetrics))}</strong>
            <small>
              {protectedCleanupMetrics.map((metric) => metric.label).join(" / ") || "active baseline / patch batches / active dataset"}
              。这部分是当前运行或重建所需核心数据，不进入一键删除。
            </small>
          </article>
        </div>
      </div>

      <div className="monthly-update-grid">
        <div className="card crud-table-card monthly-update-card">
          <div className="detail-section-head">
            <div>
              <div className="card-title">Recent Jobs</div>
              <p className="section-note">列表用于切换查看详情，运行中的任务会自动刷新。</p>
            </div>
            <div className="table-status-chip">
              <span>Count</span>
              <strong>{jobs.length}</strong>
            </div>
          </div>

          {jobsLoading && jobs.length === 0 ? (
            <LoadingSurface mode="inline" label="正在加载任务" detail="同步月更作业列表" kicker="JATO" />
          ) : (
            <div className="table-wrapper">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Status</th>
                    <th>Data month</th>
                    <th>Patch file</th>
                    <th>Phase</th>
                    <th>Updated</th>
                    <th>Triggered By</th>
                    <th style={{ width: 96 }}>操作</th>
                  </tr>
                </thead>
                <tbody>
                  {jobs.map((job) => (
                    <tr
                      key={job.jobId}
                      className={job.jobId === selectedJobId ? "is-selected" : ""}
                    >
                      <td>
                        <span className={`badge ${getMonthlyUpdateStatusBadgeClass(job.status)}`}>
                          {job.status}
                        </span>
                      </td>
                      <td>
                        <strong>{job.month}</strong>
                        {job.batchId && (
                          <div className="section-note">{job.batchId}</div>
                        )}
                      </td>
                      <td title={job.upload?.originalFilename ?? "-"}>
                        {job.upload?.originalFilename ?? "-"}
                      </td>
                      <td>{formatMonthlyUpdatePhase(job.phase)}</td>
                      <td>{formatMonthlyUpdateTimestamp(job.updatedAt)}</td>
                      <td>{job.triggeredBy || "-"}</td>
                      <td>
                        <div className="crud-row-actions">
                          <button
                            type="button"
                            className="btn btn-sm btn-secondary"
                            onClick={() => selectJob(job.jobId)}
                          >
                            详情
                          </button>
                        </div>
                      </td>
                    </tr>
                  ))}
                  {jobs.length === 0 && (
                    <tr>
                      <td colSpan={7}>
                        <div className="crud-empty-state">暂无月更任务</div>
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          )}
        </div>

        <div className="card crud-card monthly-update-card">
          <div className="detail-section-head">
            <div>
              <div className="card-title">Job Detail</div>
              <p className="section-note">状态、摘要、路径和日志都集中在这里查看。</p>
            </div>
            {selectedJob && (
                <div className="crud-row-actions">
                  <button
                    type="button"
                    className="btn btn-secondary"
                    onClick={() => void handleRecheckJob(selectedJob)}
                    disabled={recheckingJobId === selectedJob.jobId}
                  >
                    {recheckingJobId === selectedJob.jobId ? "刷新中..." : "刷新任务状态"}
                  </button>
                  {canCancelSelectedJob && (
                    <button
                      type="button"
                      className="btn btn-danger"
                      onClick={() => void handleCancelJob(selectedJob)}
                      disabled={cancellingJobId === selectedJob.jobId}
                    >
                      {cancellingJobId === selectedJob.jobId ? "终止中..." : "终止任务"}
                    </button>
                  )}
                  {canReviewSelectedJob && (
                    <button
                      type="button"
                      className="btn btn-secondary"
                      onClick={() => void handleReviewJob(selectedJob)}
                      disabled={reviewLoadingJobId === selectedJob.jobId || isReviewRefreshActionLocked}
                    >
                      {reviewLoadingJobId === selectedJob.jobId
                        ? "加载 review..."
                        : reviewBundle?.jobId === selectedJob.jobId
                          ? "收起 Review"
                          : "Review Candidate"}
                    </button>
                  )}
                  {needsCandidateMerge && hasReviewedSelectedJob
                    && historicalReclassificationReport?.status === "not_required" && (
                    <button
                      type="button"
                      className="btn btn-primary"
                      onClick={() => void handleSmartMerge(selectedJob)}
                      disabled={isSmartMerging || hasActiveJob || isReviewRefreshActionLocked
                        || Boolean(reviewBundle?.reviewFindings.some((finding) => finding.severity === "blocker"))}
                    >
                      生成完整候选 / Prepare candidate
                    </button>
                  )}
                  {hasReviewedSelectedJob
                    && historicalReclassificationReport?.status === "decision_required" && (
                    <button
                      type="button"
                      className="btn btn-primary"
                      onClick={() => void handleResolveHistoricalReclassification(selectedJob)}
                      disabled={
                        !hasCompletedHistoricalReclassificationDecisions
                        || unresolvedHistoricalReclassificationBlockers.length > 0
                        || resolvingHistoricalReclassificationJobId === selectedJob.jobId
                        || isReviewRefreshActionLocked
                      }
                      aria-describedby={
                        unresolvedHistoricalReclassificationBlockers.length > 0
                          ? "historical-reclassification-blockers"
                          : undefined
                      }
                    >
                      {resolvingHistoricalReclassificationJobId === selectedJob.jobId
                        ? "正在生成完整 Candidate..."
                        : unresolvedHistoricalReclassificationBlockers.length > 0
                          ? "先修复 Review blocker 再生成 Candidate"
                        : requiredHistoricalReclassificationCountries.length === 0
                          ? "Review 决策契约无效"
                        : !hasCompletedHistoricalReclassificationDecisions
                          ? `还需选择 ${missingHistoricalReclassificationCountries.length} 个国家`
                          : allHistoricalReclassificationDecisionsAreKeepActive
                            ? "按默认保留 active 并生成完整 Candidate"
                            : "应用选择并生成完整 Candidate"}
                    </button>
                  )}
                  {canPublishSelectedJob && (
                    <button
                      type="button"
                      className="btn btn-primary"
                      onClick={() => void handlePublishJob(selectedJob)}
                      disabled={
                        isSelectedJobPublished
                        || !hasReviewedSelectedJob
                        || needsCandidateMerge
                        || !hasValidHistoricalReclassificationReport
                        || historicalReclassificationReport?.status === "decision_required"
                        || !hasRecordedResolvedHistoricalReclassificationDecisions
                        || !hasVerifiedResolvedKeepActiveDecisions
                        || Boolean(reviewBundle?.reviewFindings.some((finding) => finding.severity === "blocker"))
                        || publishingJobId === selectedJob.jobId
                        || isReviewRefreshActionLocked
                        || hasActiveJob
                      }
                    >
                      {isSelectedJobPublished
                        ? "Published"
                        : !hasReviewedSelectedJob
                          ? "先查看 Review / Review first"
                          : publishingJobId === selectedJob.jobId
                            ? "Publishing..."
                            : "Publish Candidate"}
                    </button>
                  )}
                  {(canRollbackSelectedJob || hasSelectedJobBeenRolledBack) && (
                    <button
                      type="button"
                      className="btn btn-secondary"
                      onClick={() => void handleRollbackJob(selectedJob)}
                      disabled={
                        hasSelectedJobBeenRolledBack
                        || rollingBackJobId === selectedJob.jobId
                        || isReviewRefreshActionLocked
                        || hasActiveJob
                      }
                    >
                      {hasSelectedJobBeenRolledBack
                        ? "Rolled Back"
                        : rollingBackJobId === selectedJob.jobId
                          ? "Rolling back..."
                          : "Rollback Publish"}
                    </button>
                  )}
                  {isSelectedSmartMergeFailure && (
                    <button
                      type="button"
                      className="btn btn-secondary"
                      onClick={() => void handleResumeSmartMerge(selectedJob)}
                      disabled={
                        smartMergeResumeSubmittingJobId === selectedJob.jobId
                        || isSmartMergeResumePending
                        || !canResumeSelectedSmartMerge
                      }
                    >
                      {smartMergeResumeSubmittingJobId === selectedJob.jobId
                        ? "提交续跑中..."
                        : "仅续跑 Smart Merge"}
                    </button>
                  )}
                  {selectedJob.status === "failed" && !isSelectedSmartMergeFailure && (
                    <button
                      type="button"
                      className="btn btn-secondary"
                      onClick={() => void handleRetryFailedJob(selectedJob)}
                      disabled={retryingJobId === selectedJob.jobId || !selectedJob.upload?.storedPath}
                    >
                      {retryingJobId === selectedJob.jobId ? "重试中..." : "Retry Failed Job"}
                    </button>
                  )}
                <div className="table-status-chip">
                  <span>Job</span>
                  <strong>{selectedJob.jobId}</strong>
                </div>
              </div>
            )}
          </div>

          {selectedJob
            && hasReviewedSelectedJob
            && historicalReclassificationReport?.status === "decision_required"
            && unresolvedHistoricalReclassificationBlockers.length > 0 && (
            <div
              id="historical-reclassification-blockers"
              className="monthly-update-blocker-panel"
              role="alert"
            >
              <strong>当前 Review 有规则 blocker，历史选择不能消解，暂不能生成完整 Candidate。</strong>
              <p className="section-note">
                请先修复下列数据问题并重新上传；SC011 historical_sales_changed 仍可通过 keep_active / use_latest 正常决策。
              </p>
              {unresolvedHistoricalReclassificationBlockers.map((finding, index) => (
                <div
                  key={`${finding.ruleId}-${finding.target}-${index}`}
                  className="monthly-update-feedback-cell"
                >
                  <strong>规则 {finding.ruleId || "-"} · 目标 {finding.target || "-"}</strong>
                  <div>{finding.message || "-"}</div>
                  <div>给洗数方：{finding.sourceFeedback || "-"}</div>
                </div>
              ))}
            </div>
          )}

          {detailLoading && !selectedJob ? (
            <LoadingSurface mode="inline" label="正在加载详情" detail="同步当前任务状态" kicker="JATO" />
          ) : !selectedJob ? (
            <div className="crud-empty-state">选择左侧任务查看详情</div>
          ) : (
            <div className="monthly-update-detail-stack">
              <div className="admin-detail-grid">
                <div className="admin-detail-item">
                  <span>Status</span>
                  <strong><span className={`badge ${getMonthlyUpdateStatusBadgeClass(selectedJob.status)}`}>{selectedJob.status}</span></strong>
                </div>
                <div className="admin-detail-item">
                  <span>Phase</span>
                  <strong>{formatMonthlyUpdatePhase(selectedJob.phase)}</strong>
                </div>
                <div className="admin-detail-item">
                  <span>Detected latest month</span>
                  <strong>{selectedJob.month}</strong>
                </div>
                <div className="admin-detail-item">
                  <span>Batch</span>
                  <strong>{selectedJob.batchId || selectedJob.plan?.batchId || "-"}</strong>
                </div>
                <div className="admin-detail-item">
                  <span>Triggered by</span>
                  <strong>{selectedJob.triggeredBy || "-"}</strong>
                </div>
                <div className="admin-detail-item">
                  <span>Created</span>
                  <strong>{formatMonthlyUpdateTimestamp(selectedJob.createdAt)}</strong>
                </div>
                <div className="admin-detail-item">
                  <span>Finished</span>
                  <strong>{formatMonthlyUpdateTimestamp(selectedJob.finishedAt)}</strong>
                </div>
              </div>

              {selectedReviewIssue && (
                <div className="monthly-update-feedback-cell is-review">
                  <strong>
                    {selectedReviewIssue.blockerType === "review_bundle_stale"
                      ? "Review 已过期"
                      : "Review 尚未就绪"}
                  </strong>
                  <div>{selectedReviewIssue.message}</div>
                  <div>
                    原因：{selectedReviewIssue.reason}
                    {selectedReviewIssue.candidateFingerprint
                      ? ` · Candidate ${selectedReviewIssue.candidateFingerprint.slice(0, 12)}…`
                      : ""}
                  </div>
                  {selectedReviewIssue.canRebuild ? (
                    <div className="crud-row-actions" style={{ marginTop: 10 }}>
                      <button
                        type="button"
                        className="btn btn-primary"
                        onClick={() => void handleRefreshReview(selectedJob)}
                        disabled={
                          isReviewRefreshPending
                          || reviewRefreshSubmittingJobId === selectedJob.jobId
                        }
                      >
                        {isReviewRefreshPending
                          || reviewRefreshSubmittingJobId === selectedJob.jobId
                          ? "正在重建 Review…"
                          : "重建 Review（不改 Candidate）"}
                      </button>
                    </div>
                  ) : (
                    <div>
                      当前安全门禁不允许重建
                      {selectedReviewIssue.rebuildBlockerReason
                        ? `：${selectedReviewIssue.rebuildBlockerReason}`
                        : "；请先处理上述原因。"}
                    </div>
                  )}
                </div>
              )}

              {selectedJob.currentProcess && (
                <div className="alert alert-info">
                  当前子进程：PID {selectedJob.currentProcess.pid}
                  {" · "}
                  {selectedJob.currentProcess.label || "-"}
                  {" · heartbeat "}
                  {formatMonthlyUpdateTimestamp(selectedJob.currentProcess.lastHeartbeatAt)}
                </div>
              )}

              {selectedJob.runtimeCheck && (
                <div className="alert alert-info">
                  刷新查验：{formatMonthlyUpdateTimestamp(selectedJob.runtimeCheck.checkedAt)}
                  {" · process "}
                  {selectedJob.runtimeCheck.processAlive ? "alive" : "not found"}
                  {" · worker "}
                  {selectedJob.runtimeCheck.workerAlive ? "alive" : "not found"}
                  {" · thread "}
                  {selectedJob.runtimeCheck.threadAlive ? "alive" : "not found"}
                  {" · log "}
                  {formatMonthlyUpdateTimestamp(selectedRuntimeLogUpdatedAt)}
                  {selectedRuntimeLogAge !== null ? ` (${formatMonthlyUpdateSeconds(selectedRuntimeLogAge)})` : ""}
                  {selectedJob.runtimeCheck.resolvedAs ? ` · ${selectedJob.runtimeCheck.resolvedAs}` : ""}
                </div>
              )}

              {selectedJob.error && (
                <div className="alert alert-error">{selectedJob.error}</div>
              )}
              {selectedJob.failureDigest && (
                <div className="monthly-update-feedback-cell is-blocker">
                  <strong>
                    {selectedJob.failureDigest.code} · {selectedJob.failureDigest.phase}
                  </strong>
                  <div>{selectedJob.failureDigest.message}</div>
                  {selectedJob.failureDigest.sourceFeedback && (
                    <div>处理建议：{selectedJob.failureDigest.sourceFeedback}</div>
                  )}
                </div>
              )}

              {selectedJob.pendingOperation && (
                <div className={`monthly-update-feedback-cell ${
                  selectedJob.pendingOperation.status === "failed"
                    ? "is-blocker"
                    : "is-review"
                }`}>
                  <strong>
                    {selectedJob.pendingOperation.type === "publish"
                      ? "Publish"
                      : selectedJob.pendingOperation.type === "smart_merge_resume"
                        ? "Smart Merge 安全续跑"
                      : selectedJob.pendingOperation.type === "review_refresh"
                        ? "Review 重建"
                        : "Rollback"}
                    {" · "}
                    {selectedJob.pendingOperation.status}
                  </strong>
                  <div>
                    请求人：{selectedJob.pendingOperation.requestedBy || "-"}
                    {" · "}
                    {formatMonthlyUpdateTimestamp(selectedJob.pendingOperation.requestedAt)}
                  </div>
                  {(selectedJob.pendingOperation.status === "queued"
                    || selectedJob.pendingOperation.status === "running") && (
                    <div>
                      {selectedJob.pendingOperation.type === "review_refresh"
                        ? "正在独立 worker 中校验并重建报告；不会重跑 ETL、Smart Merge，也不会修改 Candidate 或 active。"
                        : selectedJob.pendingOperation.type === "smart_merge_resume"
                          ? "正在独立 worker 中仅续跑 Smart Merge；复用当前 Candidate 与已保存决策，不重新上传、不重跑 ETL，也不会修改 active。"
                          : "正在独立 worker 中执行；active 只会在全部校验和预复制完成后切换。"}
                    </div>
                  )}
                  {selectedJob.pendingOperation.failureDigest && (
                    <>
                      <div>{selectedJob.pendingOperation.failureDigest.message}</div>
                      {selectedJob.pendingOperation.failureDigest.sourceFeedback && (
                        <div>处理建议：{selectedJob.pendingOperation.failureDigest.sourceFeedback}</div>
                      )}
                    </>
                  )}
                </div>
              )}

              {isSelectedJobPublished && (
                <div className="alert alert-success">
                  已 publish 到 active：{formatMonthlyUpdateTimestamp(selectedJob.publication?.publishedAt ?? null)}
                  {" · "}
                  {selectedJob.publication?.publishedBy || "-"}
                  {" · backup "}
                  {selectedJob.publication?.backupDir || "-"}
                </div>
              )}

              {hasSelectedJobBeenRolledBack && (
                <div className="alert alert-warning">
                  已从 active 回滚本次 publish：{formatMonthlyUpdateTimestamp(selectedJob.publication?.rolledBackAt ?? null)}
                  {" · "}
                  {selectedJob.publication?.rolledBackBy || "-"}
                  {" · restore-pre backup "}
                  {selectedJob.publication?.rollbackBackupDir || "-"}
                </div>
              )}

              {publishBlocker && selectedJob && (
                <div className="monthly-update-blocker-panel">
                  <div className="detail-section-head">
                    <div>
                      <div className="card-title">Publish Blocked</div>
                      <p className="section-note">{publishBlocker.message}</p>
                      {publishBlocker.sourceFeedback && (
                        <p className="section-note">
                          给洗数人员：{publishBlocker.sourceFeedback}
                        </p>
                      )}
                    </div>
                    <button
                      type="button"
                      className="btn btn-sm btn-ghost"
                      onClick={() => setPublishBlocker(null)}
                    >
                      关闭
                    </button>
                  </div>

                  {publishBlocker.blockerType === "country_regression" && publishBlocker.regressions && (
                    <>
                      <div className="card-title" style={{ marginTop: 10, marginBottom: 8 }}>Country Regressions</div>
                      <div className="table-wrapper">
                        <table className="data-table">
                          <thead>
                            <tr>
                              <th>Country</th>
                              <th>Active Latest Month</th>
                              <th>Candidate Latest Month</th>
                            </tr>
                          </thead>
                          <tbody>
                            {publishBlocker.regressions.map((reg) => (
                              <tr key={reg.country}>
                                <td><strong>{reg.country}</strong></td>
                                <td>{reg.activeLatestMonth ?? "-"}</td>
                                <td>{reg.candidateLatestMonth ?? "-"}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                      <div className="monthly-update-blocker-actions" style={{ marginTop: 12 }}>
                        <button type="button" className="btn btn-secondary" disabled>
                          重新上传修正 Excel
                        </button>
                        <button
                          type="button"
                          className="btn btn-secondary"
                          disabled={isSmartMerging || hasSmartMerge || isReviewRefreshActionLocked}
                          onClick={() => void handleSmartMerge(selectedJob!)}
                          title={hasSmartMerge ? "已执行过 Smart Merge" : "对回归国家使用 active 数据创建合并候选"}
                        >
                          {isSmartMerging ? "合并中..." : hasSmartMerge ? "Smart Merge 已完成" : "创建 Smart-Merged Candidate"}
                        </button>
                      </div>
                    </>
                  )}

                  {publishBlocker.blockerType === "sales_doubling" && publishBlocker.anomalies && (
                    <>
                      <div className="alert alert-warning" style={{ marginTop: 10 }}>
                        <strong>Sales Doubling Detected</strong>
                        <p style={{ margin: "4px 0 0" }}>
                          注意：candidate 数据疑似重复合并，重叠月份销量约为当前 active 的 2x。
                          在重建 candidate 之前不要执行 publish。
                        </p>
                      </div>
                      <div className="monthly-update-blocker-actions" style={{ marginTop: 12 }}>
                        <button type="button" className="btn btn-secondary" disabled>
                          重新上传 / 重建 Candidate
                        </button>
                        <button type="button" className="btn btn-secondary" disabled>
                          查看 Integrity 详情
                        </button>
                      </div>
                    </>
                  )}
                </div>
              )}

              <div className="monthly-update-summary-grid">
                <article className="monthly-update-summary-card">
                  <span>Raw compare blockers</span>
                  <strong>{formatMonthlyUpdateNumber(rawCompare?.blockerCount)}</strong>
                  <small>decision: {rawCompare?.decisionSuggestion || "-"}</small>
                </article>
                <article className="monthly-update-summary-card">
                  <span>Countries advanced</span>
                  <strong>{formatMonthlyUpdateNumber(rawCompare?.advancedCountryCount)}</strong>
                  <small>regressed {formatMonthlyUpdateNumber(rawCompare?.regressedCountryCount)}</small>
                </article>
                <article className="monthly-update-summary-card">
                  <span>Refresh rows</span>
                  <strong>{formatMonthlyUpdateNumber(refresh?.rowCount)}</strong>
                  <small>{formatMonthlyUpdateNumber(refresh?.columnCount)} columns</small>
                </article>
                <article className="monthly-update-summary-card">
                  <span>Refresh elapsed</span>
                  <strong>{formatMonthlyUpdateSeconds(refresh?.jobElapsedSeconds)}</strong>
                  <small>{formatMonthlyUpdateNumber(refresh?.changedCountryCount)} countries changed</small>
                </article>
              </div>

              {reviewBundle?.jobId === selectedJob.jobId && (
                <div className="card crud-card">
                  <div className="detail-section-head">
                    <div>
                      <div className="card-title">Review Candidate</div>
                      <p className="section-note">
                        {isPartitionScopedReview
                          ? "部分国家任务 success 只表示分区 Review 候选已生成；它没有改动 active，因此 Dashboard 仍显示原月份。"
                          : "核对结果后，确认发布。 / Review the results, then confirm publication."}
                      </p>
                    </div>
                    <div className="table-status-chip">
                      <span>Decision</span>
                      <strong>{reviewBundle.decisionSuggestion || "-"}</strong>
                    </div>
                  </div>
                  <div className={reviewBundle.approval?.decision === "approved" ? "alert alert-success" : "alert alert-info"}>
                    {isPartitionScopedReview
                      ? "部分国家候选为隔离 Review 产物，只读验证上传国家和未上传分区；不能直接 Publish。"
                      : reviewBundle.approval?.decision === "approved"
                        ? `Review 已由 ${reviewBundle.approval.reviewedBy || "-"} 批准（${formatMonthlyUpdateTimestamp(reviewBundle.approval.reviewedAt)}）。`
                        : "尚未发布 / Not published"}
                  </div>
                  {historicalReclassificationReport && historicalReclassificationReport.countries.length > 0 && (
                    <section className="monthly-update-reclassification">
                      <div className="detail-section-head">
                        <div>
                          <div className="card-title">Historical Data Changes</div>
                          <p className="section-note">
                            {historicalReclassificationReport.status === "decision_required"
                              ? "这里展示 washed 文件与 active 的历史销量和分析分类差异。系统已安全默认保留 active 历史；需要时可批量或逐国切换为使用本次上传覆盖历史。"
                              : "这里展示 washed 文件与 active 的历史销量和分析分类差异，以及已经写入当前 Candidate 的逐国处理选择。"}
                          </p>
                        </div>
                        <div className="table-status-chip">
                          <span>
                            {historicalReclassificationReport.status === "decision_required"
                              ? "当前待提交选择"
                              : "已应用选择"}
                          </span>
                          <strong>
                            {appliedHistoricalReclassificationDecisionCount}
                            /{historicalReclassificationDecisionCountries.length}
                          </strong>
                        </div>
                      </div>
                      {historicalReclassificationReport.status === "decision_required" && (
                        <div className="monthly-update-reclassification-bulk">
                          <div>
                            <strong>安全默认：保留当前 active 历史</strong>
                            <small>
                              已为 {requiredHistoricalReclassificationCountries.length} 个国家应用待提交默认值；
                              直接生成 Candidate 即可。只有应用选择并完成重建后，策略才会写入 Candidate。
                            </small>
                          </div>
                          <div
                            className="monthly-update-reclassification-bulk-actions"
                            role="group"
                            aria-label="批量设置所有国家的历史数据处理方式"
                          >
                            <button
                              type="button"
                              className={allHistoricalReclassificationDecisionsAreKeepActive
                                ? "btn btn-primary"
                                : "btn btn-secondary"}
                              aria-pressed={allHistoricalReclassificationDecisionsAreKeepActive}
                              disabled={
                                !canBulkKeepActiveHistoricalReclassification
                                || resolvingHistoricalReclassificationJobId === selectedJob.jobId
                              }
                              onClick={() => handleSetAllHistoricalReclassificationDecisions("keep_active")}
                            >
                              全部保留 active 历史
                            </button>
                            <button
                              type="button"
                              className="btn btn-danger"
                              aria-pressed={allHistoricalReclassificationDecisionsUseLatest}
                              disabled={
                                !canBulkUseLatestHistoricalReclassification
                                || resolvingHistoricalReclassificationJobId === selectedJob.jobId
                              }
                              onClick={() => handleSetAllHistoricalReclassificationDecisions("use_latest")}
                            >
                              高风险：全部使用上传覆盖历史
                            </button>
                          </div>
                        </div>
                      )}
                      {missingHistoricalReclassificationCountries.length > 0 && (
                        <div className="alert alert-warning">
                          以下国家没有可用的 keep_active 默认策略，不能生成 Candidate：
                          {missingHistoricalReclassificationCountries.join("、")}。请先修复后端决策契约。
                        </div>
                      )}
                      {historicalReclassificationReport.status === "resolved" && (
                        <div className={
                          hasRecordedResolvedHistoricalReclassificationDecisions
                            && hasVerifiedResolvedKeepActiveDecisions
                            ? "alert alert-success"
                            : "alert alert-warning"
                        }>
                          {hasRecordedResolvedHistoricalReclassificationDecisions
                            && hasVerifiedResolvedKeepActiveDecisions
                            ? "历史处理已应用。核对完整结果后确认发布；Active 尚未改变。"
                            : !hasRecordedResolvedHistoricalReclassificationDecisions
                              ? "缺少部分国家的历史选择，暂不能发布；请刷新 Review。"
                              : "keep_active 最终复核缺失或失败，暂不能发布；请查看 SC011。"}
                        </div>
                      )}
                      <div className="monthly-update-reclassification-list">
                        {historicalReclassificationReport.countries.map((countryReport, countryIndex) => {
                          const selectedDecision = effectiveHistoricalReclassificationDecision(
                            countryReport,
                            historicalReclassificationDecisions,
                          );
                          const decisionGroupName = `historical-reclassification-${countryReport.country}`;
                          const riskDescriptionId = `historical-reclassification-risk-${countryIndex}`;
                          const keepActiveValidation = keepActiveValidationByCountry.get(
                            countryReport.country.trim().toLocaleLowerCase()
                          );
                          return (
                            <article
                              key={countryReport.country}
                              className="monthly-update-reclassification-country"
                            >
                              <div className="monthly-update-reclassification-country-head">
                                <div>
                                  <h4>{countryReport.country}</h4>
                                  <p>
                                    比较至 {countryReport.comparedThrough || "-"} ·
                                    {" "}{formatMonthlyUpdateNumber(countryReport.historicalMonthCount)} 个历史月份
                                  </p>
                                </div>
                                <div className="monthly-update-reclassification-kpis">
                                  <span>
                                    组合差异格
                                    <strong>{formatMonthlyUpdateNumber(countryReport.jointMismatchCellCount)}</strong>
                                  </span>
                                  <span>
                                    重新分桶销量
                                    <strong>{formatMonthlyUpdateNumber(countryReport.jointMovedSales)}</strong>
                                  </span>
                                  <span className={countryReport.monthlyTotalsStable ? "is-safe" : "is-danger"}>
                                    逐月总销量
                                    <strong>{countryReport.monthlyTotalsStable ? "一致" : "不一致"}</strong>
                                  </span>
                                </div>
                              </div>

                              {historicalReclassificationReport.status === "decision_required"
                                && countryReport.decisionRequired && (
                                <fieldset
                                  className="monthly-update-reclassification-decisions"
                                  disabled={
                                    resolvingHistoricalReclassificationJobId === selectedJob.jobId
                                  }
                                >
                                  <legend>选择 {countryReport.country} 的历史数据处理方式</legend>
                                  {countryReport.allowedDecisions.map((decision) => (
                                    <label
                                      key={decision}
                                      className={[
                                        selectedDecision === decision ? "is-selected" : "",
                                        decision === "use_latest" && !countryReport.monthlyTotalsStable
                                          ? "is-destructive"
                                          : "",
                                      ].filter(Boolean).join(" ")}
                                    >
                                      <input
                                        type="radio"
                                        name={decisionGroupName}
                                        value={decision}
                                        checked={selectedDecision === decision}
                                        aria-describedby={
                                          decision === "use_latest" && !countryReport.monthlyTotalsStable
                                            ? riskDescriptionId
                                            : undefined
                                        }
                                        onChange={() => setHistoricalReclassificationDecisions((current) => ({
                                          ...current,
                                          [countryReport.country]: decision,
                                        }))}
                                      />
                                      <span>
                                        <strong>{historicalReclassificationDecisionCopy[decision].title}</strong>
                                        <small>{historicalReclassificationDecisionCopy[decision].description}</small>
                                      </span>
                                    </label>
                                  ))}
                                  {!countryReport.monthlyTotalsStable && (
                                    <div
                                      id={riskDescriptionId}
                                      className="alert alert-danger monthly-update-reclassification-risk"
                                    >
                                      本次上传与 active 的历史逐月总销量不一致。
                                      选择「使用本次上传覆盖历史」会替换截至 {countryReport.comparedThrough || "active latest"} 的
                                      {" "}{formatMonthlyUpdateNumber(countryReport.historicalMonthCount)} 个已发布月份，包括销量与分类；
                                      历史 Dashboard、同比和份额会变化。选择「保留当前 active 历史」则历史不变。
                                      当前默认保留 active；只有切换为覆盖并完成后续批准与 Publish 才会改变历史。
                                    </div>
                                  )}
                                </fieldset>
                              )}
                              {historicalReclassificationReport.status === "resolved"
                                && countryReport.decisionRequired && (
                                <div className={
                                  countryReport.decision === "use_latest"
                                    && !countryReport.monthlyTotalsStable
                                    ? "alert alert-danger"
                                    : countryReport.decision === "use_latest"
                                    || (
                                      countryReport.decision === "keep_active"
                                      && keepActiveValidation?.status === "pass"
                                    )
                                    ? "alert alert-success"
                                    : "alert alert-warning"
                                }>
                                  {countryReport.decision === "use_latest"
                                    ? countryReport.monthlyTotalsStable
                                      ? "已应用选择：当前完整 Candidate 使用本次 washed 文件中的历史分析分类，国家逐月总量与 active 一致。"
                                      : "高风险选择已应用：当前完整 Candidate 以本次 washed 文件整国覆盖已发布历史，包括历史销量和分析分类；尚未修改 active。若后续批准并 Publish，历史 Dashboard、同比和份额会变化。"
                                    : countryReport.decision === "keep_active"
                                      ? keepActiveValidation?.status === "pass"
                                        ? "最终 Candidate 复核通过：已保留当前 active 历史，active latest 之后月份来自本次上传。"
                                        : "keep_active 选择已记录，但最终 Candidate 历史复核缺失或失败；当前不能批准 Publish。"
                                      : "当前报告已标记 resolved，但未返回该国家的已应用选择；请刷新 Review 后再批准。"}
                                </div>
                              )}

                              <div className="table-wrapper">
                                <table className="data-table">
                                  <thead>
                                    <tr>
                                      <th>分析字段</th>
                                      <th>差异格</th>
                                      <th>重新分桶销量</th>
                                      <th>主要旧值</th>
                                      <th>主要新值</th>
                                    </tr>
                                  </thead>
                                  <tbody>
                                    {countryReport.dimensionSummaries.map((dimension) => (
                                      <tr key={`${countryReport.country}-${dimension.dimension}`}>
                                        <td>{dimension.dimension || "-"}</td>
                                        <td>{formatMonthlyUpdateNumber(dimension.mismatchCellCount)}</td>
                                        <td>{formatMonthlyUpdateNumber(dimension.movedSales)}</td>
                                        <td>
                                          {dimension.oldValues.map((item) => (
                                            `${item.value || "?"} (${formatMonthlyUpdateNumber(item.sales)})`
                                          )).join(" · ") || "-"}
                                        </td>
                                        <td>
                                          {dimension.newValues.map((item) => (
                                            `${item.value || "?"} (${formatMonthlyUpdateNumber(item.sales)})`
                                          )).join(" · ") || "-"}
                                        </td>
                                      </tr>
                                    ))}
                                  </tbody>
                                </table>
                              </div>

                              <details className="monthly-update-reclassification-details">
                                <summary>
                                  查看可精确配对的 old → new 明细
                                  （展示 {formatMonthlyUpdateNumber(countryReport.exactChanges.length)}
                                  /{formatMonthlyUpdateNumber(countryReport.exactChangeCount)} 项）
                                </summary>
                                {countryReport.exactChanges.length === 0 ? (
                                  <div className="crud-empty-state">暂无可精确配对的变化</div>
                                ) : (
                                  <div className="table-wrapper">
                                    <table className="data-table">
                                      <thead>
                                        <tr>
                                          <th>字段</th>
                                          <th>Make / Model</th>
                                          <th>Old → New</th>
                                          <th>月份</th>
                                          <th>销量</th>
                                        </tr>
                                      </thead>
                                      <tbody>
                                        {countryReport.exactChanges.map((change, index) => {
                                          const monthlyTransferTitle = change.monthlyTransfers
                                            .map((item) => `${item.month}: ${formatMonthlyUpdateNumber(item.sales)}`)
                                            .join(" · ");
                                          return (
                                            <tr
                                              key={[
                                                countryReport.country,
                                                change.dimension,
                                                change.make,
                                                change.model,
                                                change.oldValue,
                                                change.newValue,
                                                index,
                                              ].join("-")}
                                            >
                                              <td>{change.dimension || "-"}</td>
                                              <td>{[change.make, change.model].filter(Boolean).join(" ") || "-"}</td>
                                              <td>
                                                <span className="monthly-update-reclassification-change">
                                                  <del>{change.oldValue || "?"}</del>
                                                  <span aria-hidden="true">→</span>
                                                  <ins>{change.newValue || "?"}</ins>
                                                </span>
                                              </td>
                                              <td title={monthlyTransferTitle || undefined}>
                                                {change.affectedMonths.join(", ") || "-"}
                                              </td>
                                              <td>{formatMonthlyUpdateNumber(change.transferredSales)}</td>
                                            </tr>
                                          );
                                        })}
                                      </tbody>
                                    </table>
                                  </div>
                                )}
                              </details>
                              {countryReport.truncation.truncated && (
                                <div className="alert alert-info">
                                  为控制 Review 体积，页面最多展示
                                  {" "}{formatMonthlyUpdateNumber(countryReport.truncation.exactChangeLimit)}
                                  {" "}条精确变化，并为每个方向展示前
                                  {" "}{formatMonthlyUpdateNumber(
                                    countryReport.truncation.valueLimitPerDirection
                                  )} 个主要值；上方总数仍为完整统计。
                                </div>
                              )}
                              {countryReport.complexChangeCount > 0 && (
                                <div className="alert alert-info">
                                  另有 {formatMonthlyUpdateNumber(countryReport.complexChangeCount)} 项属于合并、
                                  拆分或交叉抵消，无法可靠地一一配对；请选择时以字段汇总和洗数说明为准。
                                </div>
                              )}
                            </article>
                          );
                        })}
                      </div>
                    </section>
                  )}
                  <div className="monthly-update-summary-grid">
                    <article className="monthly-update-summary-card">
                      <span>Compare ID</span>
                      <strong>{reviewBundle.compareId || "-"}</strong>
                      <small>{reviewBundle.compareKeyColumns.join(" / ") || "-"}</small>
                    </article>
                    <article className="monthly-update-summary-card">
                      <span>Review findings</span>
                      <strong>{formatMonthlyUpdateNumber(reviewBundle.reviewFindings.length)}</strong>
                      <small>{reviewBundle.reviewDir || "-"}</small>
                    </article>
                    <article className="monthly-update-summary-card">
                      <span>Conflict samples</span>
                      <strong>{formatMonthlyUpdateNumber(reviewBundle.conflictSampleCount)}</strong>
                      <small>{availableReviewCountries.join(", ") || "-"}</small>
                    </article>
                    <article className="monthly-update-summary-card">
                      <span>Refresh status</span>
                      <strong>{reviewBundle.refreshSummary?.jobStatus || refresh?.jobStatus || "-"}</strong>
                      <small>{formatMonthlyUpdateSeconds(reviewBundle.refreshSummary?.jobElapsedSeconds)}</small>
                    </article>
                  </div>
                  <div>
                    {availableReviewCountries.length > 0 && (
                      <div className="crud-toolbar-grid" style={{ marginBottom: 12 }}>
                        <div className="filter-group">
                          <label>Sample country</label>
                          <select
                            value={activeReviewCountry ?? ""}
                            onChange={(event) => setSelectedReviewCountry(event.target.value)}
                          >
                            {availableReviewCountries.map((country) => (
                              <option key={country} value={country}>
                                {country}
                              </option>
                            ))}
                          </select>
                        </div>
                      </div>
                    )}
                    {(activeReviewCountry && (activeOverlapSummary || activeFreshnessSummary || activeCoverageSummary)) && (
                      <div className="monthly-update-summary-grid" style={{ marginBottom: 16 }}>
                        <article className="monthly-update-summary-card">
                          <span>Selected country</span>
                          <strong>{activeReviewCountry || "-"}</strong>
                          <small>
                            candidate {activeFreshnessSummary?.newLatestMonth || "-"}
                            {" / "}
                            baseline {activeFreshnessSummary?.oldLatestMonth || "-"}
                          </small>
                        </article>
                        <article className="monthly-update-summary-card">
                          <span>Freshness</span>
                          <strong>{activeFreshnessSummary?.freshnessStatus || "-"}</strong>
                          <small>
                            row delta {formatSignedNumber(activeFreshnessSummary?.rowDelta ?? 0)}
                          </small>
                        </article>
                        <article className="monthly-update-summary-card">
                          <span>Added months</span>
                          <strong>{formatMonthlyUpdateNumber(activeCoverageSummary?.addedMonths.length ?? 0)}</strong>
                          <small>{activeCoverageSummary?.addedMonths.join(", ") || "无新增月份"}</small>
                        </article>
                        <article className="monthly-update-summary-card">
                          <span>Change rate</span>
                          <strong>{activeOverlapSummary ? activeOverlapSummary.changeRate.toFixed(2) : "-"}</strong>
                          <small>
                            {activeOverlapSummary
                              ? `${formatMonthlyUpdateNumber(activeOverlapSummary.changedRecordCount)} changed`
                              : "-"}
                          </small>
                        </article>
                        <article className="monthly-update-summary-card">
                          <span>Added / Removed</span>
                          <strong>{formatMonthlyUpdateNumber(activeOverlapSummary?.addedRecordCount ?? 0)}</strong>
                          <small>removed {formatMonthlyUpdateNumber(activeOverlapSummary?.removedRecordCount ?? 0)}</small>
                        </article>
                        <article className="monthly-update-summary-card">
                          <span>Overlap months</span>
                          <strong>{formatMonthlyUpdateNumber(activeCoverageSummary?.overlappingMonths.length ?? 0)}</strong>
                          <small>{activeCoverageSummary?.overlappingMonths.join(", ") || "-"}</small>
                        </article>
                        <article className="monthly-update-summary-card">
                          <span>Unchanged</span>
                          <strong>{formatMonthlyUpdateNumber(activeOverlapSummary?.unchangedRecordCount ?? 0)}</strong>
                          <small>{activeOverlapSummary?.compareKeyColumns.join(" / ") || "-"}</small>
                        </article>
                      </div>
                    )}
                  </div>
                  <div>
                    <div className="card-title">Country Monthly Sales Check</div>
                    {reviewBundle.countryMonthlySalesError && (
                      <div className="alert alert-warning" style={{ marginBottom: 12 }}>
                        {reviewBundle.countryMonthlySalesError}
                      </div>
                    )}
                    {!activeReviewCountry ? (
                      <div className="crud-empty-state">先选择一个国家查看逐月销量</div>
                    ) : !activeMonthlySalesSummary || activeMonthlySalesSummary.rows.length === 0 ? (
                      <div className="crud-empty-state">当前国家暂无逐月销量汇总</div>
                    ) : (
                      <div className="table-wrapper">
                        <table className="data-table">
                          <thead>
                            <tr>
                              <th>Month</th>
                              <th>{reviewBundle.countrySalesReferenceLabel || "Reference"}</th>
                              <th>Candidate</th>
                              <th>Delta</th>
                              <th>Status</th>
                            </tr>
                          </thead>
                          <tbody>
                            {activeMonthlySalesSummary.rows.map((row) => (
                              <tr key={`${activeMonthlySalesSummary.country}-${row.month}`}>
                                <td>{row.month}</td>
                                <td>{formatMonthlyUpdateNumber(row.referenceSales)}</td>
                                <td>{formatMonthlyUpdateNumber(row.candidateSales)}</td>
                                <td>
                                  {row.deltaSales === null || row.deltaSales === undefined
                                    ? "-"
                                    : formatSignedNumber(row.deltaSales)}
                                </td>
                                <td>{formatMonthlySalesChangeStatus(row.changeStatus)}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    )}
                  </div>
                  <div>
                    <div className="card-title">Review Findings</div>
                    {reviewBundle.reviewFindings.length === 0 ? (
                      <div className="crud-empty-state">暂无需要人工确认的 findings</div>
                    ) : (
                      <div className="table-wrapper">
                        <table className="data-table">
                          <thead>
                            <tr>
                              <th>Severity</th>
                              <th>Target</th>
                              <th>Rule</th>
                              <th>Message</th>
                              <th>Details</th>
                              <th>给洗数方反馈</th>
                            </tr>
                          </thead>
                          <tbody>
                            {reviewBundle.reviewFindings.map((finding, index) => {
                              const findingKey = `${finding.ruleId}-${finding.target}-${index}`;
                              return (
                                <tr key={findingKey}>
                                  <td>{finding.severity}</td>
                                  <td>{finding.target || "-"}</td>
                                  <td>{finding.ruleId || "-"}</td>
                                  <td>{finding.message || "-"}</td>
                                  <td>{formatReviewMetrics(finding.metrics)}</td>
                                  <td>
                                    {finding.sourceFeedback ? (
                                      <div className="monthly-update-feedback-cell">
                                        <span>{finding.sourceFeedback}</span>
                                        <button
                                          type="button"
                                          className="btn btn-secondary"
                                          onClick={() => {
                                            void copySourceFeedback(finding.sourceFeedback!).then((copied) => {
                                              if (copied) setCopiedSourceFeedbackKey(findingKey);
                                            });
                                          }}
                                        >
                                          {copiedSourceFeedbackKey === findingKey ? "已复制" : "复制反馈"}
                                        </button>
                                      </div>
                                    ) : "-"}
                                  </td>
                                </tr>
                              );
                            })}
                          </tbody>
                        </table>
                      </div>
                    )}
                  </div>
                  <div>
                    <div className="card-title">Conflict Samples</div>
                    {activeConflictSamples.length === 0 ? (
                      <div className="crud-empty-state">
                        当前国家暂无字段级样本；可先参考下方 sample key snapshots。后续新任务会按国家保留样本。
                      </div>
                    ) : (
                      <div className="table-wrapper">
                        <table className="data-table">
                          <thead>
                            <tr>
                              <th>Country</th>
                              <th>Business key</th>
                              <th>Changed fields</th>
                              <th>Old digest</th>
                              <th>New digest</th>
                            </tr>
                          </thead>
                          <tbody>
                            {activeConflictSamples.map((sample, index) => (
                              <tr key={`${sample.country}-${index}`}>
                                <td>{sample.country || "-"}</td>
                                <td>{formatConflictSampleBusinessKey(sample.businessKey)}</td>
                                <td>{sample.changedFields.join(", ") || "-"}</td>
                                <td title={sample.oldValueDigest || undefined}>
                                  {formatDigestPreview(sample.oldValueDigest)}
                                </td>
                                <td title={sample.newValueDigest || undefined}>
                                  {formatDigestPreview(sample.newValueDigest)}
                                </td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    )}
                  </div>
                  {activeOverlapSummary && (
                    <div>
                      <div className="card-title">Sample Key Snapshots</div>
                      <div className="monthly-update-summary-grid">
                        <article className="monthly-update-summary-card">
                          <span>Added keys</span>
                          <strong>{formatMonthlyUpdateNumber(activeOverlapSummary.sampleAddedKeys.length)}</strong>
                          <pre className="monthly-update-pre">
                            {formatSampleKeyRecords(activeOverlapSummary.sampleAddedKeys)}
                          </pre>
                        </article>
                        <article className="monthly-update-summary-card">
                          <span>Removed keys</span>
                          <strong>{formatMonthlyUpdateNumber(activeOverlapSummary.sampleRemovedKeys.length)}</strong>
                          <pre className="monthly-update-pre">
                            {formatSampleKeyRecords(activeOverlapSummary.sampleRemovedKeys)}
                          </pre>
                        </article>
                        <article className="monthly-update-summary-card">
                          <span>Changed keys</span>
                          <strong>{formatMonthlyUpdateNumber(activeOverlapSummary.sampleChangedKeys.length)}</strong>
                          <pre className="monthly-update-pre">
                            {formatSampleKeyRecords(activeOverlapSummary.sampleChangedKeys)}
                          </pre>
                        </article>
                      </div>
                    </div>
                  )}
                  <div>
                    <div className="card-title">Review Checklist</div>
                    <pre className="monthly-update-pre">
                      {reviewBundle.checklistMarkdown || "暂无 checklist 输出"}
                    </pre>
                  </div>
                </div>
              )}

              <div>
                <div className="card-title">Artifacts</div>
                {artifactEntries.length === 0 ? (
                  <div className="crud-empty-state">暂无产物路径</div>
                ) : (
                  <dl className="monthly-update-artifact-list">
                    {artifactEntries.map(([label, value]) => (
                      <div key={`${label}-${value}`} className="monthly-update-artifact-item">
                        <dt>{label}</dt>
                        <dd className="text-mono">{value}</dd>
                      </div>
                    ))}
                  </dl>
                )}
              </div>

              <div className="monthly-update-command-list">
                {selectedJob.plan?.compareCommand && (
                  <div>
                    <div className="card-title">Raw Compare Command</div>
                    <pre className="monthly-update-pre">{selectedJob.plan.compareCommand}</pre>
                  </div>
                )}
                {selectedJob.plan?.refreshCommand && (
                  <div>
                    <div className="card-title">Refresh Command</div>
                    <pre className="monthly-update-pre">{selectedJob.plan.refreshCommand}</pre>
                  </div>
                )}
              </div>

              <div>
                <div className="card-title">Log Tail</div>
                <pre className="monthly-update-pre monthly-update-log">
                  {selectedJob.logTail || "暂无日志输出"}
                </pre>
              </div>
            </div>
          )}
        </div>
      </div>
      {confirmationRequest ? (
        <ConfirmDialog
          key={confirmationRequest.action}
          title={confirmationRequest.title}
          description={confirmationRequest.description}
          cancelLabel={confirmationRequest.cancelLabel}
          confirmLabel={confirmationRequest.confirmLabel}
          loadingLabel={confirmationRequest.loadingLabel}
          submitting={confirmationSubmitting}
          error={confirmationError}
          tone={confirmationRequest.tone}
          onCancel={closeConfirmation}
          onConfirm={() => {
            void submitConfirmation();
          }}
        >
          {confirmationRequest.content}
        </ConfirmDialog>
      ) : null}
    </section>
  );
}
