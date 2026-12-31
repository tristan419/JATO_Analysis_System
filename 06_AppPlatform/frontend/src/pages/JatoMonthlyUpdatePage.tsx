import { englishLabel } from "../utils/englishLabel";
import {
  DragEvent,
  FormEvent,
  type ReactElement,
  ReactNode,
  useCallback,
  useEffect,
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
  SwissRegionsPreview,
  JatoMonthlyUpdateReviewBundle,
  JatoMonthlyUpdateReviewFinding,
  JatoMonthlyUpdateReviewIssue,
  JatoMonthlyUpdateStorageMetric,
  JatoMonthlyUpdateUploadProgress,
  JatoMonthlyUpdateIngestDigest,
  JatoCountryPlan,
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
    ? "The gateway returned no details. Refresh the job status before resubmitting to check whether the request was accepted."
    : structuredMessage || detailText;
  const details = [
    statusCode ? { label: "HTTP status", value: String(statusCode) } : null,
    blockerType ? { label: "Gate type", value: blockerType } : null,
    ruleId ? { label: "Rule", value: ruleId } : null,
    target ? { label: "Target", value: target } : null,
    suggestedAction ? { label: "Suggested action", value: suggestedAction } : null,
  ].filter((item): item is { label: string; value: string } => item !== null);

  let title = "Action incomplete";
  if (statusCode === 401 || statusCode === 403) {
    title = "Your account cannot perform this action";
  } else if (statusCode === 409 || blockerType) {
    title = "A data check blocked this action";
  } else if (statusCode !== undefined && statusCode >= 500) {
    title = "The service could not complete this action";
  }
  return {
    title,
    message,
    details: details.length > 0 ? details : undefined,
    sourceFeedback,
    retryBlocked: (
      (statusCode !== undefined && statusCode >= 500)
      || rawMessage.startsWith("Network request failed") || rawMessage.startsWith("网络请求失败：")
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
    title: "Replace history with this upload",
    description: "Replace only the historical months provided for this country. Keep all other months from Active. Values are not added together.",
  },
  keep_active: {
    title: "Keep Active history",
    description: "Keep all months through the latest month in Active. Use only newer months from the upload.",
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
    case "swiss_regions":
      return "Swiss canton preview";
    case "single_country":
      return "Single-country review";
    case "partial_country":
      return "Multi-country review";
    case "full_batch":
      return "Full batch";
    default:
      return "Pending detection";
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
      return "Unchanged";
    case "changed":
      return "Changed";
    case "added":
      return "New month";
    case "removed":
      return "Missing from Candidate";
    default:
      return value || "-";
  }
}

function sumStorageMetricBytes(metrics: JatoMonthlyUpdateStorageMetric[]): number {
  return metrics.reduce((total, metric) => total + metric.bytes, 0);
}

function formatCleanupTierLabel(tier: "safe" | "cautious"): string {
  return tier === "cautious" ? "Cautious cleanup" : "Safe cleanup";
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
      return "Queued";
    case "running":
      return "Saving";
    case "success":
      return "Completed";
    case "failed":
      return "Failed";
  }
}

function formatBaselinePromotionSuccess(
  promotion: JatoMonthlyUpdateBaselinePromotionResult
): string {
  return `Saved baseline: ${promotion.baselinePath ?? "-"}; latest month: ${promotion.detectedLatestMonth ?? "-"}; previous baselines archived: ${promotion.archivedBaselineCount}.`;
}

function formatBaselinePromotionFailure(
  promotion: JatoMonthlyUpdateBaselinePromotionResult
): string {
  return (
    promotion.failureDigest?.sourceFeedback
    || promotion.failureDigest?.message
    || promotion.error
    || "Could not save the baseline. Check the worker logs and try again."
  );
}

type PendingMaintenanceAction =
  | { kind: "promote-baseline" }
  | { kind: "cleanup"; cleanupTier: "safe" | "cautious" };

export default function JatoMonthlyUpdateRoute(): ReactElement {
  const { user } = useAuth();
  const admin = isAdminRole(user?.role);
  const [params] = useSearchParams();
  if (!admin && params.get("scope") === "swiss-regions") {
    return <p className="alert" role="alert">Only administrators can update Swiss canton data. <Link to="/data/jato-monthly-update">Back to national updates</Link></p>;
  }
  // Never mount the national status or job APIs in the isolated preview slot.
  return isCandidatePreviewOrigin(window.location)
    ? <CandidateMonthlyUpdate key={user?.username + ":" + params.get("scope")} admin={admin} />
    : <JatoMonthlyUpdatePage key={user?.username} admin={admin} />;
}

interface CountryPrompt {
  digest: JatoMonthlyUpdateIngestDigest;
  resolve: (plan: JatoCountryPlan | null) => void;
}

function requestedHistory(job: JatoMonthlyUpdateJob): Record<string, JatoHistoricalReclassificationDecision> {
  return Object.fromEntries(Object.entries(job.ingestDigest?.countryPlan ?? {})
    .filter(([, action]) => action === "use_latest")
    .map(([country]) => [country, "use_latest"]));
}

function CountrySelection({ digest, resolve, disabled, preview = false }: CountryPrompt & { disabled: boolean; preview?: boolean }): ReactElement {
  const { countries, activeLatestMonths, countryLatestMonths, advancedCountries, regressedCountries } = digest;
  function newMonthsOnly(): JatoCountryPlan {
    return Object.fromEntries(countries.map(c => [c, advancedCountries.includes(c) ? "keep_active" : "skip"]));
  }
  const [plan, setPlan] = useState<JatoCountryPlan>(newMonthsOnly);
  const panel = useRef<HTMLDivElement>(null);
  useEffect(() => { panel.current?.scrollIntoView?.({ block: "nearest" }); }, []);
  const overwrites = countries.filter(c => plan[c] === "use_latest").length;
  const selected = countries.filter(c => plan[c] !== "skip").length;
  return <div className="monthly-country-plan" ref={panel}>
    <h3>Choose countries to update</h3>
    <p>Same month: skipped by default. Overwrite replaces only the months in this upload, without adding to existing totals. {preview ? "Preview only. No data will be changed." : "Active changes only when you publish."}</p>
    <div className="monthly-update-form-actions">
      <button className="btn btn-sm btn-secondary" type="button" disabled={disabled}
        onClick={() => setPlan(newMonthsOnly())}>Select new months only</button>
      <button className="btn btn-sm btn-ghost" type="button" disabled={disabled}
        onClick={() => setPlan(Object.fromEntries(countries.map(c => [c, "skip"])))}>Skip all</button>
    </div>
    <div className="monthly-country-rows">
      <table aria-label="Country update choices">
        <thead><tr><th>Country / file</th><th>Active</th><th>Upload</th><th>Status</th><th>Action</th></tr></thead>
        <tbody>{countries.map(country => {
          const older = regressedCountries.includes(country);
          const newer = advancedCountries.includes(country);
          return <tr key={country}>
            <th scope="row">{country}<small>{digest.countrySources?.[country]}</small></th>
            <td>{activeLatestMonths[country]}</td><td>{countryLatestMonths[country]}</td>
            <td>{older ? "Older · protected" : newer ? "New months" : "Same month"}</td>
            <td><select aria-label={`Update ${country}`} value={plan[country]} disabled={disabled || older}
              onChange={event => {
                const value = event.currentTarget.value;
                if (value === "skip" || value === "keep_active" || value === "use_latest") {
                  setPlan({ ...plan, [country]: value });
                }
              }}>
              <option value="skip">Skip</option>
              {newer && <option value="keep_active">New months only</option>}
              {!older && <option value="use_latest">Overwrite</option>}
            </select></td>
          </tr>;
        })}</tbody>
      </table>
    </div>
    <div className="monthly-update-form-actions">
      <p aria-live="polite">{selected} of {countries.length} selected · {overwrites} to overwrite · {countries.length - selected} skipped</p>
      <button type="button" className="btn btn-primary" disabled={disabled || selected === 0}
        onClick={() => resolve(plan)}>{preview ? "Preview selection" : "Start review"} ({selected})</button>
    </div>
  </div>;
}

function MonthlyFilePicker({ busy, file, candidate = false, onFile, onError }: {
  busy: boolean;
  file: File | null;
  candidate?: boolean;
  onFile: (file: File) => void;
  onError: (message: string) => void;
}): ReactElement {
  const input = useRef<HTMLInputElement>(null);
  const [dragActive, setDragActive] = useState(false);
  function select(files: FileList | null): void {
    if (busy || !files?.length) return;
    if (candidate && files.length !== 1) return onError("Upload one Swiss canton file at a time.");
    if (files.length > 64) return onError("Select up to 64 Excel files.");
    const next = files[0];
    if (candidate && !next.name.toLowerCase().endsWith(".xlsx")) {
      return onError("Candidate accepts only Swiss canton .xlsx files for validation.");
    }
    const inputs = Array.from(files);
    if (inputs.some(f => !f.size || !isMonthlyUpdateUploadFilenameAccepted(f.name))) {
      return onError("Supported files: .xlsx, .xlsm and .xls.");
    }
    // Blob parts keep the originals intact, with one resume key and one digest worker.
    const header = JSON.stringify(inputs.map(f => [f.name, f.size])) + "\n";
    onFile(inputs.length === 1 ? next : new File([header, ...inputs], `${inputs.length} workbooks.jato-batch`, {
      lastModified: Math.max(...inputs.map(f => f.lastModified)),
    }));
  }
  function drag(event: DragEvent<HTMLDivElement>) {
    event.preventDefault();
    event.stopPropagation();
    setDragActive(!busy && (event.type === "dragenter" || event.type === "dragover"));
    if (event.type === "drop") select(event.dataTransfer.files);
  }
  return <div className="monthly-update-field">
    <span>JATO Excel</span>
    <input ref={input} type="file" multiple={!candidate} aria-label="JATO Excel" accept={candidate ? ".xlsx" : ".xlsx,.xlsm,.xls"}
      className="monthly-update-file-input" disabled={busy} onChange={event => {
        select(event.target.files);
        event.target.value = "";
      }} />
    <div className={`monthly-update-dropzone${dragActive ? " is-dragging" : ""}${file ? " has-file" : ""}${busy ? " is-disabled" : ""}`}
      role="button" tabIndex={busy ? -1 : 0} aria-disabled={busy}
      onClick={() => { if (!busy) input.current?.click(); }}
      onKeyDown={event => {
        if (!busy && (event.key === "Enter" || event.key === " ")) {
          event.preventDefault();
          input.current?.click();
        }
      }}
      onDragEnter={drag} onDragOver={drag} onDragLeave={drag} onDrop={drag}>
      <strong>{file ? file.name.replace(/\.jato-batch$/, "") : "Drop a JATO Excel file here or click to browse"}</strong>
      <span>{file ? `${formatMonthlyUpdateFileSize(file.size)} · ` : ""}
        {candidate ? "Swiss canton .xlsx · Candidate validation only" : "Select one or more .xlsx, .xlsm or .xls files. Use one source per country. Upload Swiss canton data separately."}
      </span>
    </div>
  </div>;
}

function CandidateMonthlyUpdate({ admin }: { admin: boolean }): ReactElement {
  const [params] = useSearchParams();
  const swiss = admin && params.get("scope") === "swiss-regions";
  const [digest, setDigest] = useState<JatoMonthlyUpdateIngestDigest | null>(null);
  const [selection, setSelection] = useState<JatoCountryPlan | null>(null);
  const [preview, setPreview] = useState<SwissRegionsPreview | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  async function upload(file: File): Promise<void> {
    setDigest(null);
    setSelection(null);
    if (file.size > 127 * 1024 * 1024) {
      setError("Candidate preview accepts up to 127 MB. Split the files into smaller batches.");
      return;
    }
    setBusy(true);
    setError("");
    const body = new FormData();
    body.append("file", file);
    try {
      if (swiss) {
        setPreview(await request<SwissRegionsPreview>("/msrp/swiss-regions/preview", { method: "POST", body }));
      } else {
        body.append("scope", "national");
        setDigest(await request<JatoMonthlyUpdateIngestDigest>("/msrp/swiss-regions/preview", { method: "POST", body }));
      }
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Could not preview this upload.");
    } finally {
      setBusy(false);
    }
  }
  return <section className="crud-shell">
    <h1>JATO Monthly Update</h1>
    <p className="alert">{swiss ? "Swiss cantons · Candidate only." : "National batch preview · Up to 64 Excel files, 127 MB total. No jobs or changes to Active."}{" "}
      {admin && !busy && <Link to={swiss ? "/data/jato-monthly-update" : "?scope=swiss-regions"}>
        {swiss ? "National batch" : "Swiss cantons"}
      </Link>}
    </p>
    <div className="card monthly-update-field-grid">
      <MonthlyFilePicker busy={busy} file={null} candidate={swiss} onFile={file => void upload(file)}
        onError={message => { setDigest(null); setError(message); }} />
    </div>
    {busy && <p role="status">Uploading and reading monthly data. Keep this page open…</p>}
    {error && <p role="alert">{error}</p>}
    {!swiss && digest && <div className="card">
      <CountrySelection digest={digest} disabled={busy} preview resolve={setSelection} />
      {selection && <ConfirmDialog title="National batch preview" description="No job will be created. Active is unchanged."
        cancelLabel="Edit selection" confirmLabel="Done" submitting={false} error={null} loadingLabel="Done"
        onCancel={() => setSelection(null)}
        onConfirm={() => { setSelection(null); setDigest(null); }}>
        {digest.countries.map(country => <p key={country}>{country} · {digest.countryLatestMonths[country]} · {
          selection[country] === "skip" ? "Skip" : selection[country] === "keep_active" ? "New months only" : "Overwrite"
        }</p>)}
      </ConfirmDialog>}
    </div>}
    {swiss && preview && <SwissConfirmation preview={preview} candidate onCancel={() => setPreview(null)} />}
  </section>;
}

function SwissConfirmation({ preview, candidate = false, onCancel }: {
  preview: SwissRegionsPreview;
  candidate?: boolean;
  onCancel: () => void;
}): ReactElement {
  const navigate = useNavigate();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  async function publish() {
    setBusy(true);
    setError("");
    const body = new FormData();
    body.append("preview_id", preview.id);
    try {
      await request("/msrp/swiss-regions/publish", { method: "POST", body });
      navigate("/market/swiss-regions", { replace: true });
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Could not update Swiss canton data");
      setBusy(false);
    }
  }
  return <ConfirmDialog title={candidate ? "Update the Swiss canton report on Candidate only?" : "Publish the Swiss canton report?"} description={preview.filename}
    cancelLabel="Cancel" confirmLabel={candidate ? "Update Candidate" : "Confirm publication"} loadingLabel="Publishing" submitting={busy}
    error={error ? { title: "Publication failed", message: error } : null}
    onCancel={onCancel} onConfirm={() => void publish()}>
    <p>New months: {preview.added.join(", ") || "None"}</p>
    <p>Months replaced in full: {preview.replaced.join(", ") || "None"}</p>
    <p>Unlisted months and national JATO data will not change.</p>
  </ConfirmDialog>;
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
  const [countryPrompt, setCountryPrompt] = useState<CountryPrompt | null>(null);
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
  const [swissPreview, setSwissPreview] = useState<SwissRegionsPreview | null>(null);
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

  function requestCandidateBuild(
    job: JatoMonthlyUpdateJob,
    request: JatoConfirmationRequest & { action: "resolve_historical_reclassification" | "smart_merge" },
  ): void {
    if (job.ingestDigest?.countryPlan) {
      void executeAction(request);
    } else {
      openConfirmation(request);
    }
  }

  async function executeAction(request: JatoConfirmationRequest): Promise<void> {
    if (confirmationSubmittingRef.current) {
      return;
    }
    confirmationSubmittingRef.current = true;
    setConfirmationSubmitting(true);
    setConfirmationError(null);
    try {
      await request.execute();
      setConfirmationRequest(null);
    } catch (err) {
      const failure = parseConfirmationError(err);
      if (confirmationRequest) setConfirmationError(failure);
      else setError([failure.message, failure.sourceFeedback].filter(Boolean).join(" "));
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
    setError("Review is rebuilding in isolation. Check the result before changing Candidate, approvals or Active.");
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
    "choosing",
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
        `Baseline job ${operationId || "-"} is queued for isolated processing. Status updates automatically.`
      );
      return;
    }
    if (baselinePromotion.status === "running") {
      watchedBaselinePromotionIdRef.current = operationId;
      setMaintenanceError("");
      setMaintenanceNotice(
        `Baseline job ${operationId || "-"} is exporting in an isolated worker. Status updates automatically.`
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
      setError("Select a JATO Excel file to start the monthly update.");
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
        digest => new Promise(resolve => {
          if (abandonedUploadIdRef.current) return resolve(null);
          setHeroCollapsed(true);
          setCountryPrompt({ digest, resolve: plan => {
            setCountryPrompt(null);
            resolve(plan);
          } });
        }),
      );
      setUploadFile(null);
      if ("swissPreview" in response) {
        setUploadProgress(null);
        setSwissPreview(response.swissPreview);
        return;
      }
      setNotice(
        `Created job ${response.item.jobId}. Latest month detected: ${response.item.month || "-"}. Batch: ${response.item.batchId || "-"}. Country coverage determines whether to run a partition review or a full batch.`
      );
      selectJob(response.item.jobId);
      applyJob(response.item);
      await refreshJobs(response.item.jobId, true);
      await refreshMaintenanceStatus(true);
    } catch (err) {
      setUploadProgress(current => current?.ingestDigest?.route === "swiss_regions" ? null : current);
      if (!abandonedUploadIdRef.current) {
        setError((err as Error).message);
      }
    } finally {
      setSubmitting(false);
    }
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
      title: retry ? "Retry parsing" : "Cancel upload",
      description: retry
        ? "Reparse the retained file only. This does not create a job or publish data."
        : "Stop this upload or parsing task and retain its audit trail. Upload the file again to continue. Published data will not change.",
      content: <ConfirmationFacts items={[{ label: "File", value: upload.filename }, { label: "Upload", value: upload.uploadId }]} />,
      cancelLabel: "Back",
      confirmLabel: retry ? "Retry parsing" : "Cancel upload",
      loadingLabel: "Processing…",
      tone: retry ? undefined : "danger",
      execute: async () => {
        if (retry) {
          await api.retryJatoMonthlyUpdateUploadDigest(upload.uploadId);
        } else {
          await api.abandonJatoMonthlyUpdateUpload(upload.uploadId);
          if (uploadProgress?.uploadId === upload.uploadId) {
            abandonedUploadIdRef.current = upload.uploadId;
            countryPrompt?.resolve(null);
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
      countryPrompt?.resolve(null);
      setUploadProgress(null);
      setNotice("Upload discarded and local resume information cleared. Candidate and Active are unchanged.");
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
      setMaintenanceError("Wait for the current upload, digest or monthly update to finish before cleanup.");
      setMaintenanceNotice("");
      return;
    }
    if (maintenanceBusy) {
      setMaintenanceNotice("");
      return;
    }
    setError("");
    setMaintenanceError("");
    setMaintenanceNotice(`${formatCleanupTierLabel(selectedCleanupTier)} is ready. Confirm below to proceed.`);
    setPendingMaintenanceAction({ kind: "cleanup", cleanupTier: selectedCleanupTier });
  }

  async function executeCleanup(cleanupTier: "safe" | "cautious") {
    if (uploadOrJobBusy) {
      setMaintenanceError("Wait for the current upload, digest or monthly update to finish before cleanup.");
      return;
    }
    if (maintenanceBusy) {
      return;
    }
    setCleanupRunning(true);
    setError("");
    setNotice("");
    setMaintenanceError("");
    setMaintenanceNotice(`${formatCleanupTierLabel(cleanupTier)} is in progress. Please wait.`);
    setPendingMaintenanceAction(null);
    try {
      const response = await api.runJatoMonthlyUpdateCleanup(cleanupTier);
      setCleanupResult(response.item);
      const successMessage =
        `${formatCleanupTierLabel(response.item.cleanupTier)} complete. Space freed: ${formatMonthlyUpdateFileSize(response.item.freedBytes)}; baselines archived: ${response.item.archivedBaselineCount}; patch directories archived: ${response.item.archivedPatchDirCount}; upload sessions removed: ${response.item.removedUploadSessionDirCount}; upload copies removed: ${response.item.removedJobUploadDirCount}.`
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
      setMaintenanceError("Wait for the current upload, digest or monthly update to finish before saving a baseline.");
      setMaintenanceNotice("");
      return;
    }
    if (maintenanceBusy) {
      setMaintenanceNotice("");
      return;
    }
    setError("");
    setMaintenanceError("");
    setMaintenanceNotice("Ready to save Active as the new baseline. Confirm below to proceed.");
    setPendingMaintenanceAction({ kind: "promote-baseline" });
  }

  async function executePromoteBaseline() {
    if (uploadOrJobBusy) {
      setMaintenanceError("Wait for the current upload, digest or monthly update to finish before saving a baseline.");
      return;
    }
    if (maintenanceBusy) {
      return;
    }
    setBaselinePromotionSubmitting(true);
    setError("");
    setNotice("");
    setMaintenanceError("");
    setMaintenanceNotice("Submitting the baseline job.");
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
            ? `Baseline job ${response.item.operationId || "-"} is queued for isolated processing. Status updates automatically.`
            : `Baseline job ${response.item.operationId || "-"} is exporting in an isolated worker. Status updates automatically.`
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
          ? `Job ${job.jobId} is marked stale_failed.`
          : `Job ${job.jobId} status refreshed.`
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
      title: "Stop the monthly update?",
      description: stoppingOperation
        ? "Stop the current operation without publishing temporary files."
        : "Stop the background job without publishing temporary files.",
      tone: "danger",
      cancelLabel: "Back",
      confirmLabel: "Stop job",
      loadingLabel: "Stopping…",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              { label: "Current stage", value: formatMonthlyUpdatePhase(stoppingOperation ? operation.phase || operation.type : job.phase) },
              { label: "Batch", value: job.batchId || job.plan?.batchId || "-" },
            ]}
          />
          <div className="confirm-dialog-risk">
            <strong>The background job will stop</strong>
            <span>Staging and review results will not be published automatically. Active data will not change.</span>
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
          setNotice(stoppingOperation ? `Stopped job ${job.jobId} (current operation only).` : `Stopped job ${job.jobId}.`);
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
      setNotice(`Retried job ${job.jobId} as job ${response.item.jobId} using the original file. No new upload is needed.`);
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
      setError("This failed Smart Merge job cannot safely resume. Refresh the job status and check again.");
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
      title: "Resume Smart Merge?",
      description: "Resume from the Smart Merge checkpoint using only the existing Candidate and saved decisions.",
      tone: "warning",
      cancelLabel: "Back",
      confirmLabel: "Resume safely",
      loadingLabel: "Submitting…",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              { label: "Candidate checksum", value: formatDigestPreview(sourceCandidateFingerprint) },
              { label: "Active checksum", value: formatDigestPreview(activeBaseFingerprint) },
              { label: "Decision report checksum", value: formatDigestPreview(reportFingerprint) },
              { label: "Selection checksum", value: formatDigestPreview(resolutionFingerprint) },
            ]}
          />
          <div className="confirm-dialog-note">
            <strong>Only Smart Merge will resume</strong>
            <span>No new upload, ETL run or Active changes. Review, approve and publish manually after the merge.</span>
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
            `Job ${job.jobId} is queued to resume Smart Merge. Status checks are read-only. No new upload or ETL run.`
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
              `${originalMessage}. Could not read the status. No automatic retry was made. Refresh the job to verify.`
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
                || "Smart Merge resume was accepted but the isolated worker failed."
              );
            }
            if (operation.status === "success") {
              setNotice("Smart Merge resumed successfully. Reopen and check the review.");
            } else {
              setNotice(
                "Smart Merge resume accepted. Status will update without resubmitting the request."
              );
            }
            return;
          }
          throw new Error(`${originalMessage}. No automatic retry was made. Refresh the job status to verify.`);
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
      setHistoricalReclassificationDecisions(requestedHistory(job));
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
        `Review rebuild queued. Candidate and Active remain unchanged.`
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
          setNotice("Review rebuild accepted. Status will update without resubmitting the request.");
        } else {
          const reviewResponse = await api.getJatoMonthlyUpdateReview(job.jobId);
          if (
            issue.candidateFingerprint
            && reviewResponse.item.candidateFingerprint !== issue.candidateFingerprint
          ) {
            throw new Error("The rebuilt review does not match the original Candidate fingerprint.");
          }
          setReviewBundle(reviewResponse.item);
          setHistoricalReclassificationDecisions(requestedHistory(job));
          setReviewIssue(null);
          setNotice("Review rebuilt. Recheck the results before making decisions or approving.");
        }
      } catch {
        setError(`${originalMessage}. No automatic retry was made. Refresh the job status to verify.`);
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
      setError("Open Review Candidate before resolving historical changes.");
      return;
    }
    const blockingFindings = historicalReclassificationBlockingFindings(
      reviewBundle.reviewFindings,
      reviewBundle.historicalReclassificationReport,
    );
    if (blockingFindings.length > 0) {
      const blockerSummary = blockingFindings
        .map((finding) => `${finding.ruleId || "Unknown rule"} (${englishLabel(finding.target || "Unspecified target")})`)
        .join(", ");
      setError(
        `History choices cannot resolve these blockers: ${blockerSummary}. Correct the upload and rebuild the review.`
      );
      return;
    }
    const requiredCountries = reviewBundle.historicalReclassificationReport.countries
      .filter((countryReport) => countryReport.decisionRequired);
    if (requiredCountries.length === 0) {
      setError("Cannot create Candidate without a valid set of countries to review.");
      return;
    }
    const decisions: JatoHistoricalReclassificationDecisionInput[] = [];
    for (const countryReport of requiredCountries) {
      const decision = effectiveHistoricalReclassificationDecision(
        countryReport,
        historicalReclassificationDecisions,
      );
      if (!isAllowedHistoricalReclassificationDecision(countryReport, decision)) {
        setError(`Choose an allowed history option for every affected country, including ${englishLabel(countryReport.country)}.`);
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
    requestCandidateBuild(job, {
      action: "resolve_historical_reclassification",
      title: "Generate the full Candidate?",
      description: "Check each country's history choice. Active history is kept by default. Only countries set to use_latest will use the uploaded history.",
      tone: useLatestCountries.length > 0 ? "warning" : "default",
      cancelLabel: "Edit choices",
      confirmLabel: "Generate Candidate",
      loadingLabel: "Generating Candidate…",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              {
                label: "Keep Active history",
                value: `${formatMonthlyUpdateNumber(keepActiveCount)} ${keepActiveCount === 1 ? "country" : "countries"}`,
              },
              {
                label: "Replace history from upload",
                value: `${formatMonthlyUpdateNumber(useLatestCountries.length)} ${useLatestCountries.length === 1 ? "country" : "countries"}`,
              },
            ]}
          />
          <div className="confirm-dialog-choice-list">
            <strong>Choices by country</strong>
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
                    {englishLabel(countryReport.country)}
                  </span>
                  <span className="confirm-dialog-choice-copy">
                    <strong>
                      {useLatest ? "Replace history with this upload" : "Keep Active history"}
                    </strong>
                    <span>
                      {useLatest
                        ? `Through ${countryReport.comparedThrough || "active latest"}, replace ${formatMonthlyUpdateNumber(countryReport.historicalMonthCount)} historical months. ${countryReport.monthlyTotalsStable ? "Monthly totals stay the same. Classifications will change" : "Volumes and classifications will change, affecting historical dashboards, year-over-year comparisons and market shares"}.`
                        : "Keep published history and add only newer months to Candidate."}
                    </span>
                  </span>
                </div>
              );
            })}
          </div>
          {useLatestCountries.length > 0 ? (
            <div className="confirm-dialog-risk">
              <strong>Replace supplied months without adding to Active</strong>
              <span>
                use_latest replaces only the historical months supplied for that country. Keep Active data for omitted months, countries not uploaded and countries set to keep_active.
              </span>
            </div>
          ) : (
            <div className="confirm-dialog-note">
              <strong>Keep Active history for this entire batch</strong>
              <span>Existing history will not be overwritten. New months still enter Candidate under the monthly update rules.</span>
            </div>
          )}
          <div className="confirm-dialog-note">
            <strong>Rebuild staging only</strong>
            <span>Active will not change. Check the full result before confirming publication.</span>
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
            `Applied history choices for ${decisions.length} countries. The full Candidate is rebuilding in isolation. Active is unchanged.`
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
      setError("Review the full Candidate and resolve history choices and blockers first.");
      return;
    }
    const candidateFingerprint = reviewBundle.candidateFingerprint;
    const warnings = reviewBundle.reviewFindings.filter((finding) => finding.severity === "review");
    const historyChoices = reviewBundle.historicalReclassificationReport.countries
      .filter((country) => country.decisionRequired);
    openConfirmation({
      action: "publish_candidate",
      title: "Publish Candidate?",
      description: "Approve this review and publish the current Candidate. Active will be backed up first.",
      tone: "danger",
      cancelLabel: "Back to review",
      confirmLabel: warnings.length > 0 ? "Accept warnings and publish" : "Confirm publication",
      loadingLabel: "Publishing…",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              { label: "Data month", value: job.month || "-" },
              {
                label: "Countries",
                value: job.countryScope?.length
                  ? job.countryScope.map(englishLabel).join(", ")
                  : job.country || "Full dataset",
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
                  <strong>{englishLabel(country.country)}</strong>
                  <span>{country.decision === "use_latest" ? "Use uploaded history" : "Keep Active history"}</span>
                </div>
              ))}
            </div>
          )}
          {warnings.length > 0 && (
            <div className="confirm-dialog-risk">
              <strong>Warnings accepted for this Candidate</strong>
              {warnings.map((finding, index) => (
                <details key={`${finding.ruleId}-${finding.target}-${index}`}>
                  <summary>{finding.ruleId} · {englishLabel(finding.target)} · {finding.message}</summary>
                  <pre>{formatReviewMetrics(finding.metrics)}</pre>
                </details>
              ))}
            </div>
          )}
          <div className="confirm-dialog-risk">
            <strong>This will change Active data</strong>
            <span>The Active Parquet file, manifest, partitioned_dataset_v1 and fingerprint are backed up before publication. If publication fails, Active stays on the previous version.</span>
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
            ? `Job ${job.jobId} is queued for publication. Active has not changed. Status updates automatically.`
            : `Promoted job ${job.jobId} from staging to Active. Backup directory: ${response.item.publication?.backupDir ?? "-"}`);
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
      title: "Roll back Active?",
      description: "Save a snapshot of Active, then restore the production data from the backup taken before this publication.",
      tone: "danger",
      cancelLabel: "Back",
      confirmLabel: "Confirm rollback",
      loadingLabel: "Rolling back…",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              {
                label: "Published at",
                value: formatMonthlyUpdateTimestamp(job.publication?.publishedAt ?? null),
              },
              { label: "Published by", value: job.publication?.publishedBy || "-" },
              { label: "Restore from", value: job.publication?.backupDir || "-" },
            ]}
          />
          <div className="confirm-dialog-risk">
            <strong>This will change Active data</strong>
            <span>The system saves a snapshot before restoring the selected backup. Unverified temporary files are never used.</span>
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
            ? `Job ${job.jobId} is queued for rollback. Active has not changed. Status updates automatically.`
            : `Rolled back job ${job.jobId}. Restored from: ${response.item.publication?.backupDir ?? "-"}; snapshot before rollback: ${response.item.publication?.rollbackBackupDir ?? "-"}`);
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
    requestCandidateBuild(job, {
      action: "smart_merge",
      title: "Create a Smart Merge Candidate?",
      description: "Keep the latest Active data for countries that would move backwards. Use this patch for countries that advance or stay current, then rebuild staging.",
      tone: "warning",
      cancelLabel: "Back to review",
      confirmLabel: "Confirm Smart Merge",
      loadingLabel: "Merging…",
      content: (
        <>
          <ConfirmationFacts
            items={[
              { label: "Job", value: job.jobId },
              {
                label: "Countries moving backwards",
                value: regressions.length > 0
                  ? regressions.map((item) => englishLabel(item.country)).join(", ")
                  : formatMonthlyUpdateNumber(
                    job.summaries?.rawCompare?.regressedCountryCount ?? 0
                  ),
              },
              {
                label: "Rebuild",
                value: "Partitions / manifest / fingerprint",
              },
            ]}
          />
          {regressions.length > 0 ? (
            <div className="confirm-dialog-choice-list">
              <strong>Months by affected country</strong>
              {regressions.map((regression) => (
                <div key={regression.country} className="confirm-dialog-choice">
                  <span className="confirm-dialog-choice-country">
                    {englishLabel(regression.country)}
                  </span>
                  <span className="confirm-dialog-choice-copy">
                    <span>
                      Candidate {regression.candidateLatestMonth || "-"}; keep Active {regression.activeLatestMonth || "-"}
                    </span>
                  </span>
                </div>
              ))}
            </div>
          ) : null}
          <div className="confirm-dialog-note">
            <strong>Active will not change in this step</strong>
            <span>Review the full result after the merge and confirm publication. Active will not change automatically.</span>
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
          setNotice(`Job ${job.jobId} started Smart Merge. Refresh shortly to check progress.`);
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
      setNotice("Review rebuilt. Reopen it and check the results. Previous approvals will not carry over.");
      return;
    }
    if (selectedReviewRefresh.status === "failed") {
      handledReviewRefreshOperationIdRef.current = selectedReviewRefresh.operationId;
      setError(
        selectedReviewRefresh.failureDigest?.message
        || selectedReviewRefresh.error
        || "Review rebuild failed. Candidate and Active are unchanged."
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
    ? "Save current Active data as the baseline?"
    : pendingMaintenanceAction
      ? `Confirm ${formatCleanupTierLabel(pendingMaintenanceAction.cleanupTier).toLowerCase()}`
      : "";
  const pendingMaintenanceDescription = pendingMaintenanceAction?.kind === "promote-baseline"
    ? "Export the current Active Parquet file to a new baseline workbook and archive the previous baseline."
    : pendingMaintenanceAction?.cleanupTier === "cautious"
      ? "Includes safe cleanup and deletes raw comparison reviews, staging outputs, refresh backups, and archived baselines and patches. Keeps the active baseline, Active dataset and latest patch batch."
      : "Archives old baselines and patches. Removes upload session caches and temporary uploads for completed jobs. Keeps the active baseline, latest patch batch, staging, refresh backups and reports.";

  const stageLabel = uploadProgress?.ingestDigest?.route === "swiss_regions"
    ? formatUploadRoute(uploadProgress.ingestDigest.route)
    : uploadProgress && getMonthlyUpdateUploadStageLabel(uploadProgress.stage);
  const taskLabel = submitting && !countryPrompt
    ? uploadProgress
      ? `${stageLabel} · ${formatMonthlyUpdateFileSize(uploadProgress.uploadedBytes)} / ${formatMonthlyUpdateFileSize(uploadProgress.totalBytes)}`
      : "Preparing upload…"
    : selectedJob?.status === "running" || selectedJob?.status === "queued"
      ? `JATO · ${formatMonthlyUpdatePhase(selectedJob.phase)}` : null;

  return (
    <section className="crud-shell">
      {admin && swissPreview && <SwissConfirmation preview={swissPreview} onCancel={() => setSwissPreview(null)} />}
      {taskLabel && <TaskFilm clip="apex" label={taskLabel} />}
      <CollapsibleDeckHero
        collapsed={heroCollapsed}
        onToggle={() => setHeroCollapsed((current) => !current)}
        expandedLabel="Expand JATO monthly update overview"
        collapsedLabel="Collapse JATO monthly update overview"
        expandedTitle="Expand JATO monthly update overview"
        collapsedTitle="Collapse JATO monthly update overview"
        className="header-card dashboard-hero crud-hero"
        head={(
          <>
            <div className="dashboard-hero-copy crud-hero-copy">
              <span className="page-kicker">06 / MSRP Admin</span>
              <h1>JATO Monthly Update</h1>
              <p>
                Upload monthly data. The workbook contents determine whether this is a national patch or a Swiss canton registration report.
              </p>
              <div className="dashboard-hero-inline-summary">
                <span className="selection-ribbon-label">Publish</span>
                <span className="selection-ribbon-value">Review, publish and clean up here. Manual confirmation is required.</span>
              </div>
            </div>
            <div className="dashboard-hero-actions crud-hero-actions">
              <div className="hero-meta-block hero-meta-block-immersive">
                <span className="hero-meta-label">Total jobs</span>
                <strong className="hero-meta-value">{jobs.length}</strong>
                <span className="hero-meta-subvalue">Latest 30 jobs</span>
              </div>
              <div className="hero-meta-block hero-meta-block-immersive">
                <span className="hero-meta-label">Running</span>
                <strong className="hero-meta-value">{runningCount}</strong>
                <span className="hero-meta-subvalue">Auto-refresh on</span>
              </div>
              <div className="hero-meta-block hero-meta-block-immersive">
                <span className="hero-meta-label">Success</span>
                <strong className="hero-meta-value">{successCount}</strong>
                <span className="hero-meta-subvalue">Candidate refresh complete</span>
              </div>
              <div className="hero-meta-block hero-meta-block-immersive">
                <span className="hero-meta-label">Failed</span>
                <strong className="hero-meta-value">{failedCount}</strong>
                <span className="hero-meta-subvalue">Error logs retained</span>
              </div>
            </div>
          </>
        )}
        body={(
          <div className="dashboard-hero-rail">
            <div className="dashboard-hero-chip-row">
              <span className="dashboard-hero-chip">Auto batch</span>
              <span className="dashboard-hero-chip">{uploadFile?.name.replace(/\.jato-batch$/, "") ?? "No file selected"}</span>
            </div>
            <div className="dashboard-hero-rail-actions">
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                disabled={submitting}
                onClick={() => {
                  setUploadFile(null);
                  setUploadProgress(null);
                  setNotice("");
                  setError("");
                }}
              >
                Reset
              </button>
              <button
                type="button"
                className="btn btn-sm btn-secondary"
                disabled={activityLoading || confirmationSubmitting}
                onClick={() => void handleRecheckActivity()}
              >
                {activityLoading ? "Checking…" : "Refresh status"}
              </button>
            </div>
          </div>
        )}
      />

      {error && <div className="alert alert-error">{error}</div>}
      {notice && <div className="alert">{notice}</div>}
      {activityError && <div className="alert alert-error" role="alert">{activityError}</div>}
      {activityResult && (
        <section className="card crud-card" aria-label="JATO activity" aria-live="polite">
          <div className="detail-section-head">
            <strong>{activityResult.busy === null ? "Unknown"
              : activityResult.busy ? "Busy"
                : activityResult.message ? "Action needed" : "Idle"}</strong>
            <time>{formatMonthlyUpdateTimestamp(activityResult.checkedAt)}</time>
          </div>
          {activityResult.message && <p role="alert">{activityResult.message}</p>}
          {activityResult.repairedUploads.length > 0 && <p>Finished uploads reconciled: {activityResult.repairedUploads.length}</p>}
          {activityResult.busyJobs.map((jobId) => (
            <button key={jobId} className="btn btn-sm btn-secondary" onClick={() => selectJob(jobId)}>{jobId} · View job</button>
          ))}
          {["queued", "running"].includes(activityResult.baselineStatus) && <p>Baseline · {activityResult.baselineStatus}</p>}
          {activityResult.uploads.length > 0 && (
            <div className="table-wrapper"><table className="data-table">
              <thead><tr><th>File</th><th>State</th><th>Updated</th><th>Elapsed</th><th>Actions</th></tr></thead>
              <tbody>{activityResult.uploads.map((upload) => (
                <tr key={upload.uploadId}>
                  <td title={upload.filename}>{upload.filename}<br /><small>{upload.uploadId}</small></td>
                  <td title={upload.message ?? undefined}>{({ running: "Parsing", stalled: "Possibly stalled", unknown: "Unverified", failed: "Failed", finished: "Finished", waiting: "Waiting" })[upload.activity]} · {upload.status}{upload.message && <p>{upload.message}</p>}</td>
                  <td>{formatMonthlyUpdateTimestamp(upload.updatedAt)}</td>
                  <td>{upload.elapsedSeconds === null ? "—" : formatMonthlyUpdateSeconds(upload.elapsedSeconds)}</td>
                  <td>
                    {upload.jobId && <button className="btn btn-sm btn-secondary" onClick={() => selectJob(upload.jobId)}>View job</button>}
                    {upload.canAbandon && <button className="btn btn-sm btn-secondary" disabled={confirmationSubmitting} onClick={() => requestUploadAction(upload, false)}>Cancel upload</button>}
                    {upload.canRetry && <button className="btn btn-sm btn-secondary" disabled={confirmationSubmitting} onClick={() => requestUploadAction(upload, true)}>Retry parsing</button>}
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
              Each country is checked against Active. New months are selected automatically. Same-month data is skipped unless you choose Overwrite. Older data cannot replace newer months.
            </p>
          </div>
          <div className="table-status-chip">
            <span>Current focus</span>
            <strong>{selectedJob?.jobId ?? "No job selected"}</strong>
          </div>
        </div>

        <p>The Data Export sheet determines the update type. National JATO data follows the monthly process. Swiss canton .xlsx files: {admin ? "Preview new and replaced months, then confirm to update the map only" : "Only administrators can upload"}.</p>
        <form className="monthly-update-upload-form" onSubmit={handleSubmit}>
          <div className="monthly-update-field-grid">
            <MonthlyFilePicker busy={monthlyUpdateBusy} file={uploadFile}
              onFile={file => {
                setError("");
                setNotice("");
                setUploadProgress(null);
                setUploadFile(file);
              }}
              onError={message => { setError(message); setUploadFile(null); }} />
          </div>

          <div className="monthly-update-form-actions">
            <p className="monthly-update-note">
              No month is required. Choose how to update each country after the upload check. Swiss canton reports require Countries, Region level 1, Vehicle/Volumes type and monthly columns.
            </p>
            <button
              type="submit"
              className="btn btn-primary"
              disabled={monthlyUpdateBusy || uploadFile === null}
            >
              {countryPrompt ? "Choose countries below" : submitting ? "Checking upload…" : maintenanceBusy ? "Maintenance in progress…" : "Upload and check countries"}
            </button>
          </div>
          {countryPrompt && <CountrySelection {...countryPrompt} disabled={abandoningUpload || confirmationSubmitting} />}
          {uploadProgress && (
            <div className="monthly-update-upload-progress">
              <div className="monthly-update-upload-progress-head">
                <strong>{countryPrompt ? "Upload checked" : stageLabel}</strong>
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
                    {abandoningUpload ? "Discarding upload…" : "Discard upload"}
                  </button>
                  <span> Only the upload session ends. Candidate and Active stay unchanged.</span>
                </div>
              )}
              {uploadProgress.detail && (
                <div className="monthly-update-upload-progress-detail">
                  {uploadProgress.detail}
                </div>
              )}
              {uploadProgress.ingestDigest && uploadProgress.ingestDigest.route !== "swiss_regions" && (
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
                      {issue.sourceFeedback ? ` · For data preparation: ${issue.sourceFeedback}` : ""}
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
              How forward-only updates, publication checks and Smart Merge work.
            </p>
          </div>
          <button
            type="button"
            className="btn btn-sm btn-secondary"
            onClick={() => setInfoCollapsed((c) => !c)}
          >
            {infoCollapsed ? "Show details" : "Hide details"}
          </button>
        </div>
        {!infoCollapsed && (
          <div className="monthly-update-info-body">
            <section>
              <h4>Forward-only updates</h4>
              <p>
                A monthly update cannot move a country's latest month backwards. If a country's latest month in Candidate is earlier than in Active, this is a <strong>regression</strong> and normal publication is blocked.
              </p>
            </section>
            <section>
              <h4>Country regression check</h4>
              <p>
                Before publication, each country's latest month in Candidate is compared with Active. An earlier month blocks publication. Upload a corrected Excel file or use Smart Merge.
              </p>
            </section>
            <section>
              <h4>Smart Merge Candidate</h4>
              <p>
                Smart Merge keeps data for missing countries and those that would regress. By default, advancing countries retain their history and add new months only. Explicit revisions replace only supplied months. Smart Merge creates a full Candidate. <em>Review and publish it manually. Active is not changed directly.</em>
              </p>
            </section>
            <section>
              <h4>Double-counting check</h4>
              <p>
                Sales near twice the Active figure across multiple overlapping months can indicate duplicate partitions or a staging mismatch. <strong>Smart Merge is unavailable in this case.</strong> Rebuild Candidate or restore the correct Active version.
              </p>
            </section>
            <section>
              <h4>Worked example</h4>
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
              Check disk usage, clean up files and save a baseline before or after each monthly update.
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
	                ? "Save queued…"
	                : promotingBaseline
	                  ? "Saving…"
	                  : "Save Active as baseline"}
	            </button>
            <div className="filter-group" style={{ minWidth: 180 }}>
              <label>Cleanup level</label>
              <select
	                value={selectedCleanupTier}
	                onChange={(event) => setSelectedCleanupTier(event.target.value as "safe" | "cautious")}
                disabled={monthlyUpdateBusy}
	              >
	                <option value="safe">Safe cleanup (recommended)</option>
	                <option value="cautious">Cautious cleanup</option>
              </select>
            </div>
            <button
	              type="button"
	              className="btn btn-secondary"
	              onClick={requestCleanup}
              disabled={monthlyUpdateBusy}
	            >
	              {cleanupRunning ? "Cleaning…" : `Run ${formatCleanupTierLabel(selectedCleanupTier).toLowerCase()}`}
	            </button>
          </div>
        </div>
	        <div className="alert alert-warning monthly-update-reminder">
	          <strong>Recommended retention:</strong>  Keep only the current baseline in the active directory. Archive older baselines and patches, and remove temporary uploads for finished jobs.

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
	                Confirm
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
	                Cancel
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
                {maintenanceLoading ? " · Refreshing" : ""}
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
            <span>Safe cleanup</span>
            <strong>{formatMonthlyUpdateFileSize(sumStorageMetricBytes(safeCleanupMetrics))}</strong>
            <small>
              {safeCleanupMetrics.map((metric) => metric.label).join(" / ") || "upload session cache / job upload copies"}
              . Archive old baselines and patches. Remove upload sessions and temporary copies from finished jobs.
            </small>
          </article>
          <article className="monthly-update-cleanup-card">
            <span>Cautious cleanup</span>
            <strong>{formatMonthlyUpdateFileSize(sumStorageMetricBytes(cautiousCleanupMetrics))}</strong>
            <small>
              {cautiousCleanupMetrics.map((metric) => metric.label).join(" / ") || "archived baselines / raw compare reviews / staging outputs / refresh backups"}
              . Free more space at the expense of review, rebuild and rollback options.
            </small>
          </article>
          <article className="monthly-update-cleanup-card">
            <span>Keep</span>
            <strong>{formatMonthlyUpdateFileSize(sumStorageMetricBytes(protectedCleanupMetrics))}</strong>
            <small>
              {protectedCleanupMetrics.map((metric) => metric.label).join(" / ") || "active baseline / patch batches / active dataset"}
              . Required for current operations or rebuilds. Excluded from cleanup.
            </small>
          </article>
        </div>
      </div>

      <div className="monthly-update-grid">
        <div className="card crud-table-card monthly-update-card">
          <div className="detail-section-head">
            <div>
              <div className="card-title">Recent Jobs</div>
              <p className="section-note">Select a job for details. Running jobs refresh automatically.</p>
            </div>
            <div className="table-status-chip">
              <span>Count</span>
              <strong>{jobs.length}</strong>
            </div>
          </div>

          {jobsLoading && jobs.length === 0 ? (
            <LoadingSurface mode="inline" label="Loading jobs" detail="Syncing monthly update jobs" kicker="JATO" />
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
                    <th style={{ width: 96 }}>Actions</th>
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
                            Details
                          </button>
                        </div>
                      </td>
                    </tr>
                  ))}
                  {jobs.length === 0 && (
                    <tr>
                      <td colSpan={7}>
                        <div className="crud-empty-state">No monthly updates yet</div>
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
              <p className="section-note">View status, summaries, file paths and logs here.</p>
            </div>
            {selectedJob && (
                <div className="crud-row-actions">
                  <button
                    type="button"
                    className="btn btn-secondary"
                    onClick={() => void handleRecheckJob(selectedJob)}
                    disabled={recheckingJobId === selectedJob.jobId}
                  >
                    {recheckingJobId === selectedJob.jobId ? "Refreshing…" : "Refresh job status"}
                  </button>
                  {canCancelSelectedJob && (
                    <button
                      type="button"
                      className="btn btn-danger"
                      onClick={() => void handleCancelJob(selectedJob)}
                      disabled={cancellingJobId === selectedJob.jobId}
                    >
                      {cancellingJobId === selectedJob.jobId ? "Stopping…" : "Stop job"}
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
                        ? "Loading review…"
                        : reviewBundle?.jobId === selectedJob.jobId
                          ? "Hide review"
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
                      Prepare candidate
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
                        ? "Generating full Candidate…"
                        : unresolvedHistoricalReclassificationBlockers.length > 0
                          ? "Resolve review blockers before creating Candidate"
                        : requiredHistoricalReclassificationCountries.length === 0
                          ? "Invalid review decision contract"
                        : !hasCompletedHistoricalReclassificationDecisions
                          ? `Choices still needed: ${missingHistoricalReclassificationCountries.length} ${missingHistoricalReclassificationCountries.length === 1 ? "country" : "countries"}`
                          : selectedJob.ingestDigest?.countryPlan
                            ? "Prepare candidate"
                          : allHistoricalReclassificationDecisionsAreKeepActive
                            ? "Keep Active history and generate Candidate"
                            : "Apply choices and generate Candidate"}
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
                          ? "Review first"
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
                        ? "Submitting…"
                        : "Resume Smart Merge only"}
                    </button>
                  )}
                  {selectedJob.status === "failed" && !isSelectedSmartMergeFailure && (
                    <button
                      type="button"
                      className="btn btn-secondary"
                      onClick={() => void handleRetryFailedJob(selectedJob)}
                      disabled={retryingJobId === selectedJob.jobId || !selectedJob.upload?.storedPath}
                    >
                      {retryingJobId === selectedJob.jobId ? "Retrying…" : "Retry Failed Job"}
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
              <strong>History choices cannot resolve the current review blockers. Candidate cannot be generated yet.</strong>
              <p className="section-note">
                Fix the issues below and upload again. For SC011 historical_sales_changed, you can still choose keep_active or use_latest.
              </p>
              {unresolvedHistoricalReclassificationBlockers.map((finding, index) => (
                <div
                  key={`${finding.ruleId}-${finding.target}-${index}`}
                  className="monthly-update-feedback-cell"
                >
                  <strong>Rule {finding.ruleId || "-"} · Target {englishLabel(finding.target || "-")}</strong>
                  <div>{finding.message || "-"}</div>
                  <div>For data preparation: {finding.sourceFeedback || "-"}</div>
                </div>
              ))}
            </div>
          )}

          {detailLoading && !selectedJob ? (
            <LoadingSurface mode="inline" label="Loading details" detail="Syncing job status" kicker="JATO" />
          ) : !selectedJob ? (
            <div className="crud-empty-state">Select a job on the left to view details</div>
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
                      ? "Review expired"
                      : "Review not ready"}
                  </strong>
                  <div>{selectedReviewIssue.message}</div>
                  <div>
                    Reason: {selectedReviewIssue.reason}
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
                          ? "Rebuilding review…"
                          : "Rebuild review (keep Candidate)"}
                      </button>
                    </div>
                  ) : (
                    <div>
                      Rebuild blocked by current checks
                      {selectedReviewIssue.rebuildBlockerReason
                        ? `: ${selectedReviewIssue.rebuildBlockerReason}`
                        : ". Resolve the issues above first."}
                    </div>
                  )}
                </div>
              )}

              {selectedJob.currentProcess && (
                <div className="alert alert-info">
                  Current worker PID: {selectedJob.currentProcess.pid}
                  {" · "}
                  {selectedJob.currentProcess.label || "-"}
                  {" · heartbeat "}
                  {formatMonthlyUpdateTimestamp(selectedJob.currentProcess.lastHeartbeatAt)}
                </div>
              )}

              {selectedJob.runtimeCheck && (
                <div className="alert alert-info">
                  Status check: {formatMonthlyUpdateTimestamp(selectedJob.runtimeCheck.checkedAt)}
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
                    <div>Recommended action: {selectedJob.failureDigest.sourceFeedback}</div>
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
                        ? "Safe Smart Merge resume"
                      : selectedJob.pendingOperation.type === "review_refresh"
                        ? "Review rebuild"
                        : "Rollback"}
                    {" · "}
                    {selectedJob.pendingOperation.status}
                  </strong>
                  <div>
                    Requested by: {selectedJob.pendingOperation.requestedBy || "-"}
                    {" · "}
                    {formatMonthlyUpdateTimestamp(selectedJob.pendingOperation.requestedAt)}
                  </div>
                  {(selectedJob.pendingOperation.status === "queued"
                    || selectedJob.pendingOperation.status === "running") && (
                    <div>
                      {selectedJob.pendingOperation.type === "review_refresh"
                        ? "A separate worker is validating and rebuilding the report. It will not rerun ETL or Smart Merge or change Candidate or Active."
                        : selectedJob.pendingOperation.type === "smart_merge_resume"
                          ? "A separate worker is resuming Smart Merge using the current Candidate and saved decisions. No re-upload, ETL rerun or Active change."
                          : "Running in a separate worker. Active will switch only after all checks and pre-copy steps are complete."}
                    </div>
                  )}
                  {selectedJob.pendingOperation.failureDigest && (
                    <>
                      <div>{selectedJob.pendingOperation.failureDigest.message}</div>
                      {selectedJob.pendingOperation.failureDigest.sourceFeedback && (
                        <div>Recommended action: {selectedJob.pendingOperation.failureDigest.sourceFeedback}</div>
                      )}
                    </>
                  )}
                </div>
              )}

              {isSelectedJobPublished && (
                <div className="alert alert-success">
                  Published to Active: {formatMonthlyUpdateTimestamp(selectedJob.publication?.publishedAt ?? null)}
                  {" · "}
                  {selectedJob.publication?.publishedBy || "-"}
                  {" · backup "}
                  {selectedJob.publication?.backupDir || "-"}
                </div>
              )}

              {hasSelectedJobBeenRolledBack && (
                <div className="alert alert-warning">
                  Rolled back from Active: {formatMonthlyUpdateTimestamp(selectedJob.publication?.rolledBackAt ?? null)}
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
                          For data preparation: {publishBlocker.sourceFeedback}
                        </p>
                      )}
                    </div>
                    <button
                      type="button"
                      className="btn btn-sm btn-ghost"
                      onClick={() => setPublishBlocker(null)}
                    >
                      Close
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
                                <td><strong>{englishLabel(reg.country)}</strong></td>
                                <td>{reg.activeLatestMonth ?? "-"}</td>
                                <td>{reg.candidateLatestMonth ?? "-"}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                      <div className="monthly-update-blocker-actions" style={{ marginTop: 12 }}>
                        <button type="button" className="btn btn-secondary" disabled>
                          Upload corrected Excel file
                        </button>
                        <button
                          type="button"
                          className="btn btn-secondary"
                          disabled={isSmartMerging || hasSmartMerge || isReviewRefreshActionLocked}
                          onClick={() => void handleSmartMerge(selectedJob!)}
                          title={hasSmartMerge ? "Smart Merge already performed" : "Create a merged Candidate using Active data for countries moving backwards"}
                        >
                          {isSmartMerging ? "Merging…" : hasSmartMerge ? "Smart Merge completed" : "Create Smart Merge Candidate"}
                        </button>
                      </div>
                    </>
                  )}

                  {publishBlocker.blockerType === "sales_doubling" && publishBlocker.anomalies && (
                    <>
                      <div className="alert alert-warning" style={{ marginTop: 10 }}>
                        <strong>Sales Doubling Detected</strong>
                        <p style={{ margin: "4px 0 0" }}>
                          Warning: Candidate sales for overlapping months are nearly twice the Active figures. A duplicate merge is possible. Do not publish until Candidate has been rebuilt.

                        </p>
                      </div>
                      <div className="monthly-update-blocker-actions" style={{ marginTop: 12 }}>
                        <button type="button" className="btn btn-secondary" disabled>
                          Upload again / rebuild Candidate
                        </button>
                        <button type="button" className="btn btn-secondary" disabled>
                          View integrity details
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
                          ? "A successful partial-country job creates a review only. Active is unchanged, so the dashboard still shows the previous month."
                          : "Review the results, then confirm publication."}
                      </p>
                    </div>
                    <div className="table-status-chip">
                      <span>Decision</span>
                      <strong>{reviewBundle.decisionSuggestion || "-"}</strong>
                    </div>
                  </div>
                  <div className={reviewBundle.approval?.decision === "approved" ? "alert alert-success" : "alert alert-info"}>
                    {isPartitionScopedReview
                      ? "A partial-country Candidate is for read-only validation of included and omitted countries. It cannot be published directly."
                      : reviewBundle.approval?.decision === "approved"
                        ? `Review approved by ${reviewBundle.approval.reviewedBy || "-"} (${formatMonthlyUpdateTimestamp(reviewBundle.approval.reviewedAt)}).`
                        : "Not published"}
                  </div>
                  {historicalReclassificationReport && historicalReclassificationReport.countries.length > 0 && (
                    <section className="monthly-update-reclassification">
                      <div className="detail-section-head">
                        <div>
                          <div className="card-title">Historical Data Changes</div>
                          <p className="section-note">
                            {historicalReclassificationReport.status === "decision_required"
                              ? "Compare historical sales and classifications in the cleaned file with Active. Keep Active history by default or replace it for all or selected countries."
                              : "Compare historical sales and classifications with Active and check the history choices applied to Candidate."}
                          </p>
                        </div>
                        <div className="table-status-chip">
                          <span>
                            {historicalReclassificationReport.status === "decision_required"
                              ? "Pending choices"
                              : "Applied choices"}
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
                            <strong>{selectedJob.ingestDigest?.countryPlan ? "Using your upload choices" : "Default: keep Active history"}</strong>
                            <small>
                              {selectedJob.ingestDigest?.countryPlan
                                ? "Edit only if needed. Preparing the candidate does not change Active."
                                : `Countries with defaults: ${requiredHistoricalReclassificationCountries.length}. You can now generate Candidate. Choices only take effect after the rebuild.`}
                            </small>
                          </div>
                          <div
                            className="monthly-update-reclassification-bulk-actions"
                            role="group"
                            aria-label="Set history choices for all countries"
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
                              Keep Active history for all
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
                              High risk: replace history for all countries
                            </button>
                          </div>
                        </div>
                      )}
                      {missingHistoricalReclassificationCountries.length > 0 && (
                        <div className="alert alert-warning">
                          Candidate cannot be generated because keep_active is unavailable for:
                          {missingHistoricalReclassificationCountries.map(englishLabel).join(", ")}. Fix the decision contract on the server first.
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
                            ? "Choices applied. Review the complete result before publication. Active has not changed."
                            : !hasRecordedResolvedHistoricalReclassificationDecisions
                              ? "Some countries need history choices. Refresh the review before publishing."
                              : "The final keep_active check is missing or failed. Check SC011 before publishing."}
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
                                  <h4>{englishLabel(countryReport.country)}</h4>
                                  <p>
                                    Compared through {countryReport.comparedThrough || "-"} ·
                                    {" "}{formatMonthlyUpdateNumber(countryReport.historicalMonthCount)} historical months
                                  </p>
                                </div>
                                <div className="monthly-update-reclassification-kpis">
                                  <span>
                                    Changed combinations
                                    <strong>{formatMonthlyUpdateNumber(countryReport.jointMismatchCellCount)}</strong>
                                  </span>
                                  <span>
                                    Reclassified sales
                                    <strong>{formatMonthlyUpdateNumber(countryReport.jointMovedSales)}</strong>
                                  </span>
                                  <span className={countryReport.monthlyTotalsStable ? "is-safe" : "is-danger"}>
                                    Monthly sales totals
                                    <strong>{countryReport.monthlyTotalsStable ? "Match" : "Mismatch"}</strong>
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
                                  <legend>Select {englishLabel(countryReport.country)} history policy</legend>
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
                                      Monthly totals differ from Active. Replacing history through {countryReport.comparedThrough || "the latest month in Active"} affects
                                      {" "}{formatMonthlyUpdateNumber(countryReport.historicalMonthCount)} published months, including sales and classifications.
                                      Past dashboards, year-over-year comparisons and shares will change.
                                      Keep Active history (default) to leave them unchanged. Overwrites require approval and publication.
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
                                      ? "Choice applied: Candidate uses the uploaded historical classifications. Monthly country totals match Active."
                                      : "High-risk choice applied: Candidate replaces the country's historical sales and classifications with the cleaned file. Active is unchanged. Past dashboards, year-over-year comparisons and shares will change after approval and publication."
                                    : countryReport.decision === "keep_active"
                                      ? keepActiveValidation?.status === "pass"
                                        ? "Candidate verified: Active history retained. Newer months come from this upload."
                                        : "keep_active was recorded but final verification is missing or failed. Approval is blocked."
                                      : "The report is marked resolved but this country's applied choice is missing. Refresh the review before approving."}
                                </div>
                              )}

                              <div className="table-wrapper">
                                <table className="data-table">
                                  <thead>
                                    <tr>
                                      <th>Analysis field</th>
                                      <th>Changed cells</th>
                                      <th>Reclassified sales</th>
                                      <th>Top previous values</th>
                                      <th>Top new values</th>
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
                                  View exact matches: old → new ({formatMonthlyUpdateNumber(countryReport.exactChanges.length)}/{formatMonthlyUpdateNumber(countryReport.exactChangeCount)} items)
                                </summary>
                                {countryReport.exactChanges.length === 0 ? (
                                  <div className="crud-empty-state">No exact matches available</div>
                                ) : (
                                  <div className="table-wrapper">
                                    <table className="data-table">
                                      <thead>
                                        <tr>
                                          <th>Field</th>
                                          <th>Make / Model</th>
                                          <th>Old → New</th>
                                          <th>Month</th>
                                          <th>Sales</th>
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
                                  For readability, this review shows up to
                                  {" "}{formatMonthlyUpdateNumber(countryReport.truncation.exactChangeLimit)}
                                  {" "}exact changes and the top
                                  {" "}{formatMonthlyUpdateNumber(
                                    countryReport.truncation.valueLimitPerDirection
                                  )} values in each direction. Totals above include all changes.
                                </div>
                              )}
                              {countryReport.complexChangeCount > 0 && (
                                <div className="alert alert-info">
                                  Another {formatMonthlyUpdateNumber(countryReport.complexChangeCount)} changes involve merges, splits or offsets that cannot be paired reliably. Use the field summary and data preparation notes to decide.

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
                      <small>{availableReviewCountries.map(englishLabel).join(", ") || "-"}</small>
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
                                {englishLabel(country)}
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
                          <strong>{englishLabel(activeReviewCountry || "-")}</strong>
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
                          <small>{activeCoverageSummary?.addedMonths.join(", ") || "No new months"}</small>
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
                      <div className="crud-empty-state">Select a country to view monthly sales</div>
                    ) : !activeMonthlySalesSummary || activeMonthlySalesSummary.rows.length === 0 ? (
                      <div className="crud-empty-state">No monthly sales summary for this country</div>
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
                      <div className="crud-empty-state">No findings need manual review</div>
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
                              <th>Feedback for data preparation</th>
                            </tr>
                          </thead>
                          <tbody>
                            {reviewBundle.reviewFindings.map((finding, index) => {
                              const findingKey = `${finding.ruleId}-${finding.target}-${index}`;
                              return (
                                <tr key={findingKey}>
                                  <td>{finding.severity}</td>
                                  <td>{englishLabel(finding.target || "-")}</td>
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
                                          {copiedSourceFeedbackKey === findingKey ? "Copied" : "Copy feedback"}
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
                        No field samples for this country yet. See sample key snapshots below. New jobs retain samples by country.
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
                                <td>{englishLabel(sample.country || "-")}</td>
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
                      {reviewBundle.checklistMarkdown || "No checklist available"}
                    </pre>
                  </div>
                </div>
              )}

              <div>
                <div className="card-title">Artifacts</div>
                {artifactEntries.length === 0 ? (
                  <div className="crud-empty-state">No output paths</div>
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
                  {selectedJob.logTail || "No logs available"}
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
            void executeAction(confirmationRequest);
          }}
        >
          {confirmationRequest.content}
        </ConfirmDialog>
      ) : null}
    </section>
  );
}
