import { lazy, Suspense, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { api } from "../api/client";
import { OrderingBrandNotice } from "../components/RoleUpgradeModal";
import { isAdminRole } from "../utils/pageNavigation";
import { CommandSelect, type CommandSelectOption } from "../components/CommandSelect";
import { LoadingActionButton } from "../components/LoadingActionButton";
import { GridLoadingRows, LoadingSurface } from "../components/LoadingSurface";
import { TaskFilm } from "../components/TaskFilm";
import {
  VehicleImportDigestPanel,
  VehicleStatusBoard,
  VinPasteDigestPanel,
} from "../components/vehicleAllocation";
import {
  DeckControlTabs,
  DeckFloatingDrawer,
  type DeckControlTabItem,
} from "../components/deckControls";
import { useAuth } from "../contexts/AuthContext";
import type { PiCocLookup } from "../types/cocLibrary";
import { useAccountCountryOptions } from "../hooks/useAccountCountryOptions";
import type {
  AllocationStatus,
  LogisticsStatus,
  PiOrderDetail,
  PiOrderHeader,
  PiMonthSummary,
  PiVehicleUnit,
  UpdateVehiclePayload,
  VehicleAllocationFilters,
  VehicleStatusFlowConfig,
  VehicleStatusFlowStep,
  VehicleImportPreview,
} from "../types/orderGeniusVehicle";
import type { VehicleGridView, VehicleColumnKey } from "../components/VehicleAllocationPivotGrid";
import { VehicleAllocationEditor } from "../components/VehicleAllocationEditor";
import { VehicleAnalysisPivot, type VehiclePivotConfig } from "../components/VehicleAnalysisPivot";
import { VEHICLE_COLUMNS, COLUMN_GROUPS, TRANSFER_LABEL, matchesVehicleText, parseVehicleSearch } from "../components/vehicleAllocationFields";
import { orderGeniusPowertrainColor as ptColor } from "../utils/orderGeniusBomAdmin";
import { VehicleOverview } from "../components/vehicleAllocation/VehicleOverview";
import { VehicleOrderBackfill } from "../components/vehicleAllocation/VehicleOrderBackfill";
import { VehicleAllocationSearch } from "../components/VehicleAllocationSearch";
import { VehicleColumnSettings } from "../components/VehicleColumnSettings";
import type { VehicleCustomColumn } from "../types/orderGeniusVehicle";
import { formatCountryCodeTooltip } from "../utils/jatoCountries";
import { compareProductModels } from "../utils/orderGeniusProductSort";
import { parseOrderGeniusColourSwatch } from "../utils/orderGeniusColourSwatch";

const VehicleAllocationGrid = lazy(() => import("../components/VehicleAllocationPivotGrid")
  .then(module => ({ default: module.VehicleAllocationGrid })));

const ALLOCATION_STATUSES: AllocationStatus[] = [
  "unallocated",
  "reserved",
  "allocated",
  "delivered",
  "cancelled",
];

const LOGISTICS_STATUSES: LogisticsStatus[] = [
  "pending",
  "in_production",
  "ready_for_shipping",
  "on_vessel",
  "arrived_at_port",
  "in_warehouse",
  "ready_for_pickup",
  "delivered",
];

type PiToolTab = "import" | "status" | "view";
const MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

const PI_TOOL_TABS: Array<DeckControlTabItem<PiToolTab>> = [
  { key: "import", label: "Import VINs", caption: "导入 VIN" },
  { key: "status", label: "Update status", caption: "更新状态" },
  { key: "view", label: "View", caption: "列设置与导出" },
];

function display(value: string | number | null | undefined): string {
  if (value === null || value === undefined || value === "") {
    return "-";
  }
  return String(value);
}

function marketCountriesText(header: PiOrderHeader): string {
  return header.marketCountryCodes?.length > 0 ? header.marketCountryCodes.join("/") : header.countryCode;
}

function normalizeCountryCode(value: string | null | undefined): string {
  return String(value ?? "").trim().toUpperCase();
}

function statusText(value: string): string {
  return value.replaceAll("_", " ");
}

function actionableError(reason: unknown, suggestion: string): string {
  const message = reason instanceof Error ? reason.message.replace(/^[45]\d\d\s+/, "") : "";
  return /[\u3400-\u9fff]/.test(message) && !/\b[45]\d\d\b|traceback|internal server error/i.test(message)
    ? message : suggestion;
}

const DEFAULT_ALLOCATION_STATUS_OPTIONS: Array<CommandSelectOption<AllocationStatus>> = ALLOCATION_STATUSES.map((status) => ({
  value: status,
  label: statusText(status),
}));

const DEFAULT_LOGISTICS_STATUS_OPTIONS: Array<CommandSelectOption<LogisticsStatus>> = LOGISTICS_STATUSES.map((status) => ({
  value: status,
  label: statusText(status),
}));

function isAllocationStatus(value: string): value is AllocationStatus {
  return ALLOCATION_STATUSES.includes(value as AllocationStatus);
}

function isLogisticsStatus(value: string): value is LogisticsStatus {
  return LOGISTICS_STATUSES.includes(value as LogisticsStatus);
}

function statusFlowLabel(step: VehicleStatusFlowStep): string {
  return step.labelZh ? `${step.labelEn} · ${step.labelZh}` : step.labelEn;
}

function allocationOptionsFromFlow(flow: VehicleStatusFlowConfig | null): Array<CommandSelectOption<AllocationStatus>> {
  if (!flow) {
    return DEFAULT_ALLOCATION_STATUS_OPTIONS;
  }
  const options = flow.allocation
    .filter((step): step is VehicleStatusFlowStep & { key: AllocationStatus } => isAllocationStatus(step.key))
    .sort((a, b) => a.order - b.order)
    .map((step) => ({
      value: step.key,
      label: statusFlowLabel(step),
      caption: step.terminal ? "Terminal" : undefined,
    }));
  return options.length > 0 ? options : DEFAULT_ALLOCATION_STATUS_OPTIONS;
}

function logisticsOptionsFromFlow(flow: VehicleStatusFlowConfig | null): Array<CommandSelectOption<LogisticsStatus>> {
  if (!flow) {
    return DEFAULT_LOGISTICS_STATUS_OPTIONS;
  }
  const options = flow.logistics
    .filter((step): step is VehicleStatusFlowStep & { key: LogisticsStatus } => isLogisticsStatus(step.key))
    .sort((a, b) => a.order - b.order)
    .map((step) => ({
      value: step.key,
      label: statusFlowLabel(step),
      caption: step.terminal ? "Terminal" : undefined,
    }));
  return options.length > 0 ? options : DEFAULT_LOGISTICS_STATUS_OPTIONS;
}

function buildDownload(blob: Blob, filename: string): void {
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  link.remove();
  URL.revokeObjectURL(url);
}

const DEFAULT_COLUMNS = VEHICLE_COLUMNS.filter((column) => !column.optional).map((column) => column.key);

function vehicleCell(vehicle: PiVehicleUnit, key: VehicleColumnKey): ReactNode {
  if (key.startsWith("custom:")) return display(vehicle.customValues?.[key.slice(7)]);
  if (key === "freightEur" || key === "insuranceEur") return vehicle[key] == null ? "—" : vehicle[key].toLocaleString("en-GB", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  if (key === "cocPdf") return "—";
  if (key === "customsStatus") return vehicle.customsStatus === "ready" ? "Ready / 可清关" : vehicle.customsStatus === "cleared" ? "Cleared / 已清关" : "Unconfirmed / 未确认";
  if (key === "fobEur") return <span title={vehicle.fobEur == null ? "No confirmed market price snapshot; check PI details / 缺已确认的市场价格快照，请核对 PI 明细" : "Confirmed PI market price snapshot; not today's BOM price / 已确认的 PI 市场价格快照；不是当前 BOM 价格"}>{vehicle.fobEur == null ? "—" : vehicle.fobEur.toLocaleString("en-GB")}</span>;
  if (key === "config" || key === "materialCode") return <span className="va-product-text" style={{ color: ptColor(vehicle.powertrain) }}>{key === "config" ? `${display(vehicle.modelName)} / ${display(vehicle.version)}` : display(vehicle.materialCode)}</span>;
  if (key === "allocationStatus" || key === "logisticsStatus") {
    return <span className={`va-status va-status-${vehicle[key]}`}>{statusText(vehicle[key])}</span>;
  }
  const value = key in vehicle ? vehicle[key as keyof PiVehicleUnit] : null;
  return display(typeof value === "string" || typeof value === "number" ? value : null);
}

export function OrderGeniusVehicleAllocationPage() {
  const { user } = useAuth();
  const isAdmin = isAdminRole(user?.role);
  const canEdit = isAdmin || ((user?.role === "order_filler" || user?.role === "editor") && Boolean(user.brands?.length));
  const { countryOptions: accountCountryOptions } = useAccountCountryOptions();
  const defaultCountry = isAdmin ? "" : user?.primaryCountry ?? "";
  const [filters, setFilters] = useState<VehicleAllocationFilters>({
    country: defaultCountry,
    page: 1,
    pageSize: 100,
  });
  const [piHeaders, setPiHeaders] = useState<PiOrderHeader[]>([]);
  const [piHeaderTotal, setPiHeaderTotal] = useState(0);
  const [piBrowseCountry, setPiBrowseCountry] = useState(defaultCountry);
  const [piBrowseMonth, setPiBrowseMonth] = useState("");
  const [piBrowseYear, setPiBrowseYear] = useState(new Date().getFullYear());
  const [piMonths, setPiMonths] = useState<PiMonthSummary[] | null>(null);
  const [piMonthsError, setPiMonthsError] = useState<string | null>(null);
  const [piMonthsRetry, setPiMonthsRetry] = useState(0);
  const [piBrowsePage, setPiBrowsePage] = useState(1);
  const [piListError, setPiListError] = useState<string | null>(null);
  const [selectedPi, setSelectedPi] = useState<PiOrderDetail | null>(null);
  const [workspaceCodes, setWorkspaceCodes] = useState<string[]>([]);
  const [workspacePis, setWorkspacePis] = useState<PiOrderDetail[]>([]);
  const [onlySelectedPis, setOnlySelectedPis] = useState(false);
  const [analysisView, setAnalysisView] = useState<"details" | "pivot" | "overview">("details");
  const [sidebarOpen, setSidebarOpen] = useState(() => !window.matchMedia?.("(max-width: 1100px)").matches);
  const [inspection, setInspection] = useState<PiVehicleUnit[] | null>(null);
  const [piLoading, setPiLoading] = useState(false);
  const piRequest = useRef(0);
  useEffect(() => () => { piRequest.current += 1; }, []);
  const [cocLookup, setCocLookup] = useState<{ piCode: string; result: PiCocLookup } | null>(null);
  const [cocBusy, setCocBusy] = useState(false);
  const [cocError, setCocError] = useState("");
  const [cocDownloadConfirm, setCocDownloadConfirm] = useState<{ piCode: string; request: number; codes: string[]; missing: number; awaiting: number } | null>(null);
  const [cocFilter, setCocFilter] = useState<"all" | "available" | "missing" | "awaiting_vin">("all");
  const cocRequest = useRef(0);
  const cocResult = cocLookup?.piCode === selectedPi?.header.piCode ? cocLookup?.result : null;
  const cocStatuses = useMemo(() => new Map(cocResult?.items.map((item) => [item.carCode, item.status])), [cocResult]);
  useEffect(() => { cocRequest.current += 1; setCocLookup(null); setCocError(""); setCocDownloadConfirm(null); setCocFilter("all"); }, [selectedPi]);
  const [deleteConfirmPi, setDeleteConfirmPi] = useState<string | null>(null);
  // Multi-select state
  const [selectedCarCodes, setSelectedCarCodes] = useState<Set<string>>(new Set());
  useEffect(() => { setCocDownloadConfirm(null); }, [selectedCarCodes]);
  const [selectedLineCode, setSelectedLineCode] = useState<string | null>(null);
  const [editorTargets, setEditorTargets] = useState<PiVehicleUnit[]>([]);
  const gridView = useRef<VehicleGridView>({ vehicles: [], ordinaryVehicles: [], columns: [] });
  const [ordinaryCodes, setOrdinaryCodes] = useState<ReadonlySet<string>>(new Set());
  const [gridResetKey, setGridResetKey] = useState(0);
  const [vinBatchText, setVinBatchText] = useState("");
  const [batchVins, setBatchVins] = useState<string[]>([]);
  const [vinSelectionScope, setVinSelectionScope] = useState<"global" | "filtered">("global");
  const [sideLoading, setSideLoading] = useState(false);
  const [saving, setSaving] = useState(false);
  const [bulkSaving, setBulkSaving] = useState(false);
  const [exporting, setExporting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [refreshKey, setRefreshKey] = useState(0);
  const [linesOpen, setLinesOpen] = useState(false);
  const pageRef = useRef<HTMLDivElement>(null);
  const linePanelRef = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const page = pageRef.current;
    if (!page) return;
    // Measure the actual shell/banner, not a monitor resolution or a second layout state.
    const fitViewport = (): void => {
      const top = page.getBoundingClientRect().top + window.scrollY;
      page.style.setProperty("--va-available-height", `${Math.max(0, window.innerHeight - top)}px`);
    };
    fitViewport();
    const observer = new ResizeObserver(fitViewport);
    document.querySelectorAll(".top-bar,.candidate-environment-banner").forEach((element) => observer.observe(element));
    window.addEventListener("resize", fitViewport);
    return () => { observer.disconnect(); window.removeEventListener("resize", fitViewport); };
  }, []);
  const [visibleColumnKeys, setVisibleColumnKeys] = useState<Set<VehicleColumnKey>>(new Set(DEFAULT_COLUMNS));
  const [customColumns, setCustomColumns] = useState<VehicleCustomColumn[]>([]);
  const [columnsError, setColumnsError] = useState("");
  const [columnsRetry, setColumnsRetry] = useState(0);
  const [searchResults, setSearchResults] = useState<PiVehicleUnit[] | null>(null);
  const columnPreference = `jato-vehicle-columns:${user?.username ?? "anonymous"}`;
  const allColumns = useMemo(() => [...VEHICLE_COLUMNS, ...customColumns.map((c) => ({ key: `custom:${c.id}` as const, label: c.label, optional: true }))], [customColumns]);
  const allGroups = useMemo(() => [...COLUMN_GROUPS, { label: "Custom / 自定义", keys: customColumns.map((c) => `custom:${c.id}`) }], [customColumns]);
  useEffect(() => {
    let cancelled = false;
    setCustomColumns([]); setColumnsError(""); setSearchResults(null);
    api.getVehicleCustomColumns().then((result) => { if (!cancelled) setCustomColumns(result.items); })
      .catch((reason: unknown) => { if (!cancelled) setColumnsError(actionableError(reason, "列设置读取失败")); });
    return () => { cancelled = true; };
  }, [user?.username, columnsRetry]);
  useEffect(() => {
    try {
      const stored: unknown = JSON.parse(localStorage.getItem(columnPreference) ?? "null");
      const keys = Array.isArray(stored) ? stored.filter((key): key is VehicleColumnKey => typeof key === "string" && (VEHICLE_COLUMNS.some((c) => c.key === key) || /^custom:[a-z0-9-]+$/i.test(key))) : DEFAULT_COLUMNS;
      setVisibleColumnKeys(new Set(keys));
    } catch { setVisibleColumnKeys(new Set(DEFAULT_COLUMNS)); }
  }, [columnPreference]);
  function saveVisibleColumns(keys: Set<VehicleColumnKey>): void {
    setVisibleColumnKeys(keys);
    try { localStorage.setItem(columnPreference, JSON.stringify([...keys])); } catch { setNotice("当前浏览器未允许保存个人列布局"); }
  }
  const [toolDrawerOpen, setToolDrawerOpen] = useState(false);
  const [activeToolTab, setActiveToolTab] = useState<PiToolTab>("status");
  const toolBodyRef = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const panelBody = toolBodyRef.current?.parentElement;
    if (panelBody) panelBody.scrollTop = 0;
  }, [activeToolTab, toolDrawerOpen]);
  const [vinPasteText, setVinPasteText] = useState("");
  const [vinPasteMessage, setVinPasteMessage] = useState("");
  const [vinPasteApplying, setVinPasteApplying] = useState(false);
  const [importPreview, setImportPreview] = useState<(VehicleImportPreview & {
    workbookRows?: VehicleImportPreview["previewRows"];
    selectedSheet?: string;
  }) | null>(null);
  const voyageSheets = [...new Set(importPreview?.workbookRows?.flatMap(row => row.sourceSheet ? [row.sourceSheet] : []))];
  const voyageActions = new Map<string, Map<string, number>>();
  if (importPreview?.workbookRows) {
    for (const { sourceSheet, action } of importPreview.previewRows) {
      if (!sourceSheet) continue;
      const counts = voyageActions.get(sourceSheet) ?? new Map<string, number>();
      counts.set(action, (counts.get(action) ?? 0) + 1);
      voyageActions.set(sourceSheet, counts);
    }
  }
  const [importBusy, setImportBusy] = useState(false);
  const [allowReplacing, setAllowReplacing] = useState(false);
  const [removeVins, setRemoveVins] = useState(false);
  const [includeHidden, setIncludeHidden] = useState(false);
  const [importError, setImportError] = useState<string | null>(null);
  const importInputRef = useRef<HTMLInputElement>(null);
  const [statusFlow, setStatusFlow] = useState<VehicleStatusFlowConfig | null>(null);

  const mutationBusy = saving || bulkSaving || vinPasteApplying || importBusy;
  const scopeBusy = mutationBusy || piLoading;
  const pageSize = 100;
  const checkedPiCodes = workspaceCodes.length ? workspaceCodes : selectedPi ? [selectedPi.header.piCode] : [];
  const joint = workspaceCodes.length > 1;
  const selectedLine = selectedPi?.lines.find((line) => line.piLineCode === selectedLineCode) ?? null;
  const activeScopeLabel = selectedLine
    ? selectedLine.piLineCode
    : selectedPi
      ? selectedPi.header.piCode
      : joint ? `${workspaceCodes.length} PIs / 联合范围` : "No PI selected";
  const statusFlowCountry = selectedPi?.header.countryCode || filters.country || defaultCountry;
  const statusFlowAccount = selectedPi?.header.orderingAccountCode ?? "";
  const allocationStatusOptions = allocationOptionsFromFlow(statusFlow);
  const logisticsStatusOptions = logisticsOptionsFromFlow(statusFlow);
  const statusLabels = Object.fromEntries([...allocationStatusOptions, ...logisticsStatusOptions].map((option) => [option.value, option.label]));
  const countryCommandOptions = useMemo<Array<CommandSelectOption<string>>>(() => {
    const byCode = new Map<string, CommandSelectOption<string>>();
    accountCountryOptions.forEach((country) => {
      const code = normalizeCountryCode(country.countryCode);
      if (code) {
        byCode.set(code, {
          value: code,
          label: code,
          caption: `${country.countryName} · ${country.countryNameZh}`,
        });
      }
    });
    const addFallbackCode = (value: string | null | undefined): void => {
      const code = normalizeCountryCode(value);
      if (code && !byCode.has(code)) {
        byCode.set(code, {
          value: code,
          label: code,
          caption: formatCountryCodeTooltip(code),
        });
      }
    };
    addFallbackCode(defaultCountry);
    addFallbackCode(filters.country);
    addFallbackCode(piBrowseCountry);
    addFallbackCode(selectedPi?.header.countryCode);
    selectedPi?.header.marketCountryCodes.forEach(addFallbackCode);
    const allowed = new Set([user?.primaryCountry, ...(user?.secondaryCountries ?? [])].map((code) => normalizeCountryCode(code ?? "")));
    return Array.from(byCode.values()).filter((option) => isAdmin || allowed.has(option.value)).sort((a, b) => a.value.localeCompare(b.value));
  }, [accountCountryOptions, defaultCountry, filters.country, piBrowseCountry, selectedPi, user]);
  const workspaceVehicles = useMemo(() => {
    const workspace = joint ? workspacePis.flatMap((pi) => pi.vehicles) : !selectedPi ? [] : selectedLineCode
      ? selectedPi.vehicles.filter((vehicle) => vehicle.piLineCode === selectedLineCode)
      : selectedPi.vehicles;
    return [...new Map(workspace.map((vehicle) => [vehicle.carCode, vehicle])).values()];
  }, [selectedPi, selectedLineCode, workspacePis, joint]);
  const vinPasteScopeVehicles = useMemo(() => {
    const rows = new Map(workspaceVehicles.map((v) => [v.carCode, v]));
    for (const vehicle of searchResults ?? []) {
      if ((rows.get(vehicle.carCode)?.rowVersion ?? -1) <= vehicle.rowVersion) rows.set(vehicle.carCode, vehicle);
    }
    return [...rows.values()];
  }, [workspaceVehicles, searchResults]);
  const importedMatchCodes = new Set<string>();
  if (importPreview?.mode === "pi_vin_fill" && !importPreview.removeVins) {
    const vehiclesByCode = new Map(vinPasteScopeVehicles.map((vehicle) => [vehicle.carCode, vehicle]));
    for (const row of importPreview.previewRows) {
      const vehicle = row.carCode ? vehiclesByCode.get(row.carCode) : undefined;
      if (["skip", "update"].includes(row.action) && row.errors.length === 0 && vehicle?.vin && (!filters.country || vehicle.countryCode === filters.country) &&
          vehicle.vin.toUpperCase() === row.vin?.toUpperCase() && vehicle.materialCode === row.materialCode) {
        importedMatchCodes.add(vehicle.carCode);
      }
    }
  }
  const batchVinSet = new Set(batchVins);
  const batchMatches = vinPasteScopeVehicles.filter((vehicle) => (!filters.country || vehicle.countryCode === filters.country) && vehicle.vin && batchVinSet.has(vehicle.vin.toUpperCase()))
    .sort((a, b) => compareProductModels(a.brand ?? "", a.modelName ?? "", a.powertrain ?? "", b.brand ?? "", b.modelName ?? "", b.powertrain ?? "")
      || (a.version ?? "").localeCompare(b.version ?? "") || (a.bom ?? "").localeCompare(b.bom ?? "")
      || (a.materialCode ?? "").localeCompare(b.materialCode ?? "") || a.carCode.localeCompare(b.carCode));
  const foundVins = new Set(batchMatches.map((vehicle) => vehicle.vin?.toUpperCase()));
  const missingVins = batchVins.filter((vin) => !foundVins.has(vin));
  const filteredMatches = batchMatches.filter((vehicle) => ordinaryCodes.has(vehicle.carCode));
  const currentSelectedCount = [...selectedCarCodes].filter((code) => ordinaryCodes.has(code)).length;
  const gridVehicles = useMemo(() => {
    const query = (filters.keyword ?? "").toLowerCase();
    const matches = searchResults === null ? null : new Set(searchResults.map((v) => v.carCode));
    return vinPasteScopeVehicles.filter((vehicle) => (matches ? matches.has(vehicle.carCode) : (!filters.country || vehicle.countryCode === filters.country))
      && (!filters.carCode || vehicle.carCode === filters.carCode)
      && (!batchVins.length || Boolean(vehicle.vin && batchVins.includes(vehicle.vin.toUpperCase())))
      && (!query || matchesVehicleText(vehicle, query, statusLabels)))
      .sort((a, b) => compareProductModels(a.brand ?? "", a.modelName ?? "", a.powertrain ?? "", b.brand ?? "", b.modelName ?? "", b.powertrain ?? "")
        || (a.version ?? "").localeCompare(b.version ?? "") || (a.bom ?? "").localeCompare(b.bom ?? "")
        || (a.materialCode ?? "").localeCompare(b.materialCode ?? "") || a.carCode.localeCompare(b.carCode));
  }, [vinPasteScopeVehicles, filters.country, filters.keyword, filters.carCode, batchVins, statusFlow, searchResults]);

  const tableSummary = useMemo(() => {
    const vinMissing = vinPasteScopeVehicles.filter((item) => !item.vin).length;
    const ready = vinPasteScopeVehicles.filter((item) => item.logisticsStatus === "ready_for_pickup").length;
    const allocated = vinPasteScopeVehicles.filter((item) => item.allocationStatus === "allocated").length;
    return { vinMissing, vinAssigned: vinPasteScopeVehicles.length - vinMissing, ready, allocated };
  }, [vinPasteScopeVehicles]);

  useEffect(() => {
    if (!defaultCountry) {
      return;
    }
    setPiBrowseCountry((current) => current || defaultCountry);
  }, [defaultCountry]);

  useEffect(() => {
    if (!statusFlowCountry) {
      setStatusFlow(null);
      return;
    }
    let cancelled = false;
    api.getVehicleAllocationStatusFlow({
      country: statusFlowCountry,
      orderingAccountCode: statusFlowAccount || undefined,
    })
      .then((config) => {
        if (!cancelled) {
          setStatusFlow(config);
        }
      })
      .catch(() => {
        if (!cancelled) {
          setStatusFlow(null);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [statusFlowAccount, statusFlowCountry]);

  useEffect(() => {
    let cancelled = false;
    setSideLoading(true);
    setPiListError(null);
    api.getVehicleAllocationPis({
      country: piBrowseCountry,
      month: piBrowseMonth,
      page: piBrowsePage,
      pageSize: 50,
    })
      .then((res) => {
        if (!cancelled) {
          setPiHeaders(res.items);
          setPiHeaderTotal(res.total);
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          setPiHeaders([]);
          setPiHeaderTotal(0);
          setPiListError(actionableError(err, "Could not load PI list. Check country/month and retry / 无法读取 PI 列表，请核对国家、月份并重试。"));
        }
      })
      .finally(() => {
        if (!cancelled) {
          setSideLoading(false);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [piBrowseCountry, piBrowseMonth, piBrowsePage, refreshKey]);

  useEffect(() => {
    let cancelled = false;
    setPiMonths(null);
    setPiMonthsError(null);
    api.getVehicleAllocationPiMonths(piBrowseYear, piBrowseCountry)
      .then((result) => { if (!cancelled) setPiMonths(result.items); })
      .catch((err: unknown) => {
        if (!cancelled) setPiMonthsError(actionableError(err, "Could not load months. Retry / 无法读取月份，请重试。"));
      });
    return () => { cancelled = true; };
  }, [piBrowseCountry, piBrowseYear, piMonthsRetry, refreshKey]);

  useEffect(() => {
    const piCode = new URLSearchParams(window.location.search).get("pi")?.trim().toUpperCase();
    if (piCode) {
      void selectPi(piCode);
    }
  }, []);

  useEffect(() => {
    if (!linesOpen) return;
    function closeOutside(event: PointerEvent): void {
      if (event.target instanceof Node && !linePanelRef.current?.contains(event.target)) setLinesOpen(false);
    }
    function closeOnEscape(event: KeyboardEvent): void {
      if (event.key === "Escape") setLinesOpen(false);
    }
    document.addEventListener("pointerdown", closeOutside);
    document.addEventListener("keydown", closeOnEscape);
    return () => {
      document.removeEventListener("pointerdown", closeOutside);
      document.removeEventListener("keydown", closeOnEscape);
    };
  }, [linesOpen]);

  function clearScopeEdits(): void {
    gridView.current = { vehicles: [], ordinaryVehicles: [], columns: [] };
    setOrdinaryCodes(new Set());
    setBatchVins([]); setVinBatchText("");
    setSelectedCarCodes(new Set());
    setEditorTargets([]);
    setVinPasteText("");
    setVinPasteMessage("");
    setDeleteConfirmPi(null);
    setImportPreview(null);
    setImportError(null);
    setRemoveVins(false);
    setAllowReplacing(false);
  }

  const authorizationKey = JSON.stringify([user?.username, user?.role, user?.primaryCountry, user?.secondaryCountries, user?.brands]);
  useEffect(() => {
    piRequest.current += 1;
    setWorkspaceCodes([]); setWorkspacePis([]); setInspection(null);
    clearScopeEdits();
    setSelectedPi(null);
    setSelectedLineCode("");
    setPiBrowseCountry(defaultCountry);
    setFilters((current) => ({ ...current, country: defaultCountry, piCode: undefined, piLineCode: undefined, page: 1 }));
  }, [authorizationKey]);

  useEffect(() => { setSearchResults(null); }, [authorizationKey]);

  function showImportError(reason: unknown): void {
    setImportError(actionableError(reason, "Could not complete VIN import. Check the selected PI and BOM/VIN headers, then preview again. / VIN 导入未完成，请核对所选 PI 和 BOM、VIN 表头后重新预览；若仍失败，请联系管理员检查服务日志。"));
  }

  async function previewVinFile(file: File): Promise<void> {
    if (!checkedPiCodes.length || scopeBusy) return;
    setImportBusy(true); setImportPreview(null); setImportError(null);
    try {
      const preview = await api.previewVehicleAllocationImport(file, { ...(joint ? { piCodes: checkedPiCodes } : { piCode: checkedPiCodes[0] }), allowReplacing, includeHidden, ...(removeVins ? { removeVins: true } : {}) });
      setImportPreview(preview.previewRows.some(row => row.sourceSheet)
        ? { ...preview, workbookRows: preview.previewRows } : preview);
    } catch (reason) { showImportError(reason); }
    finally { setImportBusy(false); }
  }

  async function repreviewVinTargets(replacing: boolean, sourceRow?: number, carCode?: string, sheet?: string): Promise<void> {
    setAllowReplacing(replacing);
    if (!checkedPiCodes.length || !importPreview || scopeBusy) return;
    const source = sheet !== undefined && importPreview.workbookRows
      ? importPreview.workbookRows.filter(row => !sheet || row.sourceSheet === sheet)
      : importPreview.previewRows;
    const rows = source.map((row) => ({
      sourceRow: row.sourceRow, material_code: row.materialCode, vin: row.vin,
      ...(row.sourceSheet ? { sourceSheet: row.sourceSheet, sheetRow: row.sheetRow, ...row.logisticsInput } : {}),
      engine_id: row.engineId,
      logistics_no: row.inputLogisticsNo,
      old_vin: row.inputOldVin, car_code: row.sourceRow === sourceRow ? carCode : row.requestedCarCode,
    }));
    setImportBusy(true); setImportError(null); setImportPreview(null);
    try {
      const preview = await api.previewVehicleAllocationParsedRows({ piCodes: checkedPiCodes, allowReplacing: replacing, rows, removeVins: importPreview.removeVins });
      setImportPreview({ ...preview, fileRows: importPreview.fileRows, visibleRows: importPreview.visibleRows,
        includeHidden: importPreview.includeHidden, workbookRows: importPreview.workbookRows,
        selectedSheet: sheet ?? importPreview.selectedSheet });
    } catch (reason) { showImportError(reason); }
    finally { setImportBusy(false); }
  }

  async function applyVinFile(): Promise<void> {
    if (!importPreview || importPreview.status !== "ok" || !importPreview.updatedUnits || scopeBusy || !checkedPiCodes.length) return;
    if ((importPreview.engineUpdatedUnits ?? 0) > 0 && !window.confirm(`Save ${importPreview.engineUpdatedUnits} Engine IDs as previewed? / 确认按旧→新预览保存发动机序号？不改FOB。`)) return;
    if ((importPreview.replacedUnits ?? 0) > 0 && !window.confirm(`Replace ${importPreview.replacedUnits} existing VINs as previewed? / 确认按预览替换 ${importPreview.replacedUnits} 个已录 VIN？`)) return;
    if (importPreview.removeVins && !window.confirm(`Clear ${importPreview.removedUnits} VINs only? Vehicles, quantities, prices and logistics remain. / 仅清除 ${importPreview.removedUnits} 个 VIN？车辆位、数量、价格及物流保持不变。`)) return;
    setImportBusy(true); setImportError(null);
    try {
      const result = await api.applyVehicleAllocationImport(importPreview.importId);
      setImportPreview(null);
      setNotice(importPreview.removeVins ? `VIN cleared: ${result.removedUnits} / 已清 VIN ${result.removedUnits}，车辆位保留`
        : importPreview.workbookRows ? `Vehicles updated: ${result.updatedUnits}; unchanged: ${result.skippedUnits ?? 0}`
        : `VIN saved: ${result.updatedUnits}; already imported: ${result.skippedUnits ?? 0} / VIN 已保存 ${result.updatedUnits}，已录跳过 ${result.skippedUnits ?? 0}`);
      setRefreshKey((value) => value + 1);
      try {
        if (joint) await readWorkspace(checkedPiCodes);
        else setSelectedPi(await api.getVehicleAllocationPi(checkedPiCodes[0]));
      } catch {
        setError("VINs were saved, but the PI view could not refresh. Select this PI again; do not re-apply. / VIN 已保存，但 PI 页面刷新失败。请重新选择此 PI，无须重复应用。");
      }
    } catch (reason) {
      setImportPreview(null); showImportError(reason);
    } finally { setImportBusy(false); }
  }

  async function previewSelectedVinRemoval(): Promise<void> {
    if (!selectedPi || scopeBusy) return;
    const rows = selectedPi.vehicles.filter((v) => selectedCarCodes.has(v.carCode) && v.vin).map((v, index) => ({
      sourceRow: index + 1, material_code: v.materialCode, car_code: v.carCode, vin: v.vin,
    }));
    if (!rows.length) { setImportError("Select vehicles with VINs first / 请先勾选有 VIN 的车辆"); return; }
    setRemoveVins(true); setImportBusy(true); setImportError(null); setImportPreview(null);
    try {
      setImportPreview(await api.previewVehicleAllocationParsedRows({ piCode: selectedPi.header.piCode, removeVins: true, rows }));
    } catch (reason) { showImportError(reason); }
    finally { setImportBusy(false); }
  }

  function setPiVehicleScope(detail: PiOrderDetail, lineCode: string | null): void {
    setWorkspaceCodes([]); setWorkspacePis([]); setInspection(null);
    setSelectedPi(detail);
    setSelectedLineCode(lineCode);
    setFilters((current) => ({
      ...current,
      country: "",
      piCode: detail.header.piCode,
      piLineCode: lineCode ?? undefined,
      carCode: undefined,
      keyword: undefined,
      vin: undefined,
      page: 1,
    }));
    clearScopeEdits();
    setLinesOpen(false);
  }

  function openPiTool(tab: PiToolTab): void {
    if (tab === "status" && !scopeBusy) setEditorTargets(vinPasteScopeVehicles.filter((vehicle) => selectedCarCodes.has(vehicle.carCode)));
    setActiveToolTab(tab);
    setToolDrawerOpen(true);
  }

  async function applyVinPaste(vins: string[]): Promise<void> {
    if (scopeBusy) return;
    if (!selectedPi) {
      setError("先选择 PI");
      return;
    }
    if (vins.length === 0) {
      return;
    }
    setVinPasteApplying(true);
    setVinPasteMessage("");
    setError(null);
    setNotice(null);
    try {
      const result = await api.bulkUpdateVehicleAllocationVehicles({
        piCode: selectedPi.header.piCode,
        piLineCode: selectedLineCode ?? undefined,
        carCodes: vinPasteScopeVehicles.map((vehicle) => vehicle.carCode),
        rowVersions: Object.fromEntries(vinPasteScopeVehicles.map((vehicle) => [vehicle.carCode, vehicle.rowVersion])),
        vinList: vins,
      });
      const detail = await api.getVehicleAllocationPi(selectedPi.header.piCode);
      setSelectedPi(detail);
      setEditorTargets([]);
      setRefreshKey((key) => key + 1);
      setVinPasteText("");
      const message = `Assigned ${result.vinAssigned}/${result.matchedUnits} VINs`;
      setVinPasteMessage(message);
      setNotice(message);
    } catch (err: unknown) {
      setError(actionableError(err, "Could not complete VIN paste. Re-read the PI before retrying / VIN 粘贴未完成，请先重新读取 PI 核对已有 VIN，再重试。"));
    } finally {
      setVinPasteApplying(false);
    }
  }

  function runSearch(keyword: string, vins: string[] | null): void {
    setEditorTargets([]); setBatchVins(vins ?? []); setVinBatchText(vins ? keyword : "");
    setFilters((current) => ({ ...current, keyword: vins ? undefined : keyword, page: 1 }));
  }

  function beginPiRead(retainPi = false): number {
    const request = ++piRequest.current;
    clearScopeEdits();
    if (!retainPi) { setSelectedPi(null); setSelectedLineCode(null); }
    setPiLoading(true);
    return request;
  }

  async function selectPi(piCode: string): Promise<void> {
    if (mutationBusy) return;
    setError(null);
    setNotice(null);
    const request = beginPiRead(selectedPi?.header.piCode === piCode);
    try {
      const detail = await api.getVehicleAllocationPi(piCode);
      if (request === piRequest.current) setPiVehicleScope(detail, null);
    } catch (err: unknown) {
      if (request === piRequest.current) {
        setSelectedPi(null);
        setError(actionableError(err, "Could not load this PI. Retry from the PI list / 无法读取此 PI，请从 PI 列表重新选择；仍失败请联系管理员。"));
      }
    } finally { if (request === piRequest.current) setPiLoading(false); }
  }

  async function readWorkspace(codes: string[], addCars?: string[], matches?: (vehicle: PiVehicleUnit) => boolean, replace = false): Promise<void> {
    if (mutationBusy) return;
    const request = ++piRequest.current;
    if (addCars === undefined) {
      setWorkspaceCodes(codes); setWorkspacePis([]); setSelectedPi(null); setSelectedLineCode(null);
      setImportPreview(null); setEditorTargets([]); setInspection(null); setLinesOpen(false);
      setFilters((current) => ({ ...current, country: "", piCode: undefined, piLineCode: undefined }));
    }
    setPiLoading(Boolean(codes.length)); setError(null);
    if (!codes.length) { clearSelection(); return; }
    try {
      const details = await Promise.all(codes.map((code) => api.getVehicleAllocationPi(code)));
      if (request !== piRequest.current) return;
      const eligible = new Set(details.flatMap((pi) => pi.vehicles.filter((v) => !matches || matches(v)).map((v) => v.carCode)));
      if (addCars?.some((code) => !eligible.has(code))) throw new Error("Search matches changed; search again / 匹配车辆或权限已变化，请重新搜索");
      setWorkspaceCodes(codes); setSelectedPi(details.length === 1 ? details[0] : null); setSelectedLineCode(null);
      setImportPreview(null); setEditorTargets([]); setInspection(null); setLinesOpen(false);
      setFilters((current) => ({ ...current, piCode: undefined, piLineCode: undefined }));
      setWorkspacePis(details);
      const authorized = new Set(details.flatMap((pi) => pi.vehicles.map((v) => v.carCode)));
      setSelectedCarCodes((previous) => new Set([...(replace ? [] : previous), ...(addCars ?? [])].filter((code) => authorized.has(code))));
    } catch (reason: unknown) {
      if (request === piRequest.current) {
        if (addCars !== undefined) throw reason;
        clearSelection();
        setError(actionableError(reason, "Could not read all selected PIs; no partial result. Re-read / 联合范围读取失败，未显示部分结果，请重读或取消失效PI。"));
      }
    } finally { if (request === piRequest.current) setPiLoading(false); }
  }

  async function searchCocLibrary(): Promise<void> {
    if (!selectedPi || cocBusy) return;
    const request = cocRequest.current;
    const piCode = selectedPi.header.piCode;
    setCocBusy(true); setCocError(""); setCocDownloadConfirm(null);
    try {
      const result = await api.piCocLookup(piCode);
      if (request === cocRequest.current) {
        setCocLookup({ piCode, result });
        setVisibleColumnKeys((old) => new Set([...old, "cocPdf"]));
      }
    } catch (reason) {
      if (request === cocRequest.current) setCocError(actionableError(reason, "Could not search COC library. Retry, or ask admin to check library configuration / 查库未完成，请重试或联系管理员检查在线库配置。"));
    } finally { setCocBusy(false); }
  }

  async function downloadCocs(codes: string[], confirmed = false): Promise<void> {
    if (!selectedPi || cocBusy || scopeBusy || !codes.length || !cocResult) return;
    const request = cocRequest.current;
    const piCode = selectedPi.header.piCode;
    const statuses = new Map(cocResult.items.map((item) => [item.carCode, item.status]));
    const available = codes.filter((code) => statuses.get(code) === "available");
    setCocError("");
    if (!available.length) {
      setCocError("No selected vehicles have a PDF. Search the library or record missing VINs first / 勾选车辆均无可下载 PDF，请重新查库或先补录 VIN。");
      return;
    }
    if (!confirmed && available.length !== codes.length) {
      const awaiting = codes.filter((code) => statuses.get(code) === "awaiting_vin").length;
      setCocDownloadConfirm({ piCode, request, codes: available, awaiting, missing: codes.length - available.length - awaiting });
      return;
    }
    setCocDownloadConfirm(null);
    setCocBusy(true); setCocError("");
    try {
      const confirmedVins: Record<string, string> = {};
      for (const item of cocResult.items) {
        if (available.includes(item.carCode) && item.vin) confirmedVins[item.carCode] = item.vin;
      }
      const blob = await api.piCocDownload(piCode, available, confirmedVins);
      if (request === cocRequest.current) buildDownload(blob, `${piCode}-COC.zip`);
    }
    catch (reason) { if (request === cocRequest.current) setCocError(actionableError(reason, "Could not download; search library again and select available rows / 下载未完成，请重新查库并勾选有 PDF 的车辆。")); }
    finally { setCocBusy(false); }
  }

  function selectLineScope(lineCode: string | null): void {
    if (!selectedPi) {
      return;
    }
    clearScopeEdits();
    setSelectedLineCode(lineCode);
    setFilters((current) => ({
      ...current,
      piCode: selectedPi.header.piCode,
      piLineCode: lineCode ?? undefined,
      carCode: undefined,
      keyword: undefined,
      vin: undefined,
      page: 1,
    }));
  }

  function clearSelection(): void { setSelectedCarCodes(new Set()); setEditorTargets([]); }
  function changeSelection(codes: Set<string>): void {
    const related = [...new Set(vinPasteScopeVehicles.filter((v) => codes.has(v.carCode)).map((v) => v.piCode))];
    if (related.some((code) => !checkedPiCodes.includes(code))) {
      void readWorkspace([...new Set([...checkedPiCodes, ...related])], [...codes], undefined, true).catch((reason: unknown) => setError(actionableError(reason, "勾选失败，请重新搜索")));
    } else { setSelectedCarCodes(codes); setEditorTargets([]); }
  }

  function changeGridView(view: VehicleGridView): void {
    gridView.current = view;
    const codes = new Set(view.ordinaryVehicles.map((vehicle) => vehicle.carCode));
    if (ordinaryCodes.size !== codes.size || [...ordinaryCodes].some((code) => !codes.has(code))) setOrdinaryCodes(codes);
  }

  function selectVehicle(vehicle: PiVehicleUnit): void {
    if (scopeBusy) return;
    setEditorTargets([vehicle]);
    setActiveToolTab("status");
    setToolDrawerOpen(true);
  }

  async function saveEditor(fields: UpdateVehiclePayload): Promise<void> {
    if (!canEdit || (!selectedPi && !joint) || !editorTargets.length || scopeBusy) return;
    setBulkSaving(true); setError(null);
    try {
      if (editorTargets.length === 1 && !joint) {
        const vehicle = editorTargets[0];
        await api.updateVehicleAllocationVehicle(vehicle.carCode, { ...fields, rowVersion: vehicle.rowVersion });
      } else {
        await api.bulkUpdateVehicleAllocationVehicles({
          piCode: selectedPi?.header.piCode,
          carCodes: editorTargets.map((vehicle) => vehicle.carCode),
          rowVersions: Object.fromEntries(editorTargets.map((vehicle) => [vehicle.carCode, vehicle.rowVersion])),
          fields,
        });
      }
      setNotice(`Updated ${editorTargets.length} vehicles / 车辆已更新`);
      setEditorTargets([]); clearSelection();
      try { if (joint) await readWorkspace(workspaceCodes); else if (selectedPi) setSelectedPi(await api.getVehicleAllocationPi(selectedPi.header.piCode)); }
      catch { setError("Saved, but refresh failed. Re-read this PI; do not save again / 已保存，但刷新失败，请重新读取 PI，无须重复保存。"); }
    } catch (reason) {
      setError(actionableError(reason, "Not saved. Re-read the PI before retrying / 未保存，请重新读取 PI 后再试。"));
      throw reason;
    } finally { setBulkSaving(false); }
  }

  async function handleDeletePi(piCode: string): Promise<void> {
    if (scopeBusy) return;
    setSaving(true);
    setError(null);
    try {
      await api.deleteVehicleAllocationPi(piCode);
      setDeleteConfirmPi(null);
      setSelectedPi(null);
      setSelectedLineCode(null);
      clearScopeEdits();
      setFilters({ country: defaultCountry, page: 1, pageSize });
      setRefreshKey((key) => key + 1);
      setNotice("PI deleted; monthly demand is retained and the allocation is released. / PI 已删除，月需求保留，占用已释放，可回选品重新创建。");
    } catch { setError("PI could not be deleted. Select it again and retry / PI 删除未完成，请重新选择并重试。"); }
    finally { setSaving(false); }
  }

  function searchVinBatch(): void {
    const parsed = parseVehicleSearch(vinBatchText);
    const vins = parsed.vins ?? [];
    if ((vinBatchText.trim() && !parsed.vins) || parsed.error || parsed.invalid.length) {
      setError("Use up to 1,000 complete 17-character VINs / 请使用最多 1,000 个完整的 17 位 VIN。"); return;
    }
    setError(null); setEditorTargets([]); setBatchVins(vins);
    setFilters({ country: filters.country, piCode: selectedPi?.header.piCode, piLineCode: selectedLineCode ?? undefined, page: 1, pageSize });
  }

  async function exportCurrentView(selectedOnly = false, pivot?: VehiclePivotConfig, source?: PiVehicleUnit[]): Promise<void> {
    if (scopeBusy || exporting || (joint && workspacePis.length !== workspaceCodes.length)) return;
    setExporting(true);
    setError(null);
    try {
      const view = gridView.current;
      const vehicles = source ?? (selectedOnly ? vinPasteScopeVehicles.filter((v) => selectedCarCodes.has(v.carCode)) : view.vehicles);
      if (!vehicles.length || !view.columns.length) { setError("Nothing visible to export / 当前无可导出内容"); return; }
      const pis = [...new Set(vehicles.map((v) => v.piCode))];
      const blob = await api.exportVehicleAllocation({ country: selectedOnly || pivot || searchResults !== null ? undefined : filters.country,
        piCodes: pis.length > 1 ? pis : undefined, piCode: pis.length === 1 ? pis[0] : undefined,
        piLineCode: searchResults === null ? selectedLineCode ?? undefined : undefined, columns: view.columns, carCodes: vehicles.map((vehicle) => vehicle.carCode), pivot });
      const country = filters.country || "ALL";
      buildDownload(blob, `Vehicle_${pivot ? "Pivot" : selectedOnly ? "Selected" : "Allocation"}_${country}_${new Date().toISOString().slice(0, 10)}.xlsx`);
    } catch (err: unknown) {
      setError(actionableError(err, "Export failed. Check view filters and retry / 导出未完成，请核对查看筛选后重试。"));
    } finally {
      setExporting(false);
    }
  }

  return (
    <div className="vehicle-allocation-page" ref={pageRef}>
      {importBusy && <TaskFilm clip="flyby" label="Processing vehicle data…" />}
      {exporting && <TaskFilm clip="afterhours" label="Exporting Excel…" />}
      {cocBusy && <TaskFilm clip="afterhours" label="Preparing COC documents…" />}
      <OrderingBrandNotice user={user} />
      <div className="va-header">
        <div>
          <div className="va-kicker">Order Genius</div>
          <h1>Vehicle Allocation</h1>
        </div>
        <div className="va-view-switch" role="group" aria-label="Vehicle view">
          <button type="button" aria-pressed={analysisView === "details"} onClick={() => setAnalysisView("details")}>Table</button>
          <button type="button" aria-pressed={analysisView === "overview"} onClick={() => setAnalysisView("overview")}>Overview</button>
        </div>
        <VehicleAllocationSearch key={authorizationKey} busy={scopeBusy}
          selectedCount={selectedCarCodes.size} onPreview={(rows) => {
            if (rows !== null && batchVins.length) { setBatchVins([]); setVinBatchText(""); }
            setSearchResults(rows); setEditorTargets([]); setInspection(null);
          }}
          onApply={runSearch}
          onAdd={(pis, cars, query, vins, replace) => {
            const identifiers = new Set(query.toUpperCase().split(/[\s,;，；]+/));
            return readWorkspace([...new Set([...checkedPiCodes, ...pis])], cars,
              (v) => vins === null || Boolean(v.vin && identifiers.has(v.vin.toUpperCase()) || v.logisticsNo && identifiers.has(v.logisticsNo.toUpperCase())), replace);
          }} />
      </div>

      {(error || notice) && (
        <div className={`va-message ${error ? "is-error" : "is-notice"}`}>
          {error || notice}
          {error ? <div className="va-button-row">
            <button type="button" disabled={scopeBusy} onClick={() => {
              setRefreshKey((key) => key + 1);
              if (workspaceCodes.length) void readWorkspace(workspaceCodes); else if (selectedPi) void selectPi(selectedPi.header.piCode);
            }}>Re-read PI / 重新读取 PI</button>
            <a href="/product/order-genius">Check selection / 核对选品</a>
          </div> : null}
        </div>
      )}
      {cocError ? <div className="va-message is-error" role="alert">{cocError}
        <div className="va-button-row"><button type="button" disabled={cocBusy || scopeBusy} onClick={() => void searchCocLibrary()}>Retry / 重试</button>
          {isAdmin || user?.role === "editor" ? <a href="/product/coc-match">Open COC workbench / 打开 COC 工作台</a> : null}
        </div></div> : null}
      {cocDownloadConfirm ? <div className="va-message is-notice" role="alert">
        Download {cocDownloadConfirm.codes.length} available PDFs only? Missing PDF {cocDownloadConfirm.missing} · Awaiting VIN {cocDownloadConfirm.awaiting} / 仅下载 {cocDownloadConfirm.codes.length} 份可用 PDF？缺 PDF {cocDownloadConfirm.missing} · 待录 VIN {cocDownloadConfirm.awaiting}。不会把不完整下载标成整批。
        <div className="va-button-row"><button type="button" disabled={cocBusy || scopeBusy} onClick={() => {
          if (cocDownloadConfirm.request === cocRequest.current && cocDownloadConfirm.piCode === selectedPi?.header.piCode) void downloadCocs(cocDownloadConfirm.codes, true);
        }}>Confirm available only / 确认仅下载可用</button><button type="button" onClick={() => setCocDownloadConfirm(null)}>Cancel / 取消</button></div>
      </div> : null}

      <DeckFloatingDrawer
        open={toolDrawerOpen}
        onOpenChange={setToolDrawerOpen}
        triggerPrimary="Status"
        triggerSecondaryOpen="Close / 收起"
        triggerSecondaryClosed={checkedPiCodes.length ? `${workspaceVehicles.length} vehicles` : "Open / 展开"}
        eyebrow="Order Genius"
        ariaLabel="Vehicle status and settings"
        closeLabel="Close"
        className="vehicle-allocation-tool-drawer"
        panelClassName="vehicle-allocation-tool-panel"
        title={activeToolTab === "status" && editorTargets.length ? editorTargets.length === 1 ? editorTargets[0].carCode : `Update ${editorTargets.length} selected vehicles` : "Status & settings / 状态与设置"}
        footer={activeToolTab === "status" ? <LoadingActionButton type="submit" form="vehicle-edit-form" loading={bulkSaving} disabled={!canEdit || scopeBusy || !editorTargets.length}>Save changes / 保存修改</LoadingActionButton> : undefined}
      >
        <DeckControlTabs
          tabs={PI_TOOL_TABS}
          activeKey={activeToolTab}
          onChange={openPiTool}
          ariaLabel="Vehicle status and settings"
        />
        <div className="va-tool-tab-body" ref={toolBodyRef}>
          {activeToolTab === "import" ? (
            <>
              {canEdit && <VehicleOrderBackfill key={authorizationKey} countries={countryCommandOptions.map(option => option.value)}
                busy={scopeBusy} onBusy={setImportBusy} onApplied={result => {
                  setRefreshKey(key => key + 1);
                  setToolDrawerOpen(false);
                  setNotice(`Restored ${result.createdUnits} new PI units · ${result.updatedUnits} VINs filled · ${result.skippedUnits ?? 0} already recorded`);
                  if (result.piCodes?.length) void readWorkspace(result.piCodes);
                }} />}
              <section className="va-tool-card">
                <strong>COC online library / 共享在线库</strong>
                <p>Search whole PI by VIN; no changes to VINs or orders / 按 VIN 查整批 PI，不修改 VIN 或订单。</p>
                <button type="button" disabled={!selectedPi || cocBusy || scopeBusy} onClick={() => void searchCocLibrary()}>{cocBusy ? "Working / 处理中…" : "Search library / 在库里查找"}</button>
                <button type="button" disabled={!cocResult || cocBusy || !selectedCarCodes.size} onClick={() => void downloadCocs([...selectedCarCodes])}>Download selected COCs / 下载勾选 COC</button>
                {cocResult ? <>
                  <p role="status">COC PDF {cocResult.available}/{cocResult.total} · Awaiting VIN / 待录 VIN {cocResult.awaitingVin} · Missing PDF / 缺 PDF {cocResult.missing}</p>
                  <label>COC results / 查库结果 <select value={cocFilter} onChange={(event) => { const value = event.target.value; if (value === "all" || value === "available" || value === "missing" || value === "awaiting_vin") setCocFilter(value); }}>
                    <option value="all">All / 全部</option><option value="available">PDF available / 有 PDF</option><option value="missing">Missing PDF / 缺 PDF</option><option value="awaiting_vin">Awaiting VIN / 待录 VIN</option>
                  </select></label>
                  <div style={{ maxHeight: 220, overflow: "auto" }}>
                    {cocResult.items.filter((item) => cocFilter === "all" || item.status === cocFilter).map((item) => <div key={item.carCode}>
                      <button type="button" onClick={() => { setEditorTargets([]); setFilters({ country: filters.country, piCode: selectedPi?.header.piCode, carCode: item.carCode, page: 1, pageSize }); setToolDrawerOpen(false); }}>{item.carCode}</button> · {item.vin || "Awaiting VIN / 待录 VIN"} · {item.status === "available" ? "PDF available / 有 PDF" : item.status === "missing" ? "Missing PDF / 缺 PDF" : "—"}
                    </div>)}
                  </div>
                </> : null}
              </section>
              <section className="va-tool-card">
                <strong>BOM + VIN file import / 物料号与 VIN 文件导入</strong>
                <p>{checkedPiCodes.length ? `${checkedPiCodes.length} PIs / 匹配所选授权PI，不受明细或页码限制；跨PI有歧义须指定CarCode。` : "Select PIs first / 请先选择目标PI范围"}</p>
                <p>BOM / Material Code / 物料号 + VIN; use complete material codes, not groups. / 物料号列填完整颜色物料号，不用“物料号组”；纠错可加 Car Code 或 Old VIN。</p>
                <p>Optional: Engine ID / 发动机序号、Logistics No / 物流号。Logistics plans: Overview + one sheet per voyage. / 可直接上传汇总和分船明细，NO 序号不作物流号。</p>
                <label className="va-check"><input type="checkbox" checked={includeHidden} disabled={scopeBusy}
                  onChange={(event) => { setIncludeHidden(event.target.checked); setImportPreview(null); }} />Include hidden rows / 包含隐藏行（默认仅可见行；切换后重传）</label>
                <label className="va-check"><input type="checkbox" checked={removeVins} disabled={scopeBusy || joint}
                  onChange={(event) => { setRemoveVins(event.target.checked); setImportPreview(null); }} />Remove these VINs from file / 按原文件清 VIN（先预览）</label>
                <button type="button" disabled={scopeBusy || !selectedCarCodes.size || joint} onClick={() => void previewSelectedVinRemoval()}>Clear selected VINs / 清勾选 VIN（先预览，单PI）</button>
                {!removeVins ? <label className="va-check"><input type="checkbox" checked={allowReplacing} disabled={scopeBusy}
                  onChange={(event) => void repreviewVinTargets(event.target.checked)} />Allow replacing existing VINs / 允许替换已录 VIN</label> : null}
                <input ref={importInputRef} type="file" accept=".xlsx" hidden aria-label="BOM and VIN XLSX"
                  onChange={(event) => { const file = event.target.files?.[0]; event.target.value = ""; if (file) void previewVinFile(file); }} />
                {importError ? <div role="alert" className="va-import-error">{importError}<br />
                  <button type="button" onClick={() => importInputRef.current?.click()} disabled={scopeBusy}>Re-upload / 重新上传</button>
                  <a href="/product/order-genius">Check order selection / 核对选品订单</a>
                </div> : null}
                {voyageSheets.length > 1 && <label>Voyage / 船次
                  <select disabled={scopeBusy} value={importPreview?.selectedSheet ?? ""}
                    onChange={event => void repreviewVinTargets(allowReplacing, undefined, undefined, event.target.value)}>
                    <option value="">All voyages / 全部船次</option>
                    {voyageSheets.map(sheet => <option key={sheet} value={sheet}>{sheet}</option>)}
                  </select>
                </label>}
                {[...voyageActions].map(([sheet, counts]) => <small key={sheet}>
                  <strong>{sheet}</strong> · {[...counts].map(([action, count]) => action + ": " + count).join(" · ")}
                </small>)}
                <VehicleImportDigestPanel preview={importPreview} busy={scopeBusy}
                  importedMatchCount={importedMatchCodes.size} onSelectImported={() => {
                    changeSelection(importedMatchCodes);
                    setNotice(`${importedMatchCodes.size} imported vehicles selected; VINs and filters unchanged / 已勾选已录车辆，不修改 VIN 或筛选；可用“只看勾选”查看。`);
                  }}
                  onPickFile={() => { if (checkedPiCodes.length) importInputRef.current?.click(); else setImportError("Select PIs before uploading / 请先选择目标PI范围再上传"); }}
                  onApply={applyVinFile} onClear={() => { setImportPreview(null); setImportError(null); }}
                  onTargetChange={(row, car) => void repreviewVinTargets(allowReplacing, row, car)} />
              </section>
              <details>
                <summary>VIN paste · auxiliary / 辅助粘贴</summary>
                <VinPasteDigestPanel
                  scopeLabel={activeScopeLabel}
                  vehicles={vinPasteScopeVehicles}
                  pasteText={vinPasteText}
                  applying={scopeBusy}
                  applyMessage={vinPasteMessage}
                  onPasteTextChange={setVinPasteText}
                  onApply={(vins) => void applyVinPaste(vins)}
                />
              </details>
            </>
          ) : null}
          {activeToolTab === "status" ? <>
            <details className="va-status-details"><summary>Status details / 状态详情</summary>
              <VehicleStatusBoard scopeLabel={activeScopeLabel} vehicles={vinPasteScopeVehicles} statusFlow={statusFlow} />
            </details>
            {error ? <p role="alert">{error}<button type="button" disabled={scopeBusy} onClick={() => selectedPi && void selectPi(selectedPi.header.piCode)}>Re-read PI</button></p> : null}
            {editorTargets.length ? <VehicleAllocationEditor key={editorTargets.map((vehicle) => vehicle.carCode).join("|")} vehicles={editorTargets} crossPi={joint} readOnly={!canEdit} busy={scopeBusy} allocationOptions={allocationStatusOptions} logisticsOptions={logisticsStatusOptions} onSave={saveEditor} /> : <p>Select vehicle rows, then choose Update selected status. / 请明确勾选车辆后更新；不会自动修改整批 PI。</p>}
          </> : null}
          {activeToolTab === "view" ? (
            <>
              <VehicleColumnSettings columns={customColumns} visible={visibleColumnKeys}
                countries={canEdit ? countryCommandOptions.map(option => option.value) : []}
                targets={canEdit ? vinPasteScopeVehicles.filter((v) => selectedCarCodes.has(v.carCode)) : []} busy={scopeBusy} error={columnsError}
                onRetry={() => setColumnsRetry((n) => n + 1)} onVisible={saveVisibleColumns}
                onCreate={async (label) => { const column = await api.createVehicleCustomColumn(label); setCustomColumns((previous) => [...previous, column]); saveVisibleColumns(new Set<VehicleColumnKey>([...visibleColumnKeys, `custom:${column.id}`])); }}
                onDelete={async (id) => { await api.deleteVehicleCustomColumn(id); setCustomColumns((previous) => previous.filter((c) => c.id !== id)); const next = new Set(visibleColumnKeys); next.delete(`custom:${id}`); saveVisibleColumns(next); }}
                onSave={async (id, value, targets) => {
                  await api.updateVehicleCustomValues({ carCodes: targets.map((v) => v.carCode), rowVersions: Object.fromEntries(targets.map((v) => [v.carCode, v.rowVersion])), fields: { customValues: { [id]: value || null } } });
                  await readWorkspace([...new Set([...checkedPiCodes, ...targets.map((v) => v.piCode)])], [...selectedCarCodes]);
                }} />
              <p>Drag headers to move columns; drag header edges to resize. Filter and sort from each header. / 拖动表头移列，拖动边界调宽，在表头筛选及排序。</p>
              <section className="va-tool-card">
                <label htmlFor="vin-batch-search">VIN batch search / VIN 批量搜索</label>
                <textarea id="vin-batch-search" value={vinBatchText} onChange={(event) => setVinBatchText(event.target.value)} placeholder="One complete VIN per line / 每行一个完整 VIN" />
                <label>Selection scope / 勾选范围<select aria-label="VIN selection scope" value={vinSelectionScope} disabled={scopeBusy} onChange={(event) => setVinSelectionScope(event.target.value === "filtered" ? "filtered" : "global")}>
                  <option value="global">Global matches / 全局匹配</option><option value="filtered">Filtered matches / 当前筛选匹配</option>
                </select></label>
                <div className="va-button-row">
                  <button type="button" disabled={!checkedPiCodes.length || scopeBusy} onClick={searchVinBatch}>Search VIN batch / 搜索 VIN</button>
                  <button type="button" disabled={!(vinSelectionScope === "global" ? batchMatches : filteredMatches).length || scopeBusy} onClick={() => {
                    const eligible = vinSelectionScope === "global" ? batchMatches : filteredMatches;
                    changeSelection(new Set(eligible.map((vehicle) => vehicle.carCode)));
                    setNotice(`${batchMatches.length} global matches · ${filteredMatches.length} filtered matches · ${eligible.length} selected / 全局匹配、当前筛选匹配、已选`);
                  }}>Select matches / 勾选匹配</button>
                  <button type="button" className="btn-secondary" onClick={() => { setBatchVins([]); setVinBatchText(""); setEditorTargets([]); }}>Clear batch search / 清除批量搜索</button>
                </div>
                {batchVins.length ? <p role="status">{batchMatches.length} global matches / 全局匹配 · {filteredMatches.length} filtered matches / 当前匹配 · {missingVins.length} not found in this PI/line / 本范围未找到{missingVins.length ? `: ${missingVins.join(", ")}` : ""}</p> : null}
                <p>Current filtered selected / 当前筛选已选 {currentSelectedCount}/{ordinaryCodes.size} · Global selected / 全局已选 {selectedCarCodes.size}/{vinPasteScopeVehicles.length} · Outside current filters / 筛选外已选 {selectedCarCodes.size - currentSelectedCount}</p>
              </section>

              <button type="button" className="btn-secondary" onClick={() => {
                setEditorTargets([]); setBatchVins([]); setVinBatchText("");
                setFilters((current) => ({ country: current.country, piCode: current.piCode }));
                saveVisibleColumns(new Set(DEFAULT_COLUMNS)); setGridResetKey((value) => value + 1);
              }}>Reset columns & filters / 重置列与筛选</button>
              <LoadingActionButton disabled={(!checkedPiCodes.length && !searchResults?.length) || scopeBusy} loading={exporting} loadingLabel="Exporting..." onClick={() => void exportCurrentView()} variant="secondary">Export current view / 导出所见</LoadingActionButton>
              <button type="button" onClick={() => { setAnalysisView("pivot"); setToolDrawerOpen(false); }}>Open pivot / 打开透视</button>
            </>
          ) : null}
        </div>
      </DeckFloatingDrawer>


      <div className={sidebarOpen ? "va-layout" : "va-layout is-compact"}>
        <aside className="va-side" id="pi-browser" hidden={!sidebarOpen}>
          <section className="va-panel va-browse-panel">
            <div className="va-panel-head">
              <h2>PI</h2>
              <span>{sideLoading ? "Loading" : `${piHeaderTotal}`}</span>
            </div>
            <div className="va-form" aria-label="Browse existing PI batches">
              <div className="va-form-row">
                <label>Browse Country</label>
                <CommandSelect
                  value={normalizeCountryCode(piBrowseCountry)}
                  options={countryCommandOptions}
                  placeholder="All accessible"
                  searchPlaceholder="Search country..."
                  onChange={(value) => {
                    setPiBrowseCountry(value);
                    setPiBrowsePage(1);
                  }}
                />
              </div>
              <div className="va-form-row">
                <label>Browse Month</label>
                <details className="va-month-browser" open>
                  <summary>{piBrowseMonth || "All months"}</summary>
                  <div className="va-month-controls">
                    <input type="number" aria-label="Browse Year" min={1} max={9999} value={piBrowseYear}
                      onChange={(event) => {
                        const year = Number(event.target.value);
                        if (Number.isInteger(year) && year >= 1 && year <= 9999) setPiBrowseYear(year);
                      }} />
                    <button type="button" className="btn btn-sm btn-ghost" aria-pressed={!piBrowseMonth}
                      onClick={() => { setPiBrowseMonth(""); setPiBrowsePage(1); }}>All months</button>
                  </div>
                  {piMonthsError ? (
                    <div className="alert alert-error" role="alert">{piMonthsError}
                      <button type="button" className="btn btn-sm btn-ghost"
                        onClick={() => setPiMonthsRetry((value) => value + 1)}>Retry months</button>
                    </div>
                  ) : piMonths === null ? <LoadingSurface mode="inline" label="Loading months…" /> : null}
                  <div className="va-month-grid">
                    {MONTH_NAMES.map((name, index) => {
                      const month = `${String(piBrowseYear).padStart(4, "0")}-${String(index + 1).padStart(2, "0")}`;
                      const counts = piMonths?.find((item) => item.month === month);
                      const piCount = counts?.piCount ?? 0;
                      return <button key={month} type="button" disabled={piMonths === null}
                        className={piCount ? "has-pis" : "is-empty"} aria-pressed={piBrowseMonth === month}
                        aria-label={`${name} ${piBrowseYear}`}
                        title={piMonths === null ? "Counts unavailable" : `${piCount} PIs · ${counts?.vehicleCount ?? 0} vehicles`}
                        onClick={() => { setPiBrowseMonth(month); setPiBrowsePage(1); }}>
                        {name}{piCount > 0 ? <small>{piCount}</small> : null}
                      </button>;
                    })}
                  </div>
                  <small>PI order month · vehicle counts in browse country</small>
                </details>
              </div>
              {piListError ? (
                <div className="alert alert-error">
                  {piListError}
                  <button type="button" className="btn btn-sm btn-ghost" onClick={() => setRefreshKey((key) => key + 1)}>
                    Retry
                  </button>
                </div>
              ) : null}
            </div>
            <a className="va-selection-link" href="/product/order-genius">Create PI in Order Genius</a>
            <label><input type="checkbox" checked={onlySelectedPis} onChange={(event) => setOnlySelectedPis(event.target.checked)} /> Selected PIs only / 只看已选PI</label>
            <div className="va-pi-list">
              {(onlySelectedPis ? [...new Map([...(selectedPi ? [selectedPi.header] : []), ...workspacePis.map((pi) => pi.header)].map((pi) => [pi.piCode, pi])).values()] : piHeaders).map((pi) => (
                <div key={pi.piCode} className="va-pi-choice">
                <input type="checkbox" aria-label={`Include ${pi.piCode}`} checked={checkedPiCodes.includes(pi.piCode)} disabled={scopeBusy}
                  onChange={(event) => void readWorkspace(event.target.checked ? [...checkedPiCodes, pi.piCode] : checkedPiCodes.filter((code) => code !== pi.piCode))} />
                <button
                  type="button"
                  key={pi.piCode}
                  disabled={mutationBusy}
                  className={selectedPi?.header.piCode === pi.piCode ? "is-active" : ""}
                  onClick={() => void selectPi(pi.piCode)}
                  title={`Account ${display(pi.orderingAccountCode)} · Markets ${marketCountriesText(pi)}`}
                >
                  <span>{pi.piCode}</span>
                  <small>{display(pi.officialPiNo)} · {display(pi.orderingAccountCode)} · {marketCountriesText(pi)} · {statusText(pi.status)}</small>
                </button>
                </div>
              ))}
            </div>
            {piHeaderTotal > 50 ? (
              <div className="va-button-row" aria-label="PI list pagination">
                <button
                  type="button"
                  className="btn btn-sm btn-ghost"
                  disabled={piBrowsePage <= 1 || sideLoading}
                  onClick={() => setPiBrowsePage((pageNumber) => Math.max(1, pageNumber - 1))}
                >
                  Previous
                </button>
                <span>{piBrowsePage} / {Math.max(1, Math.ceil(piHeaderTotal / 50))}</span>
                <button
                  type="button"
                  className="btn btn-sm btn-ghost"
                  disabled={piBrowsePage * 50 >= piHeaderTotal || sideLoading}
                  onClick={() => setPiBrowsePage((pageNumber) => pageNumber + 1)}
                >
                  Next
                </button>
              </div>
            ) : null}
          </section>

          {selectedPi ? (
            <div className="va-panel va-lines-panel" ref={linePanelRef}>
              <button type="button" className="btn-secondary" aria-expanded={linesOpen} aria-controls="pi-line-list"
                onClick={() => setLinesOpen((current) => !current)}>
                PI lines · {selectedPi.lines.length} / 明细
              </button>
              <small className="va-scope-label">{selectedLine ? display(selectedLine.materialCode) : "All PI / 整批"}</small>
              {linesOpen ? (
                <div className="va-line-list" id="pi-line-list" role="region" aria-label="PI lines">
                  <div className={`va-line-row va-line-all ${selectedLineCode === null ? "is-active" : ""}`}>
                    <button type="button" disabled={scopeBusy} className="va-line-body" onClick={() => selectLineScope(null)}
                      title="Use the whole PI as the vehicle table and batch-edit scope">
                      <strong>All PI</strong>
                      <span>{selectedPi.header.piCode} · Qty {selectedPi.vehicleTotal}</span>
                      <small>{selectedPi.vehicles.filter((vehicle) => !vehicle.vin).length} no VIN</small>
                    </button>
                  </div>
                  {selectedPi.lines.slice().sort((a, b) => compareProductModels(a.brand ?? "", a.modelName ?? "", a.powertrain ?? "", b.brand ?? "", b.modelName ?? "", b.powertrain ?? "")
                    || (a.version ?? "").localeCompare(b.version ?? "") || (a.bom ?? "").localeCompare(b.bom ?? "")
                    || (a.materialCode ?? "").localeCompare(b.materialCode ?? "") || a.piLineCode.localeCompare(b.piLineCode)).map((line) => (
                    <div
                      key={line.piLineCode}
                      className={`va-line-row ${selectedLineCode === line.piLineCode ? "is-active" : ""}`}
                    >
                      <button type="button" disabled={scopeBusy} className="va-line-body" onClick={() => selectLineScope(line.piLineCode)}
                        title="Line quantity and market split generated from order matrix allocation">
                        <strong>{line.piLineCode}</strong>
                        <span className="va-line-config" style={{ color: ptColor(line.powertrain) }}>{display(line.materialCode)} · {display(line.modelName)} / {display(line.version)} · Qty {line.quantity}</span>
                        <small>
                          {(line.allocations ?? []).length > 0
                            ? (line.allocations ?? []).map((allocation) => `${allocation.marketCountryCode} ${allocation.quantity}`).join(" · ")
                            : `Market ${selectedPi.header.countryCode} ${line.quantity}`}
                        </small>
                      </button>
                    </div>
                  ))}
                </div>
              ) : null}

            </div>
          ) : null}
        </aside>
        <main className="va-main">
          <section className="va-pi-detail" aria-label="PI workspace">
            <button type="button" className="btn-secondary" aria-controls="pi-browser" aria-expanded={sidebarOpen}
              onClick={() => setSidebarOpen(open => !open)}>{sidebarOpen ? "Hide PIs" : "Show PIs"}</button>
            <strong>{checkedPiCodes.length} PIs / 已选PI · {[...new Set(workspaceVehicles.map((v) => v.countryCode))].sort().join(" / ")} · {workspaceVehicles.length} vehicles / 台</strong>
            <div className="va-button-row">
              {canEdit && !checkedPiCodes.length && <button type="button" className="btn-secondary" disabled={scopeBusy}
                onClick={() => openPiTool("import")}>Restore from XLSX / 补录订单</button>}
              <button type="button" className="btn-secondary" disabled={scopeBusy || !checkedPiCodes.length} onClick={() => void readWorkspace([])}>Clear PIs / 清空PI</button>
              <button type="button" className="btn-secondary" disabled={scopeBusy || !checkedPiCodes.length} onClick={() => void readWorkspace(checkedPiCodes)}>Re-read workspace / 重读联合范围</button>

              <button type="button" className="btn-secondary" aria-pressed={analysisView === "pivot"} onClick={() => setAnalysisView(analysisView === "pivot" ? "details" : "pivot")}>Pivot / 透视</button>
            </div>
            {joint ? <small>Orders remain separate; selected vehicles support logistics/cost updates and row-mapped VIN/Engine import. / 可跨PI维护勾选车辆物流及运保费，VIN/发动机序号须逐行预览；表头、删除及发票仍须单PI。</small> : null}
          </section>
          {analysisView === "details" && selectedPi && searchResults === null && (
            <section className="va-pi-detail">
              <div className="va-pi-title">
                <div>
                  <h2>{selectedPi.header.piCode}</h2>
                  <span title="PI account, market countries, port, ship, and ETA">
                    {display(selectedPi.header.officialPiNo)}
                    {" · Account "}{display(selectedPi.header.orderingAccountCode)}
                    {" · Markets "}{marketCountriesText(selectedPi.header)}
                    {" · Port "}{display(selectedPi.header.portOfDischarge)}
                    {" · Ship "}{display(selectedPi.header.shipName)}
                    {" · ETA "}{display(selectedPi.header.eta)}
                  </span>
                </div>
                <div className="va-pi-metrics">
                  <span>{vinPasteScopeVehicles.length} units / 台</span>
                  <button type="button" onClick={() => openPiTool("import")}>{cocResult ? `COC PDF ${cocResult.available}/${cocResult.total} · 待录 VIN ${cocResult.awaitingVin} · 缺 PDF ${cocResult.missing}` : "COC library / 在线库"}</button>
                  <span>{tableSummary.vinMissing} no VIN / 待录</span>
                  <span>{tableSummary.vinAssigned} VIN assigned / 已录</span>
                  <button type="button" className="btn-secondary" onClick={() => openPiTool("status")}>
                    Status / 状态 · {tableSummary.ready} ready for pickup · {tableSummary.allocated} allocated
                  </button>
                  {(isAdmin || selectedPi.canDelete) && (deleteConfirmPi === selectedPi.header.piCode ? (
                    <span style={{ display: "flex", flexWrap: "wrap", maxWidth: "100%", gap: 4, alignItems: "center" }}>
                      <span style={{ fontSize: 12, color: "#dc2626", fontWeight: 600 }}>Delete {selectedPi.lines.reduce((sum, line) => sum + line.quantity, 0)} units + VINs; release PI allocation, retain monthly demand? / 删除整批及 VIN、释放占用，保留月需求？</span>
                      <button type="button" className="btn btn-sm btn-primary" style={{ background: "#dc2626", padding: "2px 10px", fontSize: 11 }}
                        disabled={scopeBusy} onClick={() => handleDeletePi(selectedPi.header.piCode)}>Yes</button>
                      <button type="button" className="btn btn-sm btn-ghost" style={{ padding: "2px 10px", fontSize: 11 }}
                        onClick={() => setDeleteConfirmPi(null)}>No</button>
                    </span>
                  ) : (
                    <button type="button" className="btn btn-sm btn-ghost"
                      onClick={() => setDeleteConfirmPi(selectedPi.header.piCode)}
                      style={{ color: "#dc2626", fontSize: 11 }}
                      title="Delete this PI and all its lines, allocations, and vehicles">
                      Delete PI
                    </button>
                  ))}
                </div>
              </div>
            </section>
          )}

          {selectedCarCodes.size > 0 ? (
            <div className="va-selected-actions">
              <span>{selectedCarCodes.size} selected / 已勾选 · {selectedCarCodes.size - currentSelectedCount} outside current filters / 筛选外已选</span>
              <button type="button" disabled={!canEdit || scopeBusy} onClick={() => openPiTool("status")}>Update selected status / 更新勾选状态</button>
              <button type="button" disabled={scopeBusy || exporting} onClick={() => void exportCurrentView(true)}>Export selected {selectedCarCodes.size} / 导出勾选（含筛选外）</button>
              <button type="button" className="btn-secondary" onClick={clearSelection}>Clear selection / 清除勾选</button>
            </div>
          ) : null}

          {piLoading && analysisView !== "details" ? <LoadingSurface mode="inline" label="Loading PI / 正在读取 PI…" /> : null}
          {analysisView === "overview" ? <VehicleOverview vehicles={gridVehicles.filter(v => ordinaryCodes.has(v.carCode))}
            transferId={customColumns.find(c => c.label === TRANSFER_LABEL)?.id} statusFlow={statusFlow} /> : null}
          {analysisView === "pivot" ? <VehicleAnalysisPivot vehicles={vinPasteScopeVehicles}
            statusLabels={statusLabels}
            filtered={vinPasteScopeVehicles.filter((v) => ordinaryCodes.has(v.carCode))} selected={selectedCarCodes} busy={scopeBusy || exporting}
            onDrill={(codes) => { const wanted = new Set(codes); setInspection(vinPasteScopeVehicles.filter((v) => wanted.has(v.carCode))); }}
            onExport={(vehicles, pivot) => void exportCurrentView(false, pivot, vehicles)} /> : null}
          {analysisView === "pivot" && inspection ? <section className="va-pivot-inspection" aria-label="Pivot source vehicles">
            <strong>{inspection.length} source vehicles / 透视来源明细</strong><button type="button" onClick={() => setInspection(null)}>Close source / 关闭来源</button>
            <button type="button" disabled={scopeBusy} onClick={() => changeSelection(new Set(inspection.map((v) => v.carCode)))}>Select only this group / 仅勾选此组</button>
            <button type="button" disabled={scopeBusy} onClick={() => changeSelection(new Set([...selectedCarCodes, ...inspection.map((v) => v.carCode)]))}>Append this group / 追加此组</button>
            <table className="data-table"><thead><tr><th>PI</th><th>Country</th><th>Car Code</th><th>VIN</th><th>Material</th><th>FOB EUR</th></tr></thead><tbody>{inspection.map((v) => <tr key={v.carCode}><td>{v.piCode}</td><td>{v.countryCode}</td><td>{v.carCode}</td><td>{v.vin || "—"}</td><td>{v.materialCode}</td><td>{v.fobEur ?? "Missing / 缺失"}</td></tr>)}</tbody></table>
          </section> : null}
          <div style={{ display: analysisView === "details" ? "flex" : "none", flexDirection: "column", flex: 1, minHeight: 0, minWidth: 0 }}>
          <Suspense fallback={<div className="va-grid" style={{ position: "relative" }}>
            <GridLoadingRows label="Loading PI / 正在读取 PI…" />
          </div>}>
          <VehicleAllocationGrid
            loading={piLoading}
            key={`${selectedPi?.header.piCode ?? ""}:${selectedLineCode ?? ""}:${filters.country ?? ""}`}
            filterScope={`${filters.keyword ?? ""}:${filters.carCode ?? ""}:${batchVins.join(",")}`}
            vehicles={vinPasteScopeVehicles} ordinaryVehicles={gridVehicles} columns={allColumns} groups={allGroups}
            preferenceKey={columnPreference}
            cocStatuses={cocStatuses}
            visibleKeys={visibleColumnKeys} selectedCodes={selectedCarCodes} busy={scopeBusy}
            resetKey={gridResetKey} onEdit={selectVehicle} onSelection={changeSelection}
            onFilterChange={() => setEditorTargets([])} onViewChange={changeGridView}
            renderCell={(vehicle, key) => {
              if (key === "exteriorColorName") {
                const swatch = parseOrderGeniusColourSwatch(vehicle.colourHex);
                return <span style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
                  <span title={vehicle.colourHex || "Missing / Review HEX · 缺失或待确认色卡"} style={{ width: 14, height: 14, flexShrink: 0, border: "1px solid #cbd5e1", borderRadius: 3, background: swatch.background }} />
                  {vehicleCell(vehicle, key)}
                </span>;
              }
              if (key !== "cocPdf") return vehicleCell(vehicle, key);
              const status = cocResult?.items.find((item) => item.carCode === vehicle.carCode)?.status;
              return status === "available" ? <button type="button" disabled={cocBusy} onClick={() => void downloadCocs([vehicle.carCode])}>PDF ↓</button> : status === "missing" ? "Missing / 缺 PDF" : status === "awaiting_vin" ? "Awaiting VIN / 待录" : "Search library / 查库";
            }}
          />
          </Suspense>
          </div>
        </main>
      </div>

      <style>{`
        .vehicle-allocation-page{width:100%;height:max(640px,var(--va-available-height,calc(100dvh - 128px)));padding:clamp(16px,1.2vw,32px);color:#111827;display:flex;flex-direction:column;min-width:0}
        .vehicle-allocation-page > .va-header,.vehicle-allocation-page > .va-message{flex:none}
        .va-header{display:flex;align-items:center;gap:16px;margin-bottom:10px;padding-right:260px}
        .va-kicker{font-size:11px;font-weight:700;text-transform:uppercase;color:#667085}
        .va-header h1{font-size:28px;font-weight:600;line-height:1.1;margin:4px 0 0}
        .va-search{display:flex;gap:8px;min-width:340px}
        .va-search input,.va-filters input,.va-form input,.va-bulk-panel textarea,.va-bulk-fields input,.va-editor input,.va-editor textarea{border:1px solid #cfd6df;background:#fff;color:#111827;border-radius:6px;padding:9px 10px;min-width:0}
        .va-search input{flex:1}
        .vehicle-allocation-page button{border:1px solid #1c69d4;background:#1c69d4;color:white;border-radius:6px;padding:9px 12px;cursor:pointer;font-weight:600}
        .vehicle-allocation-page .btn-secondary,.vehicle-allocation-page .btn-ghost{background:#fff;color:#344054;border-color:#cfd6df}
        .vehicle-allocation-page .btn-secondary:hover,.vehicle-allocation-page .btn-ghost:hover{background:#f8fafc;border-color:#b8c2ce}
        .vehicle-allocation-page .btn-danger{background:#dc2626;color:#fff;border-color:#dc2626}
        .vehicle-allocation-page button:disabled{background:#a8b3c1;border-color:#a8b3c1;cursor:not-allowed}
        .va-message{padding:10px 12px;border-radius:6px;margin-bottom:14px;max-height:18vh;overflow:auto;overflow-wrap:anywhere}
        .va-message.is-error{background:#fff1f0;color:#a8071a;border:1px solid #ffa39e}
        .va-message.is-notice{background:#f0f7ff;color:#174ea6;border:1px solid #b7d6ff}
        .va-layout{display:grid;grid-template-columns:clamp(280px,20vw,360px) minmax(0,1fr);gap:16px;align-items:stretch;flex:1;min-height:360px}
        .va-side,.va-main{display:flex;flex-direction:column;gap:8px;min-width:0;min-height:0}
        .va-browse-panel{display:flex;flex-direction:column;flex:1;min-height:0;overflow:auto}
        .va-browse-panel > :not(.va-pi-list){flex:none}
        .va-lines-panel{display:flex;flex-direction:column;flex:none;max-height:40%;min-height:0;overflow:hidden}
        .va-lines-panel > button,.va-lines-panel > small{flex:none;align-self:flex-start}
        .va-main > :not(.va-grid){flex:none}
        .va-panel,.va-filters,.va-pi-detail,.va-table-wrap{background:#fff;border:1px solid #d8dee6;border-radius:8px}
        .va-panel{padding:14px}
        .va-panel-head,.va-table-head,.va-pi-title,.va-drawer-head{display:flex;align-items:center;justify-content:space-between;gap:12px}
        .va-pi-title{flex-wrap:wrap}
        .va-pi-title{gap:6px 14px}
        .va-pi-title > div{min-width:0;overflow-wrap:anywhere}
        .va-panel-head h2,.va-pi-title h2,.va-drawer h2{font-size:15px;margin:0}
        .va-panel-head span,.va-table-head span,.va-pi-title span,.va-drawer-head span{color:#667085;font-size:12px}
        .va-form{display:grid;gap:10px;margin-top:12px}
        .va-form-row{display:grid;gap:4px}
        .va-form-row label{font-size:12px;font-weight:700;color:#475467}
        .va-month-browser{border:1px solid #cfd6df;border-radius:6px;padding:9px 10px;min-width:0}
        .va-month-browser summary{cursor:pointer;font-weight:600}
        .va-month-controls{display:flex;gap:8px;margin:10px 0;align-items:center}
        .va-month-controls input{width:90px}
        .va-month-grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:5px;margin-bottom:8px}
        .va-month-grid button{display:flex;align-items:center;justify-content:center;gap:4px;border:1px solid transparent;border-radius:5px;padding:8px 2px;background:#f8fafc;color:#334155;cursor:pointer;min-width:0}
        .va-month-grid button.is-empty{color:#64748b;background:transparent}
        .va-month-grid button[aria-pressed="true"]{border-color:#2563eb;background:#eff6ff;color:#1d4ed8}
        .va-month-grid button:disabled{color:#94a3b8;cursor:wait}
        .va-month-grid small{font-size:10px;background:#e2e8f0;border-radius:8px;padding:1px 4px}
        .va-pi-list{display:grid;align-content:start;grid-auto-rows:max-content;gap:8px;margin-top:12px;flex:1;min-height:80px;overflow:auto}
        .va-pi-list button{background:#fff;color:#111827;border-color:#d8dee6;text-align:left;display:grid;gap:2px}
        .va-pi-list button.is-active{border-color:#1c69d4;background:#eef5ff}
        .va-pi-list small{color:#667085}
        .va-pi-choice{display:flex;gap:8px;align-items:center;min-width:0}
        .va-pi-choice > button{flex:1;min-width:0}
        .va-pi-choice > input{width:16px;height:16px;flex:none}
        [aria-label="PI workspace"]{display:flex;align-items:center;flex-wrap:wrap;gap:6px 12px;font-size:13px}
        [aria-label="PI workspace"] .va-button-row{display:flex;flex-wrap:wrap;margin:0 0 0 auto;gap:4px}
        [aria-label="PI workspace"] small{flex-basis:100%}
        .va-main :is(.va-pi-detail,.va-grid-toolbar,.va-selected-actions) button{font-size:12px;min-height:28px;padding:4px 9px}
        [aria-label="PI workspace"] button[aria-pressed="true"]{background:#1c69d4;color:white;border-color:#1c69d4}
        .va-analysis-pivot{flex:1;min-height:0;overflow:auto;background:white;padding:12px;border:1px solid #d8dee6}
        .va-analysis-pivot .va-button-row{display:flex;flex-wrap:wrap;align-items:end}
        .va-analysis-pivot label{display:grid;gap:4px;min-width:150px}
        .va-analysis-pivot th,.va-analysis-pivot td{padding:8px;white-space:nowrap}
        .va-pivot-inspection{max-height:45vh;overflow:auto;background:#fff;padding:12px}
        .va-button-row{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:12px}
        .va-filters{display:grid;grid-template-columns:repeat(2,minmax(112px,1fr));gap:10px;padding:12px}
        .va-check{display:flex;align-items:center;gap:6px;min-height:38px;font-size:12px;color:#475467}
        .va-pi-detail{padding:6px 10px}
        .va-pi-metrics{display:flex;gap:8px;flex-wrap:wrap;justify-content:flex-start;align-items:center;padding:0}
        .va-product-text{font-weight:600;filter:brightness(.72)}
        .va-grid{background:white;border:1px solid #d8dee6;border-radius:8px;overflow:hidden;display:flex;flex-direction:column;flex:1;min-height:0;min-width:0}
        .va-grid-toolbar{display:flex;align-items:center;gap:6px 12px;flex-wrap:wrap;padding:5px 10px;font-size:13px;flex:none}
        .va-grid-toolbar > span{flex:1 1 260px;min-width:0;overflow-wrap:anywhere}
        .va-grid-body{flex:1;min-height:0;min-width:0}
        .va-grid-toolbar label{display:flex;align-items:center;gap:6px}
        .va-editor fieldset{border:1px solid #d8dee6;border-radius:8px;display:grid;grid-template-columns:1fr 1fr;gap:12px;padding:12px}
        .va-editor label{display:grid;gap:6px;font-size:12px}
        .va-editor textarea{min-height:80px}
        .va-edit-help,.va-edit-actions{font-size:11px;color:#667085}
        .va-edit-actions{display:flex;gap:6px;flex-wrap:wrap}
        .va-edit-actions button{padding:2px 5px}
        .va-column-options{display:grid;grid-template-columns:1fr 1fr;gap:6px;padding:8px 0}
        .va-grid .ag-root button{padding:0;border:0;border-radius:0;background:transparent;color:inherit}
        .va-grid .ag-root button:disabled{background:transparent;border:0}
        .va-grid .ag-header{z-index:2}

        .va-column-choice{display:flex;gap:4px;align-items:center;margin:5px 0}
        .va-column-choice label{flex:1}
        .va-column-choice button{padding:3px 7px}
        .va-columns details{width:100%}
        .va-tool-card textarea{width:100%;min-height:90px;resize:vertical}
        .va-pivot table{width:100%;font-size:12px;border-collapse:collapse}
        .va-pivot th,.va-pivot td{text-align:left;padding:6px;border-bottom:1px solid #e5eaf0}
        .va-status-counts{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}
        .va-status-counts h4{margin:5px 0;font-size:13px}
        .va-status-counts section > div{display:grid;grid-template-columns:1fr auto;gap:4px;font-size:12px;margin:8px 0}
        .va-status-counts .is-empty{opacity:.5}
        .va-count-track{grid-column:1 / -1;height:4px;background:#edf1f6;border-radius:4px;overflow:hidden}
        .va-count-track span{display:block;height:100%}
        .va-pi-metrics span{border:1px solid #d8dee6;border-radius:999px;padding:4px 8px;background:#f8fafc}
        .va-bulk-panel{display:grid;gap:10px;margin-top:12px;border:1px solid #d8dee6;border-radius:8px;background:#fbfcfe;padding:12px}
        .va-bulk-head{display:flex;align-items:center;justify-content:space-between;gap:12px}
        .va-bulk-head h3{font-size:14px;margin:0}
        .va-bulk-head span{font-size:12px;color:#667085}
        .va-bulk-panel textarea{min-height:90px;resize:vertical;font-family:ui-monospace,SFMono-Regular,Menlo,Monaco,Consolas,"Liberation Mono","Courier New",monospace}
        .va-bulk-fields{display:grid;grid-template-columns:repeat(2,minmax(112px,1fr));gap:8px}
        .va-bulk-fields label,.va-bulk-fields .va-field{display:grid;gap:5px;font-size:12px;font-weight:700;color:#475467}
        .va-line-list{display:grid;grid-auto-rows:max-content;align-content:start;gap:6px;margin-top:12px;flex:1;min-height:0;overflow:auto}
        .va-line-row{display:flex;align-items:stretch;border:1px solid #e5eaf0;border-radius:6px;background:#fbfcfe;color:#111827;overflow:hidden}
        .va-line-row.is-active{border-color:#1c69d4;background:#eef5ff}
        .va-line-all{background:#fff}
        .vehicle-allocation-page .va-line-body{display:grid;grid-template-columns:1fr;gap:8px;align-items:center;flex:1;padding:8px;border:none;background:#f8fafc;cursor:pointer;text-align:left;color:#344054;font:inherit}
        .va-line-body strong{font-size:12px}
        .va-line-body span,.va-line-body small{font-size:12px;color:#667085;overflow-wrap:anywhere;white-space:normal}
        .va-line-config{font-weight:600;filter:brightness(.72)}
        .va-empty{text-align:center;color:#667085;padding:28px!important}
        .va-status{display:inline-flex;align-items:center;border-radius:999px;padding:3px 8px;background:#eef2f6;color:#344054;font-size:12px}
        .va-status-allocated,.va-status-delivered,.va-status-ready_for_pickup{background:#e8f7ee;color:#16794a}
        .va-status-reserved,.va-status-on_vessel,.va-status-in_production{background:#fff7e6;color:#ad6800}
        .va-status-unallocated,.va-status-pending{background:#eef2f6;color:#475467}
        .va-status-cancelled{background:#fff1f0;color:#a8071a}
        .va-wide{grid-column:1/-1}
        .va-columns{display:grid;grid-template-columns:minmax(0,1fr);gap:10px;border:1px solid #d8dee6;border-radius:8px;padding:12px}
        .va-columns label{display:flex;align-items:center;gap:6px;font-size:12px}
        .va-column-add,.va-custom-column{display:flex;gap:8px;align-items:center;flex-wrap:wrap}
        .va-column-add input{flex:1;min-width:160px}
        .va-custom-column label{flex:1;min-width:140px}
        .va-columns p{margin:0;font-size:12px;color:#475467}
        .va-import-error{color:#b42318;background:#fff5f4;padding:10px;border-radius:6px;margin:8px 0;font-size:12px}
        .va-import-error a{display:inline-block;margin:8px}
        .vehicle-import-digest-panel .upload-digest-panel{box-shadow:none;padding:12px}
        .vehicle-import-actions{display:flex;gap:8px;flex-wrap:wrap;justify-content:flex-end}
        .vehicle-import-digest-panel td{padding:8px;border-bottom:1px solid #e2e8f0;font-size:12px;overflow-wrap:anywhere}
        .vehicle-import-digest-panel select{min-width:200px}
        .va-selection-link,.va-scope-label{display:block;margin-top:10px;font-size:12px}
        .va-selected-actions{display:flex;align-items:center;gap:10px;flex-wrap:wrap}
        .va-save{width:100%;margin-top:14px}
        .vehicle-allocation-tool-drawer{top:calc(100dvh - var(--va-available-height,calc(100dvh - 128px)) + 8px);width:min(260px,calc(100vw - 32px))}
        .vehicle-allocation-tool-panel{width:min(720px,calc(100vw - 32px));height:min(72vh,760px);max-height:calc(var(--va-available-height,calc(100dvh - 128px)) - 84px)}
        .vehicle-allocation-page .vehicle-allocation-tool-drawer .deck-floating-toggle{display:flex;align-items:center;justify-content:space-between;background:rgba(255,255,255,.72);color:#1f2937;border-color:rgba(203,213,225,.8)}
        .vehicle-allocation-page .vehicle-allocation-tool-drawer .deck-control-tab{border:1px solid rgba(203,213,225,.72);background:rgba(255,255,255,.58);color:#334155;text-align:left}
        .vehicle-allocation-page .vehicle-allocation-tool-drawer .deck-control-tab.is-active{border-color:#93c5fd;background:#dbeafe;color:#1d4ed8}
        .vehicle-allocation-page .vehicle-allocation-tool-drawer .btn{display:inline-flex;align-items:center;justify-content:center;border-radius:6px}
        .vehicle-allocation-page .vehicle-allocation-tool-drawer .btn-primary{background:#1c69d4;color:#fff;border-color:#1c69d4}
        .vehicle-allocation-page .vehicle-allocation-tool-drawer .btn-secondary{background:#fff;color:#344054;border-color:#cfd6df}
        .vehicle-allocation-page .vehicle-allocation-tool-drawer .btn-ghost{background:#fff;color:#344054;border-color:#cfd6df}
        .va-tool-tab-body{display:grid;gap:12px;margin-top:12px}
        .va-tool-card{display:grid;gap:12px;padding:14px;border:1px solid rgba(203,213,225,.86);border-radius:8px;background:rgba(255,255,255,.86)}
        .va-tool-card-head{display:flex;align-items:center;justify-content:space-between;gap:12px}
        .va-tool-card-head span{color:#0f766e;font-size:10px;font-weight:900;letter-spacing:.14em;text-transform:uppercase}
        .va-tool-card-head strong{color:#111827;font-size:13px}
        .va-tool-card p{margin:0;color:#64748b;font-size:12px;line-height:1.5}
        .va-backfill-table{width:100%;border-collapse:collapse;font-size:12px;font-variant-numeric:tabular-nums}
        .va-backfill-table :is(th,td){text-align:right;white-space:nowrap;padding:6px;border-bottom:1px solid #e2e8f0}
        .va-backfill-table :is(th,td):first-child{text-align:left}
        .va-backfill-table th{position:sticky;top:0;background:#f1f5f9;color:#475569}
        .va-tool-status-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}
        .va-tool-status-grid div{display:grid;gap:2px;padding:10px;border:1px solid #e2e8f0;border-radius:6px;background:#f8fafc}
        .va-tool-status-grid span{color:#64748b;font-size:10px;font-weight:800;text-transform:uppercase}
        .va-tool-status-grid strong{color:#111827;font-size:16px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
        .va-tool-pill-grid{display:flex;flex-wrap:wrap;gap:6px}
        .va-tool-pill-grid > span,.va-tool-import-summary span{display:inline-flex;align-items:center;border:1px solid #dbe6f4;border-radius:999px;background:#f8fafc;color:#475467;padding:4px 8px;font-size:11px;font-weight:700}
        .va-tool-pill-grid > span{gap:8px}
        .va-tool-pill-grid > span.is-empty{border-color:#e2e8f0!important;background:#fff;color:#94a3b8}
        .va-tool-pill-grid > span strong{display:inline-flex;min-width:18px;justify-content:center;border-radius:999px;background:#fff;color:#111827;padding:1px 5px;font-size:10px}
        .va-tool-pill-grid > span.is-empty strong{color:#94a3b8}
        .va-tool-actions{display:flex;flex-wrap:wrap;gap:8px}
        .va-tool-import-summary{display:flex;flex-wrap:wrap;gap:6px}
        .vin-paste-input{width:100%;min-height:132px;padding:10px;border:1px solid #cfd6df;border-radius:6px;resize:vertical;font-family:ui-monospace,SFMono-Regular,Menlo,Monaco,Consolas,"Liberation Mono","Courier New",monospace;font-size:12px}
        .vin-paste-preview-table{display:grid;min-width:0;border:1px solid #e2e8f0;border-radius:6px;overflow:hidden}
        .vin-paste-preview-head,.vin-paste-preview-row{display:grid;grid-template-columns:56px minmax(150px,1fr) minmax(180px,1fr) minmax(120px,1.2fr);gap:8px;align-items:center;padding:8px 10px;border-bottom:1px solid #e2e8f0;font-size:12px}
        .vin-paste-preview-head{background:#f8fafc;color:#475467;font-weight:800;letter-spacing:.06em;text-transform:uppercase}
        .vin-paste-preview-row strong{font-family:ui-monospace,SFMono-Regular,Menlo,Monaco,Consolas,"Liberation Mono","Courier New",monospace}
        .vin-paste-preview-row.is-error{background:#fff7f7;color:#b91c1c}
        .vin-paste-preview-empty{padding:14px;color:#64748b;font-size:12px;text-align:center}
        .vin-paste-actions{display:flex;align-items:center;justify-content:flex-end;flex-wrap:wrap;gap:8px;width:100%}
        .vin-paste-message{color:#0f766e;font-size:12px;font-weight:800}
        @media (max-width:1100px){
          .vehicle-allocation-page{height:auto;min-height:0}
          .va-layout{grid-template-columns:minmax(0,1fr);flex:none;min-height:0}
          .va-browse-panel{flex:none;overflow:visible}
          .va-pi-list{flex:none;max-height:280px}
          .va-lines-panel{max-height:none;overflow:visible}
          .va-line-list{flex:none;max-height:40dvh}
          .va-grid{flex:none}
          .va-grid-body{flex:none;height:clamp(320px,60dvh,720px)}
          .va-header{align-items:center;padding-right:0;gap:8px 12px}
          .va-header .va-search-container{flex:1 1 360px}
          .vehicle-allocation-tool-drawer{top:auto;bottom:16px;width:240px}
          .vehicle-allocation-tool-panel{position:fixed;top:calc(100dvh - var(--va-available-height,calc(100dvh - 128px)) + 8px);right:16px;height:calc(var(--va-available-height,calc(100dvh - 128px)) - 24px);max-height:none}
          .va-search{min-width:0}
          .va-filters{grid-template-columns:repeat(2,minmax(0,1fr))}
          .va-bulk-fields{grid-template-columns:repeat(2,minmax(0,1fr))}
          .va-line-row{grid-template-columns:1fr}
        }
        @media (max-width:640px){
          .vehicle-allocation-page{padding:14px}
          .va-editor fieldset,.va-column-options{grid-template-columns:1fr}
        }
      `}</style>
    </div>
  );
}
