export type PiStatus =
  | "draft"
  | "ordered"
  | "in_production"
  | "shipped"
  | "arrived"
  | "ready_for_pickup"
  | "closed"
  | "cancelled";

export type PiExportFormat = "template" | "details" | "data";

export interface PiInvoiceOptions {
  outputFormat?: PiExportFormat;
  scope?: "single" | "monthly";
  piCode?: string;
  sourceRevision?: string;
  templateId?: string;
  templateRevision?: string;
  invoiceDate: string;
  referenceNo: string;
  portOfShipment: string;
  portOfDischarge: string;
  freightEur?: number;
  modelFreightEur?: { brand: string; modelName: string; freightEur: number }[];
  insuranceEur?: number;
  handlingEur?: number;
}

export interface PiInvoiceContext {
  sourceRevision?: string;
  sourcePiCodes?: string[];
  freightModels?: { brand: string; modelName: string; unitCount: number }[];
  templateRevision?: string;
  charges?: PiTemplateCharge[];
  piCode: string;
  templateKey: string;
  templateName: string;
  buyerName: string;
  buyerAddress: string;
  buyerEmail: string;
  sellerName: string;
  sellerAddress: string;
  bankDetails: string;
  priceTerm: string;
  paymentTerm: string;
  unitCount: number;
  lineCount: number;
  missingFreightUnits: number;
  missingInsuranceUnits: number;
  defaults: PiInvoiceOptions;
}

export type PiTemplateCharge = "freightEur" | "insuranceEur" | "handlingEur";
export type PiTemplateField = "sellerName" | "sellerAddress" | "buyerName" | "buyerAddress" | "buyerEmail" | "bankDetails" | "priceTerm" | "paymentTerm" | "invoiceDate" | "referenceNo" | "portOfShipment" | "portOfDischarge";
export type PiTemplateColumn = "number" | "modelName" | "version" | "powertrain" | "exteriorColorName" | "interiorColorName" | "materialCode" | "quantity" | "fobEur" | "fobAmount" | PiTemplateCharge | "total";
export interface PiTemplateConfig {
  sheetName: string;
  headerRow: number;
  dataStart: number;
  totalRow: number;
  columns: Partial<Record<PiTemplateColumn, string>>;
  fields: Partial<Record<PiTemplateField, { cell: string; value: string; prefix: string }>>;
  charges: PiTemplateCharge[];
  currency: "EUR";
}
export interface PiTemplateAnalysis extends PiTemplateConfig {
  sha256: string;
  sheets: string[];
  sourceCells: { cell: string; value: string }[];
}
export interface PiInvoiceTemplate {
  id: string;
  owner: string;
  name: string;
  country: string;
  brands: string[];
  shared: boolean;
  system?: boolean;
  sha256?: string;
  config?: PiTemplateConfig;
}
export interface PiTemplateScope {
  country: string;
  brands: string[];
}
export interface PiTemplateCatalog extends PiTemplateScope {
  items: PiInvoiceTemplate[];
  owner: string;
  owners: string[];
  actor: string;
  admin: boolean;
}
export interface PiTemplateSave extends PiTemplateScope {
  id?: string;
  name: string;
  shared: boolean;
  sha256: string;
  config: PiTemplateConfig;
}

export type AllocationStatus =
  | "unallocated"
  | "reserved"
  | "allocated"
  | "delivered"
  | "cancelled";

export type CustomsStatus = "ready" | "cleared";

export type LogisticsStatus =
  | "pending"
  | "in_production"
  | "ready_for_shipping"
  | "on_vessel"
  | "arrived_at_port"
  | "in_warehouse"
  | "ready_for_pickup"
  | "delivered";

export interface VehicleStatusFlowStep {
  key: AllocationStatus | LogisticsStatus | string;
  labelEn: string;
  labelZh: string;
  order: number;
  color: string;
  icon: string;
  terminal: boolean;
  allowedTransitions: string[];
}

export interface VehicleStatusFlowConfig {
  countryCode: string | null;
  orderingAccountCode: string | null;
  source: "default" | "country" | "ordering_account" | string;
  logistics: VehicleStatusFlowStep[];
  allocation: VehicleStatusFlowStep[];
}

export interface PiOrderHeader {
  piId: string;
  piCode: string;
  officialPiNo: string | null;
  countryCode: string;
  countryName: string | null;
  orderingAccountCode: string;
  orderingAccountName: string | null;
  marketCountryCodes: string[];
  shipmentBatchCode: string | null;
  portOfDischarge: string | null;
  orderDate: string | null;
  orderMonth: string;
  piSequenceNo: number;
  shippingScheduleUrl: string | null;
  feishuTrackingUrl: string | null;
  shipName: string | null;
  etd: string | null;
  eta: string | null;
  actualDepartureDate: string | null;
  actualArrivalDate: string | null;
  readyForPickupDate: string | null;
  status: PiStatus;
  remark: string | null;
  rowVersion: number;
  createdAtUtc: string | null;
  updatedAtUtc: string | null;
}

export interface PiMonthSummary {
  month: string;
  piCount: number;
  vehicleCount: number;
}

export interface PiOrderLine {
  piLineId: string;
  piCode: string;
  piLineCode: string;
  lineSequenceNo: number;
  materialCode: string | null;
  bom: string | null;
  brand: string | null;
  modelName: string | null;
  version: string | null;
  powertrain: string | null;
  exteriorColorName: string | null;
  exteriorColorCode: string | null;
  colourHex?: string | null;
  interiorColorName: string | null;
  interiorColourCode: string | null;
  quantity: number;
  fobEur: number | null;
  amountEur: number | null;
  remark: string | null;
  rowVersion: number;
  allocations?: PiLineAllocation[];
}

export interface PiLineAllocation {
  piLineAllocationId: string;
  piCode: string;
  piLineCode: string;
  marketCountryCode: string;
  orderYear: number;
  orderMonth: number;
  materialCode: string | null;
  quantity: number;
  fobEur: number | null;
}

export interface PiVehicleUnit {
  fobEur: number | null;
  freightEur: number | null;
  insuranceEur: number | null;
  vehicleUnitId: string;
  piCode: string;
  officialPiNo: string | null;
  orderingAccountCode: string | null;
  orderingAccountName: string | null;
  shipmentBatchCode: string | null;
  portOfDischarge: string | null;
  piLineCode: string;
  carCode: string;
  vin: string | null;
  engineId?: string | null;
  logisticsNo?: string | null;
  physicalCountryCode?: string | null;
  customsStatus?: CustomsStatus | null;
  customValues?: Record<string, string | null>;
  materialCode: string | null;
  bom: string | null;
  brand: string | null;
  modelName: string | null;
  version: string | null;
  powertrain: string | null;
  exteriorColorName: string | null;
  exteriorColorCode: string | null;
  colourHex?: string | null;
  interiorColorName: string | null;
  interiorColourCode: string | null;
  orderDate: string | null;
  orderMonth: string | null;
  productionDate: string | null;
  etd: string | null;
  eta: string | null;
  actualDepartureDate: string | null;
  actualArrivalDate: string | null;
  readyForPickupDate: string | null;
  shipName: string | null;
  countryCode: string;
  dealerCode: string | null;
  dealerName: string | null;
  customerRef: string | null;
  allocationStatus: AllocationStatus;
  logisticsStatus: LogisticsStatus;
  shippingScheduleUrl: string | null;
  feishuTrackingUrl: string | null;
  remark: string | null;
  rowVersion: number;
}

export interface VehicleAllocationSummary {
  totalUnits: number;
  allocated: number;
  reserved: number;
  unallocated: number;
  vinAssigned: number;
  vinMissing: number;
  onVessel: number;
  arrived: number;
  readyForPickup: number;
}

export interface PiOrderDetail {
  canDelete?: boolean;
  header: PiOrderHeader;
  lines: PiOrderLine[];
  summary: VehicleAllocationSummary;
  vehicles: PiVehicleUnit[];
  vehicleTotal: number;
}

export interface VehicleAllocationListResponse<T> {
  items: T[];
  total: number;
}

export interface VehicleAllocationFilters {
  keyword?: string;
  piCode?: string;
  piCodes?: string[];
  piLineCode?: string;
  carCode?: string;
  vin?: string;
  materialCode?: string;
  bom?: string;
  brand?: string;
  modelName?: string;
  version?: string;
  powertrain?: string;
  exteriorColorName?: string;
  interiorColorName?: string;
  orderMonth?: string;
  country?: string;
  shipName?: string;
  allocationStatus?: AllocationStatus | "";
  logisticsStatus?: LogisticsStatus | "";
  etaFrom?: string;
  etaTo?: string;
  readyFrom?: string;
  readyTo?: string;
  vinMissingOnly?: boolean;
  unallocatedOnly?: boolean;
  page?: number;
  pageSize?: number;
}

export interface PiOrderFilters {
  country?: string;
  month?: string;
  status?: PiStatus | "";
  keyword?: string;
  page?: number;
  pageSize?: number;
}

export interface VehicleCustomColumn { id: string; label: string; createdBy: string; canDelete: boolean }

export interface VehicleAllocationSearchResult {
  vehicles: PiVehicleUnit[];
  items: Array<{ piCode: string; orderMonth: string | null; countries: string[]; powertrains: string[];
    matched: number; vehicleTotal: number; carCodes: string[] }>;
  total: number;
  matched: number;
  page: number;
  pageSize: number;
  missingVins: string[];
  missingLogisticsNos?: string[];
}

export interface VehicleAllocationLineItem {
  materialCode: string | null;
  quantity: number;
  fobEur: number | null;
  bom?: string | null;
  brand?: string | null;
  modelName?: string | null;
  version?: string | null;
  powertrain?: string | null;
  exteriorColorName?: string | null;
  exteriorColorCode?: string | null;
  interiorColorName?: string | null;
  interiorColourCode?: string | null;
  allocations?: VehicleAllocationLineItemAllocation[];
}

export interface VehicleAllocationLineItemAllocation {
  countryCode: string;
  quantity: number;
  fobEur?: number | null;
}

export interface VehicleAllocationPlanLine {
  materialCode: string | null;
  quantity?: number;
  fobEur?: number | null;
  bom?: string | null;
  brand?: string | null;
  modelName?: string | null;
  version?: string | null;
  powertrain?: string | null;
  exteriorColorName?: string | null;
  exteriorColorCode?: string | null;
  interiorColorName?: string | null;
  interiorColourCode?: string | null;
  selectedQuantity: number;
  generatedQuantity: number;
  generatedVehicleCount: number;
  remainingQuantity: number;
  overGeneratedQuantity: number;
}

export interface VehicleAllocationPlanTotals {
  selectedQuantity: number;
  generatedQuantity: number;
  generatedVehicleCount: number;
  remainingQuantity: number;
  overGeneratedQuantity: number;
}

export interface VehicleAllocationPlan {
  countryCode: string;
  year: number;
  month: number;
  orderMonth: string;
  lineItems: VehicleAllocationPlanLine[];
  selectedLineItems: VehicleAllocationLineItem[];
  remainingLineItems: VehicleAllocationLineItem[];
  existingLines: Array<PiOrderLine | PiLineAllocation>;
  totals: VehicleAllocationPlanTotals;
  status: "complete" | "pending";
}

export interface VehicleImportPreviewRow {
  sourceRow: number;
  sourceSheet?: string | null;
  sheetRow?: number | null;
  countryCode?: string | null;
  shipName?: string | null;
  logisticsNo?: string | null;
  inputLogisticsNo?: string | null;
  etd?: string | null;
  eta?: string | null;
  logisticsInput?: {
    ship_name: string | null;
    etd: string | null;
    eta: string | null;
    logisticsWarning: string | null;
  } | null;
  action: "create" | "update" | "fill" | "replace" | "remove" | "skip" | "conflict";
  piCode: string | null;
  carCode: string | null;
  vin: string | null;
  materialCode: string | null;
  oldVin?: string | null;
  engineId?: string | null;
  oldEngineId?: string | null;
  rowVersion?: number | null;
  requestedCarCode?: string | null;
  inputOldVin?: string | null;
  warnings: string[];
  errors: string[];
}

export interface VehicleImportPreview {
  importId: string;
  totalRows: number;
  newHeaders: number;
  newLines: number;
  newUnits: number;
  updatedUnits: number;
  warnings: string[];
  errors: string[];
  previewRows: VehicleImportPreviewRow[];
  status: "ok" | "error";
  mode?: "pi_vin_fill";
  removeVins?: boolean;
  removedUnits?: number;
  piCode?: string | null;
  allowReplacing?: boolean;
  piCodes?: string[];
  fileRows?: number;
  visibleRows?: number;
  includeHidden?: boolean;
  engineUpdatedUnits?: number;
  filledUnits?: number;
  replacedUnits?: number;
  skippedUnits?: number;
  conflictUnits?: number;
  remainingUnits?: number;
  targetVehicles?: Array<{
    carCode: string; materialCode: string | null; vin: string | null;
    countryCode: string; piLineCode: string;
  }>;
}

export type VehicleImportParsedRow = Record<string, unknown>;

export interface VehicleImportParsedRowsPayload {
  rows: VehicleImportParsedRow[];
  source?: string | null;
  piCode?: string;
  piCodes?: string[];
  allowReplacing?: boolean;
  removeVins?: boolean;
}

export type VehicleBackfillConfirmation = "confirmHistorical" | "confirmHistoricalSurcharge" | "confirmUndatedDefaultFob";

export interface VehicleBackfillPreview {
  sheets: string[];
  voyages?: {
    sheet: string;
    rows: number;
    detailMonths: string[];
    overviewMonths: string[];
    scheduleIssues: number;
  }[];
  unmatchedOverview?: string[];
  sheet?: string | null;
  importId?: string | null;
  piCodes?: string[];
  warnings?: string[];
  requiredConfirmations?: Partial<Record<VehicleBackfillConfirmation, string[]>>;
  lines?: {
    materialCode: string;
    skipped: number;
    reuse: number;
    newUnits: number;
    selected: number;
    generated: number;
    addQuantity: number;
    fobEur: number | null;
  }[];
}

export interface VehicleImportResult {
  piCodes?: string[];
  createdUnits: number;
  updatedUnits: number;
  warnings: string[];
  skippedUnits?: number;
  removedUnits?: number;
}

export interface VehicleVinListExtract {
  fileName: string | null;
  totalRows: number;
  vins: string[];
  uploadedBy: string;
}

export interface UpdateVehiclePayload {
  customValues?: Record<string, string | null>;
  engineId?: string | null;
  logisticsNo?: string | null;
  physicalCountryCode?: string | null;
  customsStatus?: CustomsStatus | null;
  rowVersion?: number;
  freightEur?: number | null;
  insuranceEur?: number | null;
  vin?: string | null;
  productionDate?: string | null;
  etd?: string | null;
  eta?: string | null;
  actualDepartureDate?: string | null;
  actualArrivalDate?: string | null;
  readyForPickupDate?: string | null;
  shipName?: string | null;
  dealerCode?: string | null;
  dealerName?: string | null;
  customerRef?: string | null;
  allocationStatus?: AllocationStatus;
  logisticsStatus?: LogisticsStatus;
  remark?: string | null;
}

export interface BulkVehicleUpdatePayload {
  rowVersions: Record<string, number>;
  piCode?: string;
  piLineCode?: string;
  carCodes: string[];
  vinList?: string[];
  fields?: UpdateVehiclePayload;
}

export interface BulkVehicleUpdateResult {
  piCode: string | null;
  piLineCode: string | null;
  matchedUnits: number;
  updatedUnits: number;
  vinAssigned: number;
  fieldsUpdated: string[];
}
