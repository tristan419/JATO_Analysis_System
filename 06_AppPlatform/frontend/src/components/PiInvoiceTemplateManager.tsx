import { useState } from "react";
import { api } from "../api/client";
import type { PiInvoiceTemplate, PiTemplateCatalog, PiTemplateColumn, PiTemplateConfig, PiTemplateField, PiTemplateSave } from "../types/orderGeniusVehicle";
import { ConfirmDialog, type ConfirmDialogError } from "./ConfirmDialog";

const FIELDS: { key: PiTemplateField; label: string; hint: string; optional?: boolean; dynamic?: boolean }[] = [
  { key: "sellerName", label: "Seller", hint: "Use the seller’s full legal name, not the buyer’s." },
  { key: "sellerAddress", label: "Seller address", optional: true, hint: "Seller’s address and tax ID as shown in the source, if provided." },
  { key: "buyerName", label: "Buyer", hint: "Verify the invoiced buyer’s full name in the source. Do not infer it from the country." },
  { key: "buyerAddress", label: "Buyer address", hint: "Buyer’s full address from the source." },
  { key: "buyerEmail", label: "Buyer email", optional: true, hint: "Buyer’s contact email, if provided." },
  { key: "bankDetails", label: "Bank details", hint: "Copy the full beneficiary name, account number, bank and SWIFT details from the source." },
  { key: "priceTerm", label: "Price term", hint: "Enter the original terms, e.g. CIF or CFR. Verify charges separately above." },
  { key: "paymentTerm", label: "Payment term", hint: "Enter the full terms, including LC or TT and the payment period. Do not infer them from the country." },
  { key: "invoiceDate", label: "Invoice date", dynamic: true, hint: "Choose the date value cell, not its label. The date is generated on each export." },
  { key: "referenceNo", label: "Reference", dynamic: true, hint: "Choose the reference number cell, not its label. The reference is generated on each export." },
  { key: "portOfShipment", label: "Loading port", hint: "Map the loading port cell. You may enter the port on export." },
  { key: "portOfDischarge", label: "Discharge port", hint: "Map the discharge port cell. You may enter the port on export." },
];
const COLUMNS: { key: PiTemplateColumn; label: string }[] = [
  { key: "number", label: "No" }, { key: "modelName", label: "Model*" }, { key: "version", label: "Version" },
  { key: "powertrain", label: "Powertrain / Capacity" }, { key: "exteriorColorName", label: "Exterior" },
  { key: "interiorColorName", label: "Interior" }, { key: "materialCode", label: "Material" },
  { key: "quantity", label: "Quantity*" }, { key: "fobEur", label: "Unit FOB*" }, { key: "fobAmount", label: "FOB amount" },
  { key: "freightEur", label: "Unit freight" }, { key: "insuranceEur", label: "Unit insurance" },
  { key: "handlingEur", label: "Unit handling" }, { key: "total", label: "Total amount*" },
];
type Props = { initial: PiTemplateCatalog; onClose: () => void } | {
  countries: string[]; brands: string[]; defaultCountry?: string; onClose: () => void;
};
interface Draft { payload: PiTemplateSave; file?: File; cells: { cell: string; value: string }[] }
interface MappingIssue { target: string; message: string }

function mappingIssues(config: PiTemplateConfig, name: string, chargesConfirmed: boolean): MappingIssue[] {
  const issues: MappingIssue[] = [];
  if (!name.trim()) issues.push({ target: "template-name", message: "Enter a template name" });
  if (![config.headerRow, config.dataStart, config.totalRow].every(Number.isInteger)
    || !(0 < config.headerRow && config.headerRow < config.dataStart && config.dataStart < config.totalRow)) {
    issues.push({ target: "headerRow", message: "Check that the header, first detail and total rows are valid and in order" });
  }
  const columns = Object.values(config.columns);
  for (const { key, label } of COLUMNS) {
    const col = config.columns[key];
    if ((!col && ["modelName", "quantity", "fobEur", "total"].includes(key))
      || (col && (!/^[A-Z]{1,2}$/.test(col) || columns.filter((value) => value === col).length > 1))) {
      issues.push({ target: `column-${key}`, message: `${label}: Enter a valid, unique column letter` });
    }
  }
  const addresses = Object.values(config.fields).map((field) => field?.cell.trim().toUpperCase());
  for (const { key, label, optional, dynamic } of FIELDS) {
    const field = config.fields[key]; const address = field?.cell.trim().toUpperCase() ?? "";
    if ((!optional && !address) || (address && (!/^[A-Z]{1,2}[1-9][0-9]{0,3}$/.test(address)
      || addresses.filter((value) => value === address).length > 1))) {
      issues.push({ target: `${key}-cell`, message: `${label}: Choose a valid, unique cell` });
    }
    if (!optional && !dynamic && !["portOfShipment", "portOfDischarge"].includes(key) && !field?.value.trim()) {
      issues.push({ target: `${key}-value`, message: `${label}: Enter the full original text` });
    }
  }
  if (config.charges.some((charge) => !config.columns[charge])) issues.push({ target: "column-total", message: "Map a column for each charge included in the total" });
  if (!chargesConfirmed) issues.push({ target: "charges-confirmed", message: "Confirm the total calculation, even for FOB only" });
  return issues;
}

function locateField(target: string): void {
  const element = document.getElementById(`pi-template-${target}`);
  element?.scrollIntoView({ block: "center" }); element?.focus();
}

export function PiInvoiceTemplateManager(props: Props) {
  return "initial" in props ? <TemplateEditor {...props} /> : <TemplateScopePicker {...props} />;
}

function TemplateScopePicker({ countries, brands, defaultCountry, onClose }: Extract<Props, { countries: string[] }>) {
  const [country, setCountry] = useState(countries.includes(defaultCountry ?? "") ? defaultCountry ?? "" : countries[0] ?? "");
  const [selectedBrands, setSelectedBrands] = useState<string[]>([]);
  const [catalog, setCatalog] = useState<PiTemplateCatalog | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<ConfirmDialogError | null>(null);
  async function open(): Promise<void> {
    if (busy || !country || !selectedBrands.length) return;
    setBusy(true); setError(null);
    try { setCatalog(await api.getInvoiceTemplates({ country, brands: selectedBrands })); }
    catch (cause: unknown) { setError({ title: "Cannot load templates", message: cause instanceof Error ? cause.message : String(cause) }); }
    finally { setBusy(false); }
  }
  if (catalog) return <TemplateEditor initial={catalog} onClose={() => { setCatalog(null); setError(null); }} />;
  return <ConfirmDialog title="PI Templates" description="Upload before creating a PI"
    cancelLabel="Close" confirmLabel="Open templates" loadingLabel="Loading..." submitting={busy}
    confirmDisabled={!country || !selectedBrands.length} error={error} onCancel={onClose} onConfirm={() => void open()}>
    <label>Country<select aria-label="Template country" value={country} disabled={busy} onChange={(event) => { setCountry(event.target.value); setError(null); }}>
      {!countries.length ? <option value="">No countries assigned</option> : null}
      {countries.map((code) => <option key={code}>{code}</option>)}
    </select></label>
    <fieldset disabled={busy}><legend>Brands</legend>{brands.map((brand) => <label key={brand} style={{ marginRight: 12 }}>
      <input type="checkbox" checked={selectedBrands.includes(brand)} onChange={(event) => {
        setSelectedBrands(event.target.checked ? [...selectedBrands, brand] : selectedBrands.filter((value) => value !== brand)); setError(null);
      }} />{brand}
    </label>)}</fieldset>
    <p>Templates are personal unless explicitly shared. This does not create a PI or change prices</p>
  </ConfirmDialog>;
}

function TemplateEditor({ initial, onClose }: { initial: PiTemplateCatalog; onClose: () => void }) {
  const [catalog, setCatalog] = useState(initial);
  const [items, setItems] = useState(initial.items);
  const [draft, setDraft] = useState<Draft | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<PiInvoiceTemplate | null>(null);
  const [review, setReview] = useState(false);
  const [busy, setBusy] = useState(false);
  const [dirtyOrder, setDirtyOrder] = useState(false);
  const [dragged, setDragged] = useState("");
  const [feedback, setFeedback] = useState("");
  const [error, setError] = useState<ConfirmDialogError | null>(null);
  const fail = (cause: unknown) => setError({ title: "Template action failed", message: cause instanceof Error ? cause.message : String(cause) });
  const [chargesConfirmed, setChargesConfirmed] = useState(false);
  const [triedReview, setTriedReview] = useState(false);
  const [savedId, setSavedId] = useState("");
  const scope = { country: catalog.country, brands: catalog.brands };

  async function reload(owner = catalog.owner): Promise<void> {
    const next = await api.getInvoiceTemplates(scope, owner);
    setCatalog(next); setItems(next.items); setDirtyOrder(false);
  }
  async function parse(file: File): Promise<void> {
    setBusy(true); setError(null); setDraft(null); setReview(false); setFeedback(""); setChargesConfirmed(false); setTriedReview(false);
    try {
      const analysis = await api.previewPiTemplate(scope, file);
      const { sha256, sourceCells, sheets: _sheets, ...config } = analysis;
      setDraft({ file, cells: sourceCells, payload: { name: file.name.replace(/\.xlsx$/i, ""), country: catalog.country,
        brands: catalog.brands, shared: false, sha256, config } });
    } catch (cause: unknown) { fail(cause); }
    finally { setBusy(false); }
  }
  function edit(template: PiInvoiceTemplate): void {
    if (!template.config || !template.sha256) return;
    setDraft({ payload: { id: template.id, name: template.name, country: template.country, brands: template.brands,
      shared: template.shared, sha256: template.sha256, config: template.config }, cells: [] });
    setReview(false); setError(null); setFeedback(""); setChargesConfirmed(false); setTriedReview(false);
  }
  function updateConfig(config: PiTemplateConfig): void {
    if (draft) setDraft({ ...draft, payload: { ...draft.payload, config } });
    setReview(false); setError(null);
    if (draft && config.charges.join() !== draft.payload.config.charges.join()) setChargesConfirmed(false);
  }
  function move(id: string, target: string): void {
    if (busy || id === target) return;
    const source = items.find((item) => item.id === id);
    if (!source) return;
    const next = items.filter((item) => item.id !== id);
    next.splice(next.findIndex((item) => item.id === target), 0, source);
    setItems(next); setDirtyOrder(true); setFeedback("");
  }
  async function save(): Promise<void> {
    if (!draft || busy) return;
    if (!review) {
      setTriedReview(true);
      const issues = mappingIssues(draft.payload.config, draft.payload.name, chargesConfirmed);
      if (issues.length) {
        setError({ title: "Mapping incomplete", message: `Review ${issues.length} items. Use the checklist at the top to jump to each field. Your draft is retained.` });
        window.requestAnimationFrame(() => locateField("issues"));
        return;
      }
      setReview(true); setError(null); return;
    }
    setBusy(true); setError(null);
    try {
      const saved = await api.savePiTemplate(draft.payload, draft.file);
      // A successful write is never retried merely because the following read failed.
      setDraft(null); setReview(false); setSavedId(saved.id); setFeedback(`Saved: ${saved.name} · Refreshing list…`);
      try { await reload(saved.owner); setFeedback(`Saved and refreshed: ${saved.name}`); }
      catch (cause: unknown) { setFeedback("Saved, but refresh failed. Reload only"); fail(cause); }
    } catch (cause: unknown) { fail(cause); }
    finally { setBusy(false); }
  }
  async function saveOrder(): Promise<void> {
    setBusy(true); setError(null);
    try {
      await api.orderPiTemplates(scope, items.map((item) => item.id), catalog.owner);
      setDirtyOrder(false); setFeedback(`Order saved for ${catalog.owner}. First template is the default.`);
    } catch (cause: unknown) { fail(cause); }
    finally { setBusy(false); }
  }
  async function copy(template: PiInvoiceTemplate): Promise<void> {
    setBusy(true); setError(null);
    try {
      await api.copyPiTemplate(scope, template.id);
      setFeedback("Personal copy saved");
      try { await reload(catalog.actor); } catch (cause: unknown) { fail(cause); }
    } catch (cause: unknown) { fail(cause); }
    finally { setBusy(false); }
  }
  async function remove(): Promise<void> {
    if (!deleteTarget || busy) return;
    setBusy(true); setError(null);
    try {
      await api.deletePiTemplate(scope, deleteTarget.id);
      setDeleteTarget(null); setFeedback("Template deleted. Re-upload original file to restore");
      try { await reload(); } catch (cause: unknown) { fail(cause); }
    } catch (cause: unknown) { fail(cause); }
    finally { setBusy(false); }
  }
  if (deleteTarget) return <ConfirmDialog title="Delete PI template" description={`${deleteTarget.name} · ${deleteTarget.owner} · ${deleteTarget.country} · ${deleteTarget.brands.join(" / ")}`}
    cancelLabel="Cancel" confirmLabel="Delete template" loadingLabel="Deleting..." submitting={busy} error={error} tone="danger"
    onCancel={() => { setDeleteTarget(null); setError(null); }} onConfirm={() => void remove()}>
    <p>Deletes this source file and configuration, not any saved PI or exported file. Users of the shared template lose access. Personal copies remain independent. Re-upload the source to restore it.</p>
  </ConfirmDialog>;
  const config = draft?.payload.config;
  const issues = config && draft ? mappingIssues(config, draft.payload.name, chargesConfirmed) : [];
  const sourceFormula = config && draft?.cells.find((cell) => cell.cell === `${config.columns.total}${config.dataStart}` && cell.value.startsWith("="));
  return <ConfirmDialog title={draft ? (review ? "Confirm PI template" : "Review template mapping") : "PI templates"}
    description={<>{catalog.country} · {catalog.brands.join(" / ")} · Personal order: {catalog.owner}
      {feedback ? <p role="status">{feedback}</p> : null}</>}
    cancelLabel={draft ? (review ? "Change mapping" : "Back to list") : "Close"} confirmLabel={draft ? (review ? "Save template" : "Review before saving") : "Save order"}
    loadingLabel="Working..." submitting={busy} confirmDisabled={!draft && !dirtyOrder} error={error}
    onCancel={() => { if (review) { setReview(false); setError(null); } else if (draft) { setDraft(null); setTriedReview(false); setError(null); } else onClose(); }}
    onConfirm={() => void (draft ? save() : saveOrder())}>
    {!draft ? <>
      <p>Uploads are private by default. Share with the country and brand library to let others use or copy your template without editing it. Sorting only affects your account.</p>
      {catalog.admin ? <label>Manage owner<select aria-label="Manage template owner" value={catalog.owner} disabled={busy || dirtyOrder}
        onChange={(event) => { setBusy(true); void reload(event.target.value).catch(fail).finally(() => setBusy(false)); }}>
        {[...new Set([catalog.actor, ...catalog.owners])].map((owner) => <option key={owner}>{owner}</option>)}
      </select></label> : null}
      <label>Upload XLSX<input aria-label="Upload PI template" type="file" accept=".xlsx" disabled={busy || dirtyOrder}
        onChange={(event) => { const file = event.target.files?.[0]; if (file) void parse(file); event.target.value = ""; }} /></label>
      {!items.length ? <p>No matching templates yet. Upload the first XLSX above</p> : null}
      <p>One worksheet, one PI table, EUR; no macros or external links. Existing example orders are replaced, not imported</p>
      <ol className="pi-template-list">{items.map((item, index) => <li key={item.id} style={item.id === savedId ? { borderColor: "#2563eb", background: "#eff6ff" } : undefined} draggable={!busy} onDragStart={() => setDragged(item.id)}
        onDragOver={(event) => event.preventDefault()} onDrop={(event) => { event.preventDefault(); move(dragged, item.id); }}>
        <span aria-hidden="true">⠿ </span><strong>{item.name}</strong> {item.id === savedId ? "· Saved" : ""} {index === 0 ? "· Default" : ""}<small> {item.owner} · {item.system ? "System" : item.shared ? "Shared" : "Personal"}</small>
        {!item.system && (catalog.admin || item.owner === catalog.actor) ? <button type="button" disabled={busy || dirtyOrder} onClick={() => edit(item)}>Edit</button> : null}
        {!item.system && (catalog.admin || item.owner === catalog.actor) ? <button type="button" disabled={busy || dirtyOrder} onClick={() => { setDeleteTarget(item); setError(null); }}>Delete</button> : null}
        {!item.system ? <button type="button" disabled={busy || dirtyOrder} onClick={() => void copy(item)}>Copy</button> : null}
        {index > 0 ? <button type="button" disabled={busy} aria-label={`Move ${item.name} up`} onClick={() => move(item.id, items[index - 1].id)}>↑</button> : null}
      </li>)}</ol>
      {dirtyOrder ? <p>Unsaved order: save below, or reload to discard</p> : null}
      <button type="button" disabled={busy} onClick={() => { setBusy(true); void reload().then(() => {
        setError(null); setFeedback(savedId ? "Saved and refreshed" : "List refreshed");
      }).catch(fail).finally(() => setBusy(false)); }}>Reload list</button>
    </> : config ? <>
      {triedReview && issues.length ? <section id="pi-template-issues" tabIndex={-1} aria-label="Required mapping issues"><strong>{issues.length} items to review — select one to locate the field</strong>
        <ul>{issues.map((issue) => <li key={issue.target}><button type="button" disabled={busy} onClick={() => locateField(issue.target)}>{issue.message}</button></li>)}</ul>
      </section> : null}
      <p>Template scope: {draft.payload.country} · {draft.payload.brands.join(" / ")}. No BOM, quantities or PI snapshots are changed.</p>
      <p>Review the suggested mapping. Fields marked * are required. Choose the original text or enter it manually, then specify the destination cell and any prefix to keep.</p>
      <div className="pi-template-fields">
        <label>Name*<input id="pi-template-template-name" aria-label="Template name" value={draft.payload.name} disabled={review} onChange={(event) => setDraft({ ...draft, payload: { ...draft.payload, name: event.target.value } })} /></label>
        <label><input type="checkbox" checked={draft.payload.shared} disabled={review} onChange={(event) => setDraft({ ...draft, payload: { ...draft.payload, shared: event.target.checked } })} />Share to country + brands</label>
        {(["headerRow", "dataStart", "totalRow"] as const).map((key) => <label key={key}>{{ headerRow: "First header row", dataStart: "First detail row", totalRow: "Total row" }[key]}<input id={`pi-template-${key}`} type="number" aria-label={key} value={config[key]} disabled={review}
          onChange={(event) => updateConfig({ ...config, [key]: Number(event.target.value) })} /></label>)}
      </div>
      <fieldset disabled={review}><legend>Detail columns (A, B, …; * required)</legend><div className="pi-template-fields">
        {COLUMNS.map(({ key, label }) => <label key={key}>{label}<input id={`pi-template-column-${key}`} aria-label={`Column ${key}`} maxLength={2} value={config.columns[key] ?? ""}
          onChange={(event) => { const columns = { ...config.columns }; const value = event.target.value.trim().toUpperCase(); if (value) columns[key] = value; else delete columns[key]; updateConfig({ ...config, columns }); }} /></label>)}
      </div></fieldset>
      <fieldset disabled={review}><legend>Total = saved FOB + selected unit charges</legend>
        {sourceFormula ? <p>Source formula: {sourceFormula.cell} <code>{sourceFormula.value}</code>. Sample charges are not applied automatically.</p> : null}
        {(["freightEur", "insuranceEur", "handlingEur"] as const).map((key) => <label key={key}><input type="checkbox" aria-label={key} checked={config.charges.includes(key)} onChange={(event) => updateConfig({ ...config, charges: event.target.checked ? [...config.charges, key] : config.charges.filter((charge) => charge !== key) })} />{{ freightEur: "Freight", insuranceEur: "Insurance", handlingEur: "Handling" }[key]} </label>)}
        <p>Calculation: (FOB{config.charges.map((charge) => ` + ${({ freightEur: "Freight", insuranceEur: "Insurance", handlingEur: "Handling" })[charge]}`).join("")}) × quantity · EUR</p>
        <label><input id="pi-template-charges-confirmed" type="checkbox" checked={chargesConfirmed} onChange={(event) => { setChargesConfirmed(event.target.checked); setError(null); }} />I confirm the total calculation{!config.charges.length ? ": FOB only, excluding freight, insurance and handling" : ""}</label>
      </fieldset>
      <fieldset disabled={review}><legend>Fixed details and dynamic cell positions</legend>
        <p>Cell must be the top-left of a merged field. Prefix is preserved; date/ref use each exported PI, not sample values</p>
        {FIELDS.map(({ key, label, hint, optional, dynamic }) => { const field = config.fields[key] ?? { cell: "", value: "", prefix: "" };
          const complete = Boolean(field.cell && (optional || dynamic || ["portOfShipment", "portOfDischarge"].includes(key) || field.value.trim()));
          return <div key={key}><strong>{label}{optional ? " (optional)" : " *"}</strong><small style={{ display: "block" }}>{hint}</small>
            <small>{complete ? `Verify source and destination cell ${field.cell}` : optional ? "Blank (optional)" : "Missing (required)"}</small>
            {draft.cells.length && !review ? <label style={{ display: "block" }}>Copy from source cell<select aria-label={`Source ${key}`} value="" onChange={(event) => {
              const source = draft.cells.find((cell) => cell.cell === event.target.value);
              if (source) updateConfig({ ...config, fields: { ...config.fields, [key]: { cell: source.cell, value: dynamic ? "" : source.value, prefix: "" } } });
            }}><option value="">Choose text from the source document</option>{draft.cells.filter((cell) => !cell.value.startsWith("=")).map((cell) => <option key={cell.cell} value={cell.cell}>{cell.cell} · {cell.value.slice(0, 70)}</option>)}</select></label> : null}
          <div className="pi-template-field-row">{(["cell", "prefix", ...(dynamic ? [] : ["value"])] as ("cell" | "prefix" | "value")[]).map((part) => <label key={part}>{{ cell: "Cell", prefix: "Prefix to keep (optional)", value: "Full text" }[part]}<textarea id={`pi-template-${key}-${part}`} aria-label={`${key} ${part}`} rows={part === "value" ? 2 : 1} value={field[part]}
            onChange={(event) => updateConfig({ ...config, fields: { ...config.fields, [key]: { ...field, [part]: event.target.value } } })} /></label>)}</div>
          </div>;
        })}
      </fieldset>
      {draft.cells.length && !review ? <details><summary>Original cell text</summary><dl>{draft.cells.map((cell) => <div key={cell.cell}><dt>{cell.cell}</dt><dd>{cell.value}</dd></div>)}</dl></details> : null}
      {review ? <p>Confirm buyer, seller, bank, terms, charges and mappings above. Sharing exposes these template details to authorized users</p> : null}
    </> : null}
    <style>{`.pi-template-fields{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px}.pi-template-fields label,.pi-template-field-row label{display:grid;gap:4px;min-width:0}.pi-template-fields input,.pi-template-field-row textarea{width:100%;min-width:0;padding:6px;border:1px solid #cbd5e1;border-radius:4px}.pi-template-fields input[type=checkbox]{width:auto}.pi-template-field-row{display:grid;grid-template-columns:90px 120px minmax(0,1fr);gap:8px;margin:10px 0}.pi-template-list{padding-left:20px}.pi-template-list li{border:1px solid #cbd5e1;padding:10px;margin:8px 0;border-radius:6px;cursor:grab;overflow-wrap:anywhere}.pi-template-list button{margin-left:8px}.pi-template-field-row textarea{resize:vertical}@media(max-width:640px){.pi-template-fields{grid-template-columns:repeat(2,minmax(0,1fr))}.pi-template-field-row{grid-template-columns:1fr 1fr}.pi-template-field-row label:last-child{grid-column:1/-1}}`}</style>
  </ConfirmDialog>;
}
