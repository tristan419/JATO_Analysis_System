import { useState, type ReactElement } from "react";
import { createPortal } from "react-dom";
import { api } from "../../api/client";
import type { BomTemplateLifecycleUpdateResponse } from "../../types/orderGenius";

interface Props {
  materialCode: string;
  bomTemplate: string;
  status: "active" | "phase_out" | "historical";
  effectiveFrom: string | null;
  effectiveTo: string | null;
  rowVersion: number;
  onSaved: () => void;
}

const STATUS_OPTIONS = [
  { value: "active", label: "Active" },
  { value: "phase_out", label: "Phase out" },
  { value: "historical", label: "Historical" },
] as const;

type Impact = BomTemplateLifecycleUpdateResponse["affectedPeriods"][number];

function blocker(period: Impact): string {
  if (!period.canEdit) return "Country access required";
  if (period.beforeTemplateStart) return "Starts before first order";
  return "Check period start or later phases";
}

function validEnd(period: Impact, end: string): boolean {
  return !!period.suggestedEnd && end >= period.validFrom && end <= period.suggestedEnd;
}

function dayAfter(end: string): string {
  const next = new Date(end + "T00:00:00Z");
  next.setUTCDate(next.getUTCDate() + 1);
  return next.toISOString().slice(0, 10);
}

export function BomTemplateLifecycleEditor({ materialCode, bomTemplate, status, effectiveFrom, effectiveTo, rowVersion, onSaved }: Props): ReactElement {
  const [draft, setDraft] = useState({ lifecycleStatus: status, effectiveFrom: effectiveFrom || "", effectiveTo: effectiveTo || "" });
  const [preview, setPreview] = useState<BomTemplateLifecycleUpdateResponse | null>(null);
  const [ends, setEnds] = useState<Record<string, string>>({});
  const impacts = preview?.affectedPeriods ?? [];
  const blocked = impacts.some(p => !p.suggestedEnd);
  const canSync = impacts.length > 0 && impacts.every(p => validEnd(p, ends[p.periodId]));
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [open, setOpen] = useState(false);
  const hasDates = Boolean(draft.effectiveFrom || draft.effectiveTo);
  const close = (): void => {
    if (busy) return;
    setOpen(false);
    setDraft({ lifecycleStatus: status, effectiveFrom: effectiveFrom || "", effectiveTo: effectiveTo || "" });
    setPreview(null);
    setError("");
  };

  const submit = async (previewOnly: boolean): Promise<void> => {
    setBusy(true);
    setError("");
    if (previewOnly) { setPreview(null); setEnds({}); }
    try {
      const result = await api.updateSkuLifecycle(materialCode, {
        ...draft, effectiveFrom: draft.effectiveFrom || null, effectiveTo: draft.effectiveTo || null,
        rowVersion, previewOnly,
        ...(!previewOnly && canSync && {
          periodEnds: Object.fromEntries(impacts.map(p =>
            [p.periodId, { rowVersion: p.rowVersion, validTo: ends[p.periodId] }])),
        }),
      });
      if (previewOnly) {
        setPreview(result);
        setEnds(Object.fromEntries(result.affectedPeriods.map(p =>
          [p.periodId, p.validTo ? "" : p.suggestedEnd ?? ""])));
      }
      else { setPreview(null); setOpen(false); onSaved(); }
    } catch (failure: unknown) {
      setPreview(null);
      setError(failure instanceof Error ? failure.message : String(failure));
    } finally { setBusy(false); }
  };

  return <div className="bom-lifecycle-editor">
    <div className="bom-lifecycle-segment" role="group" aria-label="Lifecycle status" title={hasDates ? "Status follows template dates. Open Dates to edit or clear them." : "Choose a status, then preview and confirm."}>
      {STATUS_OPTIONS.map((option) => <button key={option.value} type="button"
        className={`bom-lifecycle-option bom-lifecycle-option-${option.value}${draft.lifecycleStatus === option.value ? " is-active" : ""}`}
        aria-pressed={draft.lifecycleStatus === option.value} disabled={busy || hasDates}
        onClick={() => { setDraft({ ...draft, lifecycleStatus: option.value }); setPreview(null); setOpen(true); }}>
        {option.label}
      </button>)}
    </div>
    <button type="button" className="btn btn-sm btn-ghost bom-lifecycle-dates-trigger" disabled={busy}
      title={hasDates ? `${draft.effectiveFrom || "Open start"} → ${draft.effectiveTo || "Open end"} (inclusive). Status follows dates.` : "No date limits. Add optional template dates."}
      aria-haspopup="dialog" onClick={() => setOpen(true)}>
      <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" aria-hidden="true"><rect x="3" y="5" width="18" height="16" rx="2" /><path d="M7 3v4m10-4v4M3 11h18" /></svg>
      Dates{hasDates ? " · Set" : ""}
    </button>
    {open ? createPortal(<div className="bom-finance-modal-backdrop" onClick={close}>
      <section className="bom-lifecycle-date-dialog" role="dialog" aria-modal="true" aria-label="Template lifecycle dates"
        onClick={(event) => event.stopPropagation()} onKeyDown={(event) => { if (event.key === "Escape") { event.stopPropagation(); close(); } }}>
        <header>
          <div><span className="bom-finance-eyebrow">BOM ADMIN · LIFECYCLE</span><h4>Template lifecycle</h4><p>{bomTemplate}</p></div>
          <button type="button" className="btn btn-sm btn-ghost" autoFocus disabled={busy} onClick={close}>Close</button>
        </header>
        <div className="bom-lifecycle-date-body">
          {!(hasDates && preview) && <>
          <p>{hasDates ? "Status follows these dates. Clear both dates to choose an undated status." : "No date limits. Dates are optional."}</p>
          <label>Status without dates <select aria-label="Undated lifecycle status" disabled={busy || hasDates} value={draft.lifecycleStatus} onChange={(event) => {
            const option = STATUS_OPTIONS.find((item) => item.value === event.target.value);
            if (option) { setDraft({ ...draft, lifecycleStatus: option.value }); setPreview(null); }
          }}>{STATUS_OPTIONS.map((option) => <option key={option.value} value={option.value}>{option.label}</option>)}</select></label>
          </>}
          <div className="bom-lifecycle-window">
            <label><span>First order date</span><input aria-label="First order date" disabled={busy} type="date" value={draft.effectiveFrom} onChange={(event) => { setDraft({ ...draft, effectiveFrom: event.target.value }); setPreview(null); }} /></label>
            <label><span>Final order date (inclusive)</span><input aria-label="Final order date" disabled={busy} type="date" value={draft.effectiveTo} onChange={(event) => { setDraft({ ...draft, effectiveTo: event.target.value }); setPreview(null); }} /></label>
          </div>
          <small>Dates apply to every colour in this template. A final date determines Phase out / Historical.</small>
          {!preview ? <button type="button" className="btn btn-sm btn-ghost" disabled={busy} onClick={() => void submit(true)}>Preview template dates</button>
            : <div className="bom-lifecycle-preview">
              <strong role="status">{preview.materialCodes.length} colours · {impacts.length} affected FOB periods</strong>
              {impacts.length > 0 && <>
                <p>Open periods follow the final order date. Adjust individual dates below. Prices stay unchanged.</p>
                {blocked && <p className="form-error">Edit the flagged periods or change the template dates before saving.</p>}
                <div className="bom-lifecycle-scroll">
                  <table aria-label="FOB period changes">
                    <thead><tr><th>Market · current period</th><th>New end · inclusive</th></tr></thead>
                    <tbody>{impacts.map(p => {
                      const end = ends[p.periodId];
                      const valid = validEnd(p, end);
                      const setEnd = (value: string): void => setEnds(old => ({ ...old, [p.periodId]: value }));
                      return <tr key={p.periodId}>
                        <th scope="row">{p.countryCode} · P{p.phase}
                          <span>{p.validFrom} → {p.validTo || "Open"}</span>
                        </th>
                        <td>{p.suggestedEnd ? <>
                          <input type="date" aria-label={`${p.countryCode} P${p.phase} end`} disabled={busy}
                            min={p.validFrom} max={p.suggestedEnd} value={end}
                            onChange={e => setEnd(e.target.value)} />
                          {end !== p.suggestedEnd && <button type="button" className="bom-match-final" disabled={busy}
                            onClick={() => setEnd(p.suggestedEnd ?? "")}>Use {p.suggestedEnd}</button>}
                          {valid && end < p.suggestedEnd && <small>No FOB: {dayAfter(end)} – {p.suggestedEnd}</small>}
                          {!valid && <small>{end ? "Outside allowed dates" : "Choose an end date"}</small>}
                        </> : <span className="form-error">{blocker(p)}</span>}</td>
                      </tr>;
                    })}</tbody>
                  </table>
                </div>
              </>}
            </div>}
          {error ? <div className="form-error" role="alert">{error}</div> : null}
        </div>
        {preview && <footer className="bom-lifecycle-actions">
          <button type="button" className="btn btn-sm btn-ghost" disabled={busy} onClick={() => setPreview(null)}>Cancel preview</button>
          <button type="button" className="btn btn-sm btn-primary" disabled={busy || !(impacts.length ? canSync : preview.canApply)}
            onClick={() => void submit(false)}>{impacts.length ? "Confirm & sync" : "Confirm template dates"}</button>
        </footer>}
      </section>
    </div>, document.body) : null}
  </div>;
}
