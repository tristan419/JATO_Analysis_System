import { useEffect, useState, type ReactElement } from "react";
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
  const [overrides, setOverrides] = useState<Record<string, string>>({});
  const [extend, setExtend] = useState<string[]>([]);
  const [showAll, setShowAll] = useState(false);
  const impacts = preview?.affectedPeriods ?? [];
  const extensions = preview?.extensionCandidates ?? [];
  const changes = [...impacts, ...extensions.filter(p => extend.includes(p.periodId))];
  const endFor = (p: Impact): string => overrides[p.periodId] ?? (p.validTo ? "" : p.suggestedEnd ?? "");
  const following = impacts.filter(p => p.suggestedEnd && overrides[p.periodId] == null && !p.validTo);
  const details = showAll ? impacts : impacts.filter(p => !following.includes(p));
  const blocked = impacts.some(p => !p.suggestedEnd);
  const canSync = impacts.length ? impacts.every(p => validEnd(p, endFor(p))) : preview?.canApply;
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [open, setOpen] = useState(false);
  const hasDates = Boolean(draft.effectiveFrom || draft.effectiveTo);
  const close = (): void => {
    if (busy) return;
    setOverrides({});
    setShowAll(false);
    setOpen(false);
    setDraft({ lifecycleStatus: status, effectiveFrom: effectiveFrom || "", effectiveTo: effectiveTo || "" });
    setPreview(null);
    setError("");
  };

  useEffect(() => {
    if (!open) return;
    let stale = false;
    setError("");
    setPreview(null);
    setExtend([]);
    const timer = window.setTimeout(async () => {
      try {
        const result = await api.updateSkuLifecycle(materialCode, {
          ...draft, effectiveFrom: draft.effectiveFrom || null, effectiveTo: draft.effectiveTo || null,
          rowVersion, previewOnly: true,
        });
        if (!stale) setPreview(result);
      } catch (failure: unknown) {
        if (!stale) setError(failure instanceof Error ? failure.message : String(failure));
      }
    }, 350);
    return () => { stale = true; window.clearTimeout(timer); };
  }, [draft, materialCode, open, rowVersion]);

  const submit = async (): Promise<void> => {
    if (!preview || !canSync || busy) return;
    setBusy(true);
    setError("");
    try {
      await api.updateSkuLifecycle(materialCode, {
        ...draft, effectiveFrom: draft.effectiveFrom || null, effectiveTo: draft.effectiveTo || null,
        rowVersion, previewOnly: false,
        ...(changes.length > 0 && {
          periodEnds: Object.fromEntries(changes.map(p => [p.periodId, {
            rowVersion: p.rowVersion, validTo: "suggestedEnd" in p ? endFor(p) : preview.effectiveTo,
          }])),
        }),
      });
      setPreview(null);
      setOpen(false);
      setOverrides({});
      setShowAll(false);
      onSaved();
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
          <p>{hasDates ? "Status follows these dates. Clear both dates to choose an undated status." : "No date limits. Dates are optional."}</p>
          <label>Status without dates <select aria-label="Undated lifecycle status" disabled={busy || hasDates} value={draft.lifecycleStatus} onChange={(event) => {
            const option = STATUS_OPTIONS.find((item) => item.value === event.target.value);
            if (option) { setDraft({ ...draft, lifecycleStatus: option.value }); setPreview(null); }
          }}>{STATUS_OPTIONS.map((option) => <option key={option.value} value={option.value}>{option.label}</option>)}</select></label>
          <div className="bom-lifecycle-window">
            <label><span>First order date</span><input aria-label="First order date" disabled={busy} type="date" value={draft.effectiveFrom} onChange={(event) => { setDraft({ ...draft, effectiveFrom: event.target.value }); setPreview(null); }} /></label>
            <label><span>Final order date (inclusive)</span><input aria-label="Final order date" disabled={busy} type="date" value={draft.effectiveTo} onChange={(event) => { setDraft({ ...draft, effectiveTo: event.target.value }); setPreview(null); }} /></label>
          </div>
          <small>Dates apply to every colour in this template. A final date determines Phase out / Historical.</small>
          {!preview ? error ? <button type="button" className="btn btn-sm btn-ghost"
            onClick={() => setDraft({ ...draft })}>Retry preview</button> : <small role="status">Checking dates…</small>
            : <div className="bom-lifecycle-preview">
              <strong role="status">{preview.materialCodes.length} colours · {changes.length} FOB periods to update</strong>
              {extensions.length > 0 && <>
                <p>Matching the previous end · {extensions[0].validTo} → {preview.effectiveTo || "Open"}</p>
                <small>Only selected periods will extend. Earlier end dates stay unchanged.</small>
                <div className="bom-sync-markets">
                  <button type="button" disabled={busy} onClick={() => setExtend(extend.length === extensions.length
                    ? [] : extensions.map(p => p.periodId))}>{extend.length === extensions.length ? "Clear" : "Select all"}</button>
                  {extensions.map(p => <button type="button" key={p.periodId} disabled={busy}
                    aria-pressed={extend.includes(p.periodId)}
                    onClick={() => setExtend(ids => ids.includes(p.periodId)
                      ? ids.filter(id => id !== p.periodId) : [...ids, p.periodId])}>{p.countryCode} · P{p.phase}</button>)}
                </div>
              </>}
              {impacts.length > 0 && <>
                {following.length > 0 && <>
                  <p>Follow final order · {preview.effectiveTo} · Select a market to adjust its date.</p>
                  <div className="bom-sync-markets">
                    {following.map(p => <button type="button" key={p.periodId} disabled={busy}
                      onClick={() => setOverrides(old => ({ ...old, [p.periodId]: endFor(p) }))}>
                      {p.countryCode} · P{p.phase}</button>)}
                    <button type="button" aria-expanded={showAll} onClick={() => setShowAll(!showAll)}>
                      {showAll ? "Exceptions only" : "View all dates"}</button>
                  </div>
                </>}
                {blocked && <p className="form-error">Edit the flagged periods or change the template dates before saving.</p>}
                {details.length > 0 && <div className="bom-lifecycle-scroll">
                  <table aria-label="FOB period changes">
                    <thead><tr><th>Market · current period</th><th>New end · inclusive</th></tr></thead>
                    <tbody>{details.map(p => {
                      const end = endFor(p);
                      const valid = validEnd(p, end);
                      const setEnd = (value: string): void => setOverrides(old => ({ ...old, [p.periodId]: value }));
                      return <tr key={p.periodId}>
                        <th scope="row">{p.countryCode} · P{p.phase}
                          <span>{p.validFrom} → {p.validTo || "Open"}</span>
                        </th>
                        <td>{p.suggestedEnd ? <>
                          <input type="date" aria-label={`${p.countryCode} P${p.phase} end`} disabled={busy}
                            min={p.validFrom} max={p.suggestedEnd} value={end}
                            onChange={e => setEnd(e.target.value)} />
                          {(end !== p.suggestedEnd || (!p.validTo && overrides[p.periodId] != null)) &&
                            <button type="button" className="bom-match-final" disabled={busy}
                              onClick={() => {
                                if (p.validTo) setEnd(p.suggestedEnd ?? "");
                                else setOverrides(old => { const next = { ...old }; delete next[p.periodId]; return next; });
                              }}>Use {p.suggestedEnd}</button>}
                          {valid && end < p.suggestedEnd && <small>No FOB: {dayAfter(end)} – {p.suggestedEnd}</small>}
                          {!valid && <small>{end ? "Outside allowed dates" : "Choose an end date"}</small>}
                        </> : <span className="form-error">{blocker(p)}</span>}</td>
                      </tr>;
                    })}</tbody>
                  </table>
                </div>}
              </>}
            </div>}
          {error ? <div className="form-error" role="alert">{error}</div> : null}
        </div>
        {preview && <footer className="bom-lifecycle-actions">
          <button type="button" className="btn btn-sm btn-ghost" disabled={busy} onClick={close}>Cancel</button>
          <button type="button" className="btn btn-sm btn-primary" disabled={busy || !canSync}
            onClick={() => void submit()}>{changes.length ? "Confirm & sync" : "Confirm template dates"}</button>
        </footer>}
      </section>
    </div>, document.body) : null}
  </div>;
}
