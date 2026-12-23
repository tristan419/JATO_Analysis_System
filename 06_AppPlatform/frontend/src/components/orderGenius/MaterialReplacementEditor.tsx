import { useState } from "react";
import { api } from "../../api/client";
import { ConfirmDialog } from "../ConfirmDialog";
import type { MaterialReplacementCatalog } from "../../types/orderGenius";
import { orderGeniusPowertrainColor } from "../../utils/orderGeniusBomAdmin";
import "./MaterialTimelineBoard.css";

interface Props { brand: string; bomTemplate: string; onSaved: () => void }
interface Draft { from: string; to: string; note: string }

export function MaterialReplacementEditor({ brand, bomTemplate, onSaved }: Props) {
  const [open, setOpen] = useState(false);
  const [catalog, setCatalog] = useState<MaterialReplacementCatalog | null>(null);
  const [draft, setDraft] = useState<Draft>({ from: bomTemplate, to: "", note: "" });
  const [query, setQuery] = useState("");
  const [review, setReview] = useState(false);
  const [busy, setBusy] = useState(false);
  const [saved, setSaved] = useState(false);
  const [error, setError] = useState("");
  const chooseSource = (from: string, data: MaterialReplacementCatalog): void => {
    const link = data.links.find((item) => item.brand === brand && item.from === from);
    setDraft({ from, to: link?.to ?? "", note: link?.note ?? "" }); setReview(false);
  };
  const load = async (): Promise<void> => {
    setBusy(true); setError("");
    try {
      const data = await api.getMaterialReplacements(bomTemplate);
      setCatalog(data); chooseSource(bomTemplate, data);
    } catch (failure: unknown) { setError(failure instanceof Error ? failure.message : String(failure)); }
    finally { setBusy(false); }
  };
  const current = catalog?.links.find((item) => item.brand === brand && item.from === draft.from);
  const source = catalog?.nodes.find((item) => item.brand === brand && item.bomTemplate === draft.from);
  const model = catalog?.nodes.find((item) => item.brand === brand && item.bomTemplate === bomTemplate)?.modelName;
  const members = catalog?.nodes.filter((item) => item.brand === brand && item.modelName === model) ?? [];
  const nodes = members.filter((item) => !query || `${item.bomTemplate} ${item.version}`.toLowerCase().includes(query.toLowerCase()));
  const save = async (): Promise<void> => {
    if (!review) { setReview(true); return; }
    if (saved) { setOpen(false); onSaved(); return; }
    setBusy(true); setError("");
    try {
      const result = await api.saveMaterialReplacement({ brand, ...draft, to: draft.to || null, rowVersion: current?.rowVersion ?? 0 });
      setSaved(true);
      setError(result.changed ? "Saved. Close to reload links and reminders. Existing orders stay unchanged." : "No actual change" );
    } catch (failure: unknown) { setError(failure instanceof Error ? failure.message : String(failure)); }
    finally { setBusy(false); }
  };
  return <>
    <button type="button" className="btn btn-sm btn-ghost" onClick={() => {
      setOpen(true); setSaved(false); setReview(false); setCatalog(null); setQuery(""); void load();
    }}>Link versions</button>
    {open ? <ConfirmDialog title={review ? "Confirm base relationship" : `${brand} · Link versions`}
      description={`${model ?? "Current model"} · Model-scoped relationship. Order dates, material codes, prices, quantities and saved PIs remain unchanged.`}
      cancelLabel={saved ? "Close & reload" : "Cancel"}
      confirmLabel={saved ? "Close & reload" : review ? "Save relation" : "Preview relation"}
      loadingLabel="Loading" submitting={busy} confirmDisabled={!catalog || !source || Boolean(draft.to && !members.some((node) => node.bomTemplate === draft.to))}
      error={error && !saved ? { title: "Relation not saved", message: error } : null}
      onCancel={() => { setOpen(false); if (saved) onSaved(); }} onConfirm={() => void save()}>
      {saved ? <p role="status">{error}</p> : review ? <div className="og-replacement-preview">
        <p><strong>{draft.from}</strong></p><p>{current?.to ?? "No successor"} → {draft.to || "Disconnect"}</p>
        <p>{draft.note || "No relation note"}</p>
        <p>{source?.materialCodes.length} source SKUs. This updates the timeline for affected markets, without filling missing dates. Marking a reminder as read does not complete the changeover.</p>
        <button type="button" className="btn btn-sm btn-ghost" onClick={() => setReview(false)}>Back</button>
      </div> : <div className="og-replacement-editor">
        {!catalog && !busy ? <button type="button" className="btn btn-sm" onClick={() => void load()}>Retry</button> : null}
        <label>Find base<input value={query} onChange={(event) => setQuery(event.target.value)} /></label>
        <p>Drag a source card onto its successor, or choose below.</p>
        <div className="og-replacement-canvas">
          {catalog && query && nodes.length === 0 ? <p role="status">No matching base: {query}. Add the missing BOM first. Intermediate versions cannot be skipped or generated from certificates.</p> : null}
          {nodes.map((node) => <button key={node.bomTemplate} type="button" draggable
            style={{ borderLeftColor: orderGeniusPowertrainColor(node.powertrain) }}
            className={draft.from === node.bomTemplate ? "is-source" : draft.to === node.bomTemplate ? "is-target" : ""}
            onDragStart={(event) => event.dataTransfer.setData("text/plain", node.bomTemplate)}
            onDragOver={(event) => event.preventDefault()}
            onDrop={(event) => { event.preventDefault(); const from = event.dataTransfer.getData("text/plain");
              if (!catalog?.nodes.some((item) => item.brand === brand && item.bomTemplate === from)) return;
              const original = catalog.links.find((item) => item.brand === brand && item.from === from);
              setDraft({ from, to: node.bomTemplate, note: original?.note ?? "" });
            }} onClick={() => { if (catalog) chooseSource(node.bomTemplate, catalog); }}>
            <strong>{node.bomTemplate}</strong><span>{node.modelName} · {node.version} · {node.powertrain}</span>
            <small>{catalog?.links.find((item) => item.brand === brand && item.from === node.bomTemplate)?.to ?? "No successor"}</small>
          </button>)}
        </div>
        <label>Source<select value={draft.from} onChange={(event) => { if (catalog) chooseSource(event.target.value, catalog); }}>
          {members.map((node) => <option key={node.bomTemplate} value={node.bomTemplate}>{node.bomTemplate} · {node.version}</option>)}
        </select></label>
        <label>Successor<select value={draft.to} onChange={(event) => setDraft({ ...draft, to: event.target.value })}>
          <option value="">No successor</option>
          {draft.to && !members.some((node) => node.bomTemplate === draft.to) ? <option value={draft.to} disabled>{draft.to} · External relation</option> : null}
          {members.filter((item) => item.bomTemplate !== draft.from).map((node) => <option key={node.bomTemplate} value={node.bomTemplate}>{node.bomTemplate} · {node.version}</option>)}
        </select></label>
        <label>Change note<textarea value={draft.note} onChange={(event) => setDraft({ ...draft, note: event.target.value })} /></label>
      </div>}
    </ConfirmDialog> : null}
  </>;
}
