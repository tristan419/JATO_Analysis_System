import { useEffect, useRef, useState } from "react";
import { ConfirmDialog } from "../ConfirmDialog";
import { materialAssets } from "../../api/materialAssets";
import type { AssetUploadTarget, ConfigPreview } from "../../types/materialAssets";
import { configurationValue, errorMessage } from "./materialAssetUi";

type Phase = "choose" | "uploading" | "pausing" | "paused" | "ready" | "saving" | "cancelling";
interface Props { target: AssetUploadTarget; label: string; files?: File[]; onDone: (saved: number, cancelled: boolean, target?: AssetUploadTarget) => void }
const columnKey = (item: { sheet: string; column: number }): string => JSON.stringify([item.sheet, item.column]);
async function digest(blob: Blob): Promise<string> {
  const hash = await crypto.subtle.digest("SHA-256", await blob.arrayBuffer());
  return [...new Uint8Array(hash)].map(value => value.toString(16).padStart(2, "0")).join("");
}
export function MaterialAssetUpload({ target, label, files = [], onDone }: Props) {
  const [phase, setPhase] = useState<Phase>("choose"), [error, setError] = useState("");
  const [progress, setProgress] = useState(0), [filename, setFilename] = useState("");
  const [preview, setPreview] = useState<ConfigPreview | null>(null), [column, setColumn] = useState("");
  const queue = useRef<File[]>(files), position = useRef(0), saved = useRef(0), currentTarget = useRef(target);
  const uploadId = useRef<string | null>(null), controller = useRef<AbortController | null>(null);
  const working = useRef<Promise<void> | null>(null), alive = useRef(true);
  const config = target.kind === "config";
  const transfer = async (): Promise<void> => {
    const abort = new AbortController(); controller.current = abort;
    setPhase("uploading"); setError("");
    try {
      while (position.current < queue.current.length) {
        const file = queue.current[position.current]; setFilename(file.name); setProgress(0);
        const limit = (config ? 32 : 100) * 1024 * 1024;
        if (file.size === 0 || file.size > limit) throw new Error(`Choose a file under ${config ? 32 : 100} MiB`);
        const chunkSize = 1024 * 1024, hashes: string[] = [];
        // Fingerprint the ordered chunk digests: never allocate a 70–100 MB ArrayBuffer.
        for (let offset = 0; offset < file.size; offset += chunkSize) {
          hashes.push(await digest(file.slice(offset, offset + chunkSize))); abort.signal.throwIfAborted();
        }
        const hash = await digest(new Blob([hashes.join("")])); abort.signal.throwIfAborted();
        let state = await materialAssets.startUpload(currentTarget.current, file, hash, abort.signal);
        uploadId.current = state.uploadId; setProgress(Math.round(state.uploadedBytes / file.size * 100));
        for (let part = 1; part <= state.totalChunks; part++) {
          if (state.receivedChunks.includes(part)) continue;
          const chunk = file.slice((part - 1) * state.chunkSize, part * state.chunkSize);
          const chunkHash = hashes[part - 1]; abort.signal.throwIfAborted();
          state = await materialAssets.uploadPart(state.uploadId, part, chunk, chunkHash, abort.signal);
          setProgress(Math.round(state.uploadedBytes / file.size * 100));
        }
        if (config) {
          const result = await materialAssets.previewUpload(state.uploadId, abort.signal);
          if (alive.current) { setPreview(result); setColumn(result.suggestedColumn === null || !result.suggestedSheet ? "" : columnKey({ sheet: result.suggestedSheet, column: result.suggestedColumn })); setPhase("ready"); }
          return;
        }
        abort.signal.throwIfAborted(); setPhase("saving");
        const result = await materialAssets.saveUpload(state.uploadId, abort.signal);
        currentTarget.current = { ...currentTarget.current, groupId: result.groupId, rowVersion: result.rowVersion ?? 0 };
        saved.current++; position.current++; uploadId.current = null;
        if (alive.current) setPhase("uploading");
      }
      if (alive.current) onDone(saved.current, false, currentTarget.current);
    } catch (cause) {
      if (alive.current && controller.current === abort && !abort.signal.aborted) { setError(errorMessage(cause)); setPhase("paused"); }
    }
  };
  const start = (): void => { working.current = transfer(); };
  useEffect(() => {
    alive.current = true;
    if (files.length) start();
    return () => { alive.current = false; controller.current?.abort(); };
  }, []);
  const pause = async (): Promise<void> => {
    setPhase("pausing"); controller.current?.abort(); await working.current;
    if (alive.current) setPhase("paused");
  };
  const cancel = async (): Promise<void> => {
    if (phase === "saving" || phase === "cancelling") return;
    setPhase("cancelling"); controller.current?.abort(); await working.current;
    try {
      const result = uploadId.current ? await materialAssets.cancelUpload(uploadId.current) : { cancelled: true, saved: false };
      if (alive.current) onDone(saved.current + (result.saved ? 1 : 0), result.cancelled, currentTarget.current);
    } catch (cause) { if (alive.current) { setError(errorMessage(cause)); setPhase("paused"); } }
  };
  const selected = preview?.columns.find(item => columnKey(item) === column);
  const saveConfig = async (): Promise<void> => {
    if (!uploadId.current || !selected || !selected.matchesTarget || selected.issues.length) return;
    const abort = new AbortController(); controller.current = abort; setPhase("saving"); setError("");
    try { await materialAssets.saveUpload(uploadId.current, abort.signal, selected.column, selected.sheet); if (alive.current) onDone(1, false); }
    catch (cause) { if (alive.current) { setError(errorMessage(cause)); setPhase("ready"); } }
  };
  return <ConfirmDialog title={config ? "Upload configuration" : "Upload photos"}
    description={`${label} · ${filename || (config ? "XLSX" : target.colourKey.split(":").slice(1).join(":"))}`} cancelLabel="Cancel upload" confirmLabel={phase === "paused" ? "Resume" : "Save version"}
    loadingLabel={phase === "pausing" ? "Pausing…" : phase === "cancelling" ? "Cancelling…" : "Saving…"} submitting={phase === "saving" || phase === "cancelling" || phase === "pausing"}
    confirmDisabled={phase !== "paused" && !(phase === "ready" && selected?.matchesTarget && selected.filledCount > 0 && !selected.issues.length)}
    error={error ? { title: "Not completed", message: error } : null}
    onCancel={() => void cancel()} onConfirm={() => phase === "paused" ? start() : void saveConfig()}>
    {config && phase === "choose" ? <label className="mw-form-label">XLSX<input type="file" accept=".xlsx" onChange={event => {
      const file = event.target.files?.[0]; if (!file) return;
      queue.current = [file]; setPreview(null); setColumn(""); start();
    }} /></label> : null}
    {config && phase === "choose" ? <a className="mw-button" href="/material-configuration-template.xlsx" download>Download format</a> : null}
    {selected && !selected.filledCount ? <p role="alert">This material column has no values. Fill it before saving.</p> : null}
    {phase !== "choose" ? <div className="mw-upload-progress"><progress aria-label="Upload progress" max={100} value={progress} /><span>{progress}% · {Math.min(position.current + 1, queue.current.length)}/{queue.current.length}</span>
      {phase === "uploading" ? <button type="button" onClick={() => void pause()}>Pause</button> : null}
      {phase === "paused" ? <span role="status">Paused</span> : null}</div> : null}
    {preview ? <label className="mw-form-label">Configuration column<select aria-label="Configuration column" value={column} disabled={phase === "saving"} onChange={event => setColumn(event.target.value)}>
      <option value="">Choose…</option>{preview.columns.map(item => <option key={columnKey(item)} value={columnKey(item)} disabled={!item.matchesTarget}>{item.sheet} · {item.name}{item.materials.includes(item.name) ? "" : ` · ${item.materials.join(", ")}`}{item.hidden ? ` · Hidden` : ""}</option>)}
    </select></label> : null}
    {selected?.issues.length ? <div role="alert">{selected.issues.map(issue => <p key={issue}>{issue}</p>)}</div> : null}
    {selected ? <section aria-label="Configuration preview"><strong>{selected.featureCount} configuration items</strong><div className="mw-table-scroll"><table className="mw-table"><thead><tr><th>Feature</th><th>Value</th><th>Source</th></tr></thead><tbody>{selected.sample.map(cell => <tr key={JSON.stringify([cell.category, cell.feature_name, cell.source_row])}><th><small>{cell.category}</small>{cell.feature_name_en || cell.feature_name}</th><td>{configurationValue(cell)}</td><td title={`${cell.source_sheet}!${cell.source_column}${cell.source_row}`} aria-label={`${cell.source_sheet}!${cell.source_column}${cell.source_row}`}>{cell.source_column}{cell.source_row}</td></tr>)}</tbody></table></div></section> : null}
    {preview?.warnings.length ? <details><summary>Source warnings ({preview.warnings.length})</summary>{preview.warnings.map((warning, index) => <p key={index}>{warning}</p>)}</details> : null}
  </ConfirmDialog>;
}
