import { useEffect, useState } from "react";
import { api } from "../api/client";
import { FileDropzone } from "./upload/FileDropzone";
import type { CocLibraryState, CocSourcePreview, CocDeletePreview } from "../types/cocLibrary";

function memorySize(bytes: number | null | undefined): string {
  return bytes == null ? "Unavailable" : `${(bytes / 1024 ** 2).toFixed(1)} MiB`;
}

export function CocLibraryPanel() {
  const [library, setLibrary] = useState<CocLibraryState | null>(null);
  const [file, setFile] = useState<File | null>(null);
  const [preview, setPreview] = useState<CocSourcePreview | null>(null);
  const [deletion, setDeletion] = useState<CocDeletePreview | null>(null);
  const [replacements, setReplacements] = useState<Set<string>>(new Set());
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState("");
  const [error, setError] = useState("");
  const indexing = library?.items.some((s) => s.status === "indexing" && s.job.status !== "failed") ?? false;

  async function reload(): Promise<void> { setLibrary(await api.cocLibrary()); }
  async function action(work: () => Promise<void>): Promise<void> {
    setBusy(true); setError("");
    try { await work(); await reload(); }
    catch { setError("Could not complete this action. Refresh and preview again. Contact an administrator if indexing failed."); }
    finally { setBusy(false); }
  }
  useEffect(() => {
    let active = true;
    const refresh = (): void => { void api.cocLibrary().then((state) => { if (active) setLibrary(state); }).catch(() => { if (active) setError("Cannot read the library. Refresh or contact an administrator."); }); };
    refresh();
    const timer = indexing ? window.setInterval(refresh, 2500) : null;
    return () => { active = false; if (timer !== null) window.clearInterval(timer); };
  }, [indexing]);

  return <section style={{ display: "grid", gap: 12 }}>
    <p>One shared library · {library?.vinCount ?? 0} VINs. Nested ZIP/RAR archives are supported. VINs are matched by PDF filename, not contents.</p>
    {library?.configured ? <p>Library disk {memorySize(library.libraryBytes)} · Disk free {memorySize(library.diskFreeBytes)}. Only one source is indexed at a time. Originals and cached PDFs are retained. Temporary files are removed on completion or failure.</p> : null}
    {library && !library.configured ? <p role="alert">Persistent storage is not configured. Contact an administrator.</p> : null}
    {error ? <div role="alert">{error} <button type="button" disabled={busy} onClick={() => void action(reload)}>Refresh</button></div> : null}
    {notice ? <p role="status">{notice}</p> : null}
    <FileDropzone accept=".zip,.rar" label="Append source" hint="ZIP / RAR · nested archives supported" file={file} onFile={setFile} onClear={() => setFile(null)} />
    <button type="button" disabled={busy || indexing || !file || !library?.configured} onClick={() => void action(async () => {
      if (!file) return;
      const id = await api.cocUploadFile(file, (done, count) => setNotice(`Uploading ${done}/${count}`));
      const result = await api.cocLibraryImport(id).catch(async (reason: unknown) => {
        await api.cocDiscardUpload(id).catch(() => undefined);
        throw reason;
      });
      setFile(null); setNotice(result.needsReview ? "Existing source reused. Preview to enable missing VINs." : result.duplicate ? "Source already exists" : "Indexing. Preview when ready.");
    })}>Upload & index</button>
    <div style={{ maxHeight: 300, overflow: "auto" }}>
      {library?.items.map((source) => <div key={source.id} style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", padding: "8px 0", borderBottom: "1px solid #dbe6f4" }}>
        <span style={{ flex: 1 }}>{source.filename} · {source.job.pdfCount ?? source.pdfCount} PDF · {({ indexing: "Indexing", review: "Review", active: "Active", failed: "Failed" })[source.status]}</span>
        {source.resources ? <small>Index RAM {source.resources.status === "finished" ? "Stopped" : memorySize(source.resources.rssBytes)} · Peak {memorySize(source.resources.peakRssBytes)} · Warning {memorySize(source.resources.rssWarningBytes)} · Limit {memorySize(source.resources.rssLimitBytes)}</small> : null}
        {source.job.invalidCount ? <small>{source.job.invalidCount} invalid VIN filenames skipped. Check the archive and upload again.</small> : null}
        {source.status === "failed" || source.job.status === "failed" ? <small>Indexing stopped. The original source is retained. Check memory, disk limits and archive support, then delete and retry with a smaller ZIP.</small> : null}
        {source.status === "review" ? <button type="button" disabled={busy} onClick={() => void action(async () => { setPreview(await api.cocLibraryPreview(source.id)); setDeletion(null); setReplacements(new Set()); })}>Preview</button> : null}
        <button type="button" disabled={busy || (source.status === "indexing" && source.job.status !== "failed")} onClick={() => void action(async () => { setDeletion(await api.cocLibraryDeletePreview(source.id)); setPreview(null); })}>Delete source</button>
      </div>)}
    </div>
    {preview ? <section>
      <p>{preview.items.filter((r) => r.status === "new").length} new · {preview.items.filter((r) => r.status === "duplicate").length} duplicate · {preview.items.filter((r) => r.status === "conflict").length} conflicts</p>
      <p>Different PDF replacement may affect {preview.affectedVehicles} vehicles in {preview.affectedPis.length} PIs: {preview.affectedPis.join(", ") || "—"}. Unselected conflicts keep the original PDF.</p>
      <div style={{ maxHeight: 250, overflow: "auto" }}>{preview.items.filter((row) => row.status === "conflict" || row.status === "invalid").map((row) => <label key={row.vin} style={{ display: "block" }}>
        <input type="checkbox" disabled={row.status === "invalid" || busy} checked={replacements.has(row.vin)} onChange={(event) => setReplacements((old) => { const next = new Set(old); if (event.target.checked) next.add(row.vin); else next.delete(row.vin); return next; })} /> {row.vin} · {row.status === "invalid" ? "Conflicting PDFs in this source. Repack and upload again." : `Replace ${row.oldSha?.slice(0, 8)} → ${row.newSha.slice(0, 8)}`}
      </label>)}</div>
      <button type="button" disabled={busy || preview.items.some((r) => r.status === "invalid")} onClick={() => void action(async () => { await api.cocLibraryActivate(preview, [...replacements]); setPreview(null); setNotice("Library updated. Refresh the library on the PI page."); })}>Confirm append{replacements.size ? ` + replace ${replacements.size}` : ""}</button>
      <button type="button" onClick={() => setPreview(null)}>Cancel</button>
    </section> : null}
    {deletion ? <section role="alert">
      <p>Delete entire source? {deletion.lostCount} VINs will lose PDF access; {deletion.affectedVehicles} vehicles will lose their PDFs. Affected PIs: {deletion.affectedPis.join(", ") || "—"}. Previous PDFs will not be restored. VIN and PI records are retained.</p>
      <button type="button" disabled={busy} onClick={() => void action(async () => { await api.cocLibraryDelete(deletion); setDeletion(null); setNotice("Source removed. To restore it, upload the original archive again."); })}>Confirm delete</button>
      <button type="button" onClick={() => setDeletion(null)}>Cancel</button>
    </section> : null}
  </section>;
}
