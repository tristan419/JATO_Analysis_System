import { useState } from "react";
import { api } from "../../api/client";
import { ConfirmDialog, type ConfirmDialogError } from "../ConfirmDialog";

export function WvtaReferenceUpload({ onSaved }: { onSaved: () => void }) {
  const [file, setFile] = useState<File | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<ConfirmDialogError | null>(null);
  const [message, setMessage] = useState("");
  async function save(): Promise<void> {
    if (!file || submitting) return;
    setSubmitting(true); setError(null); setMessage("");
    try {
      const digest = await crypto.subtle.digest("SHA-256", await file.arrayBuffer());
      const sha256 = Array.from(new Uint8Array(digest), (value) => value.toString(16).padStart(2, "0")).join("");
      const uploadId = await api.cocFillUploadFile(file, `wvta-reference-${sha256}`);
      const result = await api.setWvtaReference(uploadId, sha256);
      setMessage(`Reference saved: ${result.recordCount} records · ${result.cancelledCount} cancelled · ${result.reviewCount} review`);
      setFile(null); onSaved();
    } catch (cause) {
      setError({ title: "Reference save not confirmed", message: cause instanceof Error ? cause.message : "Upload or parsing failed; reload to check" });
    } finally { setSubmitting(false); }
  }
  return <div className="og-wvta-upload">
    <label>Replace WVTA reference PDF
      <input type="file" accept=".pdf" disabled={submitting} onChange={(event) => {
        const chosen = event.currentTarget.files?.[0];
        if (chosen?.name.toLowerCase().endsWith(".pdf")) { setFile(chosen); setError(null); }
        event.currentTarget.value = "";
      }} />
    </label>
    {message ? <span role="status">{message}</span> : null}
    {file ? <ConfirmDialog title="Replace WVTA reference" description={<>
      <p>{file.name}</p><p>Shared reference only. Matching authorized materials can read certificate segments. BOM dates, links, prices and PI remain unchanged</p>
      <p>Cancelled or uncertain source rows are evidence, not usable certificate periods</p>
    </>} cancelLabel="Cancel" confirmLabel="Upload reference" loadingLabel="Uploading and parsing"
      submitting={submitting} error={error} onCancel={() => setFile(null)} onConfirm={() => { void save(); }} /> : null}
  </div>;
}
