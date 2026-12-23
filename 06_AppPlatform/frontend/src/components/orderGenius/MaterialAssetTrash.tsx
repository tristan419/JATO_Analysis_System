import { useEffect, useState } from "react";
import { materialAssets } from "../../api/materialAssets";
import type { AssetTrash, AssetTrashEntry } from "../../types/materialAssets";
import { useAuth } from "../../contexts/AuthContext";
import { isAdminRole } from "../../utils/pageNavigation";
import { ConfirmDialog } from "../ConfirmDialog";
import { errorMessage, formatBytes } from "./materialAssetUi";
import { MaterialAssetCapacity } from "./MaterialAssetCapacity";

interface Props { onClose: () => void; onChanged: () => Promise<void> }
export function MaterialAssetTrash({ onClose, onChanged }: Props) {
  const canPurge = isAdminRole(useAuth().user?.role);
  const [data, setData] = useState<AssetTrash | null>(null), [folder, setFolder] = useState<"photos" | "configurations">("photos");
  const [error, setError] = useState(""), [busy, setBusy] = useState(false), [purge, setPurge] = useState<AssetTrashEntry | null>(null);
  useEffect(() => {
    const abort = new AbortController();
    void materialAssets.trash(abort.signal).then(setData).catch(cause => { if (!abort.signal.aborted) setError(errorMessage(cause)); });
    return () => abort.abort();
  }, []);
  const change = async (id: string, permanent: boolean): Promise<void> => {
    setBusy(true); setError("");
    try { await (permanent ? materialAssets.purge(id) : materialAssets.restore(id)); setPurge(null); setData(await materialAssets.trash()); await onChanged(); }
    catch (cause) { setError(errorMessage(cause)); } finally { setBusy(false); }
  };
  return <ConfirmDialog title="Recycle bin"
    description={data ? <MaterialAssetCapacity label="Recycle bin" usedBytes={data.usedBytes} maxBytes={data.maxBytes} /> : "…"}
    cancelLabel="Close" confirmLabel="Reload" loadingLabel="Processing…" submitting={busy}
    error={error ? { title: "Unable to complete", message: error } : null} onCancel={onClose} onConfirm={() => void materialAssets.trash().then(setData).catch(cause => setError(errorMessage(cause)))}>
    <div className="mw-toolbar" role="tablist" aria-label="Folders">
      {(["photos", "configurations"] as const).map(kind => <button type="button" role="tab" key={kind} aria-selected={folder === kind} onClick={() => setFolder(kind)}>{kind === "photos" ? "Photos" : "Configurations"} {data?.entries.filter(entry => entry.folder === kind).length ?? 0}</button>)}
    </div>
    <div className="mw-trash-list" role="tabpanel" aria-label={folder === "photos" ? "Photos" : "Configurations"}>
      {data?.entries.filter(entry => entry.folder === folder).map(entry => <div className="mw-trash-entry" key={entry.id}><div><strong>{entry.filename}</strong><small>{entry.modelName} · {entry.label} · {formatBytes(entry.bytes)}</small></div>
        <button type="button" disabled={busy} onClick={() => void change(entry.id, false)}>Restore</button>
        {canPurge ? <button type="button" disabled={busy} onClick={() => setPurge(entry)}>Delete permanently</button> : null}
      </div>)}
      {data && !data.entries.some(entry => entry.folder === folder) ? <div className="mw-empty">Empty</div> : null}
    </div>
    {canPurge && purge ? <ConfirmDialog title="Delete permanently?" description={`${purge.filename} · This cannot be undone.`} tone="danger"
      cancelLabel="Cancel" confirmLabel="Delete permanently" loadingLabel="…" submitting={busy}
      error={error ? { title: "Not deleted", message: error } : null} onCancel={() => setPurge(null)} onConfirm={() => void change(purge.id, true)} /> : null}
  </ConfirmDialog>;
}
