import { useEffect, useRef, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { useAuth } from "../contexts/AuthContext";
import { materialAssets } from "../api/materialAssets";
import type { AssetCatalog, AssetMaterial, AssetUploadTarget, ConfigComparison, MaterialAssetRequest } from "../types/materialAssets";
import { MaterialAssetInspector } from "../components/orderGenius/MaterialAssetInspector";
import { MaterialConfigurationComparison } from "../components/orderGenius/MaterialConfigurationComparison";
import { MaterialAssetTrash } from "../components/orderGenius/MaterialAssetTrash";
import { MaterialAssetDownload } from "../components/orderGenius/MaterialAssetDownload";
import { errorMessage, formatBytes } from "../components/orderGenius/materialAssetUi";
import { MaterialAssetCapacity } from "../components/orderGenius/MaterialAssetCapacity";
import { LoadingSurface } from "../components/LoadingSurface";
import { orderGeniusPowertrainColor } from "../utils/orderGeniusBomAdmin";
import "../components/orderGenius/MaterialWorkspace.css";

function requestedMaterials(value: string | null): string[][] {
  if (!value) return [];
  try {
    const parsed: unknown = JSON.parse(value);
    return Array.isArray(parsed) ? parsed.filter((item): item is string[] => Array.isArray(item) && item.length === 3 && item.every(part => typeof part === "string")) : [];
  } catch { return []; }
}
interface Props { request?: MaterialAssetRequest; onClose?: () => void }
export function MaterialAssetsPage({ request, onClose }: Props) {
  const { user, token, profileLoaded } = useAuth();
  const scope = JSON.stringify([token, user?.username, user?.role, user?.primaryCountry, user?.secondaryCountries, user?.brands]);
  if (!profileLoaded || !user) return <LoadingSurface mode="overlay" label="Loading materials…" />;
  if (!["order_filler", "editor", "admin", "developer"].includes(user.role)) return <div role="alert">403 · Not authorized</div>;
  return <MaterialAssetsWorkspace key={scope} scope={scope} editor={user.role !== "order_filler"} request={request} onClose={onClose} />;
}
function MaterialAssetsWorkspace({ scope, editor, request, onClose }: Props & { scope: string; editor: boolean }) {
  const [params] = useSearchParams();
  const requested = request ? JSON.stringify(request.materials.map(m => [m.brand, m.modelName, m.bomTemplate])) : params.get("materials");
  const compareRequested = request ? request.compare : params.get("compare") === "1";
  const [catalog, setCatalog] = useState<AssetCatalog | null>(null), [error, setError] = useState("");
  const [selected, setSelected] = useState<string[]>([]), [focus, setFocus] = useState<string | null>(null);
  const [query, setQuery] = useState(""), [historical, setHistorical] = useState(false), [revision, setRevision] = useState(0);
  const [comparison, setComparison] = useState<ConfigComparison | null>(null), [comparing, setComparing] = useState(false);
  const [trash, setTrash] = useState(false);
  const [downloading, setDownloading] = useState(false);
  const pendingRead = useRef<AbortController | null>(null);
  const readCatalog = async (abort: AbortController): Promise<AssetCatalog> => {
    pendingRead.current?.abort();
    pendingRead.current = abort;
    const result = await materialAssets.catalog(abort.signal);
    abort.signal.throwIfAborted();
    setCatalog(result);
    return result;
  };
  const reload = async (target?: AssetUploadTarget): Promise<void> => {
    const result = await readCatalog(new AbortController());
    setComparison(null);
    if (target && target.kind !== "config") {
      const link = result.bindings.find(b => b.materialKey === target.materialKey && b.kind === target.kind && b.colourKey === target.colourKey);
      const group = result.groups.find(g => g.id === link?.groupId);
      if (!group?.files.length || group.id !== target.groupId || group.rowVersion < target.rowVersion) {
        throw new Error("Could not verify the uploaded photos on this material and colour.");
      }
    }
  };
  useEffect(() => {
    const abort = new AbortController(); setError("");
    void readCatalog(abort).then(data => {
      if (abort.signal.aborted) return;
      const identities = requestedMaterials(requested);
      const keys = [...new Set(identities.flatMap(parts => data.materials.filter(m => parts[0] === m.brand && parts[1] === m.modelName && parts[2] === m.bomTemplate).map(m => m.key)))];
      setSelected(previous => identities.length ? keys.slice(0, 8) : previous.filter(key => data.materials.some(m => m.key === key)));
      setFocus(previous => keys[0] ?? (data.materials.some(m => m.key === previous) ? previous : data.materials.find(m => !m.historical)?.key ?? data.materials[0]?.key ?? null));
      if (keys.some(key => data.materials.find(m => m.key === key)?.historical)) setHistorical(true);
      if (compareRequested && keys.length >= 2) {
        setComparing(true);
        void materialAssets.compare(keys.slice(0, 8), abort.signal).then(result => { if (!abort.signal.aborted) setComparison(result); })
          .catch(e => { if (!abort.signal.aborted) setError(errorMessage(e)); }).finally(() => { if (!abort.signal.aborted) setComparing(false); });
      }
    }).catch(e => { if (!abort.signal.aborted) setError(errorMessage(e)); });
    return () => pendingRead.current?.abort();
  }, [requested, compareRequested, revision]);
  const material = catalog?.materials.find(m => m.key === focus);
  const visible = catalog?.materials.filter(m => `${m.brand} ${m.modelName} ${m.bomTemplate} ${m.version} ${m.powertrain ?? ""}`.toLowerCase().includes(query.toLowerCase().trim())) ?? [];
  const renderModels = (items: AssetMaterial[]) => {
    const models = new Map<string, AssetMaterial[]>();
    for (const m of items) { const key = `${m.brand} · ${m.modelName}`; models.set(key, [...(models.get(key) ?? []), m]); }
    return [...models].sort(([a], [b]) => a.localeCompare(b)).map(([model, members]) => <div className="mw-model-group" key={model}><h3>{model}</h3>{members.sort((a, b) => a.version.localeCompare(b.version) || a.bomTemplate.localeCompare(b.bomTemplate)).map(m => <div key={m.key} className={`mw-material-item${focus === m.key ? " is-current" : ""}`} style={{ borderLeftColor: orderGeniusPowertrainColor(m.powertrain) }}>
      <input type="checkbox" aria-label={`Compare ${m.bomTemplate}`} checked={selected.includes(m.key)} disabled={!selected.includes(m.key) && selected.length >= 8} onChange={e => { setSelected(keys => e.target.checked ? [...keys, m.key] : keys.filter(key => key !== m.key)); setComparison(null); }} />
      <button type="button" className="mw-link" onClick={() => { setFocus(m.key); setComparison(null); }}><strong>{m.bomTemplate}</strong><small>{m.version} · {m.powertrain}</small></button>
      <span title="Configuration / exterior / interior" className="mw-asset-counts">{catalog?.bindings.some(b => b.materialKey === m.key && b.kind === "config") ? "▤" : "—"} · {catalog?.bindings.filter(b => b.materialKey === m.key && b.kind !== "config").length}</span>
    </div>)}</div>);
  };
  const compare = async (): Promise<void> => {
    setComparing(true); setError(""); setComparison(null);
    try { setComparison(await materialAssets.compare(selected)); } catch (e) { setError(errorMessage(e)); } finally { setComparing(false); }
  };
  return <section className={`mw-workspace${onClose ? " is-embedded" : ""}`}>
    <header className="mw-page-header"><h1>Material Assets</h1>
      {catalog ? <div className="mw-assets-usage">
        {catalog.activeCapacity ? <MaterialAssetCapacity label="In use" {...catalog.activeCapacity} />
          : <span>In use · {formatBytes(catalog.usedBytes)}</span>}
        {catalog.trashCapacity ? <MaterialAssetCapacity label="Recycle bin" {...catalog.trashCapacity} /> : null}
      </div> : null}
      <span className="mw-spacer" /><button type="button" disabled={!catalog} onClick={() => setDownloading(true)}>Download</button>{editor ? <button type="button" onClick={() => setTrash(true)}>Recycle bin</button> : null}<button type="button" onClick={() => setRevision(v => v + 1)}>Reload</button>{onClose ? <button type="button" aria-label="Close Material Assets" onClick={onClose}>Close</button> : null}</header>
    {downloading && catalog ? <MaterialAssetDownload initialMonth={catalog.today.slice(0, 7)} onClose={() => setDownloading(false)} /> : null}
    {trash && editor ? <MaterialAssetTrash onClose={() => setTrash(false)} onChanged={reload} /> : null}
    {error ? <p role="alert">{error}</p> : null}
    {!catalog ? (error ? null : <LoadingSurface mode="overlay" label="Loading materials…" />) : <div className="mw-assets-layout">
      <nav className="mw-material-list" aria-label="Materials"><div className="mw-toolbar"><input type="search" aria-label="Find material" placeholder="Model, material…" value={query} onChange={e => setQuery(e.target.value)} /></div>
        <div className="mw-toolbar"><button type="button" className="mw-primary" disabled={selected.length < 2 || comparing} onClick={() => void compare()}>{comparing ? "…" : "Compare"} {selected.length || ""}</button>{selected.length ? <button type="button" onClick={() => { setSelected([]); setComparison(null); }}>Clear</button> : null}</div>
        {renderModels(visible.filter(m => !m.historical))}
        <details className="mw-historical" open={historical} onToggle={e => setHistorical(e.currentTarget.open)}><summary>Historical <span className="mw-count">{visible.filter(m => m.historical).length}</span></summary>{renderModels(visible.filter(m => m.historical))}</details>
      </nav>
      {comparison ? <div><button type="button" onClick={() => setComparison(null)}>Close comparison</button><MaterialConfigurationComparison comparison={comparison} catalog={catalog} /></div> : material ? <MaterialAssetInspector key={material.key} material={material} catalog={catalog} editor={editor} scope={scope} onReload={reload} /> : <div className="mw-empty">No authorized materials</div>}
    </div>}
  </section>;
}
