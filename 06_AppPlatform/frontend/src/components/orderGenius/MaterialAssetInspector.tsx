import { useEffect, useState } from "react";
import { ConfirmDialog } from "../ConfirmDialog";
import { ModelFilm } from "../ModelFilm";
import { materialAssets, saveAssetBlob } from "../../api/materialAssets";
import type { AssetCatalog, AssetColour, AssetGroup, AssetKind, AssetLinkChange, AssetMaterial, AssetUploadTarget, AssetVersion, ConfigDetails } from "../../types/materialAssets";
import { parseOrderGeniusColourSwatch } from "../../utils/orderGeniusColourSwatch";
import { configurationValue, errorMessage } from "./materialAssetUi";
import { MaterialPhotoThumbnail, MaterialPhotoViewer } from "./MaterialPhotoViewer";
import { MaterialAssetUpload } from "./MaterialAssetUpload";
import { InteriorSwatchEditor } from "./InteriorSwatchEditor";
interface Props { material: AssetMaterial; catalog: AssetCatalog; editor: boolean; scope: string; onReload: (target?: AssetUploadTarget) => Promise<void> }
export function MaterialAssetInspector({ material, catalog, editor, scope, onReload }: Props) {
  const [busy, setBusy] = useState(false), [error, setError] = useState("");
  const [photo, setPhoto] = useState<AssetGroup | null>(null), [config, setConfig] = useState<AssetVersion | null>(null);
  const [upload, setUpload] = useState<{ target: AssetUploadTarget; files: File[] } | null>(null), [notice, setNotice] = useState("");
  const [details, setDetails] = useState<ConfigDetails | null>(null);
  const [reuse, setReuse] = useState<AssetGroup | null>(null), [targets, setTargets] = useState<string[]>([]);
  const [reuseConfig, setReuseConfig] = useState<string | null>(null);
  const [remove, setRemove] = useState<{ message: string; run: () => Promise<unknown> } | null>(null);
  const bindings = catalog.bindings.filter(b => b.materialKey === material.key);
  const boundConfig = bindings.find(b => b.kind === "config");
  const currentVersion = catalog.versions.find(v => v.id === boundConfig?.versionId);
  const versions = catalog.versions.filter(v => (v.brand === material.brand && v.modelName === material.modelName && v.bomTemplate === material.bomTemplate) || v.id === boundConfig?.versionId).sort((a, b) => b.number - a.number);
  const reusableConfigs = catalog.versions.filter(v => v.brand === material.brand && v.modelName === material.modelName && v.id !== currentVersion?.id);
  const canWrite = editor && !material.issues.length;
  const act = async (action?: () => Promise<unknown>, notice = "", target?: AssetUploadTarget): Promise<void> => {
    if (busy) return; setBusy(true); setError(""); setNotice("");
    try {
      await action?.(); setRemove(null); setReuse(null); setReuseConfig(null); setUpload(null);
      try { await onReload(target); setNotice(notice); }
      catch (e) { setError(`Refresh failed; reload to verify before repeating. ${errorMessage(e)}`); }
    }
    catch (e) { setError(errorMessage(e)); } finally { setBusy(false); }
  };
  useEffect(() => {
    if (!config) return;
    const controller = new AbortController(); setDetails(null);
    void materialAssets.config(config.id, controller.signal).then(setDetails).catch(e => { if (!controller.signal.aborted) setError(errorMessage(e)); });
    return () => controller.abort();
  }, [config]);
  const change = (target: AssetMaterial, kind: AssetKind, key: string, groupId: string | null, versionId: string | null = null): AssetLinkChange => ({
    materialKey: target.key, kind, colourKey: key, groupId, versionId,
    rowVersion: catalog.bindings.find(b => b.materialKey === target.key && b.kind === kind && b.colourKey === key)?.rowVersion ?? 0,
  });
  const eligible = reuse ? catalog.materials.filter(m => m.brand === reuse.brand && m.modelName === reuse.modelName && !m.issues.length && (reuse.kind === "exterior" ? m.colours : m.interiors).some(c => c.key === reuse.colourKey)) : [];
  const renderSlot = (colour: AssetColour, kind: "exterior" | "interior") => {
    const binding = bindings.find(b => b.kind === kind && b.colourKey === colour.key);
    const group = catalog.groups.find(g => g.id === binding?.groupId);
    const available = catalog.groups.filter(g => g.brand === material.brand && g.modelName === material.modelName && g.kind === kind && g.colourKey === colour.key);
    return <div className="mw-colour-card" key={colour.key}>
      <div className="mw-toolbar"><span className="mw-swatch" style={{ background: parseOrderGeniusColourSwatch(kind === "interior" ? group?.interiorHex : colour.hex).background }} /><strong>{colour.code ?? colour.name}</strong><span className="mw-muted">{colour.name !== colour.code ? colour.name : ""}</span></div>
      {group ? <MaterialPhotoThumbnail group={group} scope={scope} onClick={() => setPhoto(group)} /> : <div className="mw-gallery-empty">No photos</div>}
      {canWrite ? <>
        {kind === "interior" && group ? <InteriorSwatchEditor key={`${group.id}:${group.rowVersion}`} group={group}
          busy={busy} onSave={hex => void act(() => materialAssets.saveInteriorSwatch(group.id, group.rowVersion, hex))} /> : null}
        <select aria-label={`Photo group ${kind} ${colour.code ?? colour.name}`} disabled={busy} value={group?.id ?? ""} onChange={e => { const id = e.target.value; if (!id) setRemove({ message: "Unlink this material? Shared originals stay available.", run: () => materialAssets.bind([change(material, kind, colour.key, null)]) }); else void act(() => materialAssets.bind([change(material, kind, colour.key, id)])); }}>
          <option value="">Unlinked</option>{available.map(g => <option key={g.id} value={g.id}>{g.name} · {g.files.length}</option>)}
        </select>
        <div className="mw-toolbar"><label className="mw-button">{group ? "Add photos" : "Upload photos"}<input type="file" accept=".jpg,.jpeg,.png,.gif,.webp,.bmp,.tif,.tiff,.avif,.heic,.heif" multiple disabled={busy || !!upload} onChange={e => {
          const files = Array.from(e.target.files ?? []); e.target.value = ""; if (!files.length) return;
          setNotice("");
          if (files.length > 16) { setError("Choose at most 16 photos"); return; }
          setUpload({ target: { materialKey: material.key, kind, colourKey: colour.key, groupId: group?.id ?? null, rowVersion: group?.rowVersion ?? binding?.rowVersion ?? 0 }, files });
        }} /></label>
        {group ? <button type="button" disabled={busy} onClick={() => { setReuse(group); setTargets([]); }}>Reuse…</button> : null}</div>
        {group ? <details><summary>Shared photos <span className="mw-count">{group.references.length}</span></summary>
          <div className="mw-originals">{group.files.map(f => <div className="mw-original-card" key={f.id}><span>{f.filename}</span><button type="button" className="mw-remove" aria-label={`Move to recycle bin ${f.filename}`} disabled={busy} onClick={() => setRemove({ message: `Move this shared photo to the recycle bin? ${group.references.length} material links are affected.`, run: () => materialAssets.deletePhoto(f.id, group.rowVersion) })}>×</button></div>)}</div>
        </details> : null}
      </> : null}
    </div>;
  };
  return <aside className="mw-inspector" aria-label={material.bomTemplate}>
    <header>
      <div className="mw-toolbar">
        <span className="mw-muted">{material.brand} · {material.modelName}</span>
        <ModelFilm brand={material.brand} model={material.modelName} powertrain={material.powertrain} />
      </div>
      <h2>{material.bomTemplate}</h2>
      <div className="mw-product-fields"><span>{material.version}</span><span>{material.powertrain}</span><span>{material.effectiveFrom ?? "—"} → {material.effectiveTo ?? "∞"}</span></div>
    </header>
    {material.issues.length ? <p role="alert">{material.issues.join(" · ")}</p> : null}
    {error && !upload && !remove && !reuse && !config && reuseConfig === null ? <p role="alert">{error}</p> : null}
    {notice ? <div role="status">{notice}</div> : null}
    <section><div className="mw-toolbar"><h3>Configuration</h3><span className="mw-spacer" />{canWrite && reusableConfigs.length ? <button type="button" disabled={busy} onClick={() => { setReuseConfig(""); setError(""); }}>Reuse configuration</button> : null}{canWrite ? <button type="button" disabled={busy} onClick={() => { setNotice(""); setUpload({ target: { materialKey: material.key, kind: "config", colourKey: "", groupId: null, rowVersion: boundConfig?.rowVersion ?? 0 }, files: [] }); setError(""); }}>{currentVersion ? "Update" : "Upload"}</button> : null}</div>
      {currentVersion ? <div className="mw-original-card mw-current-config"><button type="button" className="mw-config-card" onClick={() => { setConfig(currentVersion); setError(""); }}><strong>{currentVersion.files[0]?.filename} <span>v{currentVersion.number}</span></strong><small>{currentVersion.id}</small></button>{canWrite ? <button type="button" className="mw-remove" aria-label="Move current configuration to recycle bin" disabled={busy} onClick={() => setRemove({ message: `Move this configuration to the recycle bin? ${currentVersion.references.length} linked materials lose access until restored. Version history stays saved.`, run: () => materialAssets.deleteConfig(currentVersion.id) })}>×</button> : null}</div> : <span className="mw-muted">Not linked</span>}
      {versions.length ? <details><summary>Versions <span className="mw-count">{versions.length}</span></summary>{versions.map(v => <div key={v.id} className="mw-version"><button type="button" className="mw-link" onClick={() => { setConfig(v); setError(""); }}>v{v.number} · {v.files[0]?.filename}</button><small>{v.createdAt.slice(0, 10)}</small>
        {canWrite && v.id !== currentVersion?.id ? <button type="button" disabled={busy} onClick={() => void act(() => materialAssets.bind([change(material, "config", "", null, v.id)]))}>Use</button> : null}
        {canWrite ? <button type="button" className="mw-remove" aria-label={`Move configuration to recycle bin v${v.number}`} disabled={busy} onClick={() => setRemove({ message: `Move v${v.number} to the recycle bin? Linked comparisons become unavailable until restored; version history stays saved.`, run: () => materialAssets.deleteConfig(v.id) })}>×</button> : null}
      </div>)}{canWrite && currentVersion ? <button type="button" onClick={() => setRemove({ message: "Unlink this configuration? Existing versions and originals stay saved.", run: () => materialAssets.bind([change(material, "config", "", null)]) })}>Unlink configuration</button> : null}</details> : null}
    </section>
    <section><h3>Exterior</h3><div className="mw-colours">{material.colours.map(c => renderSlot(c, "exterior"))}</div></section>
    <section><h3>Interior</h3><div className="mw-colours">{material.interiors.map(c => renderSlot(c, "interior"))}</div></section>
    {canWrite ? <details><summary>Unlinked model albums</summary>{catalog.groups.filter(g => g.brand === material.brand && g.modelName === material.modelName && !g.references.length).map(g => <div className="mw-version" key={g.id}><button type="button" onClick={() => setPhoto(g)}>{g.name}</button><button type="button" className="mw-remove" aria-label={`Move album to recycle bin ${g.name}`} disabled={busy} onClick={() => setRemove({ message: `Move ${g.name} and its photos to the recycle bin?`, run: () => materialAssets.deleteGroup(g.id, g.rowVersion) })}>×</button></div>)}</details> : null}
    {photo ? <MaterialPhotoViewer group={photo} scope={scope} onClose={() => setPhoto(null)} /> : null}
    {reuseConfig !== null ? <ConfirmDialog title="Reuse configuration" description={material.bomTemplate} cancelLabel="Cancel" confirmLabel="Use configuration" loadingLabel="Saving…" submitting={busy} confirmDisabled={!reuseConfig} error={error ? { title: "Not saved", message: error } : null} onCancel={() => setReuseConfig(null)} onConfirm={() => void act(() => materialAssets.bind([change(material, "config", "", null, reuseConfig)]))}>
      <label className="mw-form-label">Source version<select aria-label="Source version" value={reuseConfig} onChange={event => setReuseConfig(event.target.value)}><option value="">Choose…</option>{reusableConfigs.map(version => <option value={version.id} key={version.id}>{version.bomTemplate} · {version.files[0]?.filename} · v{version.number}</option>)}</select></label>
    </ConfirmDialog> : null}
    {upload ? <MaterialAssetUpload target={upload.target} label={material.bomTemplate} files={upload.files} onDone={(saved, cancelled, target) => {
      if (!saved) { setUpload(null); return; }
      void act(undefined, `Saved ${saved}${cancelled ? " · remaining uploads cancelled" : ""}`, target);
    }} /> : null}
    {config ? <ConfirmDialog title={`${material.bomTemplate} · v${config.number}`} description={config.id} cancelLabel="Close" confirmLabel="Download original" loadingLabel="Downloading…" submitting={busy} confirmDisabled={!config.files.length} error={error ? { title: "Unable to load", message: error } : null} onCancel={() => setConfig(null)} onConfirm={() => { setBusy(true); void materialAssets.download(config.files.map(f => f.id)).then(blob => saveAssetBlob(blob, `${material.bomTemplate.replaceAll("*", "_")}-config.zip`)).catch(e => setError(errorMessage(e))).finally(() => setBusy(false)); }}>
      <div className="mw-source">{config.source} · {config.files[0]?.filename} · SHA256 {config.files[0]?.sha256}</div><div className="mw-table-scroll"><table className="mw-table"><thead><tr><th>Feature</th><th>Value</th><th>Source</th></tr></thead><tbody>{details?.values.map(cell => <tr key={JSON.stringify([cell.category, cell.feature_name])}><td>{cell.category} / {cell.feature_name_en || cell.feature_name}</td><td>{configurationValue(cell)}</td><td>{cell.source_sheet ?? "Source sheet"}!{cell.source_column}{cell.source_row}</td></tr>)}</tbody></table></div>
    </ConfirmDialog> : null}
    {reuse ? <ConfirmDialog title={`Reuse · ${reuse.name}`} description={`${reuse.modelName} · ${reuse.colourKey.replace(/^(code|name):/, "")}`} cancelLabel="Cancel" confirmLabel={`Apply to ${targets.length}`} loadingLabel="Saving…" submitting={busy} confirmDisabled={!targets.length || targets.length > 100} error={error ? { title: "Not saved", message: error } : null} onCancel={() => setReuse(null)} onConfirm={() => void act(() => materialAssets.bind(eligible.filter(m => targets.includes(m.key)).map(m => change(m, reuse.kind, reuse.colourKey, reuse.id))))}>
      <label className="mw-target"><input type="checkbox" checked={eligible.length > 0 && targets.length === eligible.length} disabled={busy || !eligible.length}
        ref={element => { if (element) element.indeterminate = targets.length > 0 && targets.length < eligible.length; }}
        onChange={e => setTargets(e.target.checked ? eligible.map(m => m.key) : [])} />Select all compatible materials</label>
      {targets.length > 100 ? <p role="alert">Select up to 100 per save.</p> : null}
      {eligible.map(m => <label className="mw-target" key={m.key}><input type="checkbox" checked={targets.includes(m.key)} onChange={e => setTargets(values => e.target.checked ? [...values, m.key] : values.filter(k => k !== m.key))} /><strong>{m.bomTemplate}</strong><span>{m.version}</span>{m.historical ? <small>Historical</small> : null}</label>)}
    </ConfirmDialog> : null}
    {remove ? <ConfirmDialog title="Confirm removal" description={remove.message} tone="danger" cancelLabel="Cancel" confirmLabel="Confirm" loadingLabel="Removing…" submitting={busy} error={error ? { title: "Not removed", message: error } : null} onCancel={() => setRemove(null)} onConfirm={() => void act(remove.run)} /> : null}
  </aside>;
}
