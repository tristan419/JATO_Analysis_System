import { useEffect, useRef, useState, type ReactElement } from "react";
import { Marker, type Map as StreetMap } from "maplibre-gl";
import { request } from "../api/core";
import type { Business, Point } from "./swissBusinesses";

export type MapNote = Point & { id: string; text: string };
const endpoint = "/market-scan/swiss-regions/notes";

export function SwissMapNotes({ view, notes, change, focused }: {
  view: StreetMap | null; notes: MapNote[]; change: (notes: MapNote[]) => void; focused?: Business;
}): ReactElement {
  const panel = useRef<HTMLDetailsElement>(null);
  const [placing, setPlacing] = useState(false);
  const [draft, setDraft] = useState<MapNote>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [visible, setVisible] = useState(true);

  function edit(note?: MapNote): void {
    setPlacing(false);
    setError("");
    setDraft(note);
    if (note && panel.current) {
      panel.current.open = true;
      panel.current.scrollIntoView?.({ block: "nearest" });
    }
  }

  useEffect(() => {
    if (!view || !placing) return;
    // Intercept just this placement click before layer handlers can select a canton or zoom a cluster.
    const canvas = view.getCanvasContainer();
    const pin = (event: MouseEvent): void => {
      event.stopPropagation();
      const rect = canvas.getBoundingClientRect();
      const { lng, lat } = view.unproject([event.clientX - rect.left, event.clientY - rect.top]);
      if (lng < 5.9 || lng > 10.5 || lat < 45.8 || lat > 47.9) {
        setError("请在瑞士地图范围内选点。");
        return;
      }
      edit({ id: "", text: "", lon: lng, lat });
    };
    canvas.classList.add("swiss-placing-note");
    canvas.addEventListener("click", pin, true);
    return () => {
      canvas.classList.remove("swiss-placing-note");
      canvas.removeEventListener("click", pin, true);
    };
  }, [view, placing]);

  const editing = Boolean(draft);
  useEffect(() => {
    if (!view || !visible) return;
    const pins = notes.map(note => {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "swiss-note-pin";
      button.textContent = "✎";
      button.title = note.text;
      button.disabled = editing || placing;
      button.onclick = event => { event.stopPropagation(); edit(note); };
      const marker = new Marker({ element: button, anchor: "bottom" }).setLngLat([note.lon, note.lat]).addTo(view);
      button.setAttribute("aria-label", "地图备注：" + note.text);
      return marker;
    });
    return () => pins.forEach(pin => pin.remove());
  }, [view, notes, visible, editing, placing]);

  const lat = draft?.lat, lon = draft?.lon;
  useEffect(() => {
    if (!view || lat == null || lon == null) return;
    const marker = new Marker({ color: "#dc8614" }).setLngLat([lon, lat]).addTo(view);
    return () => { marker.remove(); };
  }, [view, lat, lon]);

  async function save(remove = false): Promise<void> {
    if (!draft || busy || (remove && !window.confirm("删除这条地图备注？"))) return;
    setBusy(true);
    setError("");
    try {
      const next = await request<MapNote[]>(remove ? endpoint + "/" + draft.id : endpoint,
        remove ? { method: "DELETE" } : { method: "POST", body: JSON.stringify({
          ...draft, id: draft.id || undefined, text: draft.text.trim(),
        }) });
      change(next);
      if (!remove) setVisible(true);
      edit();
    } catch (err) {
      setError(err instanceof Error && err.message.startsWith("409 ") ? err.message.slice(4) : "未能保存更改，请重试。");
    } finally { setBusy(false); }
  }

  return <details ref={panel} className="swiss-more swiss-notes" onToggle={e => {
    if (!e.currentTarget.open && placing) edit();
  }}>
    <summary>地图备注 · {notes.length}{draft && " · 编辑中"}</summary>
    <small>仅自己可见 · 随账号保存，不计入网点和覆盖率</small>
    {draft ? <>
      <small>{draft.lat.toFixed(5)}, {draft.lon.toFixed(5)}</small>
      <textarea autoFocus aria-label="备注内容" placeholder="记录选址理由、待核实信息…" rows={3} maxLength={500}
        value={draft.text} disabled={busy} onChange={e => setDraft({ ...draft, text: e.target.value })} />
      <div className="swiss-brands">
        <button disabled={busy || !draft.text.trim()} onClick={() => void save()}>保存备注</button>
        <button disabled={busy} onClick={() => edit()}>取消</button>
        {draft.id && <button disabled={busy} onClick={() => void save(true)}>删除备注</button>}
      </div>
    </> : <>
      <div className="swiss-brands">
        <button disabled={!view} aria-pressed={placing} onClick={() => { setError(""); setPlacing(!placing); }}>
          {placing ? "点击地图选点 · 取消" : "＋ 在地图上标注"}</button>
        {focused && <button onClick={() => edit({ lat: focused.lat, lon: focused.lon, id: "", text: focused.name + " · " })}>备注所选门店</button>}
        {!!notes.length && <button onClick={() => setVisible(!visible)}>{visible ? "隐藏标记" : "显示标记"}</button>}
      </div>
      <div className="swiss-note-list">{notes.map(note => <button key={note.id} onClick={() => {
        edit(note);
        view?.easeTo({ center: [note.lon, note.lat], zoom: Math.max(view.getZoom(), 13), duration: 300 });
      }}>{note.text}</button>)}</div>
    </>}
    {error && <small role="alert">{error}</small>}
  </details>;
}
