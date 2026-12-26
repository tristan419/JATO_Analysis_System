import { useEffect, useRef, useState, type ReactElement } from "react";
import { Marker, type Map as StreetMap } from "maplibre-gl";
import { request } from "../api/core";
import type { Business, Point } from "./swissBusinesses";
import type { NetworkView } from "./SwissBusinessMap";

type SavedView = NetworkView & { lines: Point[][] };
export type MapNote = (Point | SavedView) & { id: string; text: string };
const endpoint = "/market-scan/swiss-regions/notes";

export function useMapPick(view: StreetMap | null, placing: boolean, onPick: (point?: Point) => void): void {
  useEffect(() => {
    if (!view || !placing) return;
    // Intercept just this placement click before layer handlers can select a canton or zoom a cluster.
    const canvas = view.getCanvasContainer();
    const pin = (event: MouseEvent): void => {
      event.stopImmediatePropagation();
      const rect = canvas.getBoundingClientRect();
      const { lng, lat } = view.unproject([event.clientX - rect.left, event.clientY - rect.top]);
      if (lng < 5.9 || lng > 10.5 || lat < 45.8 || lat > 47.9) {
        onPick();
        return;
      }
      onPick({ lon: lng, lat });
    };
    canvas.classList.add("swiss-placing-note");
    canvas.addEventListener("click", pin, true);
    return () => {
      canvas.classList.remove("swiss-placing-note");
      canvas.removeEventListener("click", pin, true);
    };
  }, [view, placing, onPick]);
}

export function SwissMapNotes({ view, notes, change, focused, snapshot, restore }: {
  view: StreetMap | null; notes: MapNote[]; change: (notes: MapNote[]) => void; focused?: Business;
  snapshot: NetworkView; restore: (saved: NetworkView) => void;
}): ReactElement {
  const panel = useRef<HTMLDetailsElement>(null);
  const [placing, setPlacing] = useState(false);
  const [draft, setDraft] = useState<MapNote>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [visible, setVisible] = useState(true);
  const [activeId, setActiveId] = useState("");
  const views = notes.filter(note => "lines" in note);
  const pins = notes.filter(note => "lat" in note);
  const active = views.find(note => note.id === activeId);
  const drawing = draft && "lines" in draft ? draft : undefined;
  const lines = drawing?.lines ?? active?.lines;
  const last = drawing?.lines.at(-1) ?? [];

  function edit(note?: MapNote): void {
    setPlacing(false);
    setError("");
    setDraft(note);
    if (note && panel.current) {
      panel.current.open = true;
      panel.current.scrollIntoView?.({ block: "nearest" });
    }
  }

  useMapPick(view, placing && !busy, point => {
    if (!point) return setError("Choose a location in Switzerland.");
    if (!drawing) return edit({ id: "", text: "", ...point });
    if (last.length >= 200) return setError("Finish this line before adding more points.");
    setError("");
    setDraft({ ...drawing, lines: [...drawing.lines.slice(0, -1), [...last, point]] });
  });

  useEffect(() => {
    if (!view || !lines?.length) return;
    const paths = lines.map(line => line.map(({ lon, lat }) => [lon, lat]));
    const source = "swiss-sketch";
    const before = ["site-rings", "site-points", "plan-rings", "plan-points"].find(id => view.getLayer(id));
    view.addSource(source, { type: "geojson", data: { type: "FeatureCollection", features: [
      { type: "Feature", properties: {}, geometry: { type: "MultiLineString", coordinates: paths.filter(line => line.length >= 2) } },
      { type: "Feature", properties: {}, geometry: { type: "MultiPoint", coordinates: paths.flat() } },
    ] } });
    view.addLayer({ id: source, source, type: "line", layout: { "line-cap": "round", "line-join": "round" },
      paint: { "line-width": 3.5, "line-color": "#165eff" } }, before);
    view.addLayer({ id: source + "-nodes", source, type: "circle",
      paint: { "circle-radius": 4, "circle-color": "#165eff", "circle-stroke-color": "white", "circle-stroke-width": 1.5 } }, before);
    return () => {
      if (!view.style) return;
      view.removeLayer(source + "-nodes");
      view.removeLayer(source);
      view.removeSource(source);
    };
  }, [view, lines]);

  const editing = Boolean(draft);
  useEffect(() => {
    if (!view || !visible) return;
    const pins = notes.filter(note => "lat" in note).map(note => {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "swiss-note-pin";
      button.textContent = "✎";
      button.title = note.text;
      button.disabled = editing || placing;
      button.onclick = event => { event.stopPropagation(); edit(note); };
      const marker = new Marker({ element: button, anchor: "bottom" }).setLngLat([note.lon, note.lat]).addTo(view);
      button.setAttribute("aria-label", "Map note: " + note.text);
      return marker;
    });
    return () => pins.forEach(pin => pin.remove());
  }, [view, notes, visible, editing, placing]);

  const pin = draft && "lat" in draft ? draft : undefined;
  const lat = pin?.lat, lon = pin?.lon;
  useEffect(() => {
    if (!view || lat == null || lon == null) return;
    const marker = new Marker({ color: "#dc8614" }).setLngLat([lon, lat]).addTo(view);
    return () => { marker.remove(); };
  }, [view, lat, lon]);

  async function save(remove = false): Promise<void> {
    if (!draft || busy || (remove && !window.confirm(drawing ? "Delete this layer view?" : "Delete this map note?"))) return;
    setBusy(true);
    setError("");
    try {
      const next = await request<MapNote[]>(remove ? endpoint + "/" + draft.id : endpoint,
        remove ? { method: "DELETE" } : { method: "POST", body: JSON.stringify({
          ...draft, ...(drawing && snapshot), id: draft.id || undefined, text: draft.text.trim(),
        }) });
      change(next);
      if (drawing) setActiveId(remove ? "" : next[0].id);
      else if (!remove) setVisible(true);
      edit();
    } catch (err) {
      setError(err instanceof Error && err.message.startsWith("409 ") ? "Note limit reached. Delete a note first." : "Could not save changes. Try again.");
    } finally { setBusy(false); }
  }

  const unfinished = placing && last.length < 2;
  function endLine(cancel: boolean): void {
    if (drawing && cancel) setDraft({ ...drawing, lines: drawing.lines.slice(0, -1) });
    setPlacing(false);
    setError("");
  }

  return <details ref={panel} className="swiss-more swiss-notes" onToggle={e => {
    if (!e.currentTarget.open && placing) endLine(unfinished);
  }}>
    <summary><span>Layer views · {views.length}</span> / <span>Map notes · {pins.length}</span>{draft && " · Editing"}</summary>
    <small>Private · Saved to your account</small>
    {draft ? <>
      {drawing ? <>
        <input autoFocus aria-label="Layer view name" placeholder="Name this view" maxLength={100} value={drawing.text}
          disabled={busy} onChange={e => setDraft({ ...drawing, text: e.target.value })} />
        <small>{placing ? "Click the map to connect points · " + last.length + " points" : "Saves current filters, layers and lines."}</small>
        <div className="swiss-brands">
          {placing ? <>
            <button disabled={busy || !last.length} onClick={() => setDraft({ ...drawing, lines: [...drawing.lines.slice(0, -1), last.slice(0, -1)] })}>Undo point</button>
            <button disabled={busy} onClick={() => endLine(unfinished)}>{unfinished ? "Cancel line" : "Finish line"}</button>
          </> : <>
            <button disabled={!view || busy || drawing.lines.length >= 20} onClick={() => {
              setDraft({ ...drawing, lines: [...drawing.lines, []] }); setPlacing(true);
            }}>Draw line</button>
            {!!drawing.lines.length && <button disabled={busy} onClick={() => setDraft({ ...drawing, lines: [] })}>Clear lines</button>}
          </>}
        </div>
      </> : pin && <>
        <small>{pin.lat.toFixed(5)}, {pin.lon.toFixed(5)}</small>
        <textarea autoFocus aria-label="Note text" placeholder="Add a note…" rows={3} maxLength={500}
          value={pin.text} disabled={busy} onChange={e => setDraft({ ...pin, text: e.target.value })} />
      </>}
      <div className="swiss-brands">
        <button disabled={busy || !draft.text.trim() || unfinished} onClick={() => void save()}>{drawing ? "Save view" : "Save note"}</button>
        <button disabled={busy} onClick={() => edit()}>Cancel</button>
        {draft.id && <button disabled={busy} onClick={() => void save(true)}>{drawing ? "Delete view" : "Delete note"}</button>}
      </div>
    </> : <>
      <div className="swiss-brands">
        <button onClick={() => edit({ ...snapshot, lines: [], id: "", text: "" })}>+ Layer view</button>
        {active && <>
          <button onClick={() => edit(active)}>Edit view</button>
          <button onClick={() => setActiveId("")}>Close view</button>
        </>}
      </div>
      <div className="swiss-note-list">{views.map(saved => <button key={saved.id} aria-pressed={saved.id === activeId}
        onClick={() => { edit(); restore(saved); setActiveId(saved.id); }}>{saved.text}</button>)}</div>
      <div className="swiss-brands">
        <button disabled={!view} aria-pressed={placing} onClick={() => { setError(""); setPlacing(!placing); }}>
          {placing ? "Pick a point · Cancel" : "+ Add map note"}</button>
        {focused && <button onClick={() => edit({ lat: focused.lat, lon: focused.lon, id: "", text: focused.name + " · " })}>Note selected site</button>}
        {!!pins.length && <button onClick={() => setVisible(!visible)}>{visible ? "Hide pins" : "Show pins"}</button>}
      </div>
      <div className="swiss-note-list">{pins.map(note => <button key={note.id} onClick={() => {
        edit(note);
        view?.easeTo({ center: [note.lon, note.lat], zoom: Math.max(view.getZoom(), 13), duration: 300 });
      }}>{note.text}</button>)}</div>
    </>}
    {error && <small role="alert">{error}</small>}
  </details>;
}
