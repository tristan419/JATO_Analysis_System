import { useEffect, useRef, useState, type ReactElement } from "react";
import { Marker, type Map as StreetMap } from "maplibre-gl";
import { request } from "../api/core";
import type { Business, Point } from "./swissBusinesses";

export type MapNote = Point & { id: string; text: string };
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

  useMapPick(view, placing, point => {
    if (point) edit({ id: "", text: "", ...point });
    else setError("Choose a location in Switzerland.");
  });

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
      button.setAttribute("aria-label", "Map note: " + note.text);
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
    if (!draft || busy || (remove && !window.confirm("Delete this map note?"))) return;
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
      setError(err instanceof Error && err.message.startsWith("409 ") ? "Note limit reached. Delete a note first." : "Could not save changes. Try again.");
    } finally { setBusy(false); }
  }

  return <details ref={panel} className="swiss-more swiss-notes" onToggle={e => {
    if (!e.currentTarget.open && placing) edit();
  }}>
    <summary>Map notes · {notes.length}{draft && " · Editing"}</summary>
    <small>Private · Saved to your account</small>
    {draft ? <>
      <small>{draft.lat.toFixed(5)}, {draft.lon.toFixed(5)}</small>
      <textarea autoFocus aria-label="Note text" placeholder="Add a note…" rows={3} maxLength={500}
        value={draft.text} disabled={busy} onChange={e => setDraft({ ...draft, text: e.target.value })} />
      <div className="swiss-brands">
        <button disabled={busy || !draft.text.trim()} onClick={() => void save()}>Save note</button>
        <button disabled={busy} onClick={() => edit()}>Cancel</button>
        {draft.id && <button disabled={busy} onClick={() => void save(true)}>Delete note</button>}
      </div>
    </> : <>
      <div className="swiss-brands">
        <button disabled={!view} aria-pressed={placing} onClick={() => { setError(""); setPlacing(!placing); }}>
          {placing ? "Pick a point · Cancel" : "+ Add map note"}</button>
        {focused && <button onClick={() => edit({ lat: focused.lat, lon: focused.lon, id: "", text: focused.name + " · " })}>Note selected site</button>}
        {!!notes.length && <button onClick={() => setVisible(!visible)}>{visible ? "Hide pins" : "Show pins"}</button>}
      </div>
      <div className="swiss-note-list">{notes.map(note => <button key={note.id} onClick={() => {
        edit(note);
        view?.easeTo({ center: [note.lon, note.lat], zoom: Math.max(view.getZoom(), 13), duration: 300 });
      }}>{note.text}</button>)}</div>
    </>}
    {error && <small role="alert">{error}</small>}
  </details>;
}
