import { useEffect, useRef, useState, type FormEvent } from "react";
import { api } from "../api/client";
import type { PiVehicleUnit, VehicleAllocationSearchResult } from "../types/orderGeniusVehicle";
import { parseVehicleSearch } from "./vehicleAllocationFields";
import "./VehicleAllocationSearch.css";

interface Props {
  busy: boolean;
  onApply: (query: string, vins: string[] | null) => void;
  onAdd: (pis: string[], cars: string[], query: string, vins: string[] | null, replace?: boolean) => Promise<void>;
  onPreview: (vehicles: PiVehicleUnit[] | null) => void;
  selectedCount: number;
}

export function VehicleAllocationSearch({ busy, onApply, onAdd, onPreview, selectedCount = 0 }: Props) {
  const [query, setQuery] = useState("");
  const [composing, setComposing] = useState(false);
  const [open, setOpen] = useState(false);
  const [rawOpen, setRawOpen] = useState(false);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [result, setResult] = useState<VehicleAllocationSearchResult | null>(null);
  const [retry, setRetry] = useState(0);
  const root = useRef<HTMLDivElement>(null);
  const request = useRef(0);
  const abort = useRef<AbortController | null>(null);
  const showResults = useRef(onPreview); showResults.current = onPreview;
  const parsed = parseVehicleSearch(query, true);
  const eligible = !composing && query.trim().length >= 2 && !parsed.error;

  useEffect(() => {
    const identity = ++request.current;
    abort.current?.abort(); setResult(null); setError("");
    if (!eligible) { setLoading(false); return; }
    const controller = new AbortController(); abort.current = controller; setLoading(true);
    const timer = window.setTimeout(async () => {
      try {
        const next = await api.searchVehicleAllocation(parsed.vins ? parsed.invalid.join("\n") : query, parsed.vins ?? undefined, 1, controller.signal);
        if (controller.signal.aborted || identity !== request.current) return;
        setResult(next); showResults.current(next.vehicles);
      } catch (reason: unknown) {
        if (!controller.signal.aborted && identity === request.current) setError(reason instanceof Error ? reason.message : "Search failed");
      } finally { if (identity === request.current && !controller.signal.aborted) setLoading(false); }
    }, 100);
    return () => { window.clearTimeout(timer); controller.abort(); };
  }, [query, composing, retry]);

  useEffect(() => {
    const close = (event: PointerEvent): void => { if (event.target instanceof Node && !root.current?.contains(event.target)) { setOpen(false); setRawOpen(false); } };
    document.addEventListener("pointerdown", close);
    return () => { document.removeEventListener("pointerdown", close); abort.current?.abort(); request.current += 1; };
  }, []);
  function edit(value: string): void {
    request.current += 1; abort.current?.abort(); setResult(null); setError("");
    if (result && value.trim()) showResults.current([]);
    if (value === query) setRetry((current) => current + 1);
    setQuery(value); setOpen(Boolean(value));
    if (!value.trim()) { setRawOpen(false); onApply("", null); showResults.current(null); }
  }
  async function select(replace: boolean): Promise<void> {
    if (!result || loading || busy) return;
    const vehicles = result.vehicles;
    const codes = vehicles.map((v) => v.carCode);
    if (codes.length !== result.matched) { setError("Read all matches before selecting"); return; }
    try {
      await onAdd([...new Set(vehicles.map((v) => v.piCode))], codes, query, parsed.vins, replace);
      setOpen(false); setRawOpen(false);
    } catch (reason: unknown) {
      setResult(null); showResults.current(null);
      setError(reason instanceof Error ? reason.message : "Could not load vehicles");
    }
  }
  function submit(event: FormEvent<HTMLFormElement>): void { event.preventDefault(); setOpen(true); if (error) setRetry((value) => value + 1); }
  const numbers = new Set(result?.vehicles.map((v) => v.logisticsNo?.toUpperCase()));
  const matchedNumbers = parsed.invalid.filter((id) => numbers.has(id));
  const mixed = matchedNumbers.length > 0 || parsed.vins?.some((id) => numbers.has(id)) || parsed.vins?.length === 0;
  const missing = [...(result?.missingLogisticsNos ?? parsed.invalid.filter((id) => !numbers.has(id))), ...(result?.missingVins ?? [])];
  const shipments = open && result ? [...new Set(result.vehicles.map(v =>
    [v.piCode, v.logisticsNo && `Logistics No ${v.logisticsNo}`, v.shipmentBatchCode, v.shipName, v.eta && `ETA ${v.eta}`].filter(Boolean).join(" · ")
  ))] : [];
  return <div className="va-search-container" ref={root} onKeyDown={(event) => { if (event.key === "Escape") { setOpen(false); setRawOpen(false); } }}>
    <form className="va-search" onSubmit={submit}>
      <div className="va-search-control">
        <button type="submit" className="btn-ghost va-search-icon" aria-label="Search" disabled={busy || !eligible}><svg aria-hidden="true" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2"><circle cx="10.5" cy="10.5" r="6.5" /><path d="m16 16 5 5" /></svg></button>
        <input disabled={busy} aria-label="Search PI, VIN, material" role="combobox" aria-expanded={open && Boolean(result?.matched)}
          readOnly={parsed.vins !== null} value={parsed.vins !== null ? mixed ? `${parsed.vins.length + parsed.invalid.length} VINs or logistics IDs · View` : `${parsed.vins.length} VINs · View` : query}
          placeholder="Search PI, country, model, ship, batch, Logistics No, VIN or location:CH…" onChange={(event) => edit(event.target.value)}
          onPaste={(event) => { const text = event.clipboardData.getData("text"); if (event.currentTarget.readOnly || /[\n\r\t]/.test(text)) { event.preventDefault(); edit(text); } }}
          onClick={() => { setOpen(true); if (parsed.vins !== null) setRawOpen(true); }} onFocus={() => setOpen(true)}
          onCompositionStart={() => setComposing(true)} onCompositionEnd={() => setComposing(false)}
          onKeyDown={(event) => {
            if (event.nativeEvent.isComposing) return;
            if (event.currentTarget.readOnly && ["Backspace", "Delete"].includes(event.key)) { event.preventDefault(); edit(""); }
            if (event.key === "Escape") { setOpen(false); setRawOpen(false); }
            if (event.key === "ArrowDown") { event.preventDefault(); root.current?.querySelector<HTMLButtonElement>(".va-search-select")?.focus(); }
          }} />
        {query && <button type="button" className="btn-ghost" aria-label="Clear search" onClick={() => edit("")}>×</button>}
      </div>
    </form>
    <div className="va-search-feedback" role="status">{loading ? "Searching…" : parsed.error || error || (eligible && result && !result.matched ? "No matches" : "")}</div>
    {open && (rawOpen || (!loading && !error && Boolean(result?.matched))) && <section className="va-search-preview" aria-label="Search preview">
      {rawOpen && <label>VIN or logistics IDs<textarea aria-label="VIN source" value={query} onChange={(event) => edit(event.target.value)} /><button type="button" className="btn-ghost" onClick={() => setRawOpen(false)}>Hide input</button></label>}
      {parsed.duplicates > 0 && <small>Duplicates removed: {parsed.duplicates}</small>}
      {missing.length > 0 && <details><summary>{missing.length} exceptions (invalid, unmatched or inaccessible)</summary><textarea readOnly aria-label="VIN exceptions" value={missing.join("\n")} /></details>}
      {!loading && !error && result && result.matched > 0 && <div className="va-search-summary">
        <span>Matched vehicles: {result.matched} · Countries: {new Set(result.vehicles.map((v) => v.countryCode)).size} · PIs: {result.total}</span>
        <button type="button" className="va-search-select" disabled={busy} onClick={() => void select(true)}>{result.matched === 1 ? "Select 1 match" : `Select all ${result.matched} matches`}</button>
        {selectedCount > 0 && <button type="button" className="btn-secondary" disabled={busy} onClick={() => void select(false)}>Append</button>}
      </div>}
      {!loading && !error && shipments.slice(0, 3).map(label => <div key={label} className="va-search-shipment">{label}</div>)}
      {!loading && !error && shipments.length > 3 && <small>+{shipments.length - 3} more · See Overview</small>}
    </section>}
  </div>;
}
