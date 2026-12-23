import { useState } from "react";
import type { AssetGroup } from "../../types/materialAssets";
import { normalizeColourHex, parseOrderGeniusColourSwatch } from "../../utils/orderGeniusColourSwatch";


interface Props {
  group: AssetGroup; busy: boolean; onSave: (hex: string | null) => void;
}

export function InteriorSwatchEditor({ group, busy, onSave }: Props) {
  const [value, setValue] = useState(group.interiorHex ?? "");
  const swatch = parseOrderGeniusColourSwatch(value);
  const hex = value.trim() ? swatch.colours.join("|") : null;
  const parts = value.split("|");
  return <details>
    <summary>Interior swatch · {group.interiorHex ?? "—"} {group.automaticSwatch ? "(auto)" : null}</summary>
    <small>Shared material links: {group.references.length}</small>
    <div className="mw-toolbar">

      <label><input type="checkbox" checked={parts.length === 2} disabled={busy}
        onChange={e => setValue(e.target.checked ? parts[0] + "|#FFFFFF" : parts[0])} />Dual</label>
    </div>

    {value.trim() && swatch.isMissing ? <small role="alert">Use #RRGGBB for each colour.</small> : null}
    {parts.map((part, index) => {
      const change = (next: string): void => setValue(parts.map((v, i) => i === index ? next.toUpperCase() : v).join("|"));
      return <div key={index} className="mw-toolbar">
        <input type="color" aria-label={`Interior colour ${index + 1}`} disabled={busy}
          value={normalizeColourHex(part) ?? "#000000"} onChange={e => change(e.target.value)} />
        <input aria-label={`Interior HEX ${index + 1}`} placeholder="#RRGGBB" maxLength={7} size={8} disabled={busy}
          value={part} onChange={e => change(e.target.value.replaceAll("|", ""))} />
      </div>;
    })}
    <div className="mw-toolbar">
      <span className="mw-swatch" style={{ background: swatch.background }} />
      <button type="button" disabled={busy || !hex || swatch.isMissing || hex === group.interiorHex}
        onClick={() => onSave(hex)}>Save swatch</button>
      <button type="button" disabled={busy || group.automaticSwatch} onClick={() => onSave(null)}>Use automatic colour</button>
    </div>
  </details>;
}
