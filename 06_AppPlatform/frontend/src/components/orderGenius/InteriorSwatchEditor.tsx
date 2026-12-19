import { useState } from "react";
import type { AssetGroup } from "../../types/materialAssets";
import { normalizeColourHex, parseOrderGeniusColourSwatch } from "../../utils/orderGeniusColourSwatch";

import type { AssetText } from "./materialAssetUi";

interface Props {
  group: AssetGroup; t: AssetText; busy: boolean; onSave: (hex: string | null) => void;
}

export function InteriorSwatchEditor({ group, t, busy, onSave }: Props) {
  const [value, setValue] = useState(group.interiorHex ?? "");
  const swatch = parseOrderGeniusColourSwatch(value);
  const hex = value.trim() ? swatch.colours.join("|") : null;
  const parts = value.split("|");
  return <details>
    <summary>{t("Interior swatch", "内饰色卡")} · {group.interiorHex ?? "—"} {group.automaticSwatch ? t("(auto)", "（自动）") : null}</summary>
    <small>{t("Shared material links", "共享物料关联数")}: {group.references.length}</small>
    <div className="mw-toolbar">

      <label><input type="checkbox" checked={parts.length === 2} disabled={busy}
        onChange={e => setValue(e.target.checked ? parts[0] + "|#FFFFFF" : parts[0])} />{t("Dual", "双色")}</label>
    </div>

    {value.trim() && swatch.isMissing ? <small role="alert">{t("Use #RRGGBB for each colour.", "每个颜色请填写 #RRGGBB。")}</small> : null}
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
        onClick={() => onSave(hex)}>{t("Save swatch", "保存色卡")}</button>
      <button type="button" disabled={busy || group.automaticSwatch} onClick={() => onSave(null)}>{t("Use automatic colour", "恢复自动取色")}</button>
    </div>
  </details>;
}
