import { useState } from "react";
import type { AssetGroup } from "../../types/materialAssets";
import { normalizeColourHex, parseOrderGeniusColourSwatch } from "../../utils/orderGeniusColourSwatch";
import { useAssetImage } from "./materialAssetImage";
import type { AssetText } from "./materialAssetUi";

// Average the most frequent colour bin, not an arbitrary centre pixel or the whole background.
export function dominantHex(pixels: Uint8ClampedArray): string | null {
  const bins = new Map<number, number[]>();
  let best: number[] | undefined;
  for (let i = 0; i < pixels.length; i += 4) {
    if (pixels[i + 3] < 128) continue;
    const key = (pixels[i] >> 5) * 64 + (pixels[i + 1] >> 5) * 8 + (pixels[i + 2] >> 5);
    const bin = bins.get(key) ?? [0, 0, 0, 0];
    bin[0]++; bin[1] += pixels[i]; bin[2] += pixels[i + 1]; bin[3] += pixels[i + 2];
    bins.set(key, bin);
    if (!best || bin[0] > best[0]) best = bin;
  }
  if (!best) return null;
  const [count, ...rgb] = best;
  return "#" + rgb.map(total => Math.round(total / count).toString(16).padStart(2, "0")).join("").toUpperCase();
}

interface Props {
  group: AssetGroup; scope: string; t: AssetText; busy: boolean; onSave: (hex: string | null) => void;
}

export function InteriorSwatchEditor({ group, scope, t, busy, onSave }: Props) {
  const [expanded, setExpanded] = useState(false);
  const [value, setValue] = useState(group.interiorHex ?? "");
  const [failed, setFailed] = useState(false);
  const cover = useAssetImage(group.files[0]?.id, scope, expanded);
  const swatch = parseOrderGeniusColourSwatch(value);
  const hex = value.trim() ? swatch.colours.join("|") : null;
  const suggest = async (): Promise<void> => {
    if (!cover.url) return;
    const image = new Image();
    image.src = cover.url;
    try {
      await image.decode();
      const canvas = document.createElement("canvas");
      canvas.width = canvas.height = 32;
      const ctx = canvas.getContext("2d");
      if (!ctx) throw new Error();
      const w = image.naturalWidth, h = image.naturalHeight;
      ctx.drawImage(image, w * .2, h * .2, w * .6, h * .6, 0, 0, 32, 32);
      const colour = dominantHex(ctx.getImageData(0, 0, 32, 32).data);
      if (!colour) throw new Error();
      setValue(current => current === value ? [colour, ...parts.slice(1)].join("|") : current);
      setFailed(false);
    } catch { setFailed(true); }
  };
  const parts = value.split("|");
  return <details onToggle={event => setExpanded(event.currentTarget.open)}>
    <summary>{t("Interior swatch", "内饰色卡")} · {group.interiorHex ?? "—"}</summary>
    <small>{t("Shared material links", "共享物料关联数")}: {group.references.length}</small>
    <div className="mw-toolbar">
      <button type="button" disabled={busy || !cover.url} onClick={() => void suggest()}>{t("Suggest from cover", "首图取色")}</button>
      <label><input type="checkbox" checked={parts.length === 2} disabled={busy}
        onChange={e => setValue(e.target.checked ? parts[0] + "|#FFFFFF" : parts[0])} />{t("Dual", "双色")}</label>
    </div>
    {failed || cover.error ? <small role="alert">{t("Enter HEX manually.", "请手动填写 HEX。")}</small> : null}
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
      <button type="button" disabled={busy || (!!value.trim() && swatch.isMissing) || hex === (group.interiorHex ?? null)}
        onClick={() => onSave(hex)}>{t("Save swatch", "保存色卡")}</button>
      <button type="button" disabled={busy} onClick={() => setValue("")}>{t("Clear", "清空")}</button>
    </div>
  </details>;
}
