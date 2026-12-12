import type { ReactElement } from "react";
import type { AssetCapacity } from "../../types/materialAssets";
import { formatBytes } from "./materialAssetUi";

export function MaterialAssetCapacity({ label, usedBytes, maxBytes }: AssetCapacity & { label: string }): ReactElement {
  const text = `${formatBytes(usedBytes)} / ${formatBytes(maxBytes)}`;
  return <span className="mw-capacity">
    <progress aria-label={label} aria-valuetext={text} value={usedBytes} max={maxBytes} />
    <span>{label} · {text}</span>
  </span>;
}
