import type { ReactElement } from "react";
import lens from "../assets/login-lens.svg?inline";

// One displacement map per shell. Keep the centre neutral so labels stay sharp.
export function GlassLens(): ReactElement {
  return (
    <svg aria-hidden="true" width="0" height="0" style={{ position: "absolute" }}>
      <filter id="glass-lens" x="0" y="0" width="100%" height="100%"
        primitiveUnits="objectBoundingBox" colorInterpolationFilters="sRGB">
        <feImage href={lens} width="100%" height="100%" preserveAspectRatio="none" result="rim" />
        <feDisplacementMap in="SourceGraphic" in2="rim" scale=".29" xChannelSelector="R" yChannelSelector="G" />
      </filter>
    </svg>
  );
}
