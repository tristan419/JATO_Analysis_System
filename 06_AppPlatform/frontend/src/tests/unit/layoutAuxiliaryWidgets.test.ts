import { describe, expect, it } from "vitest";

import layoutSource from "../../components/Layout.tsx?raw";
import menuSource from "../../components/MegaMenu.tsx?raw";

describe("Layout auxiliary widgets", () => {
  it("keeps the presence widget outside the first dashboard load window", () => {
    expect(layoutSource).toContain("const PresenceWidget = lazy(");
    expect(layoutSource).toContain("AUXILIARY_WIDGET_DELAY_MS = 30_000");
    expect(layoutSource).toContain("AUXILIARY_WIDGET_IDLE_TIMEOUT_MS = 8_000");
    expect(layoutSource).not.toContain("AUXILIARY_WIDGET_DELAY_MS = 10_000");
  });

  it("leaves the Country Assistant in desktop and mobile navigation only", () => {
    expect(layoutSource).not.toContain("CountryChatWidget");
    expect(menuSource.match(/to="\/copilot"/g)).toHaveLength(2);
  });
});
