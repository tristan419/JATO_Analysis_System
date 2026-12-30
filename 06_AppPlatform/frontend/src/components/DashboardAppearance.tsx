import { useEffect, useState, type ReactElement } from "react";
import { createPortal } from "react-dom";
import { filmBlocked, needsUhdBackdrop } from "../utils/openingFilm";
import "./DashboardAppearance.css";

const scenes = [
  ["ice", "Alpine reflections"],
  ["matterhorn", "Matterhorn"],
  ["peaks", "Above the clouds"],
  ["engadin", "Sils, Engadin"],
] as const;

function savedSetting(key: string): string {
  try { return localStorage.getItem(key) ?? ""; } catch { return ""; }
}

export function DashboardAppearance({ username }: { username: string }): ReactElement {
  const key = "ojeur:dashboard:appearance:" + username;
  const [setting, setSetting] = useState(() => savedSetting(key));
  const [ready, setReady] = useState("");
  const classic = setting.startsWith("classic:");
  const index = Math.max(0, scenes.findIndex(([id]) => setting.endsWith(":" + id)));
  const [scene, title] = scenes[index];

  function choose(isClassic: boolean, photo: number): void {
    const value = (isClassic ? "classic:" : "eva:") + scenes[photo][0];
    setSetting(value);
    if (isClassic) setReady("");
    try { localStorage.setItem(key, value); } catch { /* Session only. */ }
  }

  useEffect(() => {
    if (classic) return;
    let current = true;
    const photo = new Image();
    function load(): void {
      if (document.hidden || photo.src) return;
      const width = !filmBlocked() && needsUhdBackdrop() ? 3840 : 1920;
      photo.fetchPriority = "low";
      photo.src = "/dashboard/ch/" + scene + "-" + width + ".webp";
      void photo.decode().then(() => {
        if (current) setReady(photo.src);
      }).catch(() => { /* Keep the previous scene or the CSS sky. */ });
    }
    if (document.hidden) document.addEventListener("visibilitychange", load);
    else load();
    return () => {
      current = false;
      document.removeEventListener("visibilitychange", load);
    };
  }, [classic, scene]);

  return <div className="dashboard-appearance" data-theme={classic ? "classic" : "eva"}>
    {!classic && createPortal(<div className="eva-backdrop" aria-hidden="true">
      {ready && <img src={ready} alt="" fetchPriority="low" decoding="async" />}
    </div>, document.body)}
    <div className="dashboard-theme" role="group" aria-label="Dashboard appearance">
      <button type="button" aria-pressed={classic} title="Classic · Original dashboard" onClick={() => choose(true, index)}>Classic</button>
      <button type="button" aria-pressed={!classic} title="EVA · Alpine glass" onClick={() => choose(false, index)}>EVA</button>
    </div>
    {!classic && <button type="button" className="eva-next" aria-label="Next Swiss background"
      title={`Switzerland · ${title} (${index + 1}/4) · Next view`}
      onClick={() => choose(false, (index + 1) % scenes.length)}>
      <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinejoin="round" aria-hidden="true">
        <path d="M2 19 10 5l5 9 3-5 5 10ZM7 11l3 1 2-2" />
      </svg>
    </button>}
    {!classic && <svg className="eva-signature" viewBox="270 241 734 204" role="img" aria-label="OJEUR · OMODA / JAECOO">
      <filter id="eva-ink" colorInterpolationFilters="sRGB">
        <feColorMatrix values="1 0 0 0 0  0 1 0 0 0  0 0 1 0 0  .5 1.4 1.4 0 -.16" />
      </filter>
      <image href="/intro/signature.webp" width="1280" height="720" filter="url(#eva-ink)" />
    </svg>}
  </div>;
}
