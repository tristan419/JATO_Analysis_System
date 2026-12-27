import { Suspense, lazy, useEffect, useRef, useState, type ReactElement } from "react";
import { Outlet, useLocation } from "react-router-dom";
import { filmBlocked, films, filmSource, type FilmClip } from "../utils/openingFilm";
import { TaskFilm } from "./TaskFilm";
import { MegaMenu } from "./MegaMenu";
import { GlassLens } from "./GlassLens";

const PresenceWidget = lazy(() =>
  import("./PresenceWidget").then((module) => ({ default: module.PresenceWidget }))
);

export const AUXILIARY_WIDGET_DELAY_MS = 30_000;
export const AUXILIARY_WIDGET_IDLE_TIMEOUT_MS = 8_000;

type IdleWindow = Window & typeof globalThis & {
  requestIdleCallback?: (callback: () => void, options?: { timeout?: number }) => number;
  cancelIdleCallback?: (handle: number) => void;
};

function scheduleAuxiliaryWidgets(callback: () => void, delay = AUXILIARY_WIDGET_DELAY_MS): () => void {
  const idleWindow = window as IdleWindow;
  let idleHandle: number | null = null;
  const timeoutHandle = window.setTimeout(() => {
    if (typeof idleWindow.requestIdleCallback === "function") {
      idleHandle = idleWindow.requestIdleCallback(callback, {
        timeout: AUXILIARY_WIDGET_IDLE_TIMEOUT_MS,
      });
      return;
    }
    callback();
  }, delay);

  return () => {
    window.clearTimeout(timeoutHandle);
    if (idleHandle !== null) idleWindow.cancelIdleCallback?.(idleHandle);
  };
}

// Only full-page placeholders count. A filter spinner or a late chart is not a page load.
const firstPaint = [
  ".loading-route", ".dashboard-route-skeleton", ".dashboard-layout[aria-busy=true]",
  ".page-loading-shell", ".deck-loading-canvas", ".grid-loading-rows", ":scope > .loading-surface-overlay",
].join(",");

export function RouteFilms(): ReactElement | null {
  const { pathname } = useLocation();
  const library = useRef(new Map<FilmClip, Blob>());
  const visited = useRef(new Set<string>());
  const [show, setShow] = useState<{ path: string; blob: Blob } | null>(null);

  useEffect(() => {
    const main = document.querySelector(".main-area");
    const motion = window.matchMedia?.("(prefers-reduced-motion: reduce), (max-width: 790px)");
    if (!main || !motion || motion.matches || filmBlocked()) return;
    const controller = new AbortController();
    const { signal } = controller;
    const pool = library.current;
    const video = document.createElement("video");
    const missing = films.filter(name => !pool.has(name));
    let cancelIdle: (() => void) | undefined;
    const busy = (): boolean => Boolean(main.querySelector(firstPaint));
    const prepare = async (): Promise<void> => {
      if (signal.aborted || filmBlocked() || motion.matches || busy()) return;
      const name = missing.shift();
      if (!name) return;
      try {
        const res = await fetch(filmSource(video, name), { signal, priority: "low", mode: "same-origin" });
        if (res.status === 200 && res.headers.get("content-type")?.startsWith("video/mp4")) {
          const blob = await res.blob();
          if (!signal.aborted && blob.size) pool.set(name, blob);
        }
      } catch { /* A failed preview must never block the page. */ }
      if (!signal.aborted && missing.length) cancelIdle = scheduleAuxiliaryWidgets(prepare, 750);
    };
    const ready = (): void => {
      if (busy()) return;
      observer.disconnect();
      setShow(null);
      if (missing.length) cancelIdle = scheduleAuxiliaryWidgets(prepare, 2000);
    };
    const observer = new MutationObserver(ready);
    const timer = window.setTimeout(() => {
      const first = !visited.current.has(pathname);
      visited.current.add(pathname);
      if (!busy()) return ready();
      observer.observe(main, { childList: true, subtree: true, attributeFilter: ["aria-busy", "class"] });
      if (!first || !pool.size || document.querySelector(".is-intro, .task-film")) return;
      const choices = Array.from(pool.values());
      setShow({ path: pathname, blob: choices[Math.floor(Math.random() * choices.length)] });
    }, 1100);
    const stop = (): void => {
      controller.abort();
      observer.disconnect();
      window.clearTimeout(timer);
      cancelIdle?.();
      setShow(null);
    };
    document.addEventListener("visibilitychange", stop, { signal });
    motion.addEventListener("change", stop, { signal });
    return stop;
  }, [pathname]);

  return show?.path === pathname ? <TaskFilm clip={show.blob} label="Opening page…" /> : null;
}

export function Layout() {
  const [showAuxiliaryWidgets, setShowAuxiliaryWidgets] = useState(false);

  useEffect(() => {
    document.documentElement.style.scrollBehavior = "auto";
    return () => { document.documentElement.style.scrollBehavior = ""; };
  }, []);

  useEffect(() => scheduleAuxiliaryWidgets(() => {
    setShowAuxiliaryWidgets(true);
  }), []);

  return (
    <div className="app-root">
      <header className="top-bar">
        <div className="top-bar-main">
          <div className="top-bar-brand">
            <span className="top-bar-brand-eyebrow">JATO Analysis System</span>
            <span className="top-bar-brand-title">Market Intelligence Control Deck</span>
          </div>
          <MegaMenu />
        </div>
      </header>
      <main className="main-area"><Outlet /></main>
      <GlassLens />
      <RouteFilms />
      {showAuxiliaryWidgets && (
        <Suspense fallback={null}>
          <PresenceWidget />
        </Suspense>
      )}
    </div>
  );
}
