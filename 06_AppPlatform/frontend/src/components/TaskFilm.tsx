import { useEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { filmBlocked, filmSource, type FilmClip } from "../utils/openingFilm";
import "./TaskFilm.css";

// Mount only for an actual operation, never background fetches or chart filters.
export function TaskFilm({ clip, label }: {
  clip: FilmClip | Blob;
  label: string;
}) {
  const videoRef = useRef<HTMLVideoElement>(null);
  const [playing, setPlaying] = useState(false);
  const [closed, setClosed] = useState(false);

  useEffect(() => {
    const video = videoRef.current;
    const motion = window.matchMedia?.("(prefers-reduced-motion: reduce), (max-width: 790px)");
    if (!video || closed) return;
    if (!motion || motion.matches || filmBlocked()) return setClosed(true);
    const controller = new AbortController();
    const { signal } = controller;
    const close = () => setClosed(true);
    const source = typeof clip === "string" ? filmSource(video, clip) : null;
    let cachedUrl: string | undefined;
    const play = (url: string) => {
      if (signal.aborted || video.src || filmBlocked() || document.querySelector(".is-intro, .task-film.is-playing")) return;
      video.src = url;
      void video.play().catch(() => { if (!signal.aborted) close(); });
    };
    // Between 2 and 5 seconds only a complete, locally cached file may play.
    const cached = source && window.setTimeout(async () => {
      try {
        const response = await fetch(source, { mode: "same-origin", cache: "only-if-cached", signal });
        if (response.status !== 200) return;
        const blob = await response.blob();
        if (signal.aborted || video.src) return;
        cachedUrl = URL.createObjectURL(blob);
        play(cachedUrl);
      } catch { /* Cache miss or unsupported cache mode: keep the existing progress UI. */ }
    }, 2000);
    const delayed = source && window.setTimeout(() => play(source), 5000);
    if (typeof clip !== "string") {
      cachedUrl = URL.createObjectURL(clip);
      play(cachedUrl);
    }
    document.addEventListener("visibilitychange", close, { signal });
    motion.addEventListener("change", close, { signal });
    return () => {
      controller.abort();
      if (cached) window.clearTimeout(cached);
      if (delayed) window.clearTimeout(delayed);
      if (video.src) {
        video.pause();
        video.removeAttribute("src");
        video.load();
      }
      if (cachedUrl) URL.revokeObjectURL(cachedUrl);
    };
  }, [clip, closed]);

  if (closed) return null;
  return createPortal(
    <div className={`film-dock task-film${playing ? " is-playing" : ""}`}>
      <div className="opening-frame" hidden={!playing}>
        <video ref={videoRef} muted playsInline aria-hidden="true" onPlaying={() => setPlaying(true)}
          onEnded={() => setClosed(true)} onError={() => setClosed(true)} />
        <span>{label}</span>
        <button type="button" className="opening-skip" onClick={() => setClosed(true)}>Close</button>
      </div>
      <div className="ojeur-beam" aria-hidden="true" />
    </div>, document.body,
  );
}
