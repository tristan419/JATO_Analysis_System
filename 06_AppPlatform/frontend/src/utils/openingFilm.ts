export const films = ["apex", "afterhours", "twin-run", "flyby"] as const;
export type FilmClip = typeof films[number];
type OpeningClip = FilmClip | "omoda-4";
const omodaLoginShare = 0.4;
const soundKey = "ojeur:intro:sound";
const seenKey = "ojeur:intro:seen";

export function needsUhdBackdrop(): boolean {
  return Math.max(window.innerWidth / 1920, window.innerHeight / 1080) * window.devicePixelRatio > 1;
}

export function filmSource(video: HTMLVideoElement, film: OpeningClip, loginLoop = false): string {
  // The login background covers both axes. Only OMODA 4 has a native UHD master.
  if (loginLoop && film === "omoda-4" && needsUhdBackdrop()) {
    if (video.canPlayType('video/mp4; codecs="av01.0.12M.08, mp4a.40.2"') === "probably") return "/intro/omoda-4.login.2160.av1.mp4";
    if (video.canPlayType('video/mp4; codecs="hvc1.1.6.L150.B0, mp4a.40.2"') === "probably") return "/intro/omoda-4.login.2160.hevc.mp4";
  }
  const suffix = video.canPlayType('video/mp4; codecs="av01.0.08M.08, mp4a.40.2"') === "probably" ? ".1080.av1"
    : video.canPlayType('video/mp4; codecs="hvc1.1.6.L120.B0, mp4a.40.2"') === "probably" ? ".1080.hevc" : "";
  return `/intro/${film}${loginLoop || film === "omoda-4" ? ".login" : ""}${suffix}.mp4`;
}

export function filmBlocked(): boolean {
  const network = (navigator as Navigator & { connection?: { saveData?: boolean } }).connection;
  return document.hidden || Boolean(network?.saveData);
}

export function startOpeningFilm(): void {
  // Other routes release the intro at mount and handle long waits themselves.
  const dashboardEntry = location.pathname === "/" || location.pathname === "/dashboard";
  // Signed-out Candidate entry goes straight to the form; select once, before React mounts.
  const login = location.pathname === "/login" || (dashboardEntry && location.hostname === "candidate.ojeur.cloud");
  if (!dashboardEntry && !login) return;

  const shell = document.querySelector<HTMLElement>(".bootstrap-loading");
  const frame = document.querySelector<HTMLElement>(".opening-frame");
  const sound = document.querySelector<HTMLButtonElement>(".opening-sound");
  const skip = document.querySelector<HTMLButtonElement>(".opening-skip");
  const root = document.getElementById("root");
  if (!shell || !frame || !sound || !skip || !root || shell.classList.contains("is-intro")) return;

  const motion = window.matchMedia("(prefers-reduced-motion: reduce)");
  const params = new URLSearchParams(location.search);
  const navigation = performance.getEntriesByType("navigation")[0] as PerformanceNavigationTiming | undefined;
  if (motion.matches || filmBlocked() || navigation?.type === "back_forward"
    || ["token", "code", "state"].some(key => params.has(key))) return;

  let film: OpeningClip;
  let audible: boolean;
  try {
    const seen = sessionStorage.getItem(seenKey);
    if (localStorage.getItem("jato_auth_token") || (seen && !(login && seen === "played"))) return;
    const draw = Math.random();
    if (login) {
      const otherShare = 1 - omodaLoginShare;
      film = draw >= otherShare ? "omoda-4" : films[Math.floor(draw * films.length / otherShare)];
    } else {
      const last = localStorage.getItem("ojeur:intro:last");
      const choices = films.filter(name => name !== last);
      film = choices[Math.floor(draw * choices.length)];
    }
    audible = localStorage.getItem(soundKey) === "on";
  } catch {
    return;
  }

  const video = document.createElement("video");
  video.playsInline = true;
  video.muted = !audible;
  video.setAttribute("aria-hidden", "true");
  const events = new AbortController();
  const options = { signal: events.signal };
  const desktop = !window.matchMedia("(max-width: 790px)").matches;
  let playbackStarted = false;
  let dockedAt: Element | undefined;
  const syncPage = () => {
    if (dockedAt) {
      if (!dockedAt.isConnected) stop();
      return;
    }
    if (desktop && root.querySelector(":scope > .login-page")) {
      root.removeEventListener("focusin", stop);
      shell.classList.remove("is-opening-dashboard");
      video.loop = true;
      if (playbackStarted) window.clearTimeout(timer);
      return;
    }
    if (video.loop) return stop();
    if (!root.querySelector(".app-root")) return;
    const dashboard = dashboardEntry && root.querySelector(".dashboard-layout");
    if (dashboardEntry && (root.querySelector(".dashboard-route-skeleton") || (dashboard && dashboard.getAttribute("aria-busy") === "true"))) {
      shell.classList.add("is-opening-dashboard");
      return;
    }
    if (!desktop || !dashboard || !dashboard.hasAttribute("data-overview-ready")) return stop();

    // Once ready, ignore chart drawing and only watch for route teardown.
    dockedAt = dashboard;
    page.disconnect();
    for (let parent = dashboard.parentElement; parent && root.contains(parent); parent = parent.parentElement) {
      page.observe(parent, { childList: true });
    }
    // Move the original decoding surface, never a clone or a second request.
    const from = frame.getBoundingClientRect();
    shell.classList.remove("is-opening-dashboard");
    shell.classList.add("film-dock");
    skip.textContent = "Close";
    root.removeEventListener("focusin", stop);
    if (frame.classList.contains("is-playing") && from.width) {
      const to = frame.getBoundingClientRect();
      if (to.width) frame.animate?.([
        { transform: `translate(${from.left - to.left}px,${from.top - to.top}px) scale(${from.width / to.width})` },
        { transform: "none" },
      ], { duration: 420, easing: "cubic-bezier(.18,.84,.2,1)" });
    }
  };
  const page = new MutationObserver(syncPage);
  page.observe(root, dashboardEntry
    ? { childList: true, subtree: true, attributeFilter: ["aria-busy"] }
    : { childList: true });
  if (dashboardEntry) root.addEventListener("focusin", stop, options);
  let timer = window.setTimeout(stop, 12000);

  function releaseVideo(): void {
    if (video.isConnected) {
      video.pause();
      video.removeAttribute("src");
      video.load();
      video.remove();
    }
    frame?.classList.remove("is-playing");
    if (sound) sound.hidden = true;
    if (skip) skip.hidden = true;
  }

  function stop(): void {
    if (events.signal.aborted) return;
    window.clearTimeout(timer);
    page.disconnect();
    events.abort();
    releaseVideo();
    shell?.classList.remove("is-intro", "is-opening-dashboard", "film-dock", "is-finished");
  }

  const remember = (value: "played" | "dismissed"): void => {
    try { sessionStorage.setItem(seenKey, value); } catch { /* optional */ }
  };
  const dismiss = (): void => { remember("dismissed"); stop(); };
  shell.classList.add("is-intro");
  skip.textContent = "Skip intro";
  skip.hidden = false;
  skip.addEventListener("click", dismiss, options);
  window.addEventListener("keydown", event => { if (event.key === "Escape" && !event.defaultPrevented) dismiss(); }, options);
  window.addEventListener("pagehide", stop, options);
  document.addEventListener("visibilitychange", stop, options);
  motion.addEventListener("change", stop, options);
  video.addEventListener("error", stop, options);
  // Show the decoded login frame while the browser is still buffering playback.
  // Keep the timeout, sound controls and seen flag tied to actual playback.
  if (login && desktop) {
    video.addEventListener("loadeddata", () => frame.classList.add("is-playing"), { ...options, once: true });
  }
  video.addEventListener("ended", () => {
    if (!shell.classList.contains("film-dock")) return stop();
    window.clearTimeout(timer);
    shell.classList.add("is-finished");
    releaseVideo();
    timer = window.setTimeout(stop, 820);
  }, options);
  video.addEventListener("playing", () => {
    playbackStarted = true;
    window.clearTimeout(timer);
    if (!video.loop) timer = window.setTimeout(stop, 8000);
    remember("played");
    frame.classList.add("is-playing");
    sound.hidden = false;
    sound.textContent = video.muted ? "Sound off" : "Sound on";
    try { localStorage.setItem("ojeur:intro:last", film); } catch { /* optional */ }
  }, { ...options, once: true });
  sound.addEventListener("click", () => {
    video.muted = !video.muted;
    sound.textContent = video.muted ? "Sound off" : "Sound on";
    try { localStorage.setItem(soundKey, video.muted ? "off" : "on"); } catch { /* optional */ }
  }, options);

  // Native playback can start as soon as the browser has enough frames.
  video.src = filmSource(video, film, login && desktop);
  frame.append(video);
  if (root.firstElementChild) syncPage();
  if (events.signal.aborted) return;
  void video.play().catch(async () => {
    if (events.signal.aborted || video.muted) return stop();
    video.muted = true;
    await video.play();
  }).catch(stop);
}
