const films = ["apex", "afterhours", "twin-run", "flyby"];
const soundKey = "ojeur:intro:sound";
const seenKey = "ojeur:intro:seen";

export function startOpeningFilm(): void {
  const shell = document.querySelector<HTMLElement>(".bootstrap-loading");
  const frame = document.querySelector<HTMLElement>(".opening-frame");
  const sound = document.querySelector<HTMLButtonElement>(".opening-sound");
  const skip = document.querySelector<HTMLButtonElement>(".opening-skip");
  const root = document.getElementById("root");
  if (!shell || !frame || !sound || !skip || !root) return;

  const motion = window.matchMedia("(prefers-reduced-motion: reduce)");
  const network = (navigator as Navigator & { connection?: { saveData?: boolean } }).connection;
  const params = new URLSearchParams(location.search);
  const navigation = performance.getEntriesByType("navigation")[0] as PerformanceNavigationTiming | undefined;
  if (motion.matches || document.hidden || network?.saveData || navigation?.type === "back_forward"
    || ["token", "code", "state"].some(key => params.has(key))
    || location.pathname === "/route-diagnostics") return;

  let film: string;
  let audible: boolean;
  try {
    if (sessionStorage.getItem(seenKey) || localStorage.getItem("jato_auth_token")) return;
    const last = localStorage.getItem("ojeur:intro:last");
    const choices = films.filter(name => name !== last);
    film = choices[Math.floor(Math.random() * choices.length)];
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
  // The dashboard shell mounts before its first overview is available.
  const dashboardEntry = location.pathname === "/" || location.pathname === "/dashboard";
  const page = new MutationObserver(() => {
    if (!root.querySelector(".app-root")) return;
    if (dashboardEntry && root.querySelector('.dashboard-route-skeleton, .dashboard-layout[aria-busy="true"]')) {
      shell.classList.add("is-opening-dashboard");
      return;
    }
    stop();
  });
  page.observe(root, dashboardEntry
    ? { childList: true, subtree: true, attributeFilter: ["aria-busy"] }
    : { childList: true });
  if (dashboardEntry) root.addEventListener("focusin", stop, options);
  let timer = window.setTimeout(stop, 12000);

  function stop(): void {
    if (events.signal.aborted) return;
    window.clearTimeout(timer);
    page.disconnect();
    events.abort();
    if (video.isConnected) {
      video.pause();
      video.removeAttribute("src");
      video.load();
      video.remove();
    }
    frame?.classList.remove("is-playing");
    shell?.classList.remove("is-intro", "is-opening-dashboard");
    if (sound) sound.hidden = true;
    if (skip) skip.hidden = true;
  }

  const remember = (): void => {
    try { sessionStorage.setItem(seenKey, "1"); } catch { /* optional */ }
  };
  const dismiss = (): void => { remember(); stop(); };
  shell.classList.add("is-intro");
  skip.hidden = false;
  skip.addEventListener("click", dismiss, options);
  window.addEventListener("keydown", event => { if (event.key === "Escape" && !event.defaultPrevented) dismiss(); }, options);
  window.addEventListener("pagehide", stop, options);
  document.addEventListener("visibilitychange", stop, options);
  motion.addEventListener("change", stop, options);
  video.addEventListener("error", stop, options);
  video.addEventListener("ended", stop, options);
  video.addEventListener("playing", () => {
    window.clearTimeout(timer);
    timer = window.setTimeout(stop, 8000);
    remember();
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
  const suffix = video.canPlayType('video/mp4; codecs="av01.0.08M.08, mp4a.40.2"') === "probably" ? ".1080.av1"
    : video.canPlayType('video/mp4; codecs="hvc1.1.6.L120.B0, mp4a.40.2"') === "probably" ? ".1080.hevc" : "";
  video.src = `/intro/${film}${suffix}.mp4`;
  frame.append(video);
  void video.play().catch(async () => {
    if (events.signal.aborted || video.muted) return stop();
    video.muted = true;
    await video.play();
  }).catch(stop);
}
