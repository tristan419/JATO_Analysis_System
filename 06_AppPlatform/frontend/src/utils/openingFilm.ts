const films = ["apex", "afterhours", "twin-run", "flyby"];
const soundKey = "ojeur:intro:sound";

export function startOpeningFilm(): void {
  const frame = document.querySelector<HTMLElement>(".opening-frame");
  const sound = document.querySelector<HTMLButtonElement>(".opening-sound");
  const root = document.getElementById("root");
  if (!frame || !sound || !root) return;

  const motion = window.matchMedia("(prefers-reduced-motion: reduce)");
  const network = (navigator as Navigator & {
    connection?: { saveData?: boolean; effectiveType?: string; downlink?: number };
  }).connection;
  const params = new URLSearchParams(location.search);
  const navigation = performance.getEntriesByType("navigation")[0] as PerformanceNavigationTiming | undefined;
  if (motion.matches || document.hidden || network?.saveData || /2g|3g/.test(network?.effectiveType ?? "")
    || (network?.downlink ?? Infinity) < 2 || (navigation && navigation.type !== "navigate")
    || ["token", "code", "state", "jatoRouteTarget"].some(key => params.has(key))
    || location.pathname === "/route-diagnostics") return;

  let film: string;
  let audible: boolean;
  try {
    if (sessionStorage.getItem("ojeur:intro:seen")) return;
    sessionStorage.setItem("ojeur:intro:seen", "1");
    const options = films.filter(name => name !== localStorage.getItem("ojeur:intro:last"));
    film = options[Math.floor(Math.random() * options.length)];
    audible = localStorage.getItem(soundKey) === "on";
  } catch {
    return; // Storage may be unavailable in a private browsing context.
  }

  const video = document.createElement("video");
  video.playsInline = true;
  video.muted = !audible;
  video.setAttribute("aria-hidden", "true");
  const pending = (): boolean => !root.hasChildNodes() || !!root.querySelector(":scope > .workspace-access-pending");
  const observer = new MutationObserver(() => { if (!pending()) stop(); });
  const events = new AbortController();
  const options = { signal: events.signal };
  const timer = window.setTimeout(() => {
    if (!pending() || document.hidden || motion.matches) return stop();
    frame.append(video);
    video.src = `/intro/${film}.mp4`;
    void video.play().catch(() => {
      if (events.signal.aborted || video.muted) return stop();
      video.muted = true; // A remembered preference is not autoplay permission.
      return video.play().catch(stop);
    });
  }, 200);

  function stop(): void {
    window.clearTimeout(timer);
    observer.disconnect();
    events.abort();
    frame?.classList.remove("is-playing");
    if (sound) sound.hidden = true;
    if (video.isConnected) {
      video.pause();
      video.removeAttribute("src");
      video.load();
      video.remove();
    }
  }
  observer.observe(root, { childList: true });
  window.addEventListener("pagehide", stop, options);
  document.addEventListener("visibilitychange", stop, options);
  motion.addEventListener("change", stop, options);
  video.addEventListener("error", stop, options);
  video.addEventListener("ended", stop, options);
  video.addEventListener("playing", () => {
    frame.classList.add("is-playing");
    sound.hidden = false;
    sound.textContent = video.muted ? "Sound off" : "Sound on";
    try { localStorage.setItem("ojeur:intro:last", film); } catch { /* optional */ }
  }, options);
  sound.addEventListener("click", () => {
    video.muted = !video.muted;
    sound.textContent = video.muted ? "Sound off" : "Sound on";
    try { localStorage.setItem(soundKey, video.muted ? "off" : "on"); } catch { /* optional */ }
  }, options);
}
