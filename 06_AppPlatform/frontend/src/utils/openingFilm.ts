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
  let mediaUrl = "";
  let timer = window.setTimeout(stop, 6000);

  function stop(): void {
    if (events.signal.aborted) return;
    window.clearTimeout(timer);
    events.abort();
    if (video.isConnected) {
      video.pause();
      video.removeAttribute("src");
      video.load();
      video.remove();
    }
    if (mediaUrl) URL.revokeObjectURL(mediaUrl);
    frame?.classList.remove("is-playing");
    shell?.classList.remove("is-intro");
    if (sound) sound.hidden = true;
    if (skip) skip.hidden = true;
    if (root) root.inert = false;
  }

  const remember = (): void => {
    try { sessionStorage.setItem(seenKey, "1"); } catch { /* optional */ }
  };
  const dismiss = (): void => { remember(); stop(); };
  shell.classList.add("is-intro");
  root.inert = true;
  skip.hidden = false;
  skip.addEventListener("click", dismiss, options);
  window.addEventListener("keydown", event => { if (event.key === "Escape") dismiss(); }, options);
  window.addEventListener("pagehide", stop, options);
  document.addEventListener("visibilitychange", stop, options);
  motion.addEventListener("change", stop, options);
  video.addEventListener("error", stop, options);
  video.addEventListener("ended", stop, options);
  video.addEventListener("playing", () => {
    window.clearTimeout(timer);
    timer = window.setTimeout(stop, 6000);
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

  // One small, fully buffered clip avoids range-request stalls on long international routes.
  const suffix = video.canPlayType('video/mp4; codecs="av01.0.08M.08, mp4a.40.2"') === "probably" ? ".1080.av1"
    : video.canPlayType('video/mp4; codecs="hvc1.1.6.L120.B0, mp4a.40.2"') === "probably" ? ".1080.hevc" : "";
  void fetch(`/intro/${film}${suffix}.mp4`, options).then(async response => {
    if (!response.ok) return stop();
    const blob = await response.blob();
    if (events.signal.aborted) return;
    mediaUrl = URL.createObjectURL(blob);
    video.src = mediaUrl;
    frame.append(video);
    try {
      await video.play();
    } catch {
      if (events.signal.aborted || video.muted) return stop();
      video.muted = true;
      await video.play();
    }
  }).catch(stop);
}
