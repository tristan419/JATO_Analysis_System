// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { startOpeningFilm } from "../../utils/openingFilm";

describe("opening film", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.stubGlobal("matchMedia", () => Object.assign(new EventTarget(), { matches: false }));
    vi.stubGlobal("performance", { getEntriesByType: () => [] });
    vi.spyOn(HTMLMediaElement.prototype, "play").mockResolvedValue(undefined);
    vi.spyOn(HTMLMediaElement.prototype, "pause").mockImplementation(() => {});
    vi.spyOn(HTMLMediaElement.prototype, "load").mockImplementation(() => {});
    localStorage.clear();
    sessionStorage.clear();
    document.body.innerHTML = '<div id="root"></div><div class="bootstrap-loading"><div class="opening-frame"></div><button class="opening-sound" hidden></button><button class="opening-skip" hidden></button></div>';
  });

  afterEach(() => {
    window.dispatchEvent(new Event("pagehide"));
    history.replaceState(null, "", "/");
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("skips reduced motion and OAuth callbacks", () => {
    history.replaceState(null, "", "/?code=sample");
    startOpeningFilm();
    history.replaceState(null, "", "/");
    vi.stubGlobal("matchMedia", () => ({ matches: true }));
    startOpeningFilm();
    expect(document.querySelector("video")).toBeNull();
  });

  it.each(["/market/overview?country=CH", "/product/order-genius", "/route-diagnostics"])(
    "leaves %s to its own loading state without consuming the opening film",
    path => {
      history.replaceState(null, "", path);
      startOpeningFilm();
      expect(HTMLMediaElement.prototype.play).not.toHaveBeenCalled();
      expect(document.querySelector("video")).toBeNull();
      history.replaceState(null, "", "/login");
      startOpeningFilm();
      expect(document.querySelectorAll("video")).toHaveLength(1);
    },
  );

  it("plays through route transfer and fast app mount, then releases the clip once", async () => {
    history.replaceState(null, "", "/?jatoRouteTarget=intl");
    localStorage.setItem("ojeur:intro:last", "apex");
    vi.spyOn(Math, "random").mockReturnValue(0);
    startOpeningFilm();
    const root = document.getElementById("root")!;
    root.innerHTML = '<main class="login-page"><input /></main>';
    await vi.advanceTimersByTimeAsync(1);
    expect(document.querySelector("video")?.getAttribute("src")).toBe("/intro/afterhours.mp4");
    const video = document.querySelector("video")!;
    expect(video.muted).toBe(true);
    expect(root.hasAttribute("inert")).toBe(false);
    expect(sessionStorage.getItem("ojeur:intro:seen")).toBeNull();
    video.dispatchEvent(new Event("playing"));
    expect(video.loop).toBe(true);
    document.querySelector<HTMLButtonElement>(".opening-sound")!.click();
    expect(video.muted).toBe(false);
    expect(localStorage.getItem("ojeur:intro:sound")).toBe("on");
    vi.advanceTimersByTime(15000);
    expect(video.isConnected).toBe(true);
    root.innerHTML = '<div class="app-root"></div>';
    await vi.advanceTimersByTimeAsync(1);
    expect(root.hasAttribute("inert")).toBe(false);
    expect(video.isConnected).toBe(false);
    expect(video.hasAttribute("src")).toBe(false);
    startOpeningFilm();
    expect(document.querySelector("video")).toBeNull();
  });

  it.each([
    ["av01.0.08M.08", ".1080.av1"],
    ["hvc1.1.6.L120.B0", ".1080.hevc"],
    ["unsupported", ""],
  ])("fetches just one playable rendition for %s", async (codec, suffix) => {
    vi.spyOn(HTMLMediaElement.prototype, "canPlayType").mockImplementation(
      type => type.includes(codec) ? "probably" : "",
    );
    vi.spyOn(Math, "random").mockReturnValue(0);
    startOpeningFilm();
    await vi.advanceTimersByTimeAsync(1);
    expect(document.querySelectorAll("video")).toHaveLength(1);
    expect(document.querySelector("video")?.getAttribute("src")).toBe(`/intro/apex${suffix}.mp4`);
  });

  it.each([["av01", ".1080.av1"], ["hvc1", ".1080.hevc"], ["none", ""]])(
    "loads just one desktop login loop (%s)", (codec, suffix) => {
      history.replaceState(null, "", "/login");
      vi.spyOn(HTMLMediaElement.prototype, "canPlayType").mockImplementation(type => type.includes(codec) ? "probably" : "");
      vi.spyOn(Math, "random").mockReturnValue(0);
      startOpeningFilm();
      startOpeningFilm();
      expect(document.querySelectorAll("video")).toHaveLength(1);
      expect(document.querySelector("video")?.getAttribute("src")).toBe(`/intro/apex.login${suffix}.mp4`);
    },
  );

  it("gives OMODA 4 40% and the four original films 15% each, even on repeat visits", () => {
    history.replaceState(null, "", "/login");
    const random = vi.spyOn(Math, "random");
    const counts: Record<string, number> = {};
    for (let i = 0; i < 100; i++) {
      random.mockReturnValue(i / 100);
      startOpeningFilm();
      const video = document.querySelector("video")!;
      const src = video.getAttribute("src")!;
      counts[src] = (counts[src] ?? 0) + 1;
      video.dispatchEvent(new Event("playing"));
      window.dispatchEvent(new Event("pagehide"));
    }
    expect(counts).toEqual({
      "/intro/apex.login.mp4": 15, "/intro/afterhours.login.mp4": 15,
      "/intro/twin-run.login.mp4": 15, "/intro/flyby.login.mp4": 15,
      "/intro/omoda-4.login.mp4": 40,
    });
  });

  it.each([
    [1920, 1080, 1, "av01", ".1080.av1"],
    [1440, 900, 2, "av01", ".2160.av1"],
    [3840, 2160, 1, "hvc1", ".2160.hevc"],
    [1920, 1200, 1, "av01.0.08", ".1080.av1"],
    [3840, 2160, 1, "none", ""],
  ] as const)("selects one O4 file at %ix%i @%ix (%s)", (width, height, dpr, codec, suffix) => {
    history.replaceState(null, "", "/login");
    vi.stubGlobal("innerWidth", width);
    vi.stubGlobal("innerHeight", height);
    vi.stubGlobal("devicePixelRatio", dpr);
    vi.spyOn(HTMLMediaElement.prototype, "canPlayType").mockImplementation(type => type.includes(codec) ? "probably" : "");
    vi.spyOn(Math, "random").mockReturnValue(0.6);
    startOpeningFilm();
    expect(document.querySelectorAll("video")).toHaveLength(1);
    expect(document.querySelector("video")?.getAttribute("src")).toBe(`/intro/omoda-4.login${suffix}.mp4`);
  });

  it("keeps the same video on focus when the root route resolves to sign in", async () => {
    startOpeningFilm();
    const video = document.querySelector("video")!;
    document.getElementById("root")!.innerHTML = '<main class="login-page"><input /></main>';
    video.dispatchEvent(new Event("playing"));
    await vi.advanceTimersByTimeAsync(1);
    document.querySelector("input")!.focus();
    expect(document.querySelector(".is-playing video")).toBe(video);
    expect(video.loop).toBe(true);
  });

  it("reveals a buffered login frame without marking a stalled video as played", () => {
    history.replaceState(null, "", "/login");
    startOpeningFilm();
    const video = document.querySelector("video")!;
    video.dispatchEvent(new Event("loadeddata"));
    expect(document.querySelector(".is-playing video")).toBe(video);
    expect(sessionStorage.getItem("ojeur:intro:seen")).toBeNull();
    expect(document.querySelector<HTMLButtonElement>(".opening-sound")!.hidden).toBe(true);
    vi.advanceTimersByTime(12000);
    expect(video.isConnected).toBe(false);
    expect(document.querySelector(".is-playing")).toBeNull();
  });

  it("does not delay returning accounts behind an intro download", () => {
    localStorage.setItem("jato_auth_token", "saved-session");
    startOpeningFilm();
    expect(document.querySelector("video")).toBeNull();
    expect(document.querySelector(".is-intro")).toBeNull();
  });

  it("allows skipping even before any bytes arrive", async () => {
    startOpeningFilm();
    document.querySelector<HTMLButtonElement>(".opening-skip")!.click();
    await vi.advanceTimersByTimeAsync(1);
    expect(document.getElementById("root")!.hasAttribute("inert")).toBe(false);
    expect(document.querySelector("video")).toBeNull();
    expect(sessionStorage.getItem("ojeur:intro:seen")).toBe("dismissed");
  });

  it("does not lock the site or mark the film seen on slow delivery or failure", async () => {
    startOpeningFilm();
    document.querySelector("video")!.dispatchEvent(new Event("error"));
    await vi.advanceTimersByTimeAsync(1);
    expect(document.getElementById("root")!.hasAttribute("inert")).toBe(false);
    expect(document.querySelector("video")).toBeNull();
    startOpeningFilm();
    vi.advanceTimersByTime(12000);
    expect(document.querySelector("video")).toBeNull();
    expect(document.getElementById("root")!.hasAttribute("inert")).toBe(false);
    expect(sessionStorage.getItem("ojeur:intro:seen")).toBeNull();
  });

  it.each(["/", "/dashboard"])("stops rather than docking over a failed overview on %s", async path => {
    history.replaceState(null, "", path);
    startOpeningFilm();
    const root = document.getElementById("root")!;
    root.innerHTML = '<div class="app-root"><div class="dashboard-route-skeleton"></div></div>';
    await vi.advanceTimersByTimeAsync(1);
    expect(document.querySelector(".is-opening-dashboard")).not.toBeNull();
    root.innerHTML = '<div class="app-root"><div class="dashboard-layout" aria-busy="true"></div></div>';
    await vi.advanceTimersByTimeAsync(1);
    expect(document.querySelector("video")).not.toBeNull();
    root.querySelector(".dashboard-layout")!.setAttribute("aria-busy", "false");
    await vi.advanceTimersByTimeAsync(1);
    expect(document.querySelector(".is-opening-dashboard, video")).toBeNull();
  });

  it.each([true, false])("keeps the same film when the first frame precedes ready: %s", async early => {
    startOpeningFilm();
    const root = document.getElementById("root")!;
    const video = document.querySelector("video")!;
    root.innerHTML = '<div class="app-root"><div class="dashboard-route-skeleton"></div></div>';
    await vi.advanceTimersByTimeAsync(1);
    if (early) video.dispatchEvent(new Event("playing"));
    root.innerHTML = '<div class="app-root"><div class="dashboard-layout" data-overview-ready aria-busy="false"><button>Filter</button></div></div>';
    await vi.advanceTimersByTimeAsync(1);
    if (!early) video.dispatchEvent(new Event("playing"));
    root.querySelector("button")!.focus();
    expect(document.querySelector(".is-opening-dashboard")).toBeNull();
    expect(document.querySelector(".film-dock video")).toBe(video);
    expect(video.play).toHaveBeenCalledTimes(1);
    video.dispatchEvent(new Event("ended"));
    expect(video.hasAttribute("src")).toBe(false);
    expect(document.querySelector(".film-dock.is-finished")).not.toBeNull();
    vi.advanceTimersByTime(850);
    expect(document.querySelector(".film-dock")).toBeNull();
  });

  it("stops a pending clip immediately when the workspace opens", async () => {
    startOpeningFilm();
    const root = document.getElementById("root")!;
    root.innerHTML = '<div class="app-root"></div>';
    await vi.advanceTimersByTimeAsync(1);
    expect(document.querySelector("video")).toBeNull();
    expect(root.hasAttribute("inert")).toBe(false);
    expect(sessionStorage.getItem("ojeur:intro:seen")).toBeNull();
  });

  it("retries muted if sound is blocked and stops on page exit", async () => {
    localStorage.setItem("ojeur:intro:sound", "on");
    vi.mocked(HTMLMediaElement.prototype.play).mockRejectedValueOnce(new Error("NotAllowedError"));
    startOpeningFilm();
    await vi.advanceTimersByTimeAsync(250);
    const video = document.querySelector("video")!;
    expect(video.play).toHaveBeenCalledTimes(2);
    expect(video.muted).toBe(true);
    window.dispatchEvent(new Event("pagehide"));
    expect(video.isConnected).toBe(false);
  });
});
