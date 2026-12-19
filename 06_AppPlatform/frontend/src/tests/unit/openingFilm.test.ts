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
    document.body.innerHTML = '<div id="root"></div><div class="opening-frame"></div><button class="opening-sound" hidden></button>';
  });

  afterEach(() => {
    window.dispatchEvent(new Event("pagehide"));
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("does not download a clip for a fast mount or reduced motion", () => {
    const root = document.getElementById("root")!;
    startOpeningFilm();
    root.append(document.createElement("main"));
    vi.advanceTimersByTime(250);
    expect(HTMLMediaElement.prototype.play).not.toHaveBeenCalled();
    root.replaceChildren();
    sessionStorage.clear();
    vi.stubGlobal("matchMedia", () => ({ matches: true }));
    startOpeningFilm();
    vi.advanceTimersByTime(250);
    expect(HTMLMediaElement.prototype.play).not.toHaveBeenCalled();
  });

  it("keeps one clip across authentication and releases it when the page is ready", async () => {
    localStorage.setItem("ojeur:intro:last", "apex");
    vi.spyOn(Math, "random").mockReturnValue(0);
    startOpeningFilm();
    vi.advanceTimersByTime(199);
    expect(document.querySelector("video")).toBeNull();
    const root = document.getElementById("root")!;
    root.innerHTML = '<div class="workspace-access-pending"></div>';
    await Promise.resolve();
    vi.advanceTimersByTime(1);
    const video = document.querySelector("video")!;
    expect(video.src).not.toContain("apex");
    expect(video.muted).toBe(true);
    video.dispatchEvent(new Event("playing"));
    document.querySelector("button")!.click();
    expect(video.muted).toBe(false);
    expect(localStorage.getItem("ojeur:intro:sound")).toBe("on");
    root.replaceChildren(document.createElement("main"));
    await Promise.resolve();
    expect(video.pause).toHaveBeenCalled();
    expect(video.hasAttribute("src")).toBe(false);
    expect(video.isConnected).toBe(false);
    root.replaceChildren();
    startOpeningFilm();
    vi.advanceTimersByTime(250);
    expect(video.play).toHaveBeenCalledTimes(1);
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
