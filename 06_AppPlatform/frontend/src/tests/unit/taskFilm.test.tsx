// @vitest-environment jsdom
import { act, cleanup, fireEvent, render } from "@testing-library/react";
import { Link, MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { RouteFilms } from "../../components/Layout";
import { TaskFilm } from "../../components/TaskFilm";

beforeEach(() => {
  vi.useFakeTimers();
  vi.stubGlobal("matchMedia", () => Object.assign(new EventTarget(), { matches: false }));
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue({ status: 504 }));
  vi.spyOn(HTMLMediaElement.prototype, "play").mockResolvedValue(undefined);
  vi.spyOn(HTMLMediaElement.prototype, "pause").mockImplementation(() => {});
  vi.spyOn(HTMLMediaElement.prototype, "load").mockImplementation(() => {});
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

it("never fetches or plays after a short task completes", async () => {
  const view = render(<TaskFilm clip="flyby" label="Importing" />);
  vi.advanceTimersByTime(1400);
  view.unmount();
  await vi.advanceTimersByTimeAsync(6000);
  expect(fetch).not.toHaveBeenCalled();
  expect(HTMLMediaElement.prototype.play).not.toHaveBeenCalled();
});

it("only checks local cache at 2s, starts a muted clip at 5s and closes independently", async () => {
  const view = render(<TaskFilm clip="apex" label="Uploading" />);
  const video = document.querySelector("video")!;
  await vi.advanceTimersByTimeAsync(4999);
  expect(fetch).toHaveBeenCalledWith("/intro/apex.mp4", expect.objectContaining({ cache: "only-if-cached" }));
  expect(video.src).toBe("");
  await vi.advanceTimersByTimeAsync(1);
  fireEvent.playing(video);
  expect(video.muted).toBe(true);
  view.rerender(<TaskFilm clip="apex" label="Processing" />);
  expect(view.getByText("Processing")).toBeTruthy();
  expect(video.play).toHaveBeenCalledTimes(1);
  fireEvent.click(view.getByRole("button", { name: "Close" }));
  expect(video.src).toBe("");
  expect(video.isConnected).toBe(false);
});

it("reuses a cache hit without a second play and releases the blob on completion", async () => {
  vi.mocked(fetch).mockResolvedValue(new Response("clip"));
  const revokeObjectURL = vi.fn();
  vi.stubGlobal("URL", { createObjectURL: () => "blob:clip", revokeObjectURL });
  const view = render(<TaskFilm clip="twin-run" label="Market Scan" />);
  const video = document.querySelector("video")!;
  await vi.advanceTimersByTimeAsync(2100);
  expect(video.src).toBe("blob:clip");
  await vi.advanceTimersByTimeAsync(3000);
  expect(video.play).toHaveBeenCalledTimes(1);
  view.unmount();
  expect(revokeObjectURL).toHaveBeenCalledWith("blob:clip");
});

function routes() {
  vi.stubGlobal("requestIdleCallback", undefined);
  return render(<MemoryRouter>
    <Link to="/">Home</Link><Link to="/market">Market</Link>
    <main className="main-area"><div className="loading-route" /></main>
    <RouteFilms />
  </MemoryRouter>);
}

const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });

it("warms four clips after readiness and uses only a prepared blob on the first slow visit", async () => {
  const revoke = vi.fn();
  vi.stubGlobal("URL", class extends URL {
    static createObjectURL = () => "blob:route";
    static revokeObjectURL = revoke;
  });
  vi.mocked(fetch).mockImplementation(async () => new Response("clip", { headers: { "content-type": "video/mp4" } }));
  const view = routes();
  const placeholder = view.container.querySelector(".loading-route")!;
  await advance(6000);
  expect(fetch).not.toHaveBeenCalled();
  expect(document.querySelector("video")).toBeNull();
  await act(async () => { placeholder.className = ""; });
  await advance(1999);
  expect(fetch).not.toHaveBeenCalled();
  await advance(2500);
  expect(new Set(vi.mocked(fetch).mock.calls.map(([url]) => url)).size).toBe(4);
  placeholder.className = "loading-route";
  fireEvent.click(view.getByText("Market"));
  await advance(1000);
  expect(document.querySelector("video")).toBeNull();
  await advance(100);
  const video = document.querySelector("video")!;
  expect(video.src).toBe("blob:route");
  expect(video.muted).toBe(true);
  await act(async () => { placeholder.className = ""; });
  expect(revoke).toHaveBeenCalledWith("blob:route");
  expect(video.isConnected).toBe(false);
  placeholder.className = "loading-route";
  await advance(2000);
  fireEvent.click(view.getByText("Home"));
  await advance(6000);
  expect(fetch).toHaveBeenCalledTimes(4);
  expect(video.play).toHaveBeenCalledTimes(1);
});

it("cancels pending preparation on navigation and never downloads to cover a slow page", async () => {
  vi.mocked(fetch).mockImplementation(() => new Promise(() => {}));
  const view = routes();
  const placeholder = view.container.querySelector(".loading-route")!;
  placeholder.className = "";
  await advance(3200);
  const options = vi.mocked(fetch).mock.calls[0][1];
  expect(options?.signal?.aborted).toBe(false);
  placeholder.className = "loading-route";
  fireEvent.click(view.getByText("Market"));
  expect(options?.signal?.aborted).toBe(true);
  await advance(7000);
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(document.querySelector("video")).toBeNull();
});
