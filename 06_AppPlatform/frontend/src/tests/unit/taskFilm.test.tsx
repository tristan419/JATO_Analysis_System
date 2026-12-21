// @vitest-environment jsdom
import { act, cleanup, fireEvent, render } from "@testing-library/react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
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
