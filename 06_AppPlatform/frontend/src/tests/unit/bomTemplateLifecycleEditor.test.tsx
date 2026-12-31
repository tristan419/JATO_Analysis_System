// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { api } from "../../api/client";
import { BomTemplateLifecycleEditor } from "../../components/orderGenius/BomTemplateLifecycleEditor";
import type { BomTemplateLifecycleUpdateResponse } from "../../types/orderGenius";

const preview: BomTemplateLifecycleUpdateResponse = {
  bomTemplate: "T**001", materialCodes: ["S", "D"], effectiveFrom: "2026-03-14",
  effectiveTo: "2026-09-30", affectedPeriods: [], canApply: true,
};
const props = { materialCode: "S", bomTemplate: "T**001", status: "active" as const, effectiveFrom: null, effectiveTo: null, rowVersion: 4 };
const openPeriod = {
  periodId: "p", countryCode: "CH", phase: 1, rowVersion: 5, validFrom: "2026-08-01", validTo: null,
  beforeTemplateStart: false, afterTemplateEnd: true, canEdit: true, suggestedEnd: "2026-09-30", suggestedActions: [],
};
beforeEach(() => { vi.useFakeTimers(); });
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks(); });
const previewDates = async (): Promise<void> => {
  await act(async () => { await vi.advanceTimersByTimeAsync(350); });
};

describe("Template lifecycle date confirmation", () => {
  it("keeps the original status buttons compact and opens optional dates without writing", () => {
    const update = vi.spyOn(api, "updateSkuLifecycle");
    render(<BomTemplateLifecycleEditor {...props} onSaved={vi.fn()} />);
    expect(screen.getByRole("button", { name: "Active" }).getAttribute("aria-pressed")).toBe("true");
    expect(screen.queryByLabelText("First order date")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Dates" }));
    const dialog = screen.getByRole("dialog", { name: "Template lifecycle dates" });
    expect(dialog.parentElement?.parentElement).toBe(document.body);
    expect(screen.getByText("T**001")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Final order date"), { target: { value: "2026-09-30" } });
    fireEvent.click(screen.getByRole("button", { name: "Close" }));
    fireEvent.click(screen.getByRole("button", { name: "Dates" }));
    expect((screen.getByLabelText("Final order date") as HTMLInputElement).value).toBe("");
    expect(update).not.toHaveBeenCalled();
  });

  it("allows status-only confirmation without inventing dates", async () => {
    const update = vi.spyOn(api, "updateSkuLifecycle").mockResolvedValue({ ...preview, effectiveFrom: null, effectiveTo: null });
    render(<BomTemplateLifecycleEditor {...props} onSaved={vi.fn()} />);
    fireEvent.click(screen.getByRole("button", { name: "Historical" }));
    await previewDates();
    await act(async () => { fireEvent.click(screen.getByText("Confirm template dates")); });
    expect(update).toHaveBeenLastCalledWith("S", expect.objectContaining({ lifecycleStatus: "historical", effectiveFrom: null, effectiveTo: null, previewOnly: false }));
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("makes dated status read-only and keeps the saved range in calendar hover", () => {
    render(<BomTemplateLifecycleEditor {...props} effectiveFrom="2026-03-14" effectiveTo="2026-09-30" onSaved={vi.fn()} />);
    expect((screen.getByRole("button", { name: "Active" }) as HTMLButtonElement).disabled).toBe(true);
    expect(screen.getByRole("button", { name: "Dates · Set" }).title).toContain("2026-03-14 → 2026-09-30");
    fireEvent.click(screen.getByRole("button", { name: "Dates · Set" }));
    expect((screen.getByLabelText("Final order date") as HTMLInputElement).value).toBe("2026-09-30");
  });

  it("clears optional dates and chooses an undated status in one preview/confirmation", async () => {
    const update = vi.spyOn(api, "updateSkuLifecycle").mockResolvedValue({ ...preview, effectiveFrom: null, effectiveTo: null });
    render(<BomTemplateLifecycleEditor {...props} status="phase_out" effectiveFrom="2026-03-14" effectiveTo="2026-09-30" onSaved={vi.fn()} />);
    fireEvent.click(screen.getByRole("button", { name: "Dates · Set" }));
    expect((screen.getByLabelText("Undated lifecycle status") as HTMLSelectElement).disabled).toBe(true);
    fireEvent.change(screen.getByLabelText("First order date"), { target: { value: "" } });
    fireEvent.change(screen.getByLabelText("Final order date"), { target: { value: "" } });
    fireEvent.change(screen.getByLabelText("Undated lifecycle status"), { target: { value: "active" } });
    await previewDates();
    await act(async () => { fireEvent.click(screen.getByText("Confirm template dates")); });
    expect(update).toHaveBeenLastCalledWith("S", expect.objectContaining({ lifecycleStatus: "active", effectiveFrom: null, effectiveTo: null, previewOnly: false }));
  });

  it("previews without saving, confirms exact days, and invalidates preview after an edit", async () => {
    const update = vi.spyOn(api, "updateSkuLifecycle").mockResolvedValue(preview);
    const saved = vi.fn();
    render(<BomTemplateLifecycleEditor {...props} onSaved={saved} />);
    fireEvent.click(screen.getByRole("button", { name: "Dates" }));
    fireEvent.change(screen.getByLabelText("First order date"), { target: { value: "2026-03-14" } });
    fireEvent.change(screen.getByLabelText("Final order date"), { target: { value: "2026-09-30" } });
    await previewDates();
    expect(update).toHaveBeenLastCalledWith("S", { lifecycleStatus: "active", effectiveFrom: "2026-03-14", effectiveTo: "2026-09-30", rowVersion: 4, previewOnly: true });
    expect(saved).not.toHaveBeenCalled();
    fireEvent.change(screen.getByLabelText("Final order date"), { target: { value: "2026-10-31" } });
    expect(screen.queryByText("Confirm template dates")).toBeNull();
    await previewDates();
    await act(async () => { fireEvent.click(screen.getByText("Confirm template dates")); });
    expect(update).toHaveBeenLastCalledWith("S", expect.objectContaining({ effectiveTo: "2026-10-31", previewOnly: false }));
    expect(saved).toHaveBeenCalledOnce();
  });

  it("prefills Open only, lets one country end earlier and confirms all changes once", async () => {
    const update = vi.spyOn(api, "updateSkuLifecycle").mockResolvedValue({ ...preview, canApply: false,
      affectedPeriods: [openPeriod, { ...openPeriod, countryCode: "RO", phase: 2, periodId: "r", validTo: "2026-12-31" }],
    });
    const saved = vi.fn();
    render(<BomTemplateLifecycleEditor {...props} onSaved={saved} />);
    fireEvent.click(screen.getByRole("button", { name: "Dates" }));
    fireEvent.change(screen.getByLabelText("Final order date"), { target: { value: "2026-09-30" } });
    await previewDates();
    expect(screen.queryByLabelText("CH P1 end")).toBeNull();
    fireEvent.click(screen.getByText("CH · P1"));
    const ch = screen.getByLabelText<HTMLInputElement>("CH P1 end");
    const confirm = screen.getByText<HTMLButtonElement>("Confirm & sync");
    expect(ch.value).toBe("2026-09-30");
    expect(screen.getByLabelText<HTMLInputElement>("RO P2 end").value).toBe("");
    expect(confirm.disabled).toBe(true);
    fireEvent.click(screen.getAllByText("Use 2026-09-30")[1]);
    expect(confirm.disabled).toBe(false);
    fireEvent.change(ch, { target: { value: "2026-07-31" } });
    expect(confirm.disabled).toBe(true);
    fireEvent.change(ch, { target: { value: "2026-09-15" } });
    expect(screen.getByText("No FOB: 2026-09-16 – 2026-09-30")).toBeTruthy();
    expect(update).toHaveBeenCalledTimes(1);
    await act(async () => { fireEvent.click(confirm); });
    expect(update).toHaveBeenLastCalledWith("S", expect.objectContaining({ previewOnly: false, periodEnds: {
      p: { rowVersion: 5, validTo: "2026-09-15" }, r: { rowVersion: 5, validTo: "2026-09-30" },
    } }));
    expect(saved).toHaveBeenCalledOnce();
  });

  it("shows country suggestions and prevents saving an out-of-bounds period", async () => {
    vi.spyOn(api, "updateSkuLifecycle").mockResolvedValue({ ...preview, canApply: false, affectedPeriods: [
      { ...openPeriod, validFrom: "2026-10-01", suggestedEnd: null },
    ] });
    render(<BomTemplateLifecycleEditor {...props} onSaved={vi.fn()} />);
    fireEvent.click(screen.getByRole("button", { name: "Dates" }));
    await previewDates();
    expect((screen.getByText("Confirm & sync") as HTMLButtonElement).disabled).toBe(true);
    expect(screen.getByText(/Check period start/)).toBeTruthy();
  });



  it("only reopens explicitly selected matching markets", async () => {
    const update = vi.spyOn(api, "updateSkuLifecycle").mockResolvedValue({ ...preview, effectiveTo: null,
      extensionCandidates: [{ countryCode: "RO", phase: 2, periodId: "r", validTo: "2026-09-30", rowVersion: 5 }],
    });
    render(<BomTemplateLifecycleEditor {...props} effectiveTo="2026-09-30" onSaved={vi.fn()} />);
    fireEvent.click(screen.getByRole("button", { name: "Dates · Set" }));
    fireEvent.change(screen.getByLabelText("Final order date"), { target: { value: "" } });
    await previewDates();
    expect(screen.getByText("Confirm template dates")).toBeTruthy();
    fireEvent.click(screen.getByText("RO · P2"));
    await act(async () => { fireEvent.click(screen.getByText("Confirm & sync")); });
    expect(update).toHaveBeenLastCalledWith("S", expect.objectContaining({ previewOnly: false,
      periodEnds: { r: { rowVersion: 5, validTo: null } } }));
  });

  it("ignores stale results and retains the latest input on preview error", async () => {
    let reject!: (failure: Error) => void;
    const update = vi.spyOn(api, "updateSkuLifecycle").mockImplementationOnce(() =>
      new Promise((_, fail) => { reject = fail; })).mockRejectedValue(new Error("Changed; refresh and retry"));
    render(<BomTemplateLifecycleEditor {...props} onSaved={vi.fn()} />);
    fireEvent.click(screen.getByRole("button", { name: "Dates" }));
    const input = screen.getByLabelText("Final order date") as HTMLInputElement;
    fireEvent.change(input, { target: { value: "2026-09-30" } });
    await previewDates();
    expect(input.disabled).toBe(false);
    fireEvent.change(input, { target: { value: "2026-10-31" } });
    await act(async () => { reject(new Error("Old error")); });
    expect(screen.queryByRole("alert")).toBeNull();
    await previewDates();
    expect(update).toHaveBeenCalledTimes(2);
    expect(screen.getByRole("alert").textContent).toContain("Changed");
    expect(input.value).toBe("2026-10-31");
    expect(input.disabled).toBe(false);
  });
});
