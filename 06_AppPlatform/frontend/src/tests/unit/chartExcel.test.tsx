// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import * as core from "../../api/core";
import * as downloads from "../../utils/download";
import { ChartExcelButton, chartMatrix } from "../../components/ChartExcelButton";

afterEach(() => { cleanup(); vi.restoreAllMocks(); });

it("aligns independently ranked countries and leaves missing sales blank", () => {
  const table = chartMatrix("Market", ["Denmark", "Greece", "Switzerland"], [
    { name: "EX30", labels: ["Greece", "Denmark"], values: [318, 162] },
    { name: "UT", labels: ["Denmark", "Switzerland", "Greece"], values: [179, 0, 213] },
  ]);
  expect(table.headers).toEqual(["Market", "EX30", "UT"]);
  expect(table.rows).toEqual([["Denmark", 162, 179], ["Greece", 318, 213], ["Switzerland", null, 0]]);
});

it("downloads only the latest visible series after filters settle", async () => {
  const blob = new Blob();
  const request = vi.spyOn(core, "requestBlob").mockResolvedValue(blob);
  const download = vi.spyOn(downloads, "downloadBlob").mockImplementation(() => {});
  const data = { headers: ["Period", "EX30"], rows: [["2026-06", 15]] };
  const { rerender } = render(<ChartExcelButton filename="03" table={() => data} disabled />);
  fireEvent.click(screen.getByRole("button"));
  expect(request).not.toHaveBeenCalled();
  rerender(<ChartExcelButton filename="03" table={() => data} />);
  fireEvent.click(screen.getByRole("button"));
  await waitFor(() => expect(download).toHaveBeenCalledWith(blob, "OJEUR-03.xlsx"));
  expect(request).toHaveBeenCalledWith("/analysis/chart-xlsx", expect.objectContaining({ body: JSON.stringify(data) }));
});
