// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, expect, it } from "vitest";
import { RvFinanceDashboard } from "../../components/RvFinanceDashboard";

afterEach(cleanup);

it("displays English preset names without changing finance keys or custom plan names", () => {
  const { container } = render(<RvFinanceDashboard />);
  expect(container.textContent).not.toMatch(/[\u4e00-\u9fff]/);
  const uk = screen.getByRole("option", { name: "United Kingdom" }) as HTMLOptionElement;
  expect(uk.value).toBe("英国");
  fireEvent.change(screen.getAllByRole("textbox")[0], { target: { value: "自定义" } });
  fireEvent.change(screen.getByDisplayValue("Sweden"), { target: { value: uk.value } });
  fireEvent.click(screen.getByRole("button", { name: "Apply preset to all plans" }));
  expect((screen.getAllByRole("textbox")[0] as HTMLInputElement).value).toBe("自定义");
  expect(screen.getAllByDisplayValue("5.9")).toHaveLength(3);
});
