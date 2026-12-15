import { fireEvent, render, screen } from "@testing-library/react";
import { expect, it, vi } from "vitest";
import type { FlowPort } from "../../model/node";
import { MultiProductAllocationModal } from "./MultiProductAllocationModal";

it.each(["quantity", "manual_factor"] as const)("keeps %s on reopen with stored factors", (method) => {
  const products = [2, 1].map((amount, index) => ({
    id: String(index), amount, unit: "kg", allocationFactor: index ? 0.75 : 0.25,
    allocationBasis: { method },
  } as FlowPort));
  const factors = method === "quantity" ? { "0": 2 / 3, "1": 1 / 3 } : { "0": 0.25, "1": 0.75 };
  const apply = vi.fn();
  render(<MultiProductAllocationModal
    open uiLanguage="zh" products={products}
    preview={{ factors, weights: {}, method, message: "", ok: true }}
    getDisplayName={(port) => port.id} getUnitGroupLabel={() => "Mass"}
    onClose={vi.fn()} onApplyFactors={apply} onSetQuantityMode={vi.fn()}
    onSetManualMode={vi.fn()} onUpdateProduct={vi.fn()} onOpenFlowProperty={vi.fn()}
  />);
  fireEvent.click(screen.getByRole("button", { name: "保存" }));
  expect(apply).toHaveBeenCalledWith(factors, method);
});
