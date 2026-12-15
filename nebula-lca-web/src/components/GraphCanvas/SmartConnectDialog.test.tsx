import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import type { LcaGraphPayload } from "../../model/exchange";
import type { FlowPort } from "../../model/node";
import { useLcaGraphStore } from "../../store/lcaGraphStore";
import { SmartConnectDialog } from "./SmartConnectDialog";

const initialState = useLcaGraphStore.getState();

afterEach(() => {
  cleanup();
  useLcaGraphStore.setState(initialState, true);
});

function port(id: string, direction: FlowPort["direction"], isProduct: boolean, fields?: Partial<FlowPort>): FlowPort {
  return { id, direction, isProduct, flowUuid: "test-power", name: "Power", unit: "kWh",
    amount: 1, type: "technosphere", showOnNode: true, ...fields };
}

function node(id: string, inputs: FlowPort[], outputs: FlowPort[]): LcaGraphPayload["nodes"][number] {
  return { id, node_kind: "unit_process", mode: "normalized", process_uuid: `${id}-process`, name: id,
    location: "GLO", reference_product: "Power", inputs, outputs };
}

function open(nodes: LcaGraphPayload["nodes"], language: "en" | "zh" = "en") {
  useLcaGraphStore.getState().importGraph({ functionalUnit: "1 item", metadata: {}, nodes, exchanges: [] });
  useLcaGraphStore.setState({ uiLanguage: language });
  const onClose = vi.fn();
  return () => render(<SmartConnectDialog onClose={onClose} />);
}

it("applies one explicit pair and applies the remaining pairs through the graph store", () => {
  open([
    node("Grid", [], [port("power-out", "output", true), port("hidden-output", "output", true, { showOnNode: false })]),
    node("Factory A", [port("power-a", "input", false)], []),
    node("Factory B", [port("power-b", "input", false)], []),
    { ...node("Hidden supplier", [], [port("hidden-out", "output", true)]), hidden: true },
    { ...node("Hidden demand", [port("hidden-in", "input", false)], []), hidden: true },
  ])();

  const dialog = screen.getByRole("dialog", { name: "Smart connections" });
  expect(document.activeElement).toBe(within(dialog).getByRole("button", { name: "Close" }));
  const list = within(dialog).getByRole("list", { name: "Connection suggestions" });
  const first = within(list).getByRole("button", { name: "Apply Power connection from Grid to Factory A" });
  fireEvent.click(first);
  expect(useLcaGraphStore.getState().edges).toEqual([expect.objectContaining({
    source: "Grid", sourceHandle: expect.stringMatching(/^out[lr]?:power-out$/),
    target: "Factory A", targetHandle: expect.stringMatching(/^in[lr]?:power-a$/),
  })]);
  expect(within(list).getAllByRole("button", { name: /^Apply Power connection/ })).toHaveLength(1);
  fireEvent.click(within(dialog).getByRole("button", { name: "Apply all" }));
  expect(useLcaGraphStore.getState().edges).toHaveLength(2);
  expect(within(dialog).getByRole("status").textContent).toContain("1 connection added.");
  expect((within(dialog).getByRole("button", { name: "Apply all" }) as HTMLButtonElement).disabled).toBe(true);
});

it("undoes and redoes all suggestions applied in one click together", () => {
  open([
    node("Grid", [], [port("power-out", "output", true)]),
    node("Factory A", [port("power-a", "input", false)], []),
    node("Factory B", [port("power-b", "input", false)], []),
  ])();
  fireEvent.click(screen.getByRole("button", { name: "Apply all" }));
  cleanup();
  const state = useLcaGraphStore.getState;
  expect(state().edges).toHaveLength(2);
  state().undoEdit();
  expect(state().edges).toHaveLength(0);
  expect(state().pendingEdges).toHaveLength(0);
  state().redoEdit();
  expect(state().edges).toHaveLength(2);
  state().deleteElements(["Grid"], []);
  expect(state().edges).toHaveLength(0);
  state().undoEdit();
  expect(state().edges).toHaveLength(2);
  expect(state().nodes).toHaveLength(3);
});

it("uses the treatment input for a uniquely matched non-product output", () => {
  open([
    node("Factory", [], [port("waste-out", "output", false, { flowUuid: "test-waste" })]),
    node("Treatment", [port("waste-in", "input", true, { flowUuid: "test-waste" })], []),
  ])();
  fireEvent.click(screen.getByRole("button", { name: "Apply all" }));
  expect(useLcaGraphStore.getState().edges).toEqual([expect.objectContaining({
    source: "Factory", sourceHandle: expect.stringMatching(/^out[lr]?:waste-out$/),
    target: "Treatment", targetHandle: expect.stringMatching(/^in[lr]?:waste-in$/),
  })]);
});

it("reports ambiguous, versioned, and specified-supplier failures and ignores pending bindings", () => {
  const mount = open([
    node("Grid A", [], [port("out-a", "output", true)]),
    node("Grid B", [], [port("out-b", "output", true)]),
    node("Ambiguous", [port("unknown-a", "input", false)], []),
    node("Versioned", [port("unknown-b", "input", false, { flowSourceNamespace: "test", flowVersion: "2" })], []),
    node("Specified", [port("unknown-c", "input", false, { sourceProcessUuid: "outside-process" })], []),
    node("Queued", [port("queued", "input", false)], []),
    node("Background", [port("background", "input", false, { metadata: { sourceKind: "background_dataset" } })], []),
  ]);
  const state = useLcaGraphStore.getState();
  state.onConnect({ source: "Grid A", sourceHandle: "out:out-a", target: "Queued", targetHandle: "in:queued" });
  expect(useLcaGraphStore.getState().pendingEdges).toHaveLength(1);
  mount();

  const dialog = screen.getByRole("dialog", { name: "Smart connections" });
  expect(within(dialog).getByText("3 need manual review")).toBeTruthy();
  expect(within(dialog).getByText("Multiple ports match. Choose a connection on the canvas.")).toBeTruthy();
  expect(within(dialog).getByText("The flow versions differ or are incomplete.")).toBeTruthy();
  expect(within(dialog).getByText("The specified supplier could not be found.")).toBeTruthy();
  expect(within(dialog).queryByText(/Queued|Background/)).toBeNull();
  expect(useLcaGraphStore.getState().edges).toHaveLength(0);
});

it("uses a named supplier only when the saved process identity matches and supports Chinese", () => {
  open([
    node("Grid A", [], [port("out-a", "output", true)]),
    node("Grid B", [], [port("out-b", "output", true)]),
    node("Factory", [port("power-in", "input", false, { sourceProcessUuid: "Grid B-process" })], []),
  ], "zh")();
  const dialog = screen.getByRole("dialog", { name: "智能建议连接" });
  expect(within(dialog).queryByText("Grid A")).toBeNull();
  expect(within(dialog).getByText("Grid B")).toBeTruthy();
  fireEvent.click(within(dialog).getByRole("button", { name: "全部应用" }));
  expect(useLcaGraphStore.getState().edges.map(({ source }) => source)).toEqual(["Grid B"]);
});
