import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { FlowPort } from "../../model/node";
import { useLcaGraphStore } from "../../store/lcaGraphStore";
import { EdgeInspector } from "./EdgeInspector";

const flowUuid = "12065598-2f38-417d-8a26-d7da5cb42d8a";

function loadSecondRoute(waste: boolean, treatmentBatch = false, missing = false) {
  const port = (id: string, direction: "input" | "output", amount: number): FlowPort => ({
    id,
    flowUuid,
    name: "Heat",
    direction,
    type: "technosphere",
    unit: "MJ",
    unitGroup: "Units of energy",
    amount,
    showOnNode: true,
    isProduct: waste ? direction === "input" : direction === "output",
    metadata: waste ? { flow_subtype: "waste" } : undefined,
  });
  const output = port("original-output", "output", 3.6);
  const split = port("new-output", "output", treatmentBatch ? 1.8 : 0);
  const input = port("second-input", "input", treatmentBatch ? 1 : 0);
  if (treatmentBatch) input.unit = "kWh";
  if (waste) split.metadata = { ...split.metadata, waste_split_from_port_id: output.id };
  if (missing) {
    input.metadata = { ...input.metadata, amount_missing: true };
    if (waste) split.metadata = { ...split.metadata, amount_missing: true };
  }
  useLcaGraphStore.getState().importGraph({
    functionalUnit: "1 MJ",
    nodes: [
      {
        id: "source", process_uuid: "source-process", node_kind: "unit_process", mode: "balanced",
        name: "供给过程", location: "", reference_product: "", inputs: [], outputs: waste ? [output, split] : [output],
      },
      {
        id: "first", process_uuid: "first-process", node_kind: "unit_process", mode: "balanced",
        name: "原处理过程", location: "", reference_product: "", inputs: [port("first-input", "input", 3.6)], outputs: [],
      },
      {
        id: "second", process_uuid: "second-process", node_kind: "unit_process", mode: treatmentBatch ? "normalized" : "balanced",
        name: "新处理过程", location: "", reference_product: "", inputs: [input], outputs: [],
      },
    ],
    exchanges: [
      {
        id: "first-edge", fromNode: "source", toNode: "first", source_port_id: output.id, target_port_id: "first-input",
        flowUuid, flowName: "Heat", quantityMode: "single", type: "technosphere", allocation: "none", amount: 3.6, unit: "MJ",
      },
      {
        id: "second-edge", fromNode: "source", toNode: "second", source_port_id: waste ? split.id : output.id,
        target_port_id: "second-input", flowUuid, flowName: "Heat", quantityMode: treatmentBatch ? "dual" : "single", type: "technosphere",
        allocation: "none", amount: input.amount, unit: input.unit,
      },
    ],
  });
}

function showSecondRouteBalance() {
  const onClose = vi.fn();
  const edge = useLcaGraphStore.getState().edges.find((item) => item.id === "second-edge");
  if (!edge) throw new Error("Expected the second route to be available");
  render(<EdgeInspector edge={edge} onClose={onClose} />);
  return onClose;
}

function openSecondRoute(waste: boolean, treatmentBatch = false, missing = false) {
  loadSecondRoute(waste, treatmentBatch, missing);
  return showSecondRouteBalance();
}

describe("EdgeInspector flow balance", () => {
  beforeEach(() => {
    useLcaGraphStore.setState({ uiLanguage: "zh", unitAutoScaleEnabled: true });
    vi.stubGlobal("fetch", vi.fn(async () => Response.json([])));
  });

  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
  });

  it("balances only the chosen waste route and updates its two ports and edge in one edit", async () => {
    const onClose = openSecondRoute(true);
    const store = useLcaGraphStore.getState();
    const before = store.exportGraph();
    expect(screen.queryByText("原处理过程")).toBeNull();
    expect(screen.getByText("新处理过程")).toBeTruthy();
    const output = screen.getByRole("spinbutton", { name: "分路产量" });
    const input = screen.getByRole<HTMLInputElement>("spinbutton", { name: "分路输入量" });
    fireEvent.change(output, { target: { value: "0.75" } });
    fireEvent.click(screen.getByRole("button", { name: "自动配平" }));
    await waitFor(() => expect(input.value).toBe("0.75"));
    fireEvent.click(screen.getByRole("button", { name: "确认并保存" }));
    await waitFor(() => expect(onClose).toHaveBeenCalledTimes(1));

    const after = store.exportGraph();
    expect(after.exchanges[0]).toEqual(before.exchanges[0]);
    expect(after.nodes.find((node) => node.id === "first")).toEqual(before.nodes.find((node) => node.id === "first"));
    expect(after.nodes.find((node) => node.id === "source")?.outputs.map((port) => port.amount)).toEqual([3.6, 0.75]);
    expect(after.nodes.find((node) => node.id === "second")?.inputs[0].amount).toBe(0.75);
    expect(after.exchanges[1]).toMatchObject({ source_port_id: "new-output", amount: 0.75, unit: "MJ" });

    store.undoEdit();
    expect(store.exportGraph().exchanges).toEqual(before.exchanges);
  });

  it("preserves a normalized treatment batch when only the emitted quantity changes", async () => {
    const onClose = openSecondRoute(true, true);
    const store = useLcaGraphStore.getState();
    const original = store.exportGraph().exchanges[0];
    expect(screen.getByRole<HTMLSelectElement>("combobox", { name: "分路产量单位" }).value).toBe("MJ");
    expect(screen.getByRole<HTMLSelectElement>("combobox", { name: "分路输入单位" }).value).toBe("kWh");
    expect(screen.getByRole<HTMLButtonElement>("button", { name: "自动配平" }).disabled).toBe(true);
    fireEvent.change(screen.getByLabelText("分路产量"), { target: { value: "0.9" } });
    fireEvent.click(screen.getByRole("button", { name: "确认并保存" }));
    await waitFor(() => expect(onClose).toHaveBeenCalledOnce());
    const after = store.exportGraph();
    expect(after.exchanges[0]).toEqual(original);
    expect(after.nodes.find((node) => node.id === "second")?.inputs[0]).toMatchObject({ amount: 1, unit: "kWh" });
    expect(after.exchanges[1]).toMatchObject({ quantityMode: "dual", providerAmount: 0.9, consumerAmount: 1, unit: "kWh" });
  });

  it("converts just the chosen side of a treatment route", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json([
      { unit_group: "Units of energy", unit_name: "MJ", factor_to_reference: 1 },
      { unit_group: "Units of energy", unit_name: "kWh", factor_to_reference: 3.6 },
      { unit_group: "Units of energy", unit_name: "kJ", factor_to_reference: 0.001 },
    ])));
    const onClose = openSecondRoute(true, true);
    const input = screen.getByLabelText("分路输入单位");
    await waitFor(() => expect(screen.getAllByRole("option", { name: "kJ" })).toHaveLength(2));
    fireEvent.change(input, { target: { value: "kJ" } });
    fireEvent.click(screen.getByRole("button", { name: "确认并保存" }));
    await waitFor(() => expect(onClose).toHaveBeenCalledOnce());
    const after = useLcaGraphStore.getState().exportGraph();
    expect(after.nodes.find((node) => node.id === "source")?.outputs[1]).toMatchObject({ amount: 1.8, unit: "MJ" });
    expect(after.nodes.find((node) => node.id === "second")?.inputs[0]).toMatchObject({ amount: 3600, unit: "kJ" });
  });

  it("keeps the batch unit intact if the conversion is unavailable", async () => {
    openSecondRoute(true, true);
    const input = screen.getByRole<HTMLSelectElement>("combobox", { name: "分路输入单位" });
    fireEvent.change(input, { target: { value: "MJ" } });
    expect(screen.getByText(/缺少有效的单位换算系数/)).toBeTruthy();
    expect(input.value).toBe("kWh");
  });

  it("keeps an unspecified route empty until the user enters zero and confirms the balance", async () => {
    const close = openSecondRoute(true, false, true);
    const confirm = screen.getByRole<HTMLButtonElement>("button", { name: "确认并保存" });
    const auto = screen.getByRole<HTMLButtonElement>("button", { name: "自动配平" });
    const output = screen.getByRole<HTMLInputElement>("spinbutton", { name: "分路产量" });
    const input = screen.getByRole<HTMLInputElement>("spinbutton", { name: "分路输入量" });
    expect([output.value, input.value, auto.disabled, confirm.disabled]).toEqual(["", "", true, true]);
    fireEvent.change(output, { target: { value: "0" } });
    expect(confirm.disabled).toBe(true);
    fireEvent.click(auto);
    await waitFor(() => expect(input.value).toBe("0"));
    fireEvent.click(confirm);
    await waitFor(() => expect(close).toHaveBeenCalledOnce());
    const saved = useLcaGraphStore.getState().exportGraph();
    const split = saved.nodes.find((node) => node.id === "source")!.outputs[1];
    expect(split.amount).toBe(0);
    expect(split.metadata?.amount_missing).toBeUndefined();
    expect(split.metadata?.waste_split_from_port_id).toBe("original-output");
    expect(saved.nodes.find((node) => node.id === "second")!.inputs[0].metadata?.amount_missing).toBeUndefined();
  });

  it("only blanks the unfilled consumer row on a shared product output", async () => {
    const close = openSecondRoute(false, false, true);
    const store = useLcaGraphStore.getState();
    const before = store.exportGraph();
    const confirm = screen.getByRole<HTMLButtonElement>("button", { name: "确认并保存" });
    const rows = screen.getAllByRole<HTMLInputElement>("spinbutton");
    expect(rows.filter((row) => row.value === "")).toHaveLength(1);
    expect(rows.filter((row) => row.value === "3.6")).toHaveLength(2);
    expect(confirm.disabled).toBe(true);
    fireEvent.change(screen.getByPlaceholderText("待填写"), { target: { value: "0" } });
    fireEvent.click(confirm);
    await waitFor(() => expect(close).toHaveBeenCalledOnce());
    const saved = store.exportGraph();
    expect(saved.nodes.find((node) => node.id === "second")!.inputs[0].metadata?.amount_missing).toBeUndefined();
    expect(saved.nodes.find((node) => node.id === "first")!.inputs[0].amount).toBe(3.6);

    store.undoEdit();
    expect(store.exportGraph()).toEqual(before);
    store.redoEdit();
    expect(store.exportGraph()).toEqual(saved);
  });

  it("keeps both consumer rows for normal product fanout", () => {
    openSecondRoute(false);
    expect(screen.getByText("原处理过程")).toBeTruthy();
    expect(screen.getByText("新处理过程")).toBeTruthy();
    expect(screen.queryByRole("spinbutton", { name: "分路输入量" })).toBeNull();
  });

  it("fills one gap in the input's own unit and commits only on confirmation", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json([
      { unit_group: "Units of energy", unit_name: "MJ", factor_to_reference: 1 },
      { unit_group: "Units of energy", unit_name: "kWh", factor_to_reference: 3.6 },
    ])));
    const close = openSecondRoute(false, true);
    const store = useLcaGraphStore.getState();
    const before = store.exportGraph();
    const auto = screen.getByRole<HTMLButtonElement>("button", { name: "自动配平" });
    const second = screen.getByRole<HTMLInputElement>("spinbutton", { name: "新处理过程 输入量" });
    await screen.findByText("清单输入合计: 7.2 MJ");
    fireEvent.change(screen.getByLabelText("产量"), { target: { value: "5.4" } });
    fireEvent.change(second, { target: { value: "" } });
    fireEvent.click(auto);
    await waitFor(() => expect(Number(second.value)).toBeCloseTo(0.5));
    expect(screen.getByLabelText<HTMLInputElement>("原处理过程 输入量").value).toBe("3.6");
    expect(store.exportGraph()).toEqual(before);
    expect(close).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "确认并保存" }));
    await waitFor(() => expect(close).toHaveBeenCalledOnce());
    const saved = store.exportGraph();
    const input = saved.nodes.find((node) => node.id === "second")!.inputs[0];
    expect(input.unit).toBe("kWh");
    expect(input.amount).toBeCloseTo(0.5);
    store.undoEdit();
    expect(store.exportGraph()).toEqual(before);
  });

  it("does not balance different units without a known conversion", () => {
    openSecondRoute(false, true);
    expect(screen.getByText("关联端口缺少单位换算依据")).toBeTruthy();
    expect(screen.getByRole<HTMLButtonElement>("button", { name: "自动配平" }).disabled).toBe(true);
  });

  it("preserves known demands, fills surplus sale and avoids guessing multiple zero inputs", async () => {
    openSecondRoute(false);
    const output = screen.getByLabelText<HTMLInputElement>("产量");
    const sale = screen.getByLabelText<HTMLInputElement>("外售量");
    const first = screen.getByLabelText<HTMLInputElement>("原处理过程 输入量");
    const second = screen.getByLabelText<HTMLInputElement>("新处理过程 输入量");
    const auto = screen.getByRole("button", { name: "自动配平" });
    fireEvent.change(second, { target: { value: "1" } });
    fireEvent.click(auto);
    await waitFor(() => expect(Number(output.value)).toBeCloseTo(4.6));
    fireEvent.change(output, { target: { value: "6" } });
    fireEvent.click(auto);
    await waitFor(() => expect(Number(sale.value)).toBeCloseTo(1.4));
    expect([first.value, second.value]).toEqual(["3.6", "1"]);
    fireEvent.change(first, { target: { value: "0" } });
    fireEvent.change(second, { target: { value: "0" } });
    fireEvent.click(auto);
    await screen.findByText(/有多个待配平输入/);
    expect([first.value, second.value]).toEqual(["0", "0"]);
  });

  it("saves mixed-unit inputs on the same process in one edit without modifying its other supplier", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json([
      { unit_group: "Units of energy", unit_name: "MJ", factor_to_reference: 1 },
      { unit_group: "Units of energy", unit_name: "kWh", factor_to_reference: 3.6 },
      { unit_group: "Units of energy", unit_name: "kJ", factor_to_reference: 0.001 },
    ])));
    loadSecondRoute(false, true);
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    const [provider, , consumer] = graph.nodes;
    const [firstInput] = consumer.inputs;
    consumer.inputs.push(
      { ...firstInput, id: "same-supplier-input", amount: 2.5, unit: "MJ" },
      { ...firstInput, id: "other-supplier-input", amount: 7, unit: "MJ" },
    );
    graph.nodes.push({
      ...provider, id: "other-supplier", process_uuid: "other-supplier-process",
      outputs: [{ ...provider.outputs[0], id: "other-output", amount: 7 }],
    });
    const anchor = graph.exchanges[1];
    graph.exchanges = [
      anchor,
      { ...anchor, id: "same-supplier-edge", targetHandle: "in:same-supplier-input", target_port_id: "same-supplier-input" },
      { ...anchor, id: "other-supplier-edge", fromNode: "other-supplier", sourceHandle: "out:other-output",
        source_port_id: "other-output", targetHandle: "in:other-supplier-input", target_port_id: "other-supplier-input" },
    ];
    store.importGraph(graph);
    const before = store.exportGraph();
    expect(store.applyFlowBalance(anchor.id, {
      sourceAmount: 12, unit: "MJ", externalSaleAmount: 0,
      inputs: [
        { edgeId: anchor.id, amount: 3, unit: "kWh" },
        { edgeId: "other-supplier-edge", amount: 4, unit: "MJ" },
      ],
    })).toBe(false);
    expect(store.exportGraph()).toEqual(before);
    const onClose = showSecondRouteBalance();
    const input = (index: number) => screen.getByRole<HTMLInputElement>("spinbutton", { name: `新处理过程 · 输入 ${index} 输入量` });
    const unit = (index: number) => screen.getByRole<HTMLSelectElement>("combobox", { name: `新处理过程 · 输入 ${index} 输入单位` });
    expect(screen.queryByRole("spinbutton", { name: /输入 3/ })).toBeNull();
    expect([input(1).value, unit(1).value, input(2).value, unit(2).value]).toEqual(["1", "kWh", "2.5", "MJ"]);

    fireEvent.change(screen.getByRole("spinbutton", { name: "产量" }), { target: { value: "6.1" } });
    fireEvent.change(input(1), { target: { value: "0.5" } });
    await waitFor(() => expect(screen.getAllByRole("option", { name: "kJ" })).toHaveLength(3));
    fireEvent.change(unit(1), { target: { value: "kJ" } });
    fireEvent.click(screen.getByRole("button", { name: "确认并保存" }));
    await waitFor(() => expect(onClose).toHaveBeenCalledOnce());

    const saved = store.exportGraph();
    expect(saved.nodes[0].outputs[0]).toMatchObject({ amount: 6.1, unit: "MJ" });
    expect(saved.nodes[2].inputs.map(({ id, amount, unit }) => ({ id, amount, unit }))).toEqual([
      { id: "second-input", amount: 1800, unit: "kJ" },
      { id: "same-supplier-input", amount: 2.5, unit: "MJ" },
      { id: "other-supplier-input", amount: 7, unit: "MJ" },
    ]);
    expect(saved.exchanges[0]).toMatchObject({ providerAmount: 6.1, providerUnit: "MJ", consumerAmount: 1800, consumerUnit: "kJ" });
    expect(saved.exchanges[1]).toMatchObject({ providerAmount: 6.1, providerUnit: "MJ", consumerAmount: 2.5, consumerUnit: "MJ" });
    expect(saved.exchanges[2]).toEqual(before.exchanges[2]);
    expect(saved.nodes[3]).toEqual(before.nodes[3]);
    expect(useLcaGraphStore.getState().editHistory.past).toHaveLength(1);

    store.undoEdit();
    expect(store.exportGraph()).toEqual(before);
    store.redoEdit();
    expect(store.exportGraph()).toEqual(saved);
  });
});
