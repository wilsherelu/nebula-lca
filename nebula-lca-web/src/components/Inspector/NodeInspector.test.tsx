import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { FlowPort } from "../../model/node";
import { clearFlowReferenceCacheForTests } from "../../services/flowReferenceCache";
import { useLcaGraphStore } from "../../store/lcaGraphStore";
import { NodeInspector } from "./NodeInspector";

const nodeId = "process-node";
const wasteUuid = "12065598-2f38-417d-8a26-d7da5cb42d8a";

const createPort = (patch: Partial<FlowPort> = {}): FlowPort => ({
  id: "treatment-input",
  flowUuid: wasteUuid,
  name: "废热处理",
  direction: "input",
  type: "technosphere",
  isProduct: true,
  showOnNode: true,
  amount: 1,
  unit: "MJ",
  unitGroup: "Units of energy",
  ...patch,
});

function openInspector(inputs: FlowPort[], outputs: FlowPort[] = [], reference?: FlowPort) {
  useLcaGraphStore.getState().importGraph({
    functionalUnit: "1 MJ",
    exchanges: [],
    nodes: [{
      id: nodeId,
      node_kind: "unit_process",
      mode: "balanced",
      process_uuid: "44000000-0000-4000-8000-000000000001",
      name: "处理过程",
      location: "",
      reference_product: reference?.name ?? "",
      reference_product_flow_uuid: reference?.flowUuid,
      reference_product_direction: reference?.direction,
      inputs,
      outputs,
    }],
  });

  function InspectorHarness() {
    const node = useLcaGraphStore((state) => state.nodes.find((item) => item.id === nodeId));
    return node ? <NodeInspector node={node} /> : null;
  }

  render(<InspectorHarness />);
  fireEvent.click(screen.getByRole("button", { name: "过程信息" }));
}

function storedNode() {
  return useLcaGraphStore.getState().exportGraph().nodes.find((node) => node.id === nodeId);
}

describe("NodeInspector reference product selection", () => {
  beforeEach(() => {
    useLcaGraphStore.setState({ uiLanguage: "zh" });
    clearFlowReferenceCacheForTests();
    vi.stubGlobal("fetch", vi.fn(async (resource: string | URL | Request) => {
      const url = String(resource);
      if (url.endsWith(`/reference/flows/${wasteUuid}`)) {
        return Response.json({
          flow_uuid: wasteUuid, flow_type: "Waste flow", default_unit: "MJ", unit_group: "Units of energy",
        });
      }
      if (url.endsWith("/reference/units")) return Response.json([]);
      if (url.endsWith("/reference/locations")) {
        return Response.json({ items: Array.from({ length: 50 }, (_, index) => ({ code: `loc-${index}` })) });
      }
      return Response.json({ items: [] });
    }));
  });

  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
  });

  it("requires an explicit waste treatment input choice and preserves its direction on reopen", async () => {
    const waste = createPort({ metadata: { flow_subtype: "waste_flow" } });
    const ordinary = createPort({
      id: "ordinary-input", flowUuid: "7610214a-c235-4427-98cd-0815e82721b7", name: "普通中间流",
      metadata: { flow_subtype: "product_flow" },
    });
    openInspector([waste, ordinary]);

    const selector = await screen.findByRole<HTMLSelectElement>("combobox", { name: "参考产品" });
    expect(selector.value).toBe("");
    expect(within(selector).queryByRole("option", { name: ordinary.name })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "保存" }));
    expect(storedNode()?.reference_product_flow_uuid).toBeUndefined();
    expect(storedNode()?.reference_product_direction).toBeUndefined();

    fireEvent.click(screen.getByRole("button", { name: "过程信息" }));
    fireEvent.change(screen.getByRole("combobox", { name: "参考产品" }), { target: { value: `input:${waste.id}` } });
    fireEvent.click(screen.getByRole("button", { name: "保存" }));
    expect(storedNode()).toMatchObject({
      reference_product: waste.name,
      reference_product_flow_uuid: wasteUuid,
      reference_product_direction: "input",
    });
    fireEvent.click(screen.getByRole("button", { name: "过程信息" }));
    expect(screen.getByRole<HTMLSelectElement>("combobox", { name: "参考产品" }).value).toBe(`input:${waste.id}`);
  });

  it("keeps an existing input reference when a product output uses the same flow UUID", () => {
    const input = createPort();
    const output = createPort({ id: "commercial-output", name: "同 UUID 产品输出", direction: "output" });
    openInspector([input], [output], input);
    const selector = screen.getByRole<HTMLSelectElement>("combobox", { name: "参考产品" });
    expect(selector.value).toBe(`input:${input.id}`);
    expect(within(selector).getByRole("option", { name: output.name })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "保存" }));
    expect(storedNode()?.reference_product_direction).toBe("input");

    fireEvent.click(screen.getByRole("button", { name: "过程信息" }));
    fireEvent.change(screen.getByRole("combobox", { name: "参考产品" }), { target: { value: `output:${output.id}` } });
    fireEvent.click(screen.getByRole("button", { name: "保存" }));
    expect(storedNode()).toMatchObject({ reference_product: output.name, reference_product_direction: "output" });
  });

  it("recognizes a legacy product input after the catalog identifies its waste flow type", async () => {
    openInspector([createPort()]);
    const selector = await screen.findByRole<HTMLSelectElement>("combobox", { name: "参考产品" });
    expect(within(selector).getByRole("option", { name: "废热处理" })).toBeTruthy();
    expect(selector.value).toBe("");
  });

  it("retains the selected treatment input when another port is marked as a product", () => {
    const input = createPort({ metadata: { flow_subtype: "waste" } });
    const output = createPort({
      id: "recoverable-output", flowUuid: "8bb78f56-9d55-49ec-8cc9-b010a04c5f29", name: "回收产品",
      direction: "output", isProduct: false,
    });
    openInspector([input], [output], input);
    fireEvent.click(screen.getByRole("button", { name: "取消" }));
    fireEvent.click(screen.getByRole("button", { name: "输出" }));
    fireEvent.click(screen.getByRole("checkbox", { name: "定义为产品" }));
    expect(storedNode()).toMatchObject({
      reference_product: input.name, reference_product_direction: "input",
      outputs: [{ id: output.id, isProduct: true }],
    });
  });
});
