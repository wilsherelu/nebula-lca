import { beforeEach, describe, expect, it } from "vitest";

import type { FlowPort } from "../model/node";
import { isWasteTreatmentOutputPort, useLcaGraphStore } from "./lcaGraphStore";

const providerFlowUuid = "f1550a48-b171-4334-b3d3-cc9192a9cfa5";
const consumerFlowUuid = "3d76981f-964a-4865-b588-0e067a2a1163";

const electricityPort = (
  id: string,
  flowUuid: string,
  direction: "input" | "output",
  amount: number,
  version: "legacy" | "tidas" = "legacy",
): FlowPort => ({
  id,
  flowUuid,
  flowSourceNamespace: version === "tidas" ? "tiangong_open_data" : "tiangong_open_source",
  flowVersion: version === "tidas" ? "01.01.000" : "TG-1.0",
  flowPropertyUuid: "93a60a56-a3c8-11da-a746-0800200c9a66",
  flowPropertyVersion: version === "tidas" ? "01.00.001" : undefined,
  unitGroupUuid: version === "tidas" ? "4d923ae4-a003-42ce-9f09-92c749af2104" : undefined,
  unitGroupVersion: version === "tidas" ? "01.00.002" : undefined,
  name: "交流电",
  flowNameEn: "Alternating current",
  unit: "MJ",
  unitGroup: "Units of energy",
  amount,
  type: "technosphere",
  direction,
  showOnNode: true,
  isProduct: direction === "output",
});

describe("manual foreground connection", () => {
  beforeEach(() => {
    useLcaGraphStore.getState().importGraph({
      functionalUnit: "1 unit",
      nodes: [
        {
          id: "provider",
          node_kind: "unit_process",
          mode: "balanced",
          process_uuid: "provider-process",
          name: "供给过程",
          location: "CN",
          reference_product: "交流电",
          inputs: [],
          outputs: [electricityPort("provider-output", providerFlowUuid, "output", 3.6)],
        },
        {
          id: "consumer",
          node_kind: "unit_process",
          mode: "balanced",
          process_uuid: "consumer-process",
          name: "消费过程",
          location: "CN",
          reference_product: "产品",
          inputs: [electricityPort("consumer-input", consumerFlowUuid, "input", 0.25)],
          outputs: [],
        },
      ],
      exchanges: [],
      metadata: {},
    });
  });

  it("skips dual-quantityMode exchanges during conservation check", () => {
    const graph = useLcaGraphStore.getState().exportGraph();
    const [provider, consumer] = graph.nodes;
    provider.mode = "balanced";
    consumer.mode = "balanced";
    const flowUuid = provider.outputs[0].flowUuid;
    provider.outputs[0].unit = "MJ";
    provider.outputs[0].amount = 1;
    consumer.inputs[0].flowUuid = flowUuid;
    consumer.inputs[0].unit = "MJ";
    consumer.inputs[0].amount = 2;
    const sourceHandle = `out:${provider.outputs[0].id}`;
    const targetHandle = `in:${consumer.inputs[0].id}`;
    graph.exchanges = [
      {
        id: "exchange-1",
        fromNode: provider.id,
        toNode: consumer.id,
        sourceHandle,
        targetHandle,
        flowUuid,
        flowName: provider.outputs[0].name,
        unit: "MJ",
        amount: 2,
        providerAmount: 1,
        consumerAmount: 2,
        quantityMode: "dual",
        allocation: "none",
        type: "technosphere",
      },
    ];
    useLcaGraphStore.getState().importGraph(graph);
    expect(useLcaGraphStore.getState().getBalancedWarnings()).toHaveLength(0);
    expect(useLcaGraphStore.getState().exportGraph().exchanges[0].quantityMode).toBe("dual");
    graph.exchanges[0].quantityMode = "single";
    useLcaGraphStore.getState().importGraph(graph);
    expect(useLcaGraphStore.getState().getBalancedWarnings()).toHaveLength(1);
  });

  it.each([
    { amount: 1, expectedInput: 3.6, warnings: 0 },
    { amount: 0.5, expectedInput: 1.8, warnings: 1 },
  ])("validates a purchase of $amount kWh against a supply of 3.6 MJ", ({ amount, expectedInput, warnings }) => {
    const graph = useLcaGraphStore.getState().exportGraph();
    const [provider, consumer] = graph.nodes;
    consumer.inputs = [{ ...electricityPort("consumer-input", providerFlowUuid, "input", amount), unit: "kWh" }];
    graph.exchanges = [{
      id: "electricity-link",
      fromNode: provider.id,
      toNode: consumer.id,
      sourceHandle: "out:provider-output",
      targetHandle: "in:consumer-input",
      flowUuid: providerFlowUuid,
      flowName: "交流电",
      unit: "MJ",
      amount,
      quantityMode: "single",
      allocation: "none",
      type: "technosphere",
    }];
    useLcaGraphStore.getState().importGraph(graph);
    const factors = new Map([["Units of energy::MJ", 1], ["Units of energy::kWh", 3.6]]);

    const actual = useLcaGraphStore.getState().getBalancedWarnings(factors);
    const saved = useLcaGraphStore.getState().exportGraph();
    expect(saved.exchanges[0]).toMatchObject({ amount, unit: "kWh", consumerAmount: amount });
    expect(saved.nodes[0].outputs[0]).toMatchObject({ amount: 3.6, unit: "MJ" });
    consumer.mode = "normalized";
    useLcaGraphStore.getState().importGraph(graph);
    expect(useLcaGraphStore.getState().exportGraph().exchanges[0]).toMatchObject({
      quantityMode: "dual", amount, unit: "kWh",
      providerAmount: 3.6, providerUnit: "MJ", consumerAmount: amount, consumerUnit: "kWh",
    });
    expect(actual).toHaveLength(warnings);
    if (warnings) {
      expect(actual[0]).toMatchObject({ inputTotal: expectedInput, outputTotal: 3.6 });
    }
  });

  it("supplies an explicit zero only to the bound balance ports and preserves neighboring blanks", () => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    const [provider, consumer] = graph.nodes;
    const metadata = { amount_missing: true, flow_name_catalog: "Electricity" };
    provider.outputs = ["provider-output", "other-output"].map((id) => ({
      ...electricityPort(id, providerFlowUuid, "output", 0), metadata,
    }));
    consumer.inputs = ["first-input", "same-source-input", "other-source-input"].map((id) => ({
      ...electricityPort(id, providerFlowUuid, "input", 0), metadata,
    }));
    store.importGraph(graph);
    store.onConnect({ source: provider.id, target: consumer.id, sourceHandle: "out:provider-output", targetHandle: "in:first-input" });
    store.onConnect({ source: provider.id, target: consumer.id, sourceHandle: "out:provider-output", targetHandle: "in:same-source-input" });
    store.onConnect({ source: provider.id, target: consumer.id, sourceHandle: "out:other-output", targetHandle: "in:other-source-input" });
    store.flushPendingEdges();
    const [first, sibling, other] = store.exportGraph().exchanges;
    expect(sibling.target_port_id).toBe("same-source-input");
    expect(other.source_port_id).toBe("other-output");

    store.setFlowBalanceUnit(provider.id, providerFlowUuid, "kWh", "provider-output", {
      [first.id]: "kWh", [other.id]: "kWh",
    });
    let [source, target] = store.exportGraph().nodes;
    expect(source.outputs.map((port) => port.unit)).toEqual(["kWh", "MJ"]);
    expect(target.inputs.map((port) => port.unit)).toEqual(["kWh", "MJ", "MJ"]);
    expect([...source.outputs, ...target.inputs].map((port) => port.metadata?.amount_missing)).toEqual([true, true, true, true, true]);

    store.setFlowBalanceEdgeAmount(first.id, 0);
    [source, target] = store.exportGraph().nodes;
    expect(source.outputs.map((port) => port.metadata?.amount_missing)).toEqual([true, true]);
    expect(target.inputs[0]).toMatchObject({ amount: 0, metadata: { flow_name_catalog: "Electricity" } });
    expect(target.inputs.map((port) => port.metadata?.amount_missing)).toEqual([undefined, true, true]);

    store.setFlowBalanceTotal(provider.id, providerFlowUuid, 0, 0, true, "provider-output");
    const saved = store.exportGraph();
    [source, target] = saved.nodes;
    expect(source.outputs.map((port) => port.metadata?.amount_missing)).toEqual([undefined, true]);
    expect(target.inputs.map((port) => port.metadata?.amount_missing)).toEqual([undefined, true, true]);
    expect(saved.exchanges.map((edge) => edge.consumerAmount)).toEqual([0, 0, 0]);
    store.importGraph(saved);
    expect(store.exportGraph().nodes).toEqual(saved.nodes);
  });

  it("keeps the ordinary dual provider batch and independent consumer units across balance edits", () => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    const [provider, consumer] = graph.nodes;
    consumer.mode = "normalized";
    consumer.inputs = [{
      ...electricityPort("consumer-input", providerFlowUuid, "input", 0), metadata: { amount_missing: true },
    }];
    store.importGraph(graph);
    store.onConnect({ source: provider.id, target: consumer.id, sourceHandle: "out:provider-output", targetHandle: "in:consumer-input" });
    store.flushPendingEdges();
    const [edge] = store.exportGraph().exchanges;

    store.setFlowBalanceUnit(provider.id, providerFlowUuid, "MJ", "provider-output", { [edge.id]: "kWh" });
    expect(store.exportGraph().nodes[1].inputs[0]).toMatchObject({ unit: "kWh", metadata: { amount_missing: true } });
    store.setFlowBalanceEdgeAmount(edge.id, 0.5);
    const saved = store.exportGraph();
    expect(saved.nodes[0].outputs[0]).toMatchObject({ amount: 3.6, unit: "MJ" });
    expect(saved.nodes[1].inputs[0]).toMatchObject({ amount: 0.5, unit: "kWh" });
    expect(saved.nodes[1].inputs[0].metadata).not.toHaveProperty("amount_missing");
    store.importGraph(saved);
    expect(store.exportGraph().exchanges[0]).toMatchObject({
      quantityMode: "dual", amount: 0.5, unit: "kWh", providerAmount: 3.6, providerUnit: "MJ",
      consumerAmount: 0.5, consumerUnit: "kWh",
    });
  });

  it("creates a new matching input instead of reusing a same-name port with another UUID", () => {
    useLcaGraphStore.getState().onConnect({
      source: "provider",
      target: "consumer",
      sourceHandle: "out:provider-output",
      targetHandle: "in:consumer-input",
    });

    const consumerInputs = useLcaGraphStore.getState().nodes.find((node) => node.id === "consumer")?.data.inputs ?? [];
    expect(consumerInputs).toHaveLength(2);
    expect(consumerInputs[0].flowUuid).toBe(consumerFlowUuid);
    expect(consumerInputs[1].flowUuid).toBe(providerFlowUuid);

    useLcaGraphStore.getState().flushPendingEdges();
    const edge = useLcaGraphStore.getState().edges[0];
    expect(edge?.data?.flowUuid).toBe(providerFlowUuid);
    expect(edge?.data?.consumerFlowUuid).toBeUndefined();
    expect(edge?.targetHandle).toBe(`in:${consumerInputs[1].id}`);
  });

  it("keeps the manually selected supplier of each same-flow input after an edit and reopen", () => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    const [provider, consumer] = graph.nodes;
    consumer.mode = "normalized";
    consumer.inputs = [
      { ...electricityPort("first", providerFlowUuid, "input", 1), unit: "kWh" },
      electricityPort("second", providerFlowUuid, "input", 1.8),
    ];
    graph.nodes.push({
      ...provider, id: "other-provider", process_uuid: "other-process",
      outputs: [electricityPort("other-output", providerFlowUuid, "output", 2.7)],
    });
    store.importGraph(graph);

    const first = { source: "provider", target: "consumer", sourceHandle: "out:provider-output", targetHandle: "in:first" };
    const second = { source: "other-provider", target: "consumer", sourceHandle: "out:other-output", targetHandle: "in:second" };
    store.onConnect(first);
    store.onConnect(second);
    store.onConnect(first);
    store.flushPendingEdges();
    store.updateNode("consumer", (node) => ({
      ...node,
      data: { ...node.data, inputs: node.data.inputs.map((input) => input.id === "second" ? { ...input, amount: 0.9 } : input) },
    }));
    store.importGraph(store.exportGraph());
    expect(store.exportGraph().exchanges).toMatchObject([
      { fromNode: "provider", source_port_id: "provider-output", target_port_id: "first", providerAmount: 3.6,
        consumerAmount: 1, providerUnit: "MJ", consumerUnit: "kWh" },
      { fromNode: "other-provider", source_port_id: "other-output", target_port_id: "second", providerAmount: 2.7,
        consumerAmount: 0.9, providerUnit: "MJ", consumerUnit: "MJ" },
    ]);
    store.onConnect({ ...second, targetHandle: "in:first" });
    store.flushPendingEdges();
    expect(store.exportGraph().exchanges).toHaveLength(2);
    expect(useLcaGraphStore.getState().connectionHint).toBeTruthy();
  });

  it("keeps two independently connected inputs when they use the same supplier output", () => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    const consumer = graph.nodes[1];
    consumer.mode = "normalized";
    consumer.inputs = [
      electricityPort("first", providerFlowUuid, "input", 1),
      electricityPort("second", providerFlowUuid, "input", 2),
    ];
    store.importGraph(graph);
    const connection = { source: "provider", target: "consumer", sourceHandle: "out:provider-output" };
    store.onConnect({ ...connection, targetHandle: "in:first" });
    store.flushPendingEdges();
    store.onConnect({ ...connection, targetHandle: "in:second" });
    store.flushPendingEdges();

    expect(store.exportGraph().exchanges.map((edge) => [edge.target_port_id, edge.amount])).toEqual([
      ["first", 1], ["second", 2],
    ]);
  });

  it("creates and reopens a downstream process with the product output's quantity and pinned flow", () => {
    const store = useLcaGraphStore.getState();
    store.setUiLanguage("zh");
    const position = { x: 412, y: 245 };
    store.createAndLinkOutputTarget("provider", "provider-output", "unit_process", position);
    store.flushPendingEdges();
    store.importGraph(store.exportGraph());

    const reopened = useLcaGraphStore.getState();
    const downstream = reopened.nodes.find((node) => node.id !== "provider" && node.id !== "consumer");
    expect(downstream?.position).toEqual(position);
    expect(downstream?.data.name).toBe("新建过程 1");
    expect(downstream?.data.inputs).toMatchObject([{
      flowUuid: providerFlowUuid, amount: 3.6, unit: "MJ",
      flowSourceNamespace: "tiangong_open_source", flowVersion: "TG-1.0",
    }]);
    expect(reopened.exportGraph().exchanges).toMatchObject([{
      fromNode: "provider", source_port_id: "provider-output", toNode: downstream?.id,
      target_port_id: downstream?.data.inputs[0].id, amount: 3.6, unit: "MJ",
    }]);
  });

  it.each([
    { flow_subtype: "waste" },
    { flow_subtype: "waste_flow" },
    { flow_type: "waste_flow" },
    { flowType: "  Waste   flow  " },
    { flowSubtype: "waste", flowType: "Product flow" },
    { flow_subtype: " ", flow_type: "WASTE FLOW" },
  ])("creates a downstream treatment input using catalog metadata %j", (typeMetadata) => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    const wasteOutput = {
      ...electricityPort("provider-output", providerFlowUuid, "output", 3.6, "tidas"),
      name: "Waste heat",
      isProduct: false,
      sourceSystem: "tidas",
      metadata: {
        ...typeMetadata,
        catalog_revision_id: "waste-r2",
        sourceKey: "the-original-output-binding",
      },
    };
    graph.nodes[0].outputs = [wasteOutput];
    graph.nodes[0].reference_product = "";
    store.importGraph(graph);

    const position = { x: 420, y: 250 };
    store.createAndLinkOutputTarget("provider", wasteOutput.id, "unit_process", position);
    store.flushPendingEdges();
    const connected = store.exportGraph();
    expect(connected.nodes).toHaveLength(3);
    expect(connected.exchanges).toHaveLength(1);

    store.undoEdit();
    expect(store.exportGraph().nodes).toHaveLength(2);
    expect(store.exportGraph().exchanges).toHaveLength(0);
    store.redoEdit();
    store.importGraph(store.exportGraph());

    const reopened = useLcaGraphStore.getState();
    const [edge] = reopened.exportGraph().exchanges;
    const downstream = reopened.nodes.find((node) => node.id === edge.toNode);
    expect(downstream?.position).toEqual(position);
    expect(downstream?.data).toMatchObject({
      outputs: [],
      referenceProduct: "",
      inputs: [{
        name: wasteOutput.name,
        direction: "input",
        isProduct: true,
        flowUuid: providerFlowUuid,
        flowSourceNamespace: wasteOutput.flowSourceNamespace,
        flowVersion: wasteOutput.flowVersion,
        flowPropertyUuid: wasteOutput.flowPropertyUuid,
        flowPropertyVersion: wasteOutput.flowPropertyVersion,
        unitGroupUuid: wasteOutput.unitGroupUuid,
        unitGroupVersion: wasteOutput.unitGroupVersion,
        amount: 3.6,
        unit: "MJ",
        sourceSystem: "tidas",
        metadata: { ...typeMetadata, catalog_revision_id: "waste-r2" },
      }],
    });
    expect(downstream?.data.inputs[0].metadata).not.toHaveProperty("sourceKey");
    expect(downstream?.data.referenceProductFlowUuid).toBeUndefined();
    expect(downstream?.data.referenceProductDirection).toBeUndefined();
    expect(reopened.nodes.find((node) => node.id === "provider")?.data.outputs[0]).toMatchObject(wasteOutput);
    expect(edge).toMatchObject({
      fromNode: "provider", source_port_id: wasteOutput.id, target_port_id: downstream?.data.inputs[0].id,
      flowUuid: providerFlowUuid, amount: 3.6, unit: "MJ",
    });
  });

  it.each([
    { flow_type: "Product flow" },
    { flow_subtype: "product_flow", flow_type: "waste_flow" },
    { flowSubtype: "product", flowType: "Waste flow" },
  ])("does not create a treatment process from an ordinary non-product output with metadata %j", (metadata) => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    graph.nodes[0].outputs[0] = { ...graph.nodes[0].outputs[0], isProduct: false, metadata };
    graph.nodes[0].reference_product = "";
    store.importGraph(graph);
    const previousHistory = useLcaGraphStore.getState().editHistory;

    store.createAndLinkOutputTarget("provider", "provider-output", "unit_process", { x: 420, y: 250 });
    store.flushPendingEdges();
    expect(store.exportGraph().nodes).toHaveLength(2);
    expect(store.exportGraph().exchanges).toHaveLength(0);
    expect(useLcaGraphStore.getState().editHistory).toBe(previousHistory);
  });

  it.each([
    { mounted: true, typeMetadata: { flow_type: "waste_flow" } },
    { mounted: false, typeMetadata: { flowType: "Waste flow" } },
  ])("creates a zero waste route from a legacy output (mounted: $mounted)", ({ mounted, typeMetadata }) => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    const wasteOutput = {
      ...electricityPort("provider-output", providerFlowUuid, "output", 3.6, "tidas"),
      name: "Waste heat",
      isProduct: false,
      sourceSystem: "tidas",
      metadata: { ...typeMetadata, catalog_revision_id: "waste-r2", downstreamNodeId: "old-processor" },
    };
    graph.nodes[0].outputs = [wasteOutput];
    graph.nodes[0].reference_product = "";
    store.importGraph(graph);

    store.createAndLinkOutputTarget("provider", wasteOutput.id, "unit_process", { x: 420, y: 250 });
    if (mounted) store.flushPendingEdges();
    const secondPosition = { x: 750, y: 250 };
    store.createAndLinkOutputTarget("provider", wasteOutput.id, "unit_process", secondPosition);
    expect(useLcaGraphStore.getState().pendingEdges).toHaveLength(mounted ? 1 : 2);
    store.flushPendingEdges();

    const connected = store.exportGraph();
    expect(connected.nodes).toHaveLength(4);
    expect(connected.exchanges).toHaveLength(2);
    const [first, second] = connected.exchanges;
    expect(first).toMatchObject({ source_port_id: wasteOutput.id, amount: 3.6, unit: "MJ" });
    expect(second.source_port_id).not.toBe(first.source_port_id);
    expect(second).toMatchObject({ fromNode: "provider", amount: 0, providerAmount: 0, consumerAmount: 0, unit: "MJ" });
    const provider = connected.nodes.find((node) => node.id === "provider");
    expect(provider?.outputs).toHaveLength(2);
    expect(provider?.outputs[0]).toMatchObject(wasteOutput);
    expect(provider?.outputs[1]).toMatchObject({
      flowUuid: providerFlowUuid,
      flowSourceNamespace: wasteOutput.flowSourceNamespace,
      flowVersion: wasteOutput.flowVersion,
      flowPropertyVersion: wasteOutput.flowPropertyVersion,
      unitGroupVersion: wasteOutput.unitGroupVersion,
      amount: 0,
      externalSaleAmount: 0,
      isProduct: false,
      metadata: {
        ...typeMetadata, catalog_revision_id: "waste-r2", waste_split_from_port_id: wasteOutput.id, amount_missing: true,
      },
    });
    expect(provider?.outputs[1].metadata).not.toHaveProperty("downstreamNodeId");
    const treatment = connected.nodes.find((node) => node.id === second.toNode);
    expect(treatment?.inputs).toMatchObject([{
      id: second.target_port_id, direction: "input", isProduct: true, flowUuid: providerFlowUuid, amount: 0,
      flowVersion: wasteOutput.flowVersion, sourceSystem: "tidas", metadata: { amount_missing: true },
    }]);
    expect(treatment?.reference_product_flow_uuid).toBeUndefined();

    store.undoEdit();
    store.flushPendingEdges();
    expect(store.exportGraph().exchanges).toEqual([first]);
    expect(store.exportGraph().nodes.find((node) => node.id === "provider")?.outputs).toHaveLength(1);
    store.redoEdit();
    store.flushPendingEdges();
    expect(store.exportGraph().exchanges).toEqual([first, second]);
    store.importGraph(store.exportGraph());
    expect(useLcaGraphStore.getState().nodes.find((node) => node.id === second.toNode)?.position).toEqual(secondPosition);
    const reopenedOutput = store.exportGraph().nodes.find((node) => node.id === "provider")?.outputs[1];
    expect(isWasteTreatmentOutputPort(reopenedOutput)).toBe(true);

    store.updateNode("provider", (node) => ({
      ...node,
      data: {
        ...node.data,
        outputs: node.data.outputs.map((port) => {
          if (port.id !== second.source_port_id) return port;
          const metadata = { ...port.metadata };
          delete metadata.amount_missing;
          return { ...port, amount: 0.75, metadata };
        }),
      },
    }));
    store.importGraph(store.exportGraph());
    const edited = store.exportGraph();
    expect(edited.exchanges[0]).toEqual(first);
    expect(edited.exchanges[1]).toMatchObject({
      source_port_id: second.source_port_id, target_port_id: second.target_port_id, amount: 0.75, unit: "MJ",
    });
    expect(edited.nodes.find((node) => node.id === first.toNode)?.inputs[0].amount).toBe(3.6);
    expect(edited.nodes.find((node) => node.id === second.toNode)?.inputs[0].amount).toBe(0);
    expect(edited.nodes.find((node) => node.id === "provider")?.outputs[1].metadata).not.toHaveProperty("amount_missing");
    expect(edited.nodes.find((node) => node.id === "provider")?.outputs.map((port) => port.amount)).toEqual([3.6, 0.75]);
  });

  it.each(["body", "port", "body with matching input"] as const)("splits waste on an existing process %s and deduplicates pending and saved bindings", (drop) => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    const wasteOutput: FlowPort = {
      ...electricityPort("provider-output", providerFlowUuid, "output", 3.6, "tidas"),
      name: "Waste heat", isProduct: false, metadata: { flow_subtype: "waste", catalog_revision_id: "reviewed-r2" },
    };
    const treatmentInput: FlowPort = {
      ...electricityPort("consumer-input", providerFlowUuid, "input", 6, "tidas"),
      unit: "kWh", isProduct: true, showOnNode: drop === "port", metadata: { flow_subtype: "waste" },
    };
    graph.nodes[0].outputs = [wasteOutput];
    const target = graph.nodes[1];
    target.mode = "normalized";
    const usesExistingInput = drop !== "body";
    target.inputs = usesExistingInput ? [treatmentInput] : [];
    if (usesExistingInput) {
      target.reference_product = treatmentInput.name;
      target.reference_product_flow_uuid = treatmentInput.flowUuid;
      target.reference_product_direction = "input";
    }
    store.importGraph(graph);
    store.createAndLinkOutputTarget("provider", wasteOutput.id, "unit_process", { x: 190, y: 300 });

    const connection = {
      source: "provider", target: "consumer", sourceHandle: "out:provider-output",
      targetHandle: drop === "port" ? "in:consumer-input" : null,
    };
    store.onConnect(connection);
    store.onConnect(connection);
    expect(useLcaGraphStore.getState().pendingEdges).toHaveLength(2);
    store.flushPendingEdges();
    const saved = store.exportGraph();
    const [first, second] = saved.exchanges;
    expect(saved.exchanges).toHaveLength(2);
    expect(first.amount).toBe(3.6);
    const consumerUnit = usesExistingInput ? "kWh" : "MJ";
    expect(second).toMatchObject({
      toNode: "consumer", amount: 0, providerAmount: 0, consumerAmount: 0, unit: consumerUnit,
      quantityMode: "dual", providerUnit: "MJ", consumerUnit,
    });
    const output = saved.nodes.find((node) => node.id === "provider")?.outputs[1];
    expect(output).toMatchObject({
      id: second.source_port_id, flowUuid: providerFlowUuid, flowVersion: "01.01.000", amount: 0,
      metadata: { amount_missing: true, waste_split_from_port_id: wasteOutput.id },
    });
    const treatment = saved.nodes.find((node) => node.id === "consumer");
    expect(treatment?.inputs).toHaveLength(1);
    if (usesExistingInput) {
      expect(treatment).toMatchObject({
        reference_product_flow_uuid: providerFlowUuid, reference_product_direction: "input",
        inputs: [{ ...treatmentInput, showOnNode: true }],
      });
      expect(treatment?.inputs[0].metadata).not.toHaveProperty("amount_missing");
    } else {
      expect(treatment?.inputs[0]).toMatchObject({
        id: second.target_port_id, isProduct: true, amount: 0, metadata: { amount_missing: true },
      });
    }

    store.undoEdit();
    store.flushPendingEdges();
    expect(store.exportGraph().exchanges).toEqual([first]);
    store.redoEdit();
    store.flushPendingEdges();
    expect(store.exportGraph().exchanges).toEqual([first, second]);

    store.importGraph(saved);
    const history = useLcaGraphStore.getState().editHistory;
    store.onConnect(connection);
    store.onConnect({ ...connection, targetHandle: `in:${second.target_port_id}` });
    store.onConnect({ ...connection, sourceHandle: `out:${second.source_port_id}`, targetHandle: null });
    store.flushPendingEdges();
    expect(store.exportGraph().exchanges).toEqual(saved.exchanges);
    expect(useLcaGraphStore.getState().editHistory).toBe(history);
  });

  it.each(["different version", "read-only process", "background supply"] as const)(
    "preserves both processes and the current waste route on a drop to a %s",
    (protectedTarget) => {
      const store = useLcaGraphStore.getState();
      const graph = store.exportGraph();
      const metadata = { flow_subtype: "waste" };
      graph.nodes[0].outputs = [{
        ...electricityPort("provider-output", providerFlowUuid, "output", 3.6, "tidas"),
        isProduct: false, metadata,
      }];
      const consumer = graph.nodes[1];
      consumer.inputs = [{
        ...electricityPort("consumer-input", providerFlowUuid, "input", 6, protectedTarget === "different version" ? "legacy" : "tidas"),
        isProduct: true,
        metadata: protectedTarget === "background supply" ? { ...metadata, supplySource: "background_dataset" } : metadata,
      }];
      if (protectedTarget === "read-only process") {
        const lockedConsumer = { ...consumer, import_mode: "locked" as const };
        graph.nodes[1] = lockedConsumer;
      }
      store.importGraph(graph);
      store.createAndLinkOutputTarget("provider", "provider-output", "unit_process", { x: 190, y: 300 });
      store.flushPendingEdges();
      const saved = store.exportGraph();
      const history = useLcaGraphStore.getState().editHistory;

      store.onConnect({
        source: "provider", target: "consumer", sourceHandle: "out:provider-output", targetHandle: "in:consumer-input",
      });

      expect(useLcaGraphStore.getState().pendingEdges).toHaveLength(0);
      expect(useLcaGraphStore.getState().connectionHint).toBeTruthy();
      expect(useLcaGraphStore.getState().editHistory).toBe(history);
      expect(store.exportGraph()).toEqual(saved);
    },
  );

  it("retains pending quantities through unrelated updates and treats an explicit zero balance as supplied", () => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    graph.nodes[0].outputs[0] = {
      ...graph.nodes[0].outputs[0], isProduct: false, metadata: { flow_subtype: "waste" },
    };
    store.importGraph(graph);
    store.createAndLinkOutputTarget("provider", "provider-output", "unit_process", { x: 190, y: 300 });
    store.createAndLinkOutputTarget("provider", "provider-output", "unit_process", { x: 400, y: 300 });
    store.flushPendingEdges();
    const [original, split] = store.exportGraph().exchanges;
    store.updateNode("provider", (node) => ({ ...node, data: { ...node.data, name: "Edited supplier" } }));
    const splitPorts = () => {
      const nodes = store.exportGraph().nodes;
      return [
        nodes.find((node) => node.id === "provider")?.outputs.find((port) => port.id === split.source_port_id),
        nodes.find((node) => node.id === split.toNode)?.inputs.find((port) => port.id === split.target_port_id),
      ];
    };
    expect(splitPorts().map((port) => port?.metadata?.amount_missing)).toEqual([true, true]);
    store.setWasteTreatmentBalance(split.id, {
      sourceAmount: 0, inputAmount: 0, externalSaleAmount: 0, unit: "MJ", inputUnit: "MJ",
    });
    expect(splitPorts().map((port) => port?.metadata?.amount_missing)).toEqual([undefined, undefined]);
    expect(store.exportGraph().exchanges[0]).toEqual(original);
  });

  it("continues manually created process numbers across languages and leaves older names intact", () => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    graph.nodes[0].name = "新建单元过程";
    graph.nodes[1].name = "新建过程 3";
    store.importGraph(graph);
    store.setUiLanguage("en");
    store.addBlankUnitProcess();
    store.setUiLanguage("zh");
    store.addBlankNodeAt("unit_process", { x: 140, y: 160 });
    store.importGraph(store.exportGraph());

    expect(useLcaGraphStore.getState().nodes.map((node) => node.data.name)).toEqual([
      "新建单元过程", "新建过程 3", "New Process 4", "新建过程 5",
    ]);
  });

  it("creates an upstream process from the selected input and keeps its exact supply after reopening", () => {
    const store = useLcaGraphStore.getState();
    store.setUiLanguage("en");
    const graph = store.exportGraph();
    const targetInput = {
      ...electricityPort("consumer-input", consumerFlowUuid, "input", 1.5, "tidas"),
      unit: "kWh",
      sourceSystem: "tidas",
      metadata: { catalog_revision_id: "energy-r2", source_kind: "manual" },
    };
    graph.nodes[1].mode = "normalized";
    graph.nodes[1].inputs = [targetInput];
    store.importGraph(graph);

    const position = { x: 522, y: 240 };
    store.createAndLinkInputSource("consumer", targetInput.id, position);
    store.createAndLinkInputSource("consumer", targetInput.id, { x: 900, y: 260 });
    store.flushPendingEdges();
    store.createAndLinkInputSource("consumer", targetInput.id, { x: 900, y: 260 });
    store.importGraph(store.exportGraph());

    const reopened = useLcaGraphStore.getState();
    expect(reopened.nodes).toHaveLength(3);
    const supply = reopened.nodes.find((node) => node.data.name === "New Process 1");
    expect(supply?.position).toEqual(position);
    expect(supply?.data).toMatchObject({
      referenceProduct: targetInput.name,
      referenceProductFlowUuid: targetInput.flowUuid,
      referenceProductDirection: "output",
    });
    expect(supply?.data.outputs[0]).toMatchObject({
      flowUuid: targetInput.flowUuid,
      flowSourceNamespace: targetInput.flowSourceNamespace,
      flowVersion: targetInput.flowVersion,
      flowPropertyUuid: targetInput.flowPropertyUuid,
      flowPropertyVersion: targetInput.flowPropertyVersion,
      unitGroupUuid: targetInput.unitGroupUuid,
      unitGroupVersion: targetInput.unitGroupVersion,
      amount: 1.5, unit: "kWh", sourceSystem: "tidas", isProduct: true,
      metadata: { catalog_revision_id: "energy-r2" },
    });
    expect(supply?.data.outputs[0].metadata).not.toHaveProperty("source_kind");
    const saved = reopened.exportGraph();
    expect(saved.nodes.find((node) => node.id === supply?.id)).toMatchObject({
      reference_product: targetInput.name,
      reference_product_flow_uuid: targetInput.flowUuid,
      reference_product_direction: "output",
    });
    expect(saved.exchanges).toMatchObject([{
      fromNode: supply?.id, toNode: "consumer", source_port_id: supply?.data.outputs[0].id,
      target_port_id: "consumer-input", quantityMode: "dual", amount: 1.5, unit: "kWh",
      providerAmount: 1.5, providerUnit: "kWh", consumerAmount: 1.5, consumerUnit: "kWh",
    }]);
  });

  it("keeps the upstream waste output separate from the consuming process's waste-treatment product", () => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    graph.nodes[1].inputs[0].isProduct = true;
    store.importGraph(graph);

    store.createAndLinkInputSource("consumer", "consumer-input", { x: 200, y: 300 });
    store.flushPendingEdges();
    const saved = store.exportGraph();
    const upstream = saved.nodes.find((node) => node.id === saved.exchanges[0].fromNode);
    expect(upstream?.outputs[0].isProduct).toBe(false);
    expect(upstream?.reference_product_flow_uuid).toBeUndefined();
    expect(saved.nodes.find((node) => node.id === "consumer")?.inputs[0].isProduct).toBe(true);
  });

  it.each(["waste", "waste_flow"])("uses catalog flow defaults for blank and node drops with subtype %s", (wasteSubtype) => {
    const store = useLcaGraphStore.getState();
    store.setUiLanguage("en");
    const position = { x: 260, y: 488 };
    const flow = {
      ...electricityPort("catalog", providerFlowUuid, "output", 11, "tidas"),
      metadata: { flow_subtype: "product_flow", catalog_revision_id: "catalog-v2" },
      sourceSystem: "tidas",
    };
    const waste = { ...flow, flowUuid: consumerFlowUuid, metadata: { flow_subtype: wasteSubtype } };
    const newNodeId = store.addCanvasFlow(flow, position);
    expect(newNodeId).toBeTruthy();
    expect(store.addCanvasFlow(flow, position, { nodeId: newNodeId!, direction: "output" })).toBe(newNodeId);
    expect(store.addCanvasFlow(waste, position, { nodeId: newNodeId!, direction: "input" })).toBe(newNodeId);
    expect(store.addCanvasFlow(waste, position, { nodeId: newNodeId!, direction: "output" })).toBe(newNodeId);
    store.importGraph(store.exportGraph());

    const inserted = useLcaGraphStore.getState().nodes.find((node) => node.id === newNodeId);
    expect(inserted?.position).toEqual(position);
    expect(inserted?.data).toMatchObject({
      name: "New Process 1", nodeKind: "unit_process", mode: "balanced", referenceProductFlowUuid: providerFlowUuid,
      inputs: [
        { flowUuid: providerFlowUuid, amount: 0, direction: "input", isProduct: false, unit: "MJ", sourceSystem: "tidas",
          flowVersion: "01.01.000", metadata: { catalog_revision_id: "catalog-v2" } },
        { flowUuid: consumerFlowUuid, amount: 0, direction: "input", isProduct: true },
      ],
      outputs: [
        { flowUuid: providerFlowUuid, amount: 1, direction: "output", isProduct: true, flowVersion: "01.01.000" },
        { flowUuid: consumerFlowUuid, amount: 1, direction: "output", isProduct: false },
      ],
    });
    expect(inserted?.data.inputs[0].id).not.toBe(flow.id);
    expect(flow.amount).toBe(11);
  });

  it("protects locked nodes and PTS shells from catalog insertion and blocks blank PTS creation inside PTS", () => {
    const store = useLcaGraphStore.getState();
    const graph = store.exportGraph();
    const lockedProvider = { ...graph.nodes[0], import_mode: "locked" as const };
    graph.nodes[0] = lockedProvider;
    store.importGraph(graph);
    const position = { x: 260, y: 488 };
    const flow = electricityPort("catalog", providerFlowUuid, "output", 11);
    expect(store.addCanvasFlow(flow, position, { nodeId: "provider", direction: "input" })).toBeNull();
    expect(store.addCanvasFlow({ ...flow, type: "biosphere" }, position)).toBeNull();
    store.addBlankPts();
    const rootPtsId = useLcaGraphStore.getState().selection.nodeId!;
    expect(store.addCanvasFlow(flow, position, { nodeId: rootPtsId, direction: "input" })).toBeNull();
    store.enterPtsNode(rootPtsId);
    expect(useLcaGraphStore.getState().activeCanvasKind).toBe("pts_internal");
    const canvasCount = Object.keys(useLcaGraphStore.getState().canvases).length;
    store.addBlankPts();
    store.addBlankNodeAt("pts_module", position);
    store.addNodeFromTemplate("pts_aromatic_section", position);
    expect(useLcaGraphStore.getState().nodes).toHaveLength(0);
    expect(Object.keys(useLcaGraphStore.getState().canvases)).toHaveLength(canvasCount);
  });

  it("preserves the exact TIDAS Flow version identity on an auto-created input", () => {
    useLcaGraphStore.setState((state) => ({
      nodes: state.nodes.map((node) => node.id === "provider"
        ? {
            ...node,
            data: {
              ...node.data,
              outputs: [electricityPort("provider-output", providerFlowUuid, "output", 3.6, "tidas")],
            },
          }
        : node),
    }));

    useLcaGraphStore.getState().onConnect({
      source: "provider",
      target: "consumer",
      sourceHandle: "out:provider-output",
      targetHandle: "in:consumer-input",
    });

    const sourcePort = useLcaGraphStore.getState().nodes.find((node) => node.id === "provider")?.data.outputs[0];
    const autoInput = useLcaGraphStore.getState().nodes.find((node) => node.id === "consumer")?.data.inputs[1];
    expect(autoInput).toMatchObject({
      flowUuid: sourcePort?.flowUuid,
      flowSourceNamespace: sourcePort?.flowSourceNamespace,
      flowVersion: sourcePort?.flowVersion,
      flowPropertyUuid: sourcePort?.flowPropertyUuid,
      flowPropertyVersion: sourcePort?.flowPropertyVersion,
      unitGroupUuid: sourcePort?.unitGroupUuid,
      unitGroupVersion: sourcePort?.unitGroupVersion,
    });
  });

  it("restores backend snake-case Flow identity before auto-creating an input", () => {
    const sourcePort = electricityPort("provider-output", providerFlowUuid, "output", 3.6, "tidas");
    const backendPort = {
      ...sourcePort,
      flowSourceNamespace: undefined,
      flowVersion: undefined,
      flowPropertyUuid: undefined,
      flowPropertyVersion: undefined,
      unitGroupUuid: undefined,
      unitGroupVersion: undefined,
      flow_source_namespace: sourcePort.flowSourceNamespace,
      flow_version: sourcePort.flowVersion,
      flow_property_uuid: sourcePort.flowPropertyUuid,
      flow_property_version: sourcePort.flowPropertyVersion,
      unit_group_uuid: sourcePort.unitGroupUuid,
      unit_group_version: sourcePort.unitGroupVersion,
    } as unknown as FlowPort;
    useLcaGraphStore.getState().importGraph({
      functionalUnit: "1 unit",
      nodes: [
        {
          id: "provider",
          node_kind: "unit_process",
          process_uuid: "provider-process",
          name: "供给过程",
          location: "CN",
          reference_product: "交流电",
          inputs: [],
          outputs: [backendPort],
        },
        {
          id: "consumer",
          node_kind: "unit_process",
          process_uuid: "consumer-process",
          name: "消费过程",
          location: "CN",
          reference_product: "产品",
          inputs: [],
          outputs: [],
        },
      ],
      exchanges: [],
      metadata: {},
    });

    useLcaGraphStore.getState().onConnect({
      source: "provider",
      target: "consumer",
      sourceHandle: "out:provider-output",
      targetHandle: null,
    });

    const loadedSource = useLcaGraphStore.getState().nodes.find((node) => node.id === "provider")?.data.outputs[0];
    const autoInput = useLcaGraphStore.getState().nodes.find((node) => node.id === "consumer")?.data.inputs[0];
    expect(loadedSource).toMatchObject({
      flowSourceNamespace: "tiangong_open_data",
      flowVersion: "01.01.000",
    });
    expect(autoInput).toMatchObject({
      flowSourceNamespace: loadedSource?.flowSourceNamespace,
      flowVersion: loadedSource?.flowVersion,
      flowPropertyUuid: loadedSource?.flowPropertyUuid,
      flowPropertyVersion: loadedSource?.flowPropertyVersion,
      unitGroupUuid: loadedSource?.unitGroupUuid,
      unitGroupVersion: loadedSource?.unitGroupVersion,
    });
  });

  it("does not reuse an orphaned same-UUID input from another Flow version", () => {
    const sourcePort = electricityPort("provider-output", providerFlowUuid, "output", 3.6, "tidas");
    const staleInput = electricityPort("in_oldbug", providerFlowUuid, "input", 3.6, "legacy");
    useLcaGraphStore.getState().importGraph({
      functionalUnit: "1 unit",
      nodes: [
        {
          id: "provider",
          node_kind: "unit_process",
          process_uuid: "provider-process",
          name: "供给过程",
          location: "CN",
          reference_product: "交流电",
          inputs: [],
          outputs: [sourcePort],
        },
        {
          id: "consumer",
          node_kind: "unit_process",
          process_uuid: "consumer-process",
          name: "消费过程",
          location: "CN",
          reference_product: "产品",
          inputs: [staleInput],
          outputs: [],
        },
      ],
      exchanges: [],
      metadata: {},
    });

    useLcaGraphStore.getState().onConnect({
      source: "provider",
      target: "consumer",
      sourceHandle: "out:provider-output",
      targetHandle: "in:in_oldbug",
    });

    const consumerInputs = useLcaGraphStore.getState().nodes.find((node) => node.id === "consumer")?.data.inputs ?? [];
    expect(consumerInputs).toHaveLength(2);
    expect(consumerInputs[0]).toMatchObject({
      id: "in_oldbug",
      flowSourceNamespace: "tiangong_open_source",
      flowVersion: "TG-1.0",
    });
    expect(consumerInputs[1]).toMatchObject({
      flowUuid: sourcePort.flowUuid,
      flowSourceNamespace: sourcePort.flowSourceNamespace,
      flowVersion: sourcePort.flowVersion,
    });

    useLcaGraphStore.getState().flushPendingEdges();
    expect(useLcaGraphStore.getState().edges[0]?.targetHandle).toBe(`in:${consumerInputs[1].id}`);
  });

  it("repairs a version-mismatched auto input from the previous build without requiring reimport", () => {
    const sourcePort = electricityPort("provider-output", providerFlowUuid, "output", 3.6, "tidas");
    const staleAutoInput = {
      ...electricityPort("in_oldbug", providerFlowUuid, "input", 3.6),
      flowPropertyVersion: undefined,
      unitGroupUuid: undefined,
      unitGroupVersion: undefined,
    };
    useLcaGraphStore.getState().importGraph({
      functionalUnit: "1 unit",
      nodes: [
        {
          id: "provider",
          node_kind: "unit_process",
          process_uuid: "provider-process",
          name: "供给过程",
          location: "CN",
          reference_product: "交流电",
          inputs: [],
          outputs: [sourcePort],
        },
        {
          id: "consumer",
          node_kind: "unit_process",
          process_uuid: "consumer-process",
          name: "消费过程",
          location: "CN",
          reference_product: "产品",
          inputs: [staleAutoInput],
          outputs: [],
        },
      ],
      exchanges: [{
        id: "edge-oldbug",
        fromNode: "provider",
        toNode: "consumer",
        source_port_id: sourcePort.id,
        target_port_id: staleAutoInput.id,
        sourceHandle: `out:${sourcePort.id}`,
        targetHandle: `in:${staleAutoInput.id}`,
        flowUuid: providerFlowUuid,
        flowName: sourcePort.name,
        quantityMode: "single",
        amount: 3.6,
        unit: "MJ",
        type: "technosphere",
        allocation: "none",
      }],
      metadata: {},
    });

    const repaired = useLcaGraphStore.getState().nodes.find((node) => node.id === "consumer")?.data.inputs[0];
    expect(repaired).toMatchObject({
      flowSourceNamespace: sourcePort.flowSourceNamespace,
      flowVersion: sourcePort.flowVersion,
      flowPropertyUuid: sourcePort.flowPropertyUuid,
      flowPropertyVersion: sourcePort.flowPropertyVersion,
      unitGroupUuid: sourcePort.unitGroupUuid,
      unitGroupVersion: sourcePort.unitGroupVersion,
    });
  });
});
