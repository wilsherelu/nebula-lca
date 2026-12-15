import type { Edge, Node } from "@xyflow/react";
import { describe, expect, it } from "vitest";
import type { FlowPort, LcaNodeData } from "../../model/node";
import type { LcaEdgeData } from "../../model/exchange";
import { buildGraphRelations } from "../../store/graphRelations";
import { connectedPortNames, countVisibleFlows, portPresentation } from "./portPresentation";

function port(id: string, direction: FlowPort["direction"]): FlowPort {
  return {
    id, direction, type: "technosphere", flowUuid: "waste", name: "废物", flowNameEn: "Waste",
    amount: 300, unit: "g", unitGroup: "Units of mass", showOnNode: true, isProduct: direction === "input",
  };
}

function node(id: string, name: string, inputs: FlowPort[], outputs: FlowPort[]): Node<LcaNodeData> {
  return { id, position: { x: 0, y: 0 }, data: {
    nodeKind: "unit_process", mode: "normalized", processUuid: id, name,
    location: "", referenceProduct: "", inputs, outputs,
  } };
}

function edge(source: string, output: string, target: string, input: string): Edge<LcaEdgeData> {
  return {
    id: source + "-" + target, source, target, sourceHandle: "outl:" + output, targetHandle: "inr:" + input,
    data: { flowUuid: "waste", flowName: "废物", quantityMode: "dual", amount: 300, type: "technosphere", unit: "g", allocation: "none" },
  };
}

describe("modeling port labels", () => {
  it("distinguishes duplicate waste outputs by their current treatment, even in reverse edge order", () => {
    const outputs = [port("x", "output"), port("y", "output")];
    const nodes = [node("s", "源", [], outputs), node("a", "焚烧处置", [port("i", "input")], []),
      node("b", "回收处置", [port("i", "input")], [])];
    const edges = [edge("s", "y", "b", "i"), edge("s", "x", "a", "i")];
    const names = connectedPortNames(buildGraphRelations(nodes, edges), "s");
    expect(portPresentation(outputs[0], "废物", names, countVisibleFlows(outputs))).toEqual({
      tooltip: "废物 / Waste @ 焚烧处置 · 300 g", peerName: "焚烧处置",
    });
    expect(names.get("output:y")).toBe("回收处置");
    expect(portPresentation(outputs[0], "废物", names, countVisibleFlows([outputs[0]])).peerName).toBeUndefined();
    expect(connectedPortNames(buildGraphRelations(nodes, [edges[0]]), "s").has("output:x")).toBe(false);
  });

  it("tracks supplier renames, without selecting an arbitrary target on a shared output", () => {
    const inputs = [port("a", "input"), port("b", "input")];
    const nodes = [node("f", "工厂", inputs, []), node("g", "工厂 2", [port("a", "input")], []),
      node("s", "供应方 A", [], [port("out", "output")]), node("t", "供应方 B", [], [port("out", "output")])];
    const edges = [edge("s", "out", "f", "a"), edge("t", "out", "f", "b"), edge("s", "out", "g", "a")];
    const relations = buildGraphRelations(nodes, edges);
    expect(connectedPortNames(relations, "s").get("output:out")).toBe("");
    expect(connectedPortNames(relations, "f").get("input:b")).toBe("供应方 B");
    const renamed = [...nodes.slice(0, 3), node("t", "变更供应方", [], [port("out", "output")])];
    const names = connectedPortNames(buildGraphRelations(renamed, edges, relations), "f");
    expect(portPresentation(inputs[1], "废物", names, countVisibleFlows(inputs)).peerName).toBe("变更供应方");
  });
});
