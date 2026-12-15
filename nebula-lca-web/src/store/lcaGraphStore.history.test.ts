import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { useLcaGraphStore } from "./lcaGraphStore";

const state = useLcaGraphStore.getState;
const initialState = state();
const load = () => state().importGraph({
  functionalUnit: "1 item", nodes: [], exchanges: [], metadata: {},
});
const add = (x = 0) => state().addBlankNodeAt("unit_process", { x, y: 0 });

describe("modeling history", () => {
  beforeEach(load);
  afterEach(() => useLcaGraphStore.setState(initialState, true));

  it("records a drag once and ignores selection, measurement, and viewport changes", () => {
    add();
    const { id } = state().nodes[0];
    state().onNodesChange([{ id, type: "select", selected: true }]);
    state().onNodesChange([{ id, type: "dimensions", dimensions: { width: 220, height: 140 } }]);
    state().setViewport({ x: 45, y: 10, zoom: 1 });
    state().setNodeDragging(true);
    for (const x of [3, 7, 10]) {
      state().onNodesChange([{ id, type: "position", position: { x, y: 4 }, dragging: true }]);
    }
    state().setNodeDragging(false);
    state().onNodesChange([{ id, type: "position", position: { x: 10, y: 4 }, dragging: false }]);
    expect(state().editHistory.past).toHaveLength(2);
    state().undoEdit();
    expect(state().nodes[0].position).toEqual({ x: 0, y: 0 });
    expect(state().nodes[0].selected).toBeFalsy();
    expect(state().viewport.x).toBe(45);
    state().redoEdit();
    expect(state().nodes[0].position).toEqual({ x: 10, y: 4 });
    expect(state().nodes[0].dragging).toBeFalsy();
    state().undoEdit();
    state().undoEdit();
    expect(state().nodes).toHaveLength(0);
  });

  it("drops redo on another edit and clears both stacks when a project is loaded", () => {
    add();
    add(10);
    state().undoEdit();
    expect(state().editHistory.future).toHaveLength(1);
    add(20);
    state().redoEdit();
    expect(state().nodes.map(n => n.position.x)).toEqual([0, 20]);
    state().undoEdit();
    load();
    state().undoEdit();
    state().redoEdit();
    expect(state().nodes).toHaveLength(0);
    expect(state().editHistory).toEqual({ past: [], future: [] });
  });

  it("isolates PTS internal edits from the parent canvas", () => {
    state().addBlankNodeAt("pts_module", { x: 0, y: 0 });
    state().enterPtsNode(state().nodes[0].id);
    expect(state().editHistory.past).toHaveLength(0);
    add();
    state().undoEdit();
    expect(state().nodes).toHaveLength(0);
    state().goToParentCanvas();
    state().redoEdit();
    expect(state().nodes.map(n => n.data.nodeKind)).toEqual(["pts_module"]);
  });

  it("retains only the most recent twenty edits and omits history from persisted graphs", () => {
    for (let i = 0; i < 22; i++) add(i);
    expect(state().editHistory.past).toHaveLength(20);
    for (let i = 0; i < 22; i++) state().undoEdit();
    expect(state().nodes).toHaveLength(2);
    expect(JSON.stringify(state().exportGraph())).not.toContain("editHistory");
  });
});
