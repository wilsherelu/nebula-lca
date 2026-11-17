import { beforeEach, describe, expect, it } from "vitest";
import type { PublishedPtsShell } from "../services/publishedPtsCatalog";
import { useLcaGraphStore } from "./lcaGraphStore";

const CURRENT_PROJECT_KEY = "nebula:current_project_id";

const port = (
  id: string,
  flowUuid: string,
  name: string,
  direction: "input" | "output",
  extra: Record<string, unknown> = {},
) => ({
  id,
  flowUuid,
  name,
  unit: "kg",
  unitGroup: "Mass",
  amount: 1,
  type: "technosphere" as const,
  direction,
  isProduct: direction === "output",
  showOnNode: true,
  ...extra,
});

const shell: PublishedPtsShell = {
  artifact_id: "artifact-2",
  pts_uuid: "pts-uuid-2",
  published_version: 5,
  source: {
    project_id: "project-source",
    project_name: "Source Project",
    model_version_id: "version-3",
    source_version: 3,
  },
  shell_node: {
    node_kind: "pts_module",
    mode: "normalized",
    pts_uuid: "pts-uuid-2",
    pts_published_version: 5,
    pts_published_artifact_id: "artifact-2",
    process_uuid: "pts-process-2",
    name: "Published steel module",
    location: "GLO",
    reference_product: "Steel plate",
    inputs: [
      port("input-a", "flow-shared", "Shared scrap", "input", { productKey: "scrap-a" }),
      port("input-b", "flow-shared", "Shared scrap", "input", { productKey: "scrap-b" }),
    ],
    outputs: [
      port("output-a", "flow-shared", "Steel plate A", "output", { productKey: "steel-a" }),
      port("output-b", "flow-shared", "Steel plate B", "output", { productKey: "steel-b" }),
      port("output-c", "flow-co2", "Carbon dioxide", "output", {
        unit: "kg",
        type: "biosphere",
        isProduct: false,
      }),
    ],
  },
};

const setCurrentProject = (projectId: string) => {
  window.localStorage.setItem(CURRENT_PROJECT_KEY, projectId);
};

const resetGraph = () => {
  useLcaGraphStore.getState().importGraph({
    functionalUnit: "1 kg product",
    nodes: [],
    exchanges: [],
    metadata: {},
  });
};

beforeEach(() => {
  window.localStorage.clear();
  setCurrentProject("project-target");
  useLcaGraphStore.setState({ uiLanguage: "zh" });
  resetGraph();
});

describe("addPublishedPtsShell", () => {
  it("adds a published shell to the root graph with the frozen identity and all ports", () => {
    const before = useLcaGraphStore.getState();
    expect(before.activeCanvasKind).toBe("root");

    const nodeId = useLcaGraphStore.getState().addPublishedPtsShell({
      expectedProjectId: "project-target",
      shell,
    });

    expect(nodeId).toBeTruthy();
    const state = useLcaGraphStore.getState();
    const node = state.nodes.find((item) => item.id === nodeId);
    expect(node).toBeTruthy();
    expect(node?.data.nodeKind).toBe("pts_module");
    expect(node?.data.mode).toBe("normalized");
    expect(node?.data.ptsUuid).toBe("pts-uuid-2");
    expect(node?.data.ptsPublishedArtifactId).toBe("artifact-2");
    expect(node?.data.ptsPublishedVersion).toBe(5);
    expect(node?.data.ptsCanvasId).toBeUndefined();
    expect(Object.keys(state.canvases)).toEqual(["root"]);

    expect(node?.data.inputs).toHaveLength(2);
    expect(node?.data.outputs).toHaveLength(3);
    expect(node?.data.outputs.filter((item) => item.flowUuid === "flow-shared")).toHaveLength(2);
    expect(node?.data.outputs.map((item) => item.id)).toEqual(["output-a", "output-b", "output-c"]);
    expect(node?.data.outputs.filter((item) => item.type === "biosphere")).toHaveLength(1);
  });

  it("rejects a stale target project without touching the graph", () => {
    const before = useLcaGraphStore.getState().nodes.length;
    setCurrentProject("project-other");

    const nodeId = useLcaGraphStore.getState().addPublishedPtsShell({
      expectedProjectId: "project-target",
      shell,
    });

    expect(nodeId).toBeNull();
    expect(useLcaGraphStore.getState().nodes).toHaveLength(before);
  });

  it("rejects addition inside a PTS internal canvas", () => {
    useLcaGraphStore.getState().addBlankNodeAt("pts_module", { x: 0, y: 0 });
    const ptsNodeId = useLcaGraphStore.getState().selection.nodeId;
    expect(ptsNodeId).toBeTruthy();
    useLcaGraphStore.getState().enterPtsNode(ptsNodeId as string);
    const state = useLcaGraphStore.getState();
    expect(state.activeCanvasKind).toBe("pts_internal");
    const internalCount = state.nodes.length;

    const nodeId = state.addPublishedPtsShell({
      expectedProjectId: "project-target",
      shell,
    });

    expect(nodeId).toBeNull();
    const after = useLcaGraphStore.getState();
    expect(after.activeCanvasKind).toBe("pts_internal");
    expect(after.nodes).toHaveLength(internalCount);
  });

  it("keeps the same frozen artifact across repeated additions with different UI ids", () => {
    const first = useLcaGraphStore.getState().addPublishedPtsShell({
      expectedProjectId: "project-target",
      shell,
    });
    const second = useLcaGraphStore.getState().addPublishedPtsShell({
      expectedProjectId: "project-target",
      shell,
    });

    expect(first).toBeTruthy();
    expect(second).toBeTruthy();
    expect(first).not.toBe(second);
    const nodes = useLcaGraphStore.getState().nodes;
    const firstNode = nodes.find((item) => item.id === first);
    const secondNode = nodes.find((item) => item.id === second);
    expect(firstNode?.data.ptsPublishedArtifactId).toBe("artifact-2");
    expect(secondNode?.data.ptsPublishedArtifactId).toBe("artifact-2");
    expect(firstNode?.data.ptsPublishedVersion).toBe(5);
    expect(secondNode?.data.ptsPublishedVersion).toBe(5);
    expect(secondNode?.data.name).not.toBe(firstNode?.data.name);
  });

  it("rejects missing identity or project context", () => {
    expect(
      useLcaGraphStore.getState().addPublishedPtsShell({
        expectedProjectId: "",
        shell,
      }),
    ).toBeNull();

    window.localStorage.clear();
    expect(
      useLcaGraphStore.getState().addPublishedPtsShell({
        expectedProjectId: "project-target",
        shell,
      }),
    ).toBeNull();

    setCurrentProject("project-target");
    expect(
      useLcaGraphStore.getState().addPublishedPtsShell({
        expectedProjectId: "project-target",
        shell: { ...shell, artifact_id: "" },
      }),
    ).toBeNull();
  });
});
