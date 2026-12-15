import { cleanup, render, waitFor } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import App from "./App";
import { useLcaGraphStore } from "./store/lcaGraphStore";

vi.mock("./components/GraphCanvas/GraphCanvas", () => ({ GraphCanvas: () => null }));

const initial = useLcaGraphStore.getState();
afterEach(() => {
  cleanup();
  useLcaGraphStore.setState(initial, true);
  localStorage.clear();
  window.history.replaceState({}, "", "/");
  vi.unstubAllGlobals();
});

it.each([200, 404, 503])("only initializes a PTS shell if its draft is missing (GET %i)", async (status) => {
  window.history.replaceState({}, "", "/projects/energy");
  const graph = {
    functionalUnit: "1 item",
    nodes: [{
      id: "module", node_kind: "pts_module", mode: "normalized", process_uuid: "pts_old",
      pts_uuid: "pts_old", name: "Module", location: "CN", reference_product: "", inputs: [], outputs: [],
    }],
    exchanges: [],
    metadata: { canvases: [
      { id: "root", name: "Product System", kind: "root" },
      { id: "pts-canvas", name: "Module", kind: "pts_internal",
        parentCanvasId: "root", parentPtsNodeId: "module", nodes: [], edges: [] },
    ] },
  };
  const project = { project_id: "energy", name: "Energy", version: 1, graph };
  const requests: string[] = [];
  vi.stubGlobal("fetch", vi.fn(async (input: string, init?: RequestInit) => {
    const path = new URL(input, window.location.origin).pathname;
    if (path.endsWith("/projects")) return Response.json([project]);
    if (path.endsWith("/energy/latest")) return Response.json(project);
    if (path.endsWith("/reference/lcia-methods")) return Response.json({ methods: ["EF v3.1"] });
    if (path.endsWith("/reference/units")) return Response.json([]);
    if (path.endsWith("/pts/pts_old")) {
      requests.push(init?.method || "GET");
      if (init?.method === "PUT") return Response.json({});
      return Response.json({ pts_graph: { nodes: [{ id: "existing" }] } }, { status });
    }
    return new Response(null, { status: 404 });
  }));
  render(<App />);
  await waitFor(() => expect(requests).toEqual(status === 404 ? ["GET", "PUT"] : ["GET"]));
});
