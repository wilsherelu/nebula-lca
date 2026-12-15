import { getApiBase } from "../../apiBase";
import {
  type Edge,
  type Node,
  type Connection,
  type NodeChange,
  type Viewport,
  useReactFlow,
} from "@xyflow/react";
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import type React from "react";
import { LcaExchangeEdge } from "./LcaExchangeEdge";
import { LcaProcessNode } from "./LcaProcessNode";
import { EditableGraphSurface } from "../SharedGraph/EditableGraphSurface";
import type { LcaEdgeData } from "../../model/exchange";
import type { FlowPort, LcaNodeData } from "../../model/node";
import { CanvasTools } from "./CanvasTools";
import { useLcaGraphStore } from "../../store/lcaGraphStore";

const API_BASE = getApiBase();
const ENABLE_LARGE_GRAPH_EDGE_STAGING = true;
const ENABLE_LARGE_GRAPH_VISIBLE_CULLING = false;
const ENABLE_LARGE_GRAPH_VIEWPORT_DEGRADE = true;
const VIEWPORT_DEGRADE_RESTORE_DELAY_MS = 120;
const VIEWPORT_DEGRADE_FAILSAFE_DELAY_MS = 420;
const LARGE_GRAPH_NODE_THRESHOLD = 40;
const LARGE_GRAPH_EDGE_THRESHOLD = 100;
const EDGE_RENDER_BATCH_SIZE = 120;

type HandleValidationIssue = {
  edge_id?: string;
  suggested_source_port_id?: string;
  suggested_target_port_id?: string;
};

type HandleValidationResponse = {
  ok?: boolean;
  issues?: HandleValidationIssue[];
};

const buildHandleWithSameSide = (
  handleId: string | null | undefined,
  prefix: "in:" | "out:",
  portId: string,
): string => {
  const sidePrefixes = prefix === "in:" ? ["inl:", "inr:", "in:"] : ["outl:", "outr:", "out:"];
  const matched = sidePrefixes.find((p) => Boolean(handleId && handleId.startsWith(p)));
  return `${matched ?? prefix}${portId}`;
};

const nodeTypes = {
  lcaProcess: LcaProcessNode,
};

const edgeTypes = {
  lcaExchange: LcaExchangeEdge,
};

export function GraphCanvas(props: {
  onBeforeAutoConnect?: () => Promise<void> | void;
  onRequestUnpackPts?: (nodeId: string) => Promise<void> | void;
  onOpenProjectTarget?: () => void;
  canvasLoadKey?: string | number;
}) {
  const [interactionMode, setInteractionMode] = useState<"cursor" | "hand">("hand");
  const [isConnecting, setIsConnecting] = useState(false);
  const [backgroundHidden, setBackgroundHidden] = useState(false);
  const [hoverDropNodeId, setHoverDropNodeId] = useState<string | undefined>(undefined);
  const wrapperRef = useRef<HTMLDivElement>(null);
  const pendingNodeChangesRef = useRef<NodeChange<Node<LcaNodeData>>[]>([]);
  const pendingNodeChangesFrameRef = useRef<number | null>(null);
  const rf = useReactFlow();
  const {
    nodes,
    edges,
    onConnect,
    onEdgesChange,
    onNodesChange,
    setSelection,
    openNodeInspector,
    openEdgeInspector,
    closeInspector,
    clearConnectionHint,
    enterPtsNode,
    packageSelectionAsPts,
    removeEdge,
    removeNode,
    cloneNodeAt,
    openFlowBalanceDialogForEdge,
    openPtsPortEditor,
    activeCanvasKind,
    selection,
    addBlankNodeAt,
    createAndLinkOutputTarget,
    createAndLinkInputSource,
    addCanvasFlow,
    setConnectionHint,
    openUnitProcessImportDialog,
    autoConnectByUuid,
    pendingAutoConnect,
    consumePendingAutoConnect,
    viewport,
    setViewport,
    isNodeDragging,
    setNodeDragging,
    setDraggingSubgraph,
    clearDraggingSubgraph,
    uiLanguage,
    pendingEdges,
    flushPendingEdges,
    applyHandleValidationIssues,
    exportGraph,
    deferredBalanceEdgeId,
    consumeDeferredBalanceEdge,
    activeCanvasId,
    graphRelations,
  } = useLcaGraphStore();
  const [menu, setMenu] = useState<
    | {
      x: number;
      y: number;
      kind: "pane";
      flowPos: { x: number; y: number };
    }
    | {
      x: number;
      y: number;
      kind: "node";
      nodeId: string;
    }
    | {
      x: number;
      y: number;
      kind: "edge";
      edgeId: string;
    }
    | null
  >(null);
  const [copiedNodeId, setCopiedNodeId] = useState<string | null>(null);
  const connectingRef = useRef<{ nodeId?: string | null; handleId?: string | null } | null>(null);
  const suppressNodeSelectionUntilRef = useRef(0);
  const validatingRef = useRef(false);
  const lastCanvasLoadKeyRef = useRef<string | number | undefined>(undefined);
  const edgeRenderLimitByCanvasRef = useRef<Record<string, number>>({});
  const hiddenDisplayMetricsRef = useRef<{ width: number; height: number; dpr: number } | null>(null);
  const [edgeRenderLimit, setEdgeRenderLimit] = useState(0);
  const [isViewportMoving, setIsViewportMoving] = useState(false);
  const viewportDegradeRestoreTimerRef = useRef<number | null>(null);

  const flushBufferedNodeChanges = useCallback(() => {
    if (pendingNodeChangesFrameRef.current !== null) {
      window.cancelAnimationFrame(pendingNodeChangesFrameRef.current);
      pendingNodeChangesFrameRef.current = null;
    }
    if (pendingNodeChangesRef.current.length === 0) {
      return;
    }
    const changes = pendingNodeChangesRef.current;
    pendingNodeChangesRef.current = [];
    onNodesChange(changes);
  }, [onNodesChange]);

  const bufferedOnNodesChange = useCallback(
    (changes: NodeChange<Node<LcaNodeData>>[]) => {
      if (changes.length === 0) {
        return;
      }
      pendingNodeChangesRef.current.push(...changes);
      if (pendingNodeChangesFrameRef.current !== null) {
        return;
      }
      pendingNodeChangesFrameRef.current = window.requestAnimationFrame(() => {
        pendingNodeChangesFrameRef.current = null;
        if (pendingNodeChangesRef.current.length === 0) {
          return;
        }
        const nextChanges = pendingNodeChangesRef.current;
        pendingNodeChangesRef.current = [];
        onNodesChange(nextChanges);
      });
    },
    [onNodesChange],
  );

  useEffect(
    () => () => {
      if (pendingNodeChangesFrameRef.current !== null) {
        window.cancelAnimationFrame(pendingNodeChangesFrameRef.current);
      }
      if (viewportDegradeRestoreTimerRef.current !== null) {
        window.clearTimeout(viewportDegradeRestoreTimerRef.current);
        viewportDegradeRestoreTimerRef.current = null;
      }
    },
    [],
  );

  const resolveNodeIdFromEvent = useCallback((event: MouseEvent | TouchEvent): string | undefined => {
    const target = event.target;
    if (!(target instanceof Element)) {
      return undefined;
    }
    const nodeEl = target.closest(".react-flow__node");
    const nodeId = nodeEl?.getAttribute("data-id") ?? undefined;
    return nodeId || undefined;
  }, []);

  const resolveNodeIdFromElement = useCallback((target: EventTarget | null): string | undefined => {
    if (!(target instanceof Element)) {
      return undefined;
    }
    return target.closest(".react-flow__node")?.getAttribute("data-id") ?? undefined;
  }, []);

  const resolveEdgeIdFromElement = useCallback((target: EventTarget | null): string | undefined => {
    if (!(target instanceof Element)) {
      return undefined;
    }
    return target.closest(".react-flow__edge")?.getAttribute("data-id") ?? undefined;
  }, []);

  const resolveHandleIdFromElement = useCallback((target: EventTarget | null): string | undefined => {
    if (!(target instanceof Element)) {
      return undefined;
    }
    const handleEl = target.closest(".react-flow__handle");
    if (!(handleEl instanceof Element)) {
      return undefined;
    }
    return (
      handleEl.getAttribute("data-handleid") ??
      handleEl.getAttribute("data-id") ??
      undefined
    ) || undefined;
  }, []);

  useEffect(() => {
    if (!pendingAutoConnect || activeCanvasKind !== "root") {
      return;
    }
    consumePendingAutoConnect();
    void (async () => {
      await props.onBeforeAutoConnect?.();
      autoConnectByUuid({ silentNoCandidate: true, silentSuccess: true });
    })();
  }, [activeCanvasKind, autoConnectByUuid, consumePendingAutoConnect, pendingAutoConnect, props]);

  useEffect(() => {
    const root = wrapperRef.current;
    if (!root) {
      return;
    }
    const nodeEls = root.querySelectorAll<HTMLElement>(".react-flow__node");
    nodeEls.forEach((el) => {
      const nodeId = el.getAttribute("data-id") ?? "";
      el.classList.toggle("drop-target-highlight", Boolean(isConnecting && hoverDropNodeId && nodeId === hoverDropNodeId));
    });
  }, [hoverDropNodeId, isConnecting, nodes, edges]);

  const getInsertPosition = () => {
    const rect = wrapperRef.current!.getBoundingClientRect();
    const center = rf.screenToFlowPosition({ x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 });
    // Repeated clicks should leave each process accessible in the current viewport.
    const offsets = [0, 210, -210, 420, -420];
    for (const dy of [0, 170, -170]) {
      for (const dx of offsets) {
        if ((Math.abs(dx) + 91) * rf.getZoom() > rect.width / 2 ||
            (Math.abs(dy) + 95) * rf.getZoom() > rect.height / 2) continue;
        const point = { x: center.x - 91 + dx, y: center.y - 60 + dy };
        if (!nodes.some(n => !n.hidden && n.position.x < point.x + 194 && n.position.y < point.y + 160 &&
          n.position.x + (n.measured?.width ?? 182) + 12 > point.x &&
          n.position.y + (n.measured?.height ?? 145) + 12 > point.y)) return point;
      }
    }
    const offset = (nodes.length % 5) * 22;
    return { x: center.x - 91 + offset, y: center.y - 60 + offset };
  };

  const onDrop = (event: React.DragEvent<HTMLDivElement>) => {
    event.preventDefault();
    const element = event.target instanceof Element ? event.target : null;
    if (!element?.closest(".react-flow")) return;
    const position = rf.screenToFlowPosition({ x: event.clientX, y: event.clientY });
    const transfer = event.dataTransfer;
    const payload = transfer.getData("application/lca-intermediate-flow");
    if (payload) {
      let port: FlowPort;
      try {
        port = JSON.parse(payload);
      } catch {
        return;
      }
      if (port?.type !== "technosphere" || typeof port.flowUuid !== "string" ||
          typeof port.unit !== "string" || typeof port.name !== "string" || !port.flowUuid.trim()) return;
      const nodeElement = element.closest<HTMLElement>(".react-flow__node");
      const nodeId = nodeElement?.dataset.id;
      const zone = element.closest<HTMLElement>("[data-port-drop-direction]")?.dataset.portDropDirection;
      const rect = nodeElement?.getBoundingClientRect();
      const direction = zone === "input" || zone === "output" ? zone :
        rect && event.clientY >= rect.top + rect.height / 2 ? "output" : "input";
      if (!addCanvasFlow(port, position, nodeId ? { nodeId, direction } : undefined)) {
        setConnectionHint(uiLanguage === "zh" ? "请将中间流拖到可编辑的过程或空白处。" : "Drop on an editable process or the blank canvas.");
      }
      return;
    }
    if (transfer.getData("application/x-node-type") === "manual_process" ||
        transfer.getData("application/lca-node-kind") === "unit_process") {
      closeInspector();
      addBlankNodeAt("unit_process", position);
    }
  };

  const displayNodes = useMemo(() => {
    if (!backgroundHidden) return nodes;
    // Hide only the bound input row. The model, provider and solver links stay intact.
    const providers = new Set(nodes.filter(n => n.hidden).map(n => n.id));
    const boundInputs = new Map<string, Set<string>>();
    for (const edge of edges) {
      if (!providers.has(edge.source)) continue;
      const port = graphRelations.targetPortByEdgeId.get(edge.id);
      if (!port) continue;
      const ids = boundInputs.get(edge.target) ?? new Set<string>();
      ids.add(port.id);
      boundInputs.set(edge.target, ids);
    }
    return nodes.map(node => {
      const ids = boundInputs.get(node.id);
      if (!ids) return node;
      const inputs = node.data.inputs.map(port => ids.has(port.id) ? { ...port, showOnNode: false } : port);
      return { ...node, data: { ...node.data, inputs } };
    });
  }, [backgroundHidden, nodes, edges, graphRelations]);

  useEffect(() => {
    // Apply persisted viewport only when a whole graph/canvas load cycle happens.
    void rf.setViewport(viewport, { duration: 0 });
  }, [activeCanvasId, props.canvasLoadKey, rf]);

  useEffect(() => {
    const readDisplayMetrics = () => {
      const host = wrapperRef.current;
      if (!host) {
        return null;
      }
      return {
        width: host.clientWidth,
        height: host.clientHeight,
        dpr: window.devicePixelRatio || 1,
      };
    };
    const snapshotHiddenMetrics = () => {
      const metrics = readDisplayMetrics();
      hiddenDisplayMetricsRef.current = metrics;
    };
    const restoreViewportIfDisplayMetricsChanged = () => {
      if (document.visibilityState === "hidden") {
        return;
      }
      const before = hiddenDisplayMetricsRef.current;
      hiddenDisplayMetricsRef.current = null;
      const after = readDisplayMetrics();
      if (!before || !after || after.width <= 0 || after.height <= 0) {
        return;
      }
      const metricsChanged =
        before.width !== after.width ||
        before.height !== after.height ||
        Math.abs(before.dpr - after.dpr) > 0.001;
      if (!metricsChanged) {
        return;
      }
      window.requestAnimationFrame(() => {
        window.requestAnimationFrame(() => {
          const latestMetrics = readDisplayMetrics();
          if (!latestMetrics || latestMetrics.width <= 0 || latestMetrics.height <= 0) {
            return;
          }
          void rf.setViewport(viewport, { duration: 0 });
        });
      });
    };
    const onVisibilityChange = () => {
      if (document.visibilityState === "hidden") {
        snapshotHiddenMetrics();
        return;
      }
      restoreViewportIfDisplayMetricsChanged();
    };
    const onFocus = () => {
      restoreViewportIfDisplayMetricsChanged();
    };
    const onBlur = () => {
      snapshotHiddenMetrics();
    };
    document.addEventListener("visibilitychange", onVisibilityChange);
    window.addEventListener("focus", onFocus);
    window.addEventListener("blur", onBlur);
    return () => {
      document.removeEventListener("visibilitychange", onVisibilityChange);
      window.removeEventListener("focus", onFocus);
      window.removeEventListener("blur", onBlur);
    };
  }, [rf, viewport]);

  const renderedEdges = useMemo((): typeof edges => {
    const next: typeof edges = [];
    for (const edge of edges) {
      const sourcePort = graphRelations.sourcePortByEdgeId.get(edge.id);
      if (!sourcePort) {
        continue;
      }
      const targetPort = graphRelations.targetPortByEdgeId.get(edge.id);
      if (!targetPort) {
        continue;
      }

      const sourceHandle = buildHandleWithSameSide(edge.sourceHandle, "out:", sourcePort.id);
      const targetHandle = buildHandleWithSameSide(edge.targetHandle, "in:", targetPort.id);
      next.push({
        ...edge,
        sourceHandle,
        targetHandle,
        data: {
          ...edge.data,
          renderSourceHandle: sourceHandle,
          renderTargetHandle: targetHandle,
          renderTotalEdgeCount: edges.length,
        } as typeof edge.data,
      });
    }
    return next;
  }, [edges, graphRelations.sourcePortByEdgeId, graphRelations.targetPortByEdgeId]);

  const largeGraphMode =
    ENABLE_LARGE_GRAPH_EDGE_STAGING &&
    (nodes.length >= LARGE_GRAPH_NODE_THRESHOLD || renderedEdges.length >= LARGE_GRAPH_EDGE_THRESHOLD);

  useLayoutEffect(() => {
    const loadCycleChanged = lastCanvasLoadKeyRef.current !== props.canvasLoadKey;
    lastCanvasLoadKeyRef.current = props.canvasLoadKey;
    if (!ENABLE_LARGE_GRAPH_EDGE_STAGING || !largeGraphMode) {
      edgeRenderLimitByCanvasRef.current[activeCanvasId] = renderedEdges.length;
      setEdgeRenderLimit(renderedEdges.length);
      return;
    }
    const rememberedLimit = edgeRenderLimitByCanvasRef.current[activeCanvasId];
    if (loadCycleChanged || typeof rememberedLimit !== "number") {
      const initialLimit = Math.min(EDGE_RENDER_BATCH_SIZE, renderedEdges.length);
      edgeRenderLimitByCanvasRef.current[activeCanvasId] = initialLimit;
      setEdgeRenderLimit(initialLimit);
      return;
    }
    const nextLimit = Math.min(
      Math.max(rememberedLimit ?? edgeRenderLimit, Math.min(EDGE_RENDER_BATCH_SIZE, renderedEdges.length)),
      renderedEdges.length,
    );
    edgeRenderLimitByCanvasRef.current[activeCanvasId] = nextLimit;
    setEdgeRenderLimit(nextLimit);
  }, [activeCanvasId, edgeRenderLimit, largeGraphMode, props.canvasLoadKey, renderedEdges.length]);

  useEffect(() => {
    if (!ENABLE_LARGE_GRAPH_EDGE_STAGING || !largeGraphMode || edgeRenderLimit >= renderedEdges.length) {
      return;
    }
    const frame = window.requestAnimationFrame(() => {
      setEdgeRenderLimit((prev) => {
        const nextLimit = Math.min(prev + EDGE_RENDER_BATCH_SIZE, renderedEdges.length);
        edgeRenderLimitByCanvasRef.current[activeCanvasId] = nextLimit;
        return nextLimit;
      });
    });
    return () => {
      window.cancelAnimationFrame(frame);
    };
  }, [activeCanvasId, edgeRenderLimit, largeGraphMode, renderedEdges.length]);

  const stagedEdges = useMemo(
    () => (largeGraphMode ? renderedEdges.slice(0, edgeRenderLimit) : renderedEdges),
    [edgeRenderLimit, largeGraphMode, renderedEdges],
  );

  const isViewportDegraded = ENABLE_LARGE_GRAPH_VIEWPORT_DEGRADE && largeGraphMode && isViewportMoving && !isConnecting && !isNodeDragging;

  const mountedEdges = useMemo(() => {
    if (isViewportDegraded) {
      return [];
    }
    return stagedEdges;
  }, [isViewportDegraded, stagedEdges]);

  useEffect(() => {
    if (pendingEdges.length === 0) {
      return;
    }
    if (validatingRef.current) {
      return;
    }
    let canceled = false;
    const frame = window.requestAnimationFrame(() => {
      if (canceled) {
        return;
      }
      window.requestAnimationFrame(async () => {
        if (canceled) {
          return;
        }
        validatingRef.current = true;
        try {
          const graph = exportGraph();
          const resp = await fetch(`${API_BASE}/model/validate-handles`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ graph }),
          });
          if (resp.ok) {
            const payload = (await resp.json()) as HandleValidationResponse;
            const issues = Array.isArray(payload.issues) ? payload.issues : [];
            if (issues.length > 0) {
              applyHandleValidationIssues(issues);
            }
          }
        } catch {
          // ignore validation network errors and keep local fallback
        } finally {
          flushPendingEdges();
          validatingRef.current = false;
        }
      });
    });
    return () => {
      canceled = true;
      window.cancelAnimationFrame(frame);
    };
  }, [applyHandleValidationIssues, exportGraph, flushPendingEdges, pendingEdges.length]);

  useEffect(() => {
    if (!deferredBalanceEdgeId) {
      return;
    }
    const exists = mountedEdges.some((edge) => edge.id === deferredBalanceEdgeId);
    if (!exists) {
      return;
    }
    const frame = window.requestAnimationFrame(() => {
      openFlowBalanceDialogForEdge(deferredBalanceEdgeId);
      consumeDeferredBalanceEdge();
    });
    return () => window.cancelAnimationFrame(frame);
  }, [consumeDeferredBalanceEdge, deferredBalanceEdgeId, mountedEdges, openFlowBalanceDialogForEdge]);

  const menuRef = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => {
    const element = menuRef.current;
    if (!menu || !element) return;
    const alignMenu = () => {
      element.style.left = Math.max(4, Math.min(menu.x, window.innerWidth - element.offsetWidth - 4)) + "px";
      element.style.top = Math.max(4, Math.min(menu.y, window.innerHeight - element.offsetHeight - 4)) + "px";
    };
    const dismissOutside = (event: PointerEvent) => {
      if (!element.contains(event.target as globalThis.Node)) setMenu(null);
    };
    const dismissEscape = (event: KeyboardEvent) => {
      if (event.key === "Escape") setMenu(null);
    };
    alignMenu();
    window.addEventListener("resize", alignMenu);
    document.addEventListener("pointerdown", dismissOutside, true);
    document.addEventListener("keydown", dismissEscape);
    return () => {
      window.removeEventListener("resize", alignMenu);
      document.removeEventListener("pointerdown", dismissOutside, true);
      document.removeEventListener("keydown", dismissEscape);
    };
  }, [menu]);

  const menuNode = menu?.kind === "node" ? nodes.find(n => n.id === menu.nodeId) : undefined;
  const selectionNodes = useMemo(
    () => nodes.filter((node) => selection.nodeIds.includes(node.id)),
    [nodes, selection.nodeIds],
  );
  const canPackSelection =
    activeCanvasKind === "root" &&
    selectionNodes.length >= 2 &&
    selectionNodes.every(
      (node) =>
        node.data.nodeKind === "unit_process" ||
        node.data.nodeKind === "market_process" ||
        node.data.nodeKind === "lci_dataset",
    );
  const isSingleSelectedPts =
    activeCanvasKind === "root" &&
    selection.nodeIds.length === 1 &&
    Boolean(nodes.find((node) => node.id === selection.nodeIds[0] && node.data.nodeKind === "pts_module"));
  return (
    <div
      ref={wrapperRef}
      className={`graph-canvas ${interactionMode === "hand" ? "graph-canvas--hand" : "graph-canvas--cursor"}`}
      onMouseMove={(event) => {
        if (!isConnecting) {
          return;
        }
        const hovered = resolveNodeIdFromEvent(event.nativeEvent);
        const sourceId = connectingRef.current?.nodeId ?? undefined;
        setHoverDropNodeId(hovered && hovered !== sourceId ? hovered : undefined);
      }}
      onDrop={onDrop}
      onDragOver={(event) => event.preventDefault()}
      onContextMenu={(event) => {
        event.preventDefault();
        if (event.target instanceof Element && event.target.closest(".canvas-tools, .context-menu")) return;
        const targetNodeId = resolveNodeIdFromElement(event.target);
        if (targetNodeId) {
          const isInCurrentSelection = selection.nodeIds.includes(targetNodeId);
          if (!isInCurrentSelection) {
            setSelection({
              nodeIds: [targetNodeId],
              edgeIds: [],
              nodeId: targetNodeId,
              edgeId: undefined,
            });
          }
          setMenu({ x: event.clientX, y: event.clientY, kind: "node", nodeId: targetNodeId });
          return;
        }
        const targetEdgeId = resolveEdgeIdFromElement(event.target);
        if (targetEdgeId) {
          setSelection({
            nodeIds: [],
            edgeIds: [targetEdgeId],
            nodeId: undefined,
            edgeId: targetEdgeId,
          });
          setMenu({ x: event.clientX, y: event.clientY, kind: "edge", edgeId: targetEdgeId });
          return;
        }
        const flowPos = rf.screenToFlowPosition({ x: event.clientX, y: event.clientY });
        setMenu({ x: event.clientX, y: event.clientY, kind: "pane", flowPos });
      }}
    >
      <EditableGraphSurface<Node<LcaNodeData>, Edge<LcaEdgeData>>
        nodes={displayNodes}
        edges={mountedEdges}
        nodeTypes={nodeTypes}
        edgeTypes={edgeTypes}
        onlyRenderVisibleElements={ENABLE_LARGE_GRAPH_VISIBLE_CULLING && largeGraphMode && !isViewportDegraded}
        defaultViewport={viewport}
        selectionOnDrag={interactionMode === "cursor"}
        panOnDrag={interactionMode === "hand"}
        nodesConnectable={!isNodeDragging && !isViewportDegraded}
        elementsSelectable={!isViewportDegraded}
        onConnect={onConnect}
        onNodesChange={bufferedOnNodesChange}
        onEdgesChange={onEdgesChange}
        onBeforeDelete={async ({ nodes: removedNodes, edges: removedEdges }) => {
          // React Flow normally removes edges and nodes in separate callbacks.
          // Keep deletion and restoration of a connected selection atomic.
          useLcaGraphStore.getState().deleteElements(removedNodes.map(n => n.id), removedEdges.map(e => e.id));
          return false;
        }}
        onNodeDragStart={(_, node) => {
          setNodeDragging(true);
          setDraggingSubgraph([node.id]);
        }}
        onNodeDragStop={() => {
          flushBufferedNodeChanges();
          setNodeDragging(false);
          clearDraggingSubgraph();
        }}
        onSelectionDragStart={(_, draggingNodes) => {
          setNodeDragging(true);
          setDraggingSubgraph(draggingNodes.map((node) => node.id));
        }}
        onSelectionDragStop={() => {
          flushBufferedNodeChanges();
          setNodeDragging(false);
          clearDraggingSubgraph();
        }}
        onSelectionChange={({ nodes: sNodes, edges: sEdges }) => {
          const now = Date.now();
          if (now < suppressNodeSelectionUntilRef.current && sEdges.length === 0 && sNodes.length > 0) {
            return;
          }
          setSelection({
            nodeIds: sNodes.map((n) => n.id),
            edgeIds: [],
            nodeId: sNodes[0]?.id,
            edgeId: undefined,
          });
        }}
        onNodeDoubleClick={(event, node) => {
          if (node.data.nodeKind === "pts_module" && !event.altKey) {
            enterPtsNode(node.id);
            return;
          }
          openNodeInspector(node.id);
        }}
        onEdgeDoubleClick={(_, edge) => openEdgeInspector(edge.id)}
        onPaneClick={(event) => {
          if (event.detail === 2) {
            closeInspector();
          }
          setMenu(null);
        }}
        onNodeClick={(event, node) => {
          setMenu(null);
          if ((event.ctrlKey || event.metaKey) && node.data.nodeKind === "pts_module" && activeCanvasKind === "root") {
            openPtsPortEditor(node.id);
          }
        }}
        onConnectStart={(_, params) => {
          clearConnectionHint();
          closeInspector();
          setSelection({ nodeIds: [], edgeIds: [], nodeId: undefined, edgeId: undefined });
          suppressNodeSelectionUntilRef.current = Date.now() + 1200;
          setIsConnecting(true);
          connectingRef.current = {
            nodeId: params.nodeId,
            handleId: params.handleId ?? null,
          };
        }}
        onConnectEnd={(event, connectionState) => {
          suppressNodeSelectionUntilRef.current = Date.now() + 1200;
          const finalState = connectionState as {
            isValid?: boolean;
            fromNode?: { id: string };
            fromHandle?: { id: string | null };
          };
          if (finalState?.isValid) {
            connectingRef.current = null;
            setIsConnecting(false);
            setHoverDropNodeId(undefined);
            return;
          }

          const sourceNodeId = finalState?.fromNode?.id ?? connectingRef.current?.nodeId;
          const sourceHandle = finalState?.fromHandle?.id ?? connectingRef.current?.handleId ?? null;
          const pointer = "changedTouches" in event ? event.changedTouches[0] : event;
          const dropElement = pointer ? document.elementFromPoint(pointer.clientX, pointer.clientY) : null;
          const targetNodeId = resolveNodeIdFromElement(dropElement);
          const targetHandle = resolveHandleIdFromElement(dropElement);

          connectingRef.current = null;
          setIsConnecting(false);
          setHoverDropNodeId(undefined);
          if (!sourceNodeId || sourceNodeId === targetNodeId) {
            return;
          }
          if (!targetNodeId) {
            if (pointer && sourceHandle && dropElement?.classList.contains("react-flow__pane") && wrapperRef.current?.contains(dropElement)) {
              const position = rf.screenToFlowPosition({ x: pointer.clientX, y: pointer.clientY });
              const output = sourceHandle.match(/^(?:out[lr]?:|output_)(.+)$/)?.[1];
              const input = sourceHandle.match(/^(?:in[lr]?:|input_)(.+)$/)?.[1];
              if (output) createAndLinkOutputTarget(sourceNodeId, output, "unit_process", position);
              if (input) createAndLinkInputSource(sourceNodeId, input, position);
            }
            return;
          }

          const fallbackConnection: Connection = {
            source: sourceNodeId,
            sourceHandle,
            target: targetNodeId,
            targetHandle: targetHandle ?? null,
          };
          onConnect(fallbackConnection);
        }}
        onMoveStart={() => {
          if (!largeGraphMode) {
            return;
          }
          if (viewportDegradeRestoreTimerRef.current !== null) {
            window.clearTimeout(viewportDegradeRestoreTimerRef.current);
            viewportDegradeRestoreTimerRef.current = null;
          }
          setIsViewportMoving(true);
          viewportDegradeRestoreTimerRef.current = window.setTimeout(() => {
            viewportDegradeRestoreTimerRef.current = null;
            setIsViewportMoving(false);
          }, VIEWPORT_DEGRADE_FAILSAFE_DELAY_MS);
        }}
        onMoveEnd={(_, nextViewport: Viewport) => {
          setViewport(nextViewport);
          if (!largeGraphMode) {
            setIsViewportMoving(false);
            return;
          }
          if (viewportDegradeRestoreTimerRef.current !== null) {
            window.clearTimeout(viewportDegradeRestoreTimerRef.current);
          }
          viewportDegradeRestoreTimerRef.current = window.setTimeout(() => {
            viewportDegradeRestoreTimerRef.current = null;
            setIsViewportMoving(false);
          }, VIEWPORT_DEGRADE_RESTORE_DELAY_MS);
        }}
      />
      <CanvasTools
        key={activeCanvasId}
        mode={interactionMode}
        onMode={setInteractionMode}
        getPosition={getInsertPosition}
        onOpenTarget={props.onOpenProjectTarget}
        canPack={canPackSelection}
        backgroundHidden={backgroundHidden}
        onToggleBackground={() => setBackgroundHidden(value => !value)}
      />
      {menu && (
        <div ref={menuRef} className="context-menu" onClick={() => setMenu(null)}>
          {menu.kind === "edge" && (
            <>
              <button
                onClick={() => {
                  openFlowBalanceDialogForEdge(menu.edgeId);
                  setMenu(null);
                }}
              >
                {uiLanguage === "zh" ? "配平编辑" : "Balance"}
              </button>
              <button
                onClick={() => {
                  removeEdge(menu.edgeId);
                  setMenu(null);
                }}
              >
                {uiLanguage === "zh" ? "删除连线" : "Delete Edge"}
              </button>
            </>
          )}
          {menu.kind === "node" && (
            <>
              {menuNode && menuNode.data.nodeKind !== "pts_module" && (
                <button type="button" onClick={() => openNodeInspector(menu.nodeId)}>
                  {menuNode.data.importMode === "locked"
                    ? (uiLanguage === "zh" ? "查看清单" : "Inspect")
                    : (uiLanguage === "zh" ? "编辑" : "Edit")}
                </button>
              )}
              {activeCanvasKind === "root" && menuNode?.data.nodeKind === "pts_module" && (
                <>
                  <button type="button" onClick={() => openPtsPortEditor(menu.nodeId)}>
                    {uiLanguage === "zh" ? "编辑端口" : "Edit ports"}
                  </button>
                  <button type="button" onClick={() => void props.onRequestUnpackPts?.(menu.nodeId)}>
                    {uiLanguage === "zh" ? "解封 PTS" : "Unpack PTS"}
                  </button>
                </>
              )}
              {canPackSelection && (
                <button type="button" onClick={() => packageSelectionAsPts()}>
                  {uiLanguage === "zh" ? "封装为 PTS" : "Pack as PTS"}
                </button>
              )}
              <button
                onClick={() => {
                  setCopiedNodeId(menu.nodeId);
                  setMenu(null);
                }}
              >
                {uiLanguage === "zh" ? "复制" : "Copy"}
              </button>
              <button
                onClick={() => {
                  removeNode(menu.nodeId);
                  setMenu(null);
                }}
              >
                {uiLanguage === "zh" ? "删除" : "Delete"}
              </button>
            </>
          )}
          {menu.kind === "pane" && (
            <>
              <button type="button" onClick={() => {
                closeInspector();
                addBlankNodeAt("unit_process", menu.flowPos);
              }}>
                {uiLanguage === "zh" ? "新建过程" : "New process"}
              </button>
              <button type="button" onClick={() => openUnitProcessImportDialog(menu.flowPos, "unit_process")}>
                {uiLanguage === "zh" ? "导入过程节点" : "Import process"}
              </button>
              {canPackSelection && (
                <button type="button" onClick={() => packageSelectionAsPts()}>
                  {uiLanguage === "zh" ? "封装为 PTS" : "Pack as PTS"}
                </button>
              )}
              {isSingleSelectedPts && (
                <button type="button" onClick={() => void props.onRequestUnpackPts?.(selection.nodeIds[0])}>
                  {uiLanguage === "zh" ? "解封 PTS" : "Unpack PTS"}
                </button>
              )}
              <button
                disabled={!copiedNodeId}
                onClick={() => {
                  if (copiedNodeId) {
                    cloneNodeAt(copiedNodeId, menu.flowPos);
                  }
                  setMenu(null);
                }}
              >
                {uiLanguage === "zh" ? "粘贴" : "Paste"}
              </button>
            </>
          )}
        </div>
      )}
    </div>
  );
}
