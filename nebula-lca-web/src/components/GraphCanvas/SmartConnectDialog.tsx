import { useEffect, useId, useMemo, useRef, useState } from "react";
import type { Edge, Node } from "@xyflow/react";
import type { LcaEdgeData } from "../../model/exchange";
import { flowPortsAreVersionCompatible } from "../../model/flowVersionIdentity";
import type { FlowPort, LcaNodeData } from "../../model/node";
import { useLcaGraphStore } from "../../store/lcaGraphStore";
import "./SmartConnectDialog.css";

type Endpoint = { node: Node<LcaNodeData>; port: FlowPort };
type GraphEdge = Edge<LcaEdgeData>;
type Suggestion = { id: string; source: Endpoint; target: Endpoint };
type Failure = { endpoint: Endpoint; reason: "missing" | "version" | "supplier" | "ambiguous" | "rule" };
type GraphState = ReturnType<typeof useLcaGraphStore.getState>;

const endpointKey = ({ node, port }: Endpoint) => JSON.stringify([node.id, port.direction, port.id]);
const handlePortId = (handle?: string | null) => handle?.replace(/^(?:in[lr]?:|out[lr]?:|input_|output_)/, "") ?? "";

function occupies(edge: GraphEdge, { node, port }: Endpoint): boolean {
  const isInput = port.direction === "input";
  if ((isInput ? edge.target : edge.source) !== node.id) return false;
  const portId = handlePortId(isInput ? edge.targetHandle : edge.sourceHandle);
  if (portId === port.id || (port.legacyPortId && portId === port.legacyPortId)) return true;
  const ports = isInput ? node.data.inputs : node.data.outputs;
  if (ports.some((candidate) => candidate.id === portId || candidate.legacyPortId === portId)) return false;
  const flowUuid = isInput ? edge.data?.consumerFlowUuid || edge.data?.flowUuid : edge.data?.flowUuid;
  return !flowUuid || flowUuid === port.flowUuid;
}

function hasBackgroundBinding(port: FlowPort): boolean {
  return ["sourceKind", "supplySource", "source_kind", "supply_source"]
    .some((name) => port.metadata?.[name] === "background_dataset");
}

function versionsMatch(a: FlowPort, b: FlowPort): boolean {
  return ![a, b].some((port) => port.flowSourceNamespace?.trim() && !port.flowVersion?.trim())
    && flowPortsAreVersionCompatible(a, b)
    && (["flowPropertyUuid", "flowPropertyVersion", "unitGroupUuid", "unitGroupVersion"] as const)
      .every((key) => !a[key] || !b[key] || a[key] === b[key]);
}

function matchesNamedSupplier(demand: FlowPort, { node, port }: Endpoint): boolean {
  return (!demand.sourceNodeId || demand.sourceNodeId === node.id)
    && (!demand.sourceProcessUuid || demand.sourceProcessUuid === node.data.processUuid)
    && (!demand.sourcePortId || demand.sourcePortId === port.id || demand.sourcePortId === port.legacyPortId)
    && (!demand.sourceProcessName || Boolean(demand.sourceNodeId || demand.sourceProcessUuid || demand.sourcePortId));
}

function allowedConnection(source: Endpoint, target: Endpoint, edges: GraphEdge[]): boolean {
  if (source.node.data.nodeKind === "lci_dataset" && target.node.data.nodeKind === "lci_dataset") return false;
  const market = target.node.data;
  if (market.nodeKind === "market_process" || market.processUuid.startsWith("market_")) {
    if (!source.port.isProduct) return false;
    const firstPorts = [market.inputs[0], market.outputs[0]].filter(Boolean);
    if (!market.marketAllowMixedFlows && firstPorts.some((port) => port.flowUuid !== source.port.flowUuid)) return false;
  }
  return Boolean(source.port.isProduct) || !edges.some((edge) => edge.source === source.node.id
    && edge.target !== target.node.id && edge.data?.flowUuid === source.port.flowUuid);
}

function availableEdges(state: Pick<GraphState, "edges" | "pendingEdges" | "activeCanvasId">): GraphEdge[] {
  return [...state.edges, ...state.pendingEdges.filter(({ canvasId }) => canvasId === state.activeCanvasId).map(({ edge }) => edge)];
}

function buildSuggestions(nodes: GraphState["nodes"], edges: GraphEdge[]) {
  const products = new Map<string, Endpoint[]>();
  const demands: Endpoint[] = [];
  for (const node of nodes) {
    if (node.hidden) continue;
    for (const port of [...node.data.inputs, ...node.data.outputs]) {
      if (!port.id || !port.flowUuid?.trim() || !port.showOnNode || port.type === "biosphere") continue;
      if (node.data.nodeKind === "pts_module" && port.internalExposed === false) continue;
      const endpoint = { node, port };
      if (port.isProduct) {
        const key = `${port.direction}:${port.flowUuid.trim()}`;
        const matches = products.get(key) ?? [];
        matches.push(endpoint);
        products.set(key, matches);
      } else if (!hasBackgroundBinding(port) && !edges.some((edge) => occupies(edge, endpoint))) {
        demands.push(endpoint);
      }
    }
  }

  const suggestions: Suggestion[] = [];
  const failures: Failure[] = [];
  for (const endpoint of demands) {
    const { node, port } = endpoint;
    const isInput = port.direction === "input";
    const sameFlow = (products.get(`${isInput ? "output" : "input"}:${port.flowUuid.trim()}`) ?? [])
      .filter((candidate) => candidate.node.id !== node.id)
      .filter((candidate) => isInput || !edges.some((edge) => occupies(edge, candidate)));
    const sameVersion = sameFlow.filter((candidate) => versionsMatch(port, candidate.port));
    const namedMatches = isInput ? sameVersion.filter((candidate) => matchesNamedSupplier(port, candidate)) : sameVersion;
    const eligible = namedMatches.filter((candidate) => isInput
      ? allowedConnection(candidate, endpoint, edges) : allowedConnection(endpoint, candidate, edges));
    if (eligible.length !== 1) {
      failures.push({ endpoint, reason: eligible.length > 1 ? "ambiguous"
        : namedMatches.length ? "rule" : sameVersion.length ? "supplier" : sameFlow.length ? "version" : "missing" });
      continue;
    }
    const [matched] = eligible;
    const source = isInput ? matched : endpoint;
    const target = isInput ? endpoint : matched;
    suggestions.push({ id: JSON.stringify([endpointKey(source), endpointKey(target)]), source, target });
  }

  const countByTarget = new Map<string, number>();
  for (const { target } of suggestions) {
    const key = endpointKey(target);
    countByTarget.set(key, (countByTarget.get(key) ?? 0) + 1);
  }
  return {
    suggestions: suggestions.filter(({ source, target }) => {
      if (countByTarget.get(endpointKey(target)) === 1) return true;
      failures.push({ endpoint: source, reason: "ambiguous" });
      return false;
    }),
    failures,
  };
}

export function SmartConnectDialog({ onClose }: { onClose: () => void }) {
  const nodes = useLcaGraphStore((state) => state.nodes);
  const edges = useLcaGraphStore((state) => state.edges);
  const pendingEdges = useLcaGraphStore((state) => state.pendingEdges);
  const activeCanvasId = useLcaGraphStore((state) => state.activeCanvasId);
  const language = useLcaGraphStore((state) => state.uiLanguage);
  const titleId = useId();
  const dialog = useRef<HTMLDialogElement>(null);
  const closeButton = useRef<HTMLButtonElement>(null);
  const [receipt, setReceipt] = useState<{ added: number; failed: number }>();
  const t = (zh: string, en: string) => language === "zh" ? zh : en;
  const { suggestions, failures } = useMemo(
    () => buildSuggestions(nodes, availableEdges({ edges, pendingEdges, activeCanvasId })),
    [nodes, edges, pendingEdges, activeCanvasId],
  );
  const portName = (port: FlowPort) => language === "en"
    ? port.displayNameEn || port.flowNameEn || port.name
    : port.name || port.flowNameEn;

  useEffect(() => {
    const element = dialog.current;
    const previous = document.activeElement;
    if (!element) return;
    if (typeof element.showModal === "function") element.showModal();
    else element.setAttribute("open", "");
    closeButton.current?.focus();
    return () => {
      if (element.open && typeof element.close === "function") element.close();
      if (previous instanceof HTMLElement && previous.isConnected) previous.focus();
    };
  }, []);

  function apply(scheduled: Suggestion[]) {
    const state = useLcaGraphStore.getState();
    if (state.activeCanvasId !== activeCanvasId) return;
    const current = new Map(buildSuggestions(state.nodes, availableEdges(state)).suggestions.map((suggestion) => [suggestion.id, suggestion]));
    const group = Symbol("smart connections");
    const attempted = scheduled.flatMap(({ id }) => {
      const connection = current.get(id);
      if (!connection) return [];
      const { source, target } = connection;
      state.onConnect({
        source: source.node.id, sourceHandle: `out:${source.port.id}`,
        target: target.node.id, targetHandle: `in:${target.port.id}`,
      }, group);
      return [connection];
    });
    if (attempted.length) state.flushPendingEdges();
    const next = useLcaGraphStore.getState();
    const created = attempted.filter(({ source, target }) => next.edges.some((edge) =>
      edge.source === source.node.id && handlePortId(edge.sourceHandle) === source.port.id
      && edge.target === target.node.id && handlePortId(edge.targetHandle) === target.port.id,
    ));
    setReceipt({ added: created.length, failed: scheduled.length - created.length });
    closeButton.current?.focus();
  }

  const reasonLabels = {
    missing: t("当前画布没有匹配的产品端口。", "No matching product port on this canvas."),
    version: t("流版本不同或缺少版本信息。", "The flow versions differ or are incomplete."),
    supplier: t("找不到此端口指定的供方。", "The specified supplier could not be found."),
    ambiguous: t("有多个候选端口，请手动选择。", "Multiple ports match. Choose a connection on the canvas."),
    rule: t("匹配端口受当前画布连接规则限制。", "Canvas rules prevent this connection."),
  };

  return (
    <dialog ref={dialog} className="smart-connect" aria-labelledby={titleId} onCancel={(event) => {
      event.preventDefault();
      onClose();
    }}>
      <header className="smart-connect__header">
        <h2 id={titleId}>{t("智能建议连接", "Smart connections")}</h2>
        <p>{t("核对按流和端口匹配的连接，再应用。", "Review connections matched by flow and port before applying.")}</p>
      </header>
      <div className="smart-connect__body">
        {suggestions.length ? (
          <ul className="smart-connect__suggestions" aria-label={t("连接建议", "Connection suggestions")}>
            {suggestions.map((suggestion) => {
              const { id, source, target } = suggestion;
              return (
                <li key={id}>
                  <div><span>{t("从", "From")}</span><strong>{source.node.data.name}</strong><span>{portName(source.port)}</span></div>
                  <div><span>{t("到", "To")}</span><strong>{target.node.data.name}</strong><span>{portName(target.port)}</span></div>
                  <button type="button" onClick={() => apply([suggestion])} aria-label={t(
                    `应用从 ${source.node.data.name} 到 ${target.node.data.name} 的 ${portName(source.port)} 连接`,
                    `Apply ${portName(source.port)} connection from ${source.node.data.name} to ${target.node.data.name}`,
                  )}>{t("应用", "Apply")}</button>
                </li>
              );
            })}
          </ul>
        ) : <p>{t("没有可直接应用的连接建议。", "No connections are ready to apply.")}</p>}
        {failures.length > 0 && (
          <details className="smart-connect__failures" open={!suggestions.length}>
            <summary>{t(`${failures.length} 条需手动处理`, `${failures.length} need manual review`)}</summary>
            <ul>
              {failures.map(({ endpoint, reason }) => (
                <li key={endpointKey(endpoint)}>
                  <strong>{endpoint.node.data.name} · {portName(endpoint.port)}</strong>
                  <span>{reasonLabels[reason]}</span>
                </li>
              ))}
            </ul>
          </details>
        )}
      </div>
      <footer className="smart-connect__footer">
        <p role="status">
          {receipt && t(`已添加 ${receipt.added} 条连接。`, `${receipt.added} ${receipt.added === 1 ? "connection" : "connections"} added.`)}
          {receipt && receipt.failed > 0 && t(` ${receipt.failed} 条未添加，请在画布上核对端口。`,
            ` ${receipt.failed} could not be added. Check the ports on the canvas.`)}
        </p>
        <button ref={closeButton} type="button" onClick={onClose}>{t("关闭", "Close")}</button>
        <button className="smart-connect__primary" type="button" disabled={!suggestions.length} onClick={() => apply(suggestions)}>
          {t("全部应用", "Apply all")}
        </button>
      </footer>
    </dialog>
  );
}
