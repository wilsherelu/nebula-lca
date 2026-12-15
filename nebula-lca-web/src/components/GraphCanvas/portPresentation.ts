import type { FlowPort } from "../../model/node";
import type { GraphRelations } from "../../store/graphRelations";

export function countVisibleFlows(ports: FlowPort[]) {
  const counts = new Map<string, number>();
  for (const port of ports) {
    const id = port.flowUuid?.trim();
    if (id) counts.set(id, (counts.get(id) ?? 0) + 1);
  }
  return counts;
}

/** Read live neighbors by port, so renames and reconnects never rewrite flow names. */
export function connectedPortNames(relations: GraphRelations, nodeId: string) {
  const names = new Map<string, string>();
  const add = (port: FlowPort | undefined, peerId: string) => {
    const peer = relations.nodeById.get(peerId);
    const name = peer?.data.name?.trim();
    if (!port || !name || peer?.hidden) return;
    const key = port.direction + ":" + port.id;
    const previous = names.get(key);
    // One port serving several distinct processes has no single counterpart.
    names.set(key, previous === undefined || previous === name ? name : "");
  };
  for (const edge of relations.incomingEdgesByNodeId.get(nodeId) ?? []) {
    add(relations.targetPortByEdgeId.get(edge.id), edge.source);
  }
  for (const edge of relations.outgoingEdgesByNodeId.get(nodeId) ?? []) {
    add(relations.sourcePortByEdgeId.get(edge.id), edge.target);
  }
  return names;
}

export function portPresentation(
  port: FlowPort, label: string, names: ReadonlyMap<string, string>, counts: ReadonlyMap<string, number>,
) {
  const meta = port.metadata;
  const fallback = port.direction === "output"
    ? meta?.downstreamLabel || meta?.downstreamNodeName
    : meta?.sourceLabel || port.nestedSourceProcessName || port.sourceProcessName ||
      meta?.sourceProcessName || meta?.source_process_name || meta?.sourceNodeName || meta?.source_node_name;
  const name = names.get(port.direction + ":" + port.id) ?? (typeof fallback === "string" ? fallback.trim() : "");
  const english = port.flowNameEn?.trim();
  const display = english && english !== label ? `${label} / ${english}` : label;
  const amount = port.metadata?.amount_missing ? undefined : Number.isInteger(port.amount) ? port.amount :
    Number.isFinite(port.amount) ? Number(port.amount.toPrecision(4)) : undefined;
  const quantity = amount === undefined ? "" : ` · ${amount}${port.unit ? " " + port.unit : ""}`;
  const tooltip = `${display}${name ? " @ " + name : ""}${quantity}`;
  const peerName = (counts.get(port.flowUuid?.trim()) ?? 0) > 1 && name ? name : undefined;
  return { tooltip, peerName };
}
