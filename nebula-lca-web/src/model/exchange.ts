import type { ExchangeType } from "./node";
import type { FlowPort, LcaNodeKind, LciRole } from "./node";

export type LcaEdgeData = {
  flowUuid: string;
  flowName: string;
  flowNameEn?: string;
  quantityMode: "single" | "dual";
  amount: number;
  providerAmount?: number;
  consumerAmount?: number;
  unit: string;
  type: ExchangeType;
  allocation: "physical" | "economic" | "none";
  dbMapping?: string;
  consumerFlowUuid?: string;
  providerUnit?: string;
  consumerUnit?: string;
  intermediateFlowLinkRuleId?: string;
  intermediateFlowLinkFactor?: number;
};

export type LcaExchange = {
  id: string;
  fromNode: string;
  toNode: string;
  source_port_id?: string;
  target_port_id?: string;
  sourceHandle?: string;
  targetHandle?: string;
  flowUuid: string;
  flowName: string;
  flowNameEn?: string;
  quantityMode: "single" | "dual";
  amount: number;
  providerAmount?: number;
  consumerAmount?: number;
  unit: string;
  type: ExchangeType;
  allocation: "physical" | "economic" | "none";
  dbMapping?: string;
  consumerFlowUuid?: string;
  providerUnit?: string;
  consumerUnit?: string;
  intermediateFlowLinkRuleId?: string;
  intermediateFlowLinkFactor?: number;
};

export type LcaGraphPayload = {
  functionalUnit: string;
  metadata?: Record<string, unknown>;
  nodes: Array<{
    id: string;
    hidden?: boolean;
    node_kind: LcaNodeKind;
    mode?: "balanced" | "normalized";
    market_allow_mixed_flows?: boolean;
    lci_role?: LciRole;
    pts_uuid?: string;
    pts_published_version?: number;
    pts_published_artifact_id?: string;
    process_uuid: string;
    name: string;
    location: string;
    source_system?: string;
    reference_product: string;
    reference_product_flow_uuid?: string;
    reference_product_direction?: "input" | "output";
    inputs: FlowPort[];
    outputs: FlowPort[];
    emissions?: FlowPort[];
  }>;
  exchanges: LcaExchange[];
};

// Older payloads can store elementary ports separately. Mirror HybridNode's
// direction split without changing the source graph or merging distinct exchanges.
export function portsForDirection(
  node: { inputs?: FlowPort[]; outputs?: FlowPort[]; emissions?: FlowPort[] },
  direction: "input" | "output",
): FlowPort[] {
  const ports = (direction === "input" ? node.inputs : node.outputs) ?? [];
  if (!node.emissions?.length) return ports;
  return ports.concat(node.emissions.filter(port => port.direction === direction));
}
