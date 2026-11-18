import type { EdgeProps } from "@xyflow/react";
import type { LcaEdgeData } from "../../model/exchange";
import { resolveQuantityMode, useLcaGraphStore } from "../../store/lcaGraphStore";
import { ExchangeEdgeView } from "../SharedGraph/ExchangeEdgeView";

type LcaEdgeRenderData = Partial<LcaEdgeData> & {
  renderSourceHandle?: string | null;
  renderTargetHandle?: string | null;
  renderTotalEdgeCount?: number;
};

export function LcaExchangeEdge(props: EdgeProps) {
  const { id, source, target, data, selected } = props;
  const flowAnimationEnabled = useLcaGraphStore((state) => state.flowAnimationEnabled);
  const flowAnimationEpoch = useLcaGraphStore((state) => state.flowAnimationEpoch);
  const edgeRoutingStyle = useLcaGraphStore((state) => state.edgeRoutingStyle);
  const isNodeDragging = useLcaGraphStore((state) => state.isNodeDragging);
  const dragAffectedEdgeIds = useLcaGraphStore((state) => state.dragAffectedEdgeIds);
  const edgeData = (data ?? {}) as LcaEdgeRenderData;
  const quantityMode = useLcaGraphStore((state) =>
    resolveQuantityMode(
      state.nodes.find((node) => node.id === source),
      state.nodes.find((node) => node.id === target),
    ),
  );
  return (
    <ExchangeEdgeView
      {...props}
      id={id}
      source={source}
      target={target}
      selected={selected}
      quantityMode={quantityMode}
      normalizedSourceHandleId={edgeData.renderSourceHandle ?? null}
      normalizedTargetHandleId={edgeData.renderTargetHandle ?? null}
      edgeCount={edgeData.renderTotalEdgeCount ?? 0}
      routeStyle={edgeRoutingStyle}
      isNodeDragging={isNodeDragging}
      isDragAffected={!isNodeDragging || dragAffectedEdgeIds.has(id)}
      animation={{ enabled: flowAnimationEnabled, epoch: flowAnimationEpoch }}
    />
  );
}