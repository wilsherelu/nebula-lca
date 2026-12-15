import type { CSSProperties } from "react";
import { Handle, Position } from "@xyflow/react";

export type GraphPortRowProps = {
  direction: "input" | "output";
  portId: string;
  label: string;
  tooltip?: string;
  peerName?: string;
  rowStyle?: CSSProperties;
  labelStyle?: CSSProperties;
  handleStyle?: CSSProperties;
};

const hiddenHandleStyle = (side: "left" | "right", topPercent: number): CSSProperties => ({
  opacity: 0,
  width: 1,
  height: 1,
  pointerEvents: "none",
  top: `${topPercent}%`,
  transform: "translateY(-50%)",
  left: side === "left" ? -4 : undefined,
  right: side === "right" ? -4 : undefined,
});

export function GraphPortRow({
  direction,
  portId,
  label,
  tooltip,
  peerName,
  rowStyle,
  labelStyle,
  handleStyle,
}: GraphPortRowProps) {
  const content = (
    <>
      <span style={labelStyle} title={tooltip ?? label}>{label}</span>
      {peerName && (
        <span title={peerName} style={{ flexShrink: 0, color: "#64748b", fontSize: 10, fontWeight: 600 }}>
          @{Array.from(peerName).slice(0, 3).join("")}
        </span>
      )}
    </>
  );
  const style: CSSProperties | undefined = peerName
    ? { ...rowStyle, display: "flex", alignItems: "center", gap: 4, justifyContent: direction === "input" ? "space-between" : "flex-end" }
    : rowStyle;
  if (direction === "input") {
    return (
      <div style={style}>
        <Handle type="target" position={Position.Left} id={`in:${portId}`} style={handleStyle} />
        <Handle type="target" position={Position.Left} id={`inl:${portId}`} style={{ ...handleStyle, opacity: 0 }} />
        <Handle type="target" position={Position.Right} id={`inr:${portId}`} style={handleStyle} />
        {content}
      </div>
    );
  }
  return (
    <div style={style}>
      <Handle type="source" position={Position.Left} id={`outl:${portId}`} style={handleStyle} />
      {content}
      <Handle type="source" position={Position.Right} id={`out:${portId}`} style={handleStyle} />
      <Handle type="source" position={Position.Right} id={`outr:${portId}`} style={{ ...handleStyle, opacity: 0 }} />
    </div>
  );
}

export type HiddenGraphPortHandlesProps = {
  direction: "input" | "output";
  portId: string;
  topPercent: number;
};

export function HiddenGraphPortHandles({
  direction,
  portId,
  topPercent,
}: HiddenGraphPortHandlesProps) {
  if (direction === "input") {
    return (
      <div>
        <Handle type="target" position={Position.Left} id={`in:${portId}`} style={hiddenHandleStyle("left", topPercent)} />
        <Handle type="target" position={Position.Left} id={`inl:${portId}`} style={hiddenHandleStyle("left", topPercent)} />
        <Handle type="target" position={Position.Right} id={`inr:${portId}`} style={hiddenHandleStyle("right", topPercent)} />
      </div>
    );
  }
  return (
    <div>
      <Handle type="source" position={Position.Left} id={`outl:${portId}`} style={hiddenHandleStyle("left", topPercent)} />
      <Handle type="source" position={Position.Right} id={`out:${portId}`} style={hiddenHandleStyle("right", topPercent)} />
      <Handle type="source" position={Position.Right} id={`outr:${portId}`} style={hiddenHandleStyle("right", topPercent)} />
    </div>
  );
}
