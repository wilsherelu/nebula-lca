import type { CSSProperties } from "react";
import { Handle, Position } from "@xyflow/react";

export type GraphPortRowProps = {
  direction: "input" | "output";
  portId: string;
  label: string;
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
  rowStyle,
  labelStyle,
  handleStyle,
}: GraphPortRowProps) {
  if (direction === "input") {
    return (
      <div style={rowStyle}>
        <Handle type="target" position={Position.Left} id={`in:${portId}`} style={handleStyle} />
        <Handle type="target" position={Position.Left} id={`inl:${portId}`} style={{ ...handleStyle, opacity: 0 }} />
        <Handle type="target" position={Position.Right} id={`inr:${portId}`} style={handleStyle} />
        <span style={labelStyle} title={label}>
          {label}
        </span>
      </div>
    );
  }
  return (
    <div style={rowStyle}>
      <Handle type="source" position={Position.Left} id={`outl:${portId}`} style={handleStyle} />
      <span style={labelStyle} title={label}>
        {label}
      </span>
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