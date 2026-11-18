import {
  Background,
  Controls,
  ReactFlow,
  type Edge,
  type Node,
  type ReactFlowProps,
} from "@xyflow/react";
import type { ReactNode } from "react";

export type EditableGraphSurfaceProps<
  NodeType extends Node = Node,
  EdgeType extends Edge = Edge,
> = ReactFlowProps<NodeType, EdgeType> & { children?: ReactNode };

export function EditableGraphSurface<NodeType extends Node = Node, EdgeType extends Edge = Edge>({
  children,
  ...props
}: EditableGraphSurfaceProps<NodeType, EdgeType>) {
  return (
    <ReactFlow<NodeType, EdgeType>
      minZoom={0.3}
      deleteKeyCode={["Backspace", "Delete"]}
      multiSelectionKeyCode="Shift"
      nodesDraggable
      {...props}
    >
      <Background gap={18} size={1} color="#d6dde2" />
      <Controls />
      {children}
    </ReactFlow>
  );
}