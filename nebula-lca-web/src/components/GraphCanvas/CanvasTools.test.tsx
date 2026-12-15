import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { ReactFlowProvider } from "@xyflow/react";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { useLcaGraphStore } from "../../store/lcaGraphStore";
import { NodePalette } from "../NodePalette/NodePalette";
import { CanvasTools } from "./CanvasTools";

const state = useLcaGraphStore.getState;
const point = { x: 210, y: 380 };
const button = (name: string) => screen.getByRole("button", { name });

function showTools() {
  render(
    <ReactFlowProvider>
      <NodePalette />
      <CanvasTools mode="cursor" onMode={() => {}} getPosition={() => point}
        canPack={false} backgroundHidden={false} onToggleBackground={() => {}} />
    </ReactFlowProvider>,
  );
}

describe("modeling entry points", () => {
  beforeEach(() => {
    useLcaGraphStore.setState({ uiLanguage: "zh" });
    state().importGraph({ functionalUnit: "1 item", nodes: [], exchanges: [], metadata: {} });
  });
  afterEach(cleanup);

  it("creates a manual process or opens the process catalog at the viewport position", () => {
    showTools();
    expect(screen.queryByText(/市场过程|LCI|空白单元过程/)).toBeNull();
    fireEvent.click(button("新建过程"));
    expect(state().nodes).toMatchObject([{
      position: point, data: { nodeKind: "unit_process", mode: "balanced", name: "新建过程 1" },
    }]);
    fireEvent.click(button("导入过程节点"));
    expect(state().unitProcessImportDialog).toMatchObject({ open: true, position: point, targetKind: "unit_process" });
    cleanup();
    state().closeUnitProcessImportDialog();
  });

  it("keeps PTS on the main canvas and prevents nested module creation", () => {
    showTools();
    fireEvent.click(button("PTS 模块"));
    expect(button("引用已发布 PTS")).toBeTruthy();
    expect((button("将选中过程封装为 PTS") as HTMLButtonElement).disabled).toBe(true);
    fireEvent.click(button("新建 PTS 模块"));
    expect(state().nodes[0].data.nodeKind).toBe("pts_module");
    cleanup();
    state().enterPtsNode(state().nodes[0].id);
    showTools();
    expect(screen.queryByRole("button", { name: "PTS 模块" })).toBeNull();
    expect(button("编辑 PTS 端口")).toBeTruthy();
    expect(button("新建过程")).toBeTruthy();
  });

  it("preserves old node kinds and allows search without offering creation or renaming a locked row", () => {
    const old = [
      { node_kind: "market_process" as const, process_uuid: "market_old", name: "旧电网" },
      { node_kind: "lci_dataset" as const, process_uuid: "lci-old", name: "旧清单", lci_role: "provider" as const,
        import_mode: "locked" as const, source_process_uuid: "source-old" },
    ];
    state().importGraph({
      functionalUnit: "1 item", exchanges: [], metadata: {},
      nodes: old.map(item => ({
        ...item, id: item.process_uuid, mode: "normalized", location: "CN", reference_product: "electricity",
        inputs: [], outputs: [],
      })),
    });
    showTools();
    expect(screen.getAllByRole("listitem")).toHaveLength(2);
    fireEvent.change(screen.getByRole("searchbox"), { target: { value: "清单" } });
    expect(screen.getAllByRole("listitem")).toHaveLength(1);
    expect(screen.queryByRole("button", { name: "改名 旧清单" })).toBeNull();
    expect(state().exportGraph().nodes).toMatchObject(old);
  });
});
