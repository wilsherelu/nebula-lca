import { useEffect, useRef, useState, type ComponentProps } from "react";
import { useReactFlow } from "@xyflow/react";
import { getActiveRootProjectId, useLcaGraphStore } from "../../store/lcaGraphStore";
import { PublishedPtsImportDialog } from "../NodePalette/PublishedPtsImportDialog";
import { CanvasFlowLibrary } from "./CanvasFlowLibrary";
import { CanvasIcon } from "./CanvasIcon";
import { SmartConnectDialog } from "./SmartConnectDialog";
import "./CanvasTools.css";

type Mode = "cursor" | "hand";
type Popup = "pts" | "settings" | "flows" | "published" | "smart";
type Props = {
  mode: Mode;
  onMode: (mode: Mode) => void;
  getPosition: () => { x: number; y: number };
  onOpenTarget?: () => void;
  canPack: boolean;
  backgroundHidden: boolean;
  onToggleBackground: () => void;
};

function Tool({ label, icon, ...props }: ComponentProps<"button"> & {
  label: string;
  icon?: ComponentProps<typeof CanvasIcon>["name"];
}) {
  return (
    <button type="button" aria-label={label} title={label} className="canvas-tool" {...props}>
      {icon ? <CanvasIcon name={icon} /> : props.children}
    </button>
  );
}

export function CanvasTools(props: Props) {
  const {
    activeCanvasKind, uiLanguage, undoEdit, redoEdit, editHistory, addBlankNodeAt, openUnitProcessImportDialog, closeInspector,
    addCanvasFlow, autoPopupEnabled, setAutoPopupEnabled, flowAnimationEnabled, setFlowAnimationEnabled,
    unitAutoScaleEnabled, setUnitAutoScaleEnabled, packageSelectionAsPts, openPtsPortEditor,
  } = useLcaGraphStore();
  const { fitView } = useReactFlow();
  const [popup, setPopup] = useState<Popup>();
  const tools = useRef<HTMLDivElement>(null);
  const isRoot = activeCanvasKind === "root";
  const t = (zh: string, en: string) => uiLanguage === "zh" ? zh : en;
  const toggle = (which: Popup) => setPopup((old) => old === which ? undefined : which);
  const close = () => setPopup(undefined);

  useEffect(() => {
    if (!popup || popup === "published" || popup === "smart") return;
    const outside = (event: PointerEvent) => {
      if (popup !== "flows" && !tools.current?.contains(event.target as Node)) setPopup(undefined);
    };
    const escape = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      tools.current?.querySelector<HTMLButtonElement>('[aria-expanded="true"]')?.focus();
      setPopup(undefined);
    };
    document.addEventListener("pointerdown", outside);
    document.addEventListener("keydown", escape);
    return () => {
      document.removeEventListener("pointerdown", outside);
      document.removeEventListener("keydown", escape);
    };
  }, [popup]);

  const create = (kind: "unit_process" | "pts_module") => {
    close();
    closeInspector();
    addBlankNodeAt(kind, props.getPosition());
  };

  return (
    <div ref={tools} className="canvas-tools" onContextMenu={(e) => e.stopPropagation()}>
      <div className="canvas-tool-column" role="group" aria-label={t("画布工具", "Canvas tools")}>
        <Tool label={t("新建过程", "New process")} icon="plus" draggable onClick={() => create("unit_process")}
          onDragStart={(event) => {
            event.dataTransfer.effectAllowed = "copy";
            event.dataTransfer.setData("application/x-node-type", "manual_process");
          }} />
        <Tool label={t("导入过程节点", "Import process")} icon="import" onClick={() => {
          close();
          openUnitProcessImportDialog(props.getPosition(), "unit_process");
        }} />
        <Tool label={t("适配视图", "Fit view")} icon="fit"
          onClick={() => { void fitView({ padding: 0.2, maxZoom: 1.25, duration: 220 }); }} />
        <Tool label={t("智能建议连接", "Smart connections")} icon="link" onClick={() => toggle("smart")} />
        <Tool label={t("显示或隐藏流库", "Toggle flow library")} icon="search"
          aria-expanded={popup === "flows"} onClick={() => toggle("flows")} />
        <span className="canvas-tool-divider" />
        <Tool label={t("撤销", "Undo")} title={t("撤销 (Ctrl+Z)", "Undo (Ctrl+Z)")} icon="undo"
          disabled={!editHistory.past.length} onClick={undoEdit} />
        <Tool label={t("重做", "Redo")} title={t("重做 (Ctrl+Shift+Z)", "Redo (Ctrl+Shift+Z)")} icon="redo"
          disabled={!editHistory.future.length} onClick={redoEdit} />
        {isRoot && <>
          <span className="canvas-tool-divider" />
          <Tool label={t("PTS 模块", "PTS modules")} aria-expanded={popup === "pts"} onClick={() => toggle("pts")}>PTS</Tool>
        </>}
      </div>
      {isRoot && popup === "pts" && (
        <div className="canvas-popover canvas-pts-menu" role="group" aria-label={t("PTS 操作", "PTS actions")}>
          <button type="button" onClick={() => create("pts_module")}>{t("新建 PTS 模块", "New PTS module")}</button>
          <button type="button" onClick={() => setPopup("published")}>{t("引用已发布 PTS", "Use published PTS")}</button>
          <button type="button" disabled={!props.canPack} onClick={() => { close(); packageSelectionAsPts(); }}
            title={t("请先选中至少两个过程", "Select at least two processes")}>
            {t("将选中过程封装为 PTS", "Pack selection as PTS")}
          </button>
        </div>
      )}
      <div className="canvas-status-switch" role="group" aria-label={t("画布模式", "Canvas mode")}>
        <Tool label={props.backgroundHidden ? t("显示背景流", "Show background flows") : t("隐藏背景流", "Hide background flows")}
          icon={props.backgroundHidden ? "hidden" : "visible"} aria-pressed={props.backgroundHidden}
          onClick={props.onToggleBackground} />
        <Tool label={t("拖手模式", "Pan")} icon="hand" aria-pressed={props.mode === "hand"} onClick={() => props.onMode("hand")} />
        <Tool label={t("选择模式", "Select")} icon="cursor" aria-pressed={props.mode === "cursor"} onClick={() => props.onMode("cursor")} />
      </div>
      <div className="canvas-project-tools">
        {isRoot
          ? <Tool label={t("目标产品", "Target product")} icon="target" onClick={props.onOpenTarget} />
          : <Tool label={t("编辑 PTS 端口", "Edit PTS ports")} icon="link" onClick={() => openPtsPortEditor()} />}
        <Tool label={t("画布设置", "Canvas settings")} icon="preferences"
          aria-expanded={popup === "settings"} onClick={() => toggle("settings")} />
      </div>
      {popup === "settings" && (
        <div className="canvas-popover canvas-settings" role="group" aria-label={t("画布设置", "Canvas settings")}>
          <label><input type="checkbox" checked={autoPopupEnabled} onChange={e => setAutoPopupEnabled(e.target.checked)} />{t("自动弹出配平窗口", "Show balance dialog")}</label>
          <label><input type="checkbox" checked={flowAnimationEnabled} onChange={e => setFlowAnimationEnabled(e.target.checked)} />{t("流向动画", "Animate flows")}</label>
          <label><input type="checkbox" checked={unitAutoScaleEnabled} onChange={e => setUnitAutoScaleEnabled(e.target.checked)} />{t("切换单位时自动换算", "Convert on unit change")}</label>
        </div>
      )}
      {isRoot && popup === "published" && (
        <PublishedPtsImportDialog open projectId={getActiveRootProjectId()} onClose={close} />
      )}
      {popup === "smart" && <SmartConnectDialog onClose={close} />}
      {popup === "flows" && <CanvasFlowLibrary onClose={close} onInsert={(port) => {
        closeInspector();
        if (addCanvasFlow(port, props.getPosition())) close();
      }} />}
    </div>
  );
}
