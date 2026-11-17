import { useEffect, useState } from "react";
import {
  getActiveRootProjectId,
  useLcaGraphStore,
  type NodeCreateKind,
} from "../../store/lcaGraphStore";
import { PublishedPtsImportDialog } from "./PublishedPtsImportDialog";

type CreateCard = {
  id: NodeCreateKind;
  title: string;
  desc: string;
};

const getCardToneClass = (id: NodeCreateKind): string => {
  if (id === "market_process") return "node-creator-card--market";
  if (id === "pts_module") return "node-creator-card--pts";
  if (id === "lci_dataset") return "node-creator-card--lci";
  return "node-creator-card--unit";
};

export function NodeCreatorDrawer() {
  const activeCanvasKind = useLcaGraphStore((state) => state.activeCanvasKind);
  const uiLanguage = useLcaGraphStore((state) => state.uiLanguage);
  const openUnitProcessImportDialog = useLcaGraphStore((state) => state.openUnitProcessImportDialog);
  const [collapsed, setCollapsed] = useState(false);
  const [publishedDialogOpen, setPublishedDialogOpen] = useState(false);
  const [publishedProjectId, setPublishedProjectId] = useState("");
  const isRootCanvas = activeCanvasKind === "root";

  useEffect(() => {
    if (!isRootCanvas) {
      setPublishedDialogOpen(false);
    }
  }, [isRootCanvas]);

  const openPublishedDialog = () => {
    setPublishedProjectId(getActiveRootProjectId());
    setPublishedDialogOpen(true);
  };

  const lciTip =
    uiLanguage === "zh"
      ? "LCI数据集：单产品背景过程数据，通常只暴露一个中间流产品。"
      : "LCI dataset: single-product background process.";
  const ptsTip =
    uiLanguage === "zh"
      ? "PTS模块：多个过程封装后的模块，可对外暴露输入/输出端口。"
      : "PTS module: packaged process system with external ports.";

  const baseCards: CreateCard[] = [
    {
      id: "unit_process",
      title: uiLanguage === "zh" ? "单元过程" : "Unit Process",
      desc: uiLanguage === "zh" ? "空白单元过程" : "Blank Unit Process",
    },
    {
      id: "market_process",
      title: uiLanguage === "zh" ? "市场过程" : "Market Process",
      desc: uiLanguage === "zh" ? "空白市场过程" : "Blank Market Process",
    },
    {
      id: "lci_dataset",
      title: uiLanguage === "zh" ? "LCI数据集" : "LCI Dataset",
      desc: uiLanguage === "zh" ? "空白 LCI 数据集" : "Blank LCI Dataset",
    },
  ];
  const cards: CreateCard[] =
    activeCanvasKind === "root"
      ? [
          ...baseCards,
          {
            id: "pts_module",
            title: uiLanguage === "zh" ? "PTS模块" : "PTS Module",
            desc: uiLanguage === "zh" ? "空白 PTS 节点" : "Blank PTS Node",
          },
        ]
      : baseCards;

  return (
    <section className={`node-creator-drawer ${collapsed ? "collapsed" : ""}`}>
      <div className="node-creator-head">
        <div>
          <strong>
            {activeCanvasKind === "pts_internal"
              ? uiLanguage === "zh"
                ? "PTS 内部新建节点"
                : "Create Node In PTS"
              : uiLanguage === "zh"
                ? "新建节点"
                : "Create Node"}
          </strong>
          <span className="node-creator-hint">
            {uiLanguage === "zh" ? "拖拽卡片创建空白过程" : "Drag cards to create blank nodes"}
          </span>
        </div>
        <button type="button" onClick={() => setCollapsed((prev) => !prev)}>
          {collapsed ? (uiLanguage === "zh" ? "展开" : "Expand") : uiLanguage === "zh" ? "收起" : "Collapse"}
        </button>
      </div>
      {!collapsed && (
        <div className="node-creator-grid">
          {cards.map((card) => (
            <div
              key={card.id}
              className={`node-creator-card ${getCardToneClass(card.id)}`}
              draggable
              title={card.id === "lci_dataset" ? lciTip : card.id === "pts_module" ? ptsTip : undefined}
              onDragStart={(event) => {
                event.dataTransfer.setData("application/lca-node-kind", card.id);
                event.dataTransfer.effectAllowed = "copyMove";
              }}
            >
              <div className="node-creator-card-title-row">
                <div className="node-creator-card-text">
                  <div className="node-creator-card-title">{card.title}</div>
                  <div className="node-creator-card-desc">{card.desc}</div>
                </div>
                <button
                  type="button"
                  className="node-creator-import-btn"
                  onClick={(event) => {
                    event.preventDefault();
                    event.stopPropagation();
                    openUnitProcessImportDialog(undefined, card.id);
                  }}
                >
                  {uiLanguage === "zh" ? "导入" : "Import"}
                </button>
              </div>
            </div>
          ))}
        </div>
      )}
      {!collapsed && (
        <div className="node-creator-published-entry">
          <div className="node-creator-published-text">
            <strong>
              {uiLanguage === "zh" ? "跨项目引用已发布 PTS" : "Cross-project published PTS"}
            </strong>
            <span>
              {uiLanguage === "zh"
                ? "从其他项目选择一个已发布版本加入主图；与新建空白 PTS 不同，不会创建可编辑的内部副本。"
                : "Add one published version from another project to the main graph. This is not blank PTS creation and creates no editable internal copy."}
            </span>
          </div>
          <button
            type="button"
            className="node-creator-published-btn"
            disabled={!isRootCanvas}
            title={
              isRootCanvas
                ? undefined
                : uiLanguage === "zh"
                  ? "仅主图可引用已发布 PTS，内部 PTS 画布不可用。"
                  : "Published PTS can only be referenced on the main graph, not inside a PTS canvas."
            }
            onClick={openPublishedDialog}
          >
            {uiLanguage === "zh" ? "引用已发布 PTS" : "Use published PTS"}
          </button>
          {!isRootCanvas && (
            <div className="node-creator-published-limit" role="note">
              {uiLanguage === "zh"
                ? "当前位于 PTS 内部画布，无法引用已发布 PTS。请返回主图操作。"
                : "You are inside a PTS canvas. Return to the main graph to reference a published PTS."}
            </div>
          )}
        </div>
      )}
      {publishedDialogOpen && isRootCanvas && (
        <PublishedPtsImportDialog
          open
          projectId={publishedProjectId}
          onClose={() => setPublishedDialogOpen(false)}
        />
      )}
    </section>
  );
}

