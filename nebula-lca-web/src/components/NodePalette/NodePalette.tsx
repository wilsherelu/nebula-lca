import { useState } from "react";
import { useLcaGraphStore } from "../../store/lcaGraphStore";
import { useReactFlow } from "@xyflow/react";
import { CanvasIcon } from "../GraphCanvas/CanvasIcon";
import "./NodePalette.css";

const normalizeNodeName = (value: string) => value.trim().toLowerCase();

export function NodePalette() {
  const nodes = useLcaGraphStore((state) => state.nodes);
  const uiLanguage = useLcaGraphStore((state) => state.uiLanguage);
  const selection = useLcaGraphStore((state) => state.selection);
  const openNodeInspector = useLcaGraphStore((state) => state.openNodeInspector);
  const enterPtsNode = useLcaGraphStore((state) => state.enterPtsNode);
  const updateNode = useLcaGraphStore((state) => state.updateNode);
  const setConnectionHint = useLcaGraphStore((state) => state.setConnectionHint);
  const activeCanvasKind = useLcaGraphStore((state) => state.activeCanvasKind);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [nameDraft, setNameDraft] = useState("");

  const [query, setQuery] = useState("");
  const { setCenter, getZoom } = useReactFlow();
  const zh = uiLanguage === "zh";
  const visible = nodes.filter(node => !node.hidden);
  const term = normalizeNodeName(query);
  const results = visible.filter(({ data }) => normalizeNodeName(data.name).includes(term));

  const commitRename = (nodeId: string) => {
    const next = nameDraft.trim();
    if (!next) {
      setEditingId(null);
      return;
    }
    const duplicated = nodes.some(
      (node) => node.id !== nodeId && normalizeNodeName(node.data.name) === normalizeNodeName(next),
    );
    if (duplicated) {
      setConnectionHint(uiLanguage === "zh" ? `过程名称重复：${next}` : `Duplicate process name: ${next}`);
      return;
    }
    updateNode(nodeId, (node) => ({
      ...node,
      data: {
        ...node.data,
        name: next,
      },
    }));
    setConnectionHint(undefined);
    setEditingId(null);
  };

  const openItem = (item: (typeof nodes)[number]) => {
    if (item.data.nodeKind === "pts_module") {
      enterPtsNode(item.id);
    } else {
      openNodeInspector(item.id);
    }
  };

  const title = activeCanvasKind === "pts_internal"
    ? (zh ? "PTS 内部过程" : "PTS processes")
    : (zh ? "过程列表" : "Processes");
  return (
    <aside className="panel panel-left process-palette" aria-label={title}>
      <header><strong>{title}</strong><span>{visible.length}</span></header>
      <label className="process-search">
        <CanvasIcon name="search" />
        <input type="search" aria-label={zh ? "搜索过程" : "Search processes"}
          placeholder={zh ? "搜索过程" : "Search processes"}
          value={query} onChange={event => setQuery(event.target.value)} />
      </label>
      {!results.length && <p className="process-empty" role="status">
        {term ? (zh ? "没有匹配的过程" : "No matching processes")
          : (zh ? "点击画布上的 + 新建过程" : "Use + on the canvas to create a process")}
      </p>}
      <ul className="process-list">
        {results.map(item => {
          const { data, id } = item;
          const locked = data.importMode === "locked";
          const pts = data.nodeKind === "pts_module";
          const hasProduct = [...data.inputs, ...data.outputs].some(port => port.isProduct && port.type !== "biosphere");
          return (
            <li key={id} className={selection.nodeIds.includes(id) ? "is-current" : ""}>
              {editingId === id ? (
                <input autoFocus className="process-rename" value={nameDraft}
                  aria-label={zh ? "过程名称" : "Process name"}
                  onChange={event => setNameDraft(event.target.value)}
                  onBlur={() => commitRename(id)}
                  onKeyDown={event => {
                    if (event.nativeEvent.isComposing) return;
                    if (event.key === "Enter") commitRename(id);
                    if (event.key === "Escape") setEditingId(null);
                  }} />
              ) : (
                <>
                  <button type="button" className="process-name" title={data.name} onClick={() => openItem(item)}>
                    <span className={hasProduct || pts ? "process-dot" : "process-dot incomplete"} />
                    <span>{data.name}</span>
                  </button>
                  <div className="process-badges">
                    {pts && <span>PTS</span>}
                    {locked && <span>{zh ? "只读" : "Locked"}</span>}
                    {!hasProduct && !pts && <span className="incomplete">{zh ? "未定义产品" : "No product"}</span>}
                  </div>
                  <div className="process-actions">
                    <button type="button" title={zh ? "定位并打开清单" : "Locate and inspect"}
                      aria-label={(zh ? "定位并打开清单 " : "Locate and inspect ") + data.name}
                      onClick={() => {
                        void setCenter(item.position.x + (item.measured?.width ?? 182) / 2,
                          item.position.y + (item.measured?.height ?? 120) / 2, { zoom: getZoom(), duration: 200 });
                        openNodeInspector(id);
                      }}><CanvasIcon name="target" /></button>
                    {!locked && <button type="button" title={zh ? "改名" : "Rename"}
                      aria-label={(zh ? "改名 " : "Rename ") + data.name}
                      onClick={() => { setEditingId(id); setNameDraft(data.name); }}>
                      <CanvasIcon name="edit" />
                    </button>}
                  </div>
                </>
              )}
            </li>
          );
        })}
      </ul>
    </aside>
  );
}

