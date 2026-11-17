import { useEffect, useId, useRef, useState } from "react";
import { createPortal } from "react-dom";
import {
  getPublishedPtsShell,
  listPublishedPts,
  type PublishedPtsCatalogItem,
  type PublishedPtsProduct,
} from "../../services/publishedPtsCatalog";
import {
  getActiveRootProjectId,
  useLcaGraphStore,
} from "../../store/lcaGraphStore";
import "./PublishedPtsImportDialog.css";

type Props = {
  open: boolean;
  projectId: string;
  onClose: () => void;
  onAdded?: (nodeId: string) => void;
};

type LoadState = "idle" | "loading" | "ready" | "empty" | "error";

const PAGE_SIZE = 12;

const messageOf = (error: unknown, fallback: string): string =>
  error instanceof Error && error.message.trim() ? error.message.trim() : fallback;

const formatSourceVersion = (item: PublishedPtsCatalogItem, zh: boolean): string =>
  item.source_version != null
    ? `${zh ? "保存版本" : "Saved version"} v${item.source_version}`
    : zh
      ? "保存版本未知"
      : "Saved version unknown";

const productLabel = (product: PublishedPtsProduct): string => {
  const unit = product.unit ? ` (${product.unit})` : "";
  return `${product.name || "-"}${unit}`;
};

export function PublishedPtsImportDialog({ open, projectId, onClose, onAdded }: Props) {
  const uiLanguage = useLcaGraphStore((state) => state.uiLanguage);
  const activeCanvasId = useLcaGraphStore((state) => state.activeCanvasId);
  const activeCanvasKind = useLcaGraphStore((state) => state.activeCanvasKind);
  const addPublishedPtsShell = useLcaGraphStore((state) => state.addPublishedPtsShell);
  const zh = uiLanguage === "zh";
  const titleId = useId();

  const [queryInput, setQueryInput] = useState("");
  const [query, setQuery] = useState("");
  const [page, setPage] = useState(1);
  const [items, setItems] = useState<PublishedPtsCatalogItem[]>([]);
  const [total, setTotal] = useState(0);
  const [loadState, setLoadState] = useState<LoadState>("idle");
  const [loadError, setLoadError] = useState("");
  const [retryNonce, setRetryNonce] = useState(0);
  const [selectedArtifactId, setSelectedArtifactId] = useState("");
  const [expandedArtifactId, setExpandedArtifactId] = useState("");
  const [adding, setAdding] = useState(false);
  const [addError, setAddError] = useState("");

  const loadControllerRef = useRef<AbortController | null>(null);
  const addControllerRef = useRef<AbortController | null>(null);
  const addingRef = useRef(false);
  const projectIdRef = useRef(projectId);
  const canvasIdRef = useRef(activeCanvasId);
  const canvasKindRef = useRef(activeCanvasKind);
  const selectedArtifactIdRef = useRef(selectedArtifactId);

  projectIdRef.current = projectId;
  canvasIdRef.current = activeCanvasId;
  canvasKindRef.current = activeCanvasKind;
  selectedArtifactIdRef.current = selectedArtifactId;

  useEffect(
    () => () => {
      loadControllerRef.current?.abort();
      addControllerRef.current?.abort();
      addingRef.current = false;
    },
    [],
  );

  useEffect(() => {
    if (open) {
      return;
    }
    loadControllerRef.current?.abort();
    addControllerRef.current?.abort();
    addingRef.current = false;
    setQueryInput("");
    setQuery("");
    setPage(1);
    setItems([]);
    setTotal(0);
    setLoadState("idle");
    setLoadError("");
    setRetryNonce(0);
    setSelectedArtifactId("");
    setExpandedArtifactId("");
    setAdding(false);
    setAddError("");
  }, [open]);

  useEffect(() => {
    if (!open) {
      return;
    }
    if (!String(projectId ?? "").trim()) {
      setLoadState("error");
      setLoadError(zh ? "无法确定当前项目，引用已发布 PTS 已停用。" : "The current project could not be resolved.");
      return;
    }
    const controller = new AbortController();
    loadControllerRef.current?.abort();
    loadControllerRef.current = controller;
    setLoadState("loading");
    setLoadError("");
    listPublishedPts({ search: query, page, pageSize: PAGE_SIZE }, controller.signal)
      .then((result) => {
        if (controller.signal.aborted) {
          return;
        }
        setItems(result.items);
        setTotal(result.total);
        setLoadState(result.items.length > 0 ? "ready" : "empty");
        setSelectedArtifactId((previous) =>
          result.items.some((item) => item.artifact_id === previous) ? previous : "",
        );
      })
      .catch((error) => {
        if (controller.signal.aborted) {
          return;
        }
        setItems([]);
        setTotal(0);
        setLoadState("error");
        setLoadError(messageOf(error, zh ? "已发布 PTS 加载失败" : "Could not load published PTS"));
      });
    return () => controller.abort();
  }, [open, projectId, query, page, retryNonce, zh]);

  useEffect(() => {
    if (!open) {
      return;
    }
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key !== "Escape" || addingRef.current) {
        return;
      }
      event.preventDefault();
      onClose();
    };
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [open, onClose]);

  const applySearch = () => {
    setQuery(queryInput.trim());
    setPage(1);
    setSelectedArtifactId("");
    setAddError("");
  };

  const retryLoad = () => {
    setRetryNonce((previous) => previous + 1);
  };

  const selectedItem = items.find((item) => item.artifact_id === selectedArtifactId) ?? null;
  const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));
  const isAdding = adding;
  const canAdd = Boolean(selectedItem) && loadState === "ready" && !isAdding;

  const requestClose = () => {
    if (addingRef.current) {
      return;
    }
    onClose();
  };

  const handleAdd = async () => {
    const target = selectedItem;
    if (!target || addingRef.current) {
      return;
    }
    if (canvasKindRef.current !== "root") {
      setAddError(
        zh
          ? "当前不在主图，无法加入已发布 PTS。请返回主图后重试。"
          : "The main graph is not active. Return to the main graph and try again.",
      );
      return;
    }

    const expectedProjectId = String(projectIdRef.current ?? "").trim();
    const currentProjectId = getActiveRootProjectId();
    if (!expectedProjectId || !currentProjectId || currentProjectId !== expectedProjectId) {
      setAddError(
        zh
          ? "当前项目已切换，请关闭窗口后重新选择。"
          : "The current project changed. Close this dialog and select again.",
      );
      return;
    }

    addingRef.current = true;
    setAdding(true);
    setAddError("");
    addControllerRef.current?.abort();
    const controller = new AbortController();
    addControllerRef.current = controller;
    const requestCanvasId = canvasIdRef.current;
    try {
      const shell = await getPublishedPtsShell(target.artifact_id, controller.signal);
      if (controller.signal.aborted) {
        return;
      }
      if (
        shell.artifact_id !== target.artifact_id ||
        shell.pts_uuid !== target.pts_uuid ||
        Number(shell.published_version) !== target.published_version
      ) {
        throw new Error(
          zh
            ? "返回的发布标识与所选版本不一致，已拒绝加入。"
            : "The returned publication does not match the selected version.",
        );
      }
      if (
        projectIdRef.current !== expectedProjectId ||
        getActiveRootProjectId() !== expectedProjectId ||
        canvasIdRef.current !== requestCanvasId ||
        canvasKindRef.current !== "root" ||
        selectedArtifactIdRef.current !== target.artifact_id
      ) {
        throw new Error(
          zh
            ? "当前项目或画布已变化，未加入。请重新选择。"
            : "The project or canvas changed. Nothing was added; please select again.",
        );
      }

      const createdNodeId = addPublishedPtsShell({ expectedProjectId, shell });
      if (!createdNodeId) {
        throw new Error(
          zh
            ? "当前主图或项目不匹配，未加入已发布 PTS。"
            : "The active main graph or project no longer matches; nothing was added.",
        );
      }
      onAdded?.(createdNodeId);
      onClose();
    } catch (error) {
      if (controller.signal.aborted) {
        return;
      }
      setAddError(messageOf(error, zh ? "加入失败，请重试" : "Could not add the published PTS"));
    } finally {
      if (!controller.signal.aborted) {
        addingRef.current = false;
        setAdding(false);
      }
    }
  };

  if (!open) {
    return null;
  }

  return createPortal(
    <div className="overlay-modal">
      <div
        className="overlay-panel published-pts-panel"
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        tabIndex={-1}
      >
        <div className="overlay-head">
          <div>
            <strong id={titleId}>{zh ? "引用已发布 PTS" : "Use published PTS"}</strong>
            <div className="published-pts-subtitle">
              {zh
                ? "从其他项目已发布的版本中选择一个，加入当前主图草稿；不会自动保存或修改来源项目。"
                : "Pick one published version from another project. It is added to the current main-graph draft only."}
            </div>
          </div>
          <button
            type="button"
            className="drawer-close-btn"
            onClick={requestClose}
            disabled={isAdding}
          >
            {zh ? "关闭" : "Close"}
          </button>
        </div>

        <div className="overlay-filters">
          <div className="search-row published-pts-search-row">
            <input
              placeholder={
                zh
                  ? "按名称、来源项目或产品检索（回车确认）"
                  : "Search by name, source project, or product (press Enter)"
              }
              value={queryInput}
              onChange={(event) => setQueryInput(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === "Enter") {
                  event.preventDefault();
                  applySearch();
                }
              }}
              disabled={isAdding}
            />
            <button type="button" className="search-btn" onClick={applySearch} disabled={isAdding}>
              {zh ? "检索" : "Search"}
            </button>
          </div>
          <div className="published-pts-hint">
            {zh
              ? "不同保存版本会分别列出；加入时固定使用所选发布版本，不跟随最新或激活版本。"
              : "Each saved version is listed separately. The selected publication is pinned; latest/active is never followed."}
          </div>
        </div>

        <div className="overlay-table published-pts-body">
          {loadState === "loading" && (
            <div className="published-pts-status" role="status">
              {zh ? "正在加载已发布 PTS..." : "Loading published PTS..."}
            </div>
          )}

          {loadState === "error" && (
            <div className="published-pts-status published-pts-error">
              <p role="alert">{loadError}</p>
              <button type="button" className="pm-link-btn" onClick={retryLoad} disabled={isAdding}>
                {zh ? "重试加载" : "Retry"}
              </button>
            </div>
          )}

          {loadState === "empty" && (
            <div className="published-pts-status" role="status">
              {query
                ? zh
                  ? "没有匹配的已发布 PTS，请调整检索条件。"
                  : "No published PTS matches this search."
                : zh
                  ? "暂无已发布的 PTS。请先在来源项目中成功发布。"
                  : "No published PTS is available yet. Publish one from a source project first."}
            </div>
          )}

          {loadState === "ready" && (
            <ul className="published-pts-list">
              {items.map((item) => {
                const selected = item.artifact_id === selectedArtifactId;
                const sourceName =
                  item.source_project_name ||
                  (zh ? "未命名来源项目" : "Unnamed source project");
                const productNames = item.products.map((product) => productLabel(product));
                return (
                  <li
                    key={item.artifact_id}
                    className={`published-pts-item ${selected ? "selected" : ""}`}
                  >
                    <label className="published-pts-item-main">
                      <input
                        type="radio"
                        name="published-pts-selection"
                        checked={selected}
                        disabled={isAdding}
                        onChange={() => {
                          setSelectedArtifactId(item.artifact_id);
                          setAddError("");
                        }}
                        aria-label={`${item.name || (zh ? "未命名 PTS" : "Unnamed PTS")} · ${sourceName} · ${formatSourceVersion(
                          item,
                          zh,
                        )} · ${zh ? "发布版本" : "Published version"} v${item.published_version}`}
                      />
                      <span className="published-pts-item-body">
                        <span className="published-pts-title-row">
                          <span className="published-pts-name">
                            {item.name || (zh ? "未命名 PTS" : "Unnamed PTS")}
                          </span>
                          <span className="published-pts-badges">
                            <span className="published-pts-badge">
                              {zh ? "来源" : "Source"}: {sourceName}
                            </span>
                            <span className="published-pts-badge">
                              {formatSourceVersion(item, zh)}
                            </span>
                            <span className="published-pts-badge published-pts-badge--version">
                              {zh ? "发布版本" : "Published version"} v{item.published_version}
                            </span>
                          </span>
                        </span>
                        <span className="published-pts-products">
                          <span className="published-pts-products-label">
                            {zh
                              ? `产品 (${item.product_count})`
                              : `Products (${item.product_count})`}
                          </span>
                          <span className="published-pts-product-list">
                            {productNames.length > 0
                              ? productNames.join(zh ? "、" : ", ")
                              : zh
                                ? "无外部产品"
                                : "No external products"}
                          </span>
                        </span>
                      </span>
                    </label>

                    <div className="published-pts-details">
                      <button
                        type="button"
                        className="published-pts-details-toggle"
                        aria-expanded={expandedArtifactId === item.artifact_id}
                        onClick={() => {
                          setExpandedArtifactId((previous) =>
                            previous === item.artifact_id ? "" : item.artifact_id,
                          );
                        }}
                      >
                        {expandedArtifactId === item.artifact_id
                          ? zh
                            ? "收起来源与标识详情"
                            : "Hide source and identity details"
                          : zh
                            ? "来源与标识详情"
                            : "Source and identity details"}
                      </button>
                      {expandedArtifactId === item.artifact_id && (
                        <dl>
                          <div>
                            <dt>{zh ? "来源项目" : "Source project"}</dt>
                            <dd>{sourceName}</dd>
                          </div>
                          <div>
                            <dt>{zh ? "保存版本" : "Saved version"}</dt>
                            <dd>{item.source_version != null ? `v${item.source_version}` : "—"}</dd>
                          </div>
                          <div>
                            <dt>{zh ? "发布版本" : "Published version"}</dt>
                            <dd>v{item.published_version}</dd>
                          </div>
                          <div>
                            <dt>{zh ? "发布记录 ID" : "Artifact ID"}</dt>
                            <dd className="published-pts-mono">{item.artifact_id}</dd>
                          </div>
                          <div>
                            <dt>PTS UUID</dt>
                            <dd className="published-pts-mono">{item.pts_uuid}</dd>
                          </div>
                          {item.source_model_version_id && (
                            <div>
                              <dt>{zh ? "来源版本记录" : "Source version record"}</dt>
                              <dd className="published-pts-mono">{item.source_model_version_id}</dd>
                            </div>
                          )}
                          {item.products.length > 0 && (
                            <div>
                              <dt>{zh ? "产品端口" : "Product ports"}</dt>
                              <dd>
                                <ul className="published-pts-port-list">
                                  {item.products.map((product, index) => (
                                    <li
                                      key={`${product.product_key || product.flow_uuid || product.name}-${index}`}
                                    >
                                      <span>{productLabel(product)}</span>
                                      <span className="published-pts-mono">
                                        {zh ? "流" : "flow"}: {product.flow_uuid || "—"}
                                        {product.source_node_id
                                          ? ` · ${zh ? "节点" : "node"}: ${product.source_node_id}`
                                          : ""}
                                        {product.source_port_id
                                          ? ` · ${zh ? "端口" : "port"}: ${product.source_port_id}`
                                          : ""}
                                      </span>
                                    </li>
                                  ))}
                                </ul>
                              </dd>
                            </div>
                          )}
                        </dl>
                      )}
                    </div>
                  </li>
                );
              })}
            </ul>
          )}
        </div>

        {addError && (
          <div className="published-pts-add-error" role="alert">
            {addError}
          </div>
        )}

        <div className="overlay-pagination">
          <span>
            {zh
              ? `第 ${page} / ${totalPages} 页，共 ${total} 条`
              : `Page ${page} / ${totalPages}, ${total} items`}
          </span>
          <div className="overlay-pagination-actions">
            <button
              type="button"
              className="ghost-btn"
              disabled={page <= 1 || isAdding}
              onClick={() => {
                setPage(1);
                setSelectedArtifactId("");
                setAddError("");
              }}
            >
              {zh ? "首页" : "First"}
            </button>
            <button
              type="button"
              className="ghost-btn"
              disabled={page <= 1 || isAdding}
              onClick={() => {
                setPage((previous) => Math.max(1, previous - 1));
                setSelectedArtifactId("");
                setAddError("");
              }}
            >
              {zh ? "上一页" : "Prev"}
            </button>
            <button
              type="button"
              className="ghost-btn"
              disabled={page >= totalPages || isAdding}
              onClick={() => {
                setPage((previous) => previous + 1);
                setSelectedArtifactId("");
                setAddError("");
              }}
            >
              {zh ? "下一页" : "Next"}
            </button>
          </div>
        </div>

        <div className="published-pts-actions">
          <span className="published-pts-selection-hint">
            {selectedItem
              ? zh
                ? `已选择：${selectedItem.name || "未命名 PTS"} · 发布版本 v${selectedItem.published_version}`
                : `Selected: ${selectedItem.name || "Unnamed PTS"} · published version v${selectedItem.published_version}`
              : zh
                ? "请先选择一个具体发布版本"
                : "Select one specific published version first"}
          </span>
          <div className="published-pts-action-buttons">
            <button type="button" className="pm-ghost-btn" onClick={requestClose} disabled={isAdding}>
              {zh ? "取消" : "Cancel"}
            </button>
            <button
              type="button"
              className="pm-primary-btn"
              onClick={() => void handleAdd()}
              disabled={!canAdd}
            >
              {isAdding
                ? zh
                  ? "正在加入..."
                  : "Adding..."
                : zh
                  ? "加入当前项目"
                  : "Add to current project"}
            </button>
          </div>
        </div>
      </div>
    </div>,
    document.body,
  );
}
