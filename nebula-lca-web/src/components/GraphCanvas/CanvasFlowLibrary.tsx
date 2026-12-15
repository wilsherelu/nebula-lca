import { useEffect, useState } from "react";
import { getApiBase } from "../../apiBase";
import type { FlowPort } from "../../model/node";
import { useLcaGraphStore } from "../../store/lcaGraphStore";
import "./CanvasFlowLibrary.css";

type Props = {
  onClose: () => void;
  onInsert: (port: FlowPort) => void;
};

type CatalogFlow = {
  flow_id: string;
  flow_name: string;
  flow_name_en?: string | null;
  type: "product_flow" | "waste_flow" | "intermediate_flow";
  unit: string;
  unit_group?: string | null;
  tidas_unit_group?: string | null;
  source?: string | null;
  source_namespace?: string | null;
  source_version?: string | null;
  version_label?: string | null;
  tidas_flow_property_uuid?: string | null;
  flow_property_version?: string | null;
  unit_group_uuid?: string | null;
  unit_group_version?: string | null;
};

type FlowSearch = { search: string; page: number };
type FlowPage = { items: CatalogFlow[]; total: number };

const PAGE_SIZE = 20;

function toInputPort(flow: CatalogFlow): FlowPort {
  const suffix = globalThis.crypto?.randomUUID?.() ?? Math.random().toString(36).slice(2);
  return {
    id: `input_${suffix}`,
    flowUuid: flow.flow_id,
    name: flow.flow_name || flow.flow_name_en || flow.flow_id,
    flowNameEn: flow.flow_name_en || undefined,
    unit: flow.unit,
    unitGroup: flow.unit_group || flow.tidas_unit_group || undefined,
    flowSourceNamespace: flow.source_namespace || undefined,
    flowVersion: flow.source_version || undefined,
    flowPropertyUuid: flow.tidas_flow_property_uuid || undefined,
    flowPropertyVersion: flow.flow_property_version || undefined,
    unitGroupUuid: flow.unit_group_uuid || undefined,
    unitGroupVersion: flow.unit_group_version || undefined,
    sourceSystem: flow.source || undefined,
    metadata: { flow_subtype: flow.type },
    amount: 0,
    isProduct: false,
    direction: "input",
    type: "technosphere",
    showOnNode: true,
  };
}

export function CanvasFlowLibrary({ onClose, onInsert }: Props) {
  const language = useLcaGraphStore((state) => state.uiLanguage);
  const t = (zh: string, en: string) => language === "zh" ? zh : en;
  const [query, setQuery] = useState("");
  const [request, setRequest] = useState<FlowSearch>({ search: "", page: 1 });
  const [response, setResponse] = useState<{ request: FlowSearch; data: FlowPage | null } | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    const params = new URLSearchParams({
      type: "intermediate_flow",
      page: String(request.page),
      page_size: String(PAGE_SIZE),
    });
    if (request.search) params.set("search", request.search);

    async function searchFlows() {
      try {
        const reply = await fetch(`${getApiBase()}/flows?${params}`, { signal: controller.signal });
        if (!reply.ok) throw new Error(`Flow search failed (${reply.status})`);
        const data = await reply.json() as FlowPage;
        if (!Array.isArray(data?.items) || !Number.isFinite(data.total)) {
          throw new Error("Invalid flow catalog response");
        }
        if (!controller.signal.aborted) setResponse({ request, data });
      } catch {
        if (!controller.signal.aborted) setResponse({ request, data: null });
      }
    }

    void searchFlows();
    return () => controller.abort();
  }, [request]);

  const current = response?.request === request ? response : null;
  const data = current?.data;
  const totalPages = Math.max(1, Math.ceil((data?.total ?? 0) / PAGE_SIZE));
  const title = t("流库", "Flow library");
  const searchLabel = t("按名称或 UUID 搜索", "Search by name or UUID");

  return (
    <section
      className="canvas-flow-library nodrag nopan nowheel"
      aria-label={title}
      onPointerDown={(event) => event.stopPropagation()}
      onClick={(event) => event.stopPropagation()}
      onKeyDown={(event) => {
        if (event.key === "Escape") {
          event.stopPropagation();
          onClose();
        }
      }}
    >
      <header className="canvas-flow-library__header">
        <h2>{title}</h2>
        <button
          className="canvas-flow-library__close"
          type="button"
          aria-label={t("关闭流库", "Close flow library")}
          onClick={onClose}
        >
          <span aria-hidden="true">×</span>
        </button>
      </header>
      <form
        className="canvas-flow-library__search"
        aria-label={searchLabel}
        onSubmit={(event) => {
          event.preventDefault();
          setRequest({ search: query.trim(), page: 1 });
        }}
      >
        <input
          type="search"
          value={query}
          aria-label={searchLabel}
          placeholder={searchLabel}
          onChange={(event) => setQuery(event.currentTarget.value)}
        />
        <button type="submit">{t("搜索", "Search")}</button>
      </form>
      <div className="canvas-flow-library__body" aria-busy={current === null}>
        {current === null && (
          <p className="canvas-flow-library__feedback" role="status">{t("正在加载中间流…", "Loading intermediate flows…")}</p>
        )}
        {current && !data && (
          <div className="canvas-flow-library__feedback" role="alert">
            <p>{t("暂时无法加载中间流。", "Could not load intermediate flows.")}</p>
            <button type="button" onClick={() => setRequest({ ...request })}>{t("重试", "Retry")}</button>
          </div>
        )}
        {data?.items.length === 0 && (
          <p className="canvas-flow-library__feedback" role="status">{t("未找到匹配的中间流。", "No matching intermediate flows.")}</p>
        )}
        {data && data.items.length > 0 && (
          <ul className="canvas-flow-library__results">
            {data.items.map((flow) => {
              const name = (language === "en" && flow.flow_name_en) || flow.flow_name || flow.flow_name_en || flow.flow_id;
              const source = flow.source === "tidas_bundle_import" ? t("TIDAS 导入", "TIDAS import") : flow.source;
              const details = [flow.unit, source, flow.version_label || flow.source_version].filter(Boolean);
              return (
                <li key={JSON.stringify([flow.flow_id, flow.source_namespace, flow.source_version])}>
                  <button
                    className="canvas-flow-library__flow"
                    type="button"
                    title={`${name} · ${flow.flow_id}`}
                    draggable
                    onClick={() => onInsert(toInputPort(flow))}
                    onDragStart={(event) => {
                      event.dataTransfer.effectAllowed = "copy";
                      event.dataTransfer.setData("application/lca-intermediate-flow", JSON.stringify(toInputPort(flow)));
                    }}
                  >
                    <span>{name}</span>
                    {details.length > 0 && <small>{details.join(" · ")}</small>}
                  </button>
                </li>
              );
            })}
          </ul>
        )}
      </div>
      {data && (totalPages > 1 || request.page > 1) && (
        <footer className="canvas-flow-library__pagination">
          <button
            type="button"
            disabled={request.page <= 1}
            onClick={() => setRequest({ ...request, page: request.page - 1 })}
          >
            {t("上一页", "Previous")}
          </button>
          <span aria-live="polite">{request.page} / {totalPages}</span>
          <button
            type="button"
            disabled={request.page >= totalPages}
            onClick={() => setRequest({ ...request, page: request.page + 1 })}
          >
            {t("下一页", "Next")}
          </button>
        </footer>
      )}
    </section>
  );
}
