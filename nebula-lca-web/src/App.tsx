import { getApiBase } from "./apiBase";
import nebulaLogoUrl from "./assets/nebula-logo.png";
import {
  assessCalculationCoverage,
  classifyRunEndpointFailure,
  formatCalculationCoverageNotice,
  readProductIndicatorValue,
  targetQuantityInProductUnits,
} from "./services/calculationPresentation";
import {
  findClimateChangeIndicatorIndex,
  formatRunIssue,
  formatRunWarningBanner,
  getRunIssuePresentation,
  getRunIssueAssociationTarget,
  getRunProcessCount,
} from "./resultAnalysis";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { GraphCanvas } from "./components/GraphCanvas/GraphCanvas";
import { startTransition } from "react";
import { FlowBalanceDialog } from "./components/Inspector/FlowBalanceDialog";
import { InspectorPanel } from "./components/Inspector/InspectorPanel";
import { PtsPortEditorDialog } from "./components/Inspector/PtsPortEditorDialog";
import { PtsVersionHistoryDialog } from "./components/Inspector/PtsVersionHistoryDialog";
import { ReactFlowProvider } from "@xyflow/react";
import { NodePalette } from "./components/NodePalette/NodePalette";
import { UnitProcessImportDialog } from "./components/NodePalette/UnitProcessImportDialog";
import { ProjectManagement, projectMetadataPayload, type CreateProjectForm, type SourcePolicy, type TidasRepairTarget } from "./components/ProjectManagement/ProjectManagement";
import { portsForDirection, type LcaGraphPayload } from "./model/exchange";
import { usesManualAllocation, type FlowPort, type LcaNodeKind, type ProcessMode } from "./model/node";
import {
  buildEditorHandoffReturnUrl,
  buildEditorHandoffSearch,
  clearEditorHandoffCandidate,
  parseEditorHandoffRequest,
  persistEditorHandoffCandidate,
  restoreEditorHandoffCandidate,
  validateNebulaOneReturnOrigin,
  type EditorHandoffCandidate,
} from "./services/editorHandoff";
import { resolvePtsResultPort } from "./services/ptsProductResults";
import { useLcaGraphStore } from "./store/lcaGraphStore";

type ModelCreateResponse = {
  project_id: string;
  version: number;
  created_at: string;
  created_new_version?: boolean;
  graph_hash?: string | null;
  message?: string | null;
  pts_compile_count?: number;
  pts_compiled_uuids?: string[];
  pts_failed_count?: number;
  pts_failed_items?: Array<Record<string, unknown>>;
  graph_repair_count?: number;
  graph?: LcaGraphPayload;
};

type ModelVersionResponse = {
  project_id: string;
  version: number;
  graph_hash?: string | null;
  graph: LcaGraphPayload;
  created_at: string;
  name?: string | null;
  project_name?: string | null;
  source_policy?: SourcePolicy | null;
  allowed_lcia_scope?: string | null;
  flow_name_sync_needed?: boolean;
  outdated_flow_refs_count?: number;
  outdated_flow_ref_examples?: Array<Record<string, unknown>>;
  project_integrity?: Record<string, unknown> | null;
};

type PtsResourceResponse = {
  project_id: string;
  pts_uuid: string;
  name?: string | null;
  pts_node_id?: string | null;
  latest_graph_hash?: string | null;
  compiled_graph_hash?: string | null;
  latest_compile_version?: number | null;
  latest_published_version?: number | null;
  active_published_version?: number | null;
  published_at?: string | null;
  ports_policy?: Record<string, unknown>;
  shell_node?: Record<string, unknown>;
  pts_graph?: LcaGraphPayload | Record<string, unknown>;
};

type PtsCompileResponse = {
  compile_id: string;
  project_id: string;
  pts_node_id: string;
  pts_uuid: string;
  graph_hash: string;
  compile_version?: number | null;
  cached?: boolean;
  ok: boolean;
  errors: string[];
  warnings: string[];
  matrix_size: number;
  invertible: boolean;
  artifact: Record<string, unknown>;
  external_preview?: Record<string, unknown>;
};

type PtsPackFinalizeResponse = {
  compile_id?: string | null;
  compile_version?: number | null;
  published_artifact_id: string;
  published_version: number;
  active_published_version?: number | null;
  graph_hash?: string | null;
  port_id_map?: Record<string, string> | null;
  shell_node?: Record<string, unknown> | null;
  shell_inputs?: Array<Record<string, unknown>> | null;
  shell_outputs?: Array<Record<string, unknown>> | null;
  resource?: PtsResourceResponse | null;
  warnings?: unknown[] | null;
  defaultVisiblePortIds?: string[] | null;
  default_visible_port_ids?: string[] | null;
};

type PtsUnpackResponse = {
  project_id?: string | null;
  pts_uuid?: string | null;
  pts_node_id?: string | null;
  pts_graph?: LcaGraphPayload | Record<string, unknown> | null;
  shell_node?: Record<string, unknown> | null;
  resource?: PtsResourceResponse | null;
};

type PtsVersionItem = {
  id: string;
  graph_hash: string;
  version?: number | null;
  created_at: string;
  updated_at: string;
  ok?: boolean | null;
  matrix_size?: number | null;
  invertible?: boolean | null;
  source_compile_id?: string | null;
  source_compile_version?: number | null;
};

type PtsCompileHistoryResponse = {
  project_id: string;
  pts_uuid: string;
  items: PtsVersionItem[];
};

type PtsPublishedHistoryResponse = {
  project_id: string;
  pts_uuid: string;
  active_published_version?: number | null;
  items: PtsVersionItem[];
};

type PtsPortsResponse = {
  project_id: string;
  pts_uuid: string;
  pts_node_id?: string | null;
  graph_hash?: string | null;
  published_version?: number | null;
  source_compile_version?: number | null;
  ports?: {
    inputs?: Array<Record<string, unknown>>;
    outputs?: Array<Record<string, unknown>>;
    elementary?: Array<Record<string, unknown>>;
  };
};

type ProjectResponse = {
  project_id: string;
  name: string;
  functional_unit?: string | null;
  created_at: string;
  latest_version: number | null;
  latest_version_created_at: string | null;
  source_policy?: SourcePolicy | null;
};
type ProjectListPagedResponse = {
  items: ProjectResponse[];
  total: number;
  page: number;
  page_size: number;
};
type RunResponse = {
  run_id: string;
  status: string;
  summary: Record<string, unknown>;
  tiangong_like_input?: Record<string, unknown>;
  lci_result: Record<string, unknown>;
};

type ProductResultRow = {
  resultColumn: number;
  productKey: string;
  viewKey: string;
  matchKey: string;
  processUuid: string;
  rawProcessUuid: string;
  processName: string;
  processLocation?: string;
  productPortId: string;
  productFlowUuid: string;
  productName: string;
  isReferenceProduct: boolean;
  unit: string;
  unitGroup?: string;
  sourceUnitGroup?: string;
  sourceReferenceUnit?: string;
  unitGroupSwitchFactor?: number;
  flowDefaultUnit?: string;
  flowDefaultUnitGroup?: string;
  resultFactorToFlowDefaultUnit?: number;
  ptsProcessName?: string;
};

type IndicatorDisplayRow = {
  idx: number;
  method: string;
  name: string;
  unit: string;
  selectedValue: number | null;
};

type UnitDefinitionRow = {
  unit_group: string;
  unit_name: string;
  factor_to_reference: number;
  is_reference: boolean;
};

type PtsModelingWarning = {
  code: string;
  severity: string;
  message: string;
  ptsUuid?: string;
  ptsNodeId?: string;
  nodeName?: string;
  expectedTotal?: number;
  actualTotal?: number;
  evidence: unknown[];
};
type PtsDefaultVisiblePortHint = {
  direction: "input" | "output";
  flowUuid: string;
  name?: string;
  sourceProcessUuid?: string;
  sourceProcessName?: string;
  sourceNodeId?: string;
};
type ResultUnitMode = "defined" | "reference";
type ResultProductViewMode = "target_total" | "unit_product";

type SaveMode = "manual" | "auto" | "interval";
type MessageLevel = "success" | "warning" | "error" | "info";
type AppMode = "management" | "editor";
type MissingProductNode = { nodeId: string; processUuid: string; name: string };
type FlowNameSyncState = {
  needed: boolean;
  outdatedCount: number;
  examples: Array<Record<string, unknown>>;
};
type ProjectIntegrityIssue = {
  kind: string;
  reason: string;
  nodeId?: string;
  nodeName?: string;
  ptsUuid?: string;
  autoRepairable: boolean;
};
type ProjectIntegritySummary = {
  ok: boolean;
  issueCount: number;
  autoRepairable: boolean;
  issues: ProjectIntegrityIssue[];
};

const isPtsPublishedArtifactRaceError = (errorText: string): boolean => {
  const normalized = String(errorText ?? "").toLowerCase();
  return (
    normalized.includes("pts_published_artifact_required_for_main_graph_save") ||
    normalized.includes("pts_published_artifact_not_found") ||
    normalized.includes("published artifact") ||
    normalized.includes("存在未发布的 pts") ||
    normalized.includes("请先在 pts 编辑界面完成发布")
  );
};

type ProjectTargetQuantityMode = "functional_unit" | "custom";

type ProjectTargetProductConfig = {
  processUuid: string;
  flowUuid: string;
  quantityMode: ProjectTargetQuantityMode;
  quantity: number;
  unit?: string;
};

const API_BASE = getApiBase();
const APP_DEBUG = Boolean(import.meta.env.VITE_DEBUG);
const debugPts = (scope: string, payload?: unknown) => {
  if (!APP_DEBUG) {
    return;
  }
  if (payload === undefined) {
    console.info(`[PTS_DEBUG] ${scope}`);
    return;
  }
  console.info(`[PTS_DEBUG] ${scope}`, payload);
};
const API_BASE_NO_PREFIX = API_BASE.replace(/\/api$/, "");
const DEFAULT_PROJECT_NAME = "测试项目";
const CURRENT_PROJECT_KEY = "nebula:current_project_id";
const FLOW_ANIM_KEY = "nebula:flow_animation_enabled";
const AUTO_POPUP_KEY = "nebula:auto_popup_enabled";
const UNIT_AUTOSCALE_KEY = "nebula:unit_autoscale_enabled";
const UI_LANG_KEY = "nebula:ui_language";
const AUTO_SAVE_DEBOUNCE_MS = 8000;
const LOCAL_DRAFT_SAVE_DEBOUNCE_MS = 200;
const INTERVAL_SAVE_MS = 60000;
const draftKey = (projectId: string) => `nebula:${projectId}:draft`;
const snapshotKey = (projectId: string) => `nebula:${projectId}:snapshot`;
const LATEST_PROJECT_CACHE_SCHEMA = "v4";
const latestProjectCacheKey = (projectId: string) => `nebula:${projectId}:latest:${LATEST_PROJECT_CACHE_SCHEMA}`;
const latestProjectCacheGeneration = new Map<string, number>();
const getLatestProjectCacheGeneration = (projectId: string): number =>
  latestProjectCacheGeneration.get(projectId) ?? 0;

type LatestProjectCacheEntry = {
  etag: string;
  payload: ModelVersionResponse;
  cachedAt: number;
};

const readLatestProjectCache = (projectId: string): LatestProjectCacheEntry | null => {
  try {
    const raw = localStorage.getItem(latestProjectCacheKey(projectId));
    if (!raw) {
      return null;
    }
    const parsed = JSON.parse(raw) as Partial<LatestProjectCacheEntry> | null;
    if (!parsed || typeof parsed !== "object") {
      return null;
    }
    if (typeof parsed.etag !== "string" || !parsed.etag.trim() || !parsed.payload || typeof parsed.payload !== "object") {
      return null;
    }
    return {
      etag: parsed.etag,
      payload: parsed.payload as ModelVersionResponse,
      cachedAt: Number(parsed.cachedAt ?? Date.now()),
    };
  } catch {
    return null;
  }
};

const writeLatestProjectCache = (projectId: string, entry: LatestProjectCacheEntry) => {
  try {
    localStorage.setItem(latestProjectCacheKey(projectId), JSON.stringify(entry));
  } catch {
    // ignore
  }
};

const clearLatestProjectCache = (projectId: string) => {
  latestProjectCacheGeneration.set(projectId, getLatestProjectCacheGeneration(projectId) + 1);
  try {
    localStorage.removeItem(latestProjectCacheKey(projectId));
  } catch {
    // ignore
  }
};
const PROJECT_ROUTE_PREFIX = "/projects/";

const getProjectIdFromPathname = (pathname: string): string => {
  const normalized = String(pathname ?? "").trim();
  if (!normalized.startsWith(PROJECT_ROUTE_PREFIX)) {
    return "";
  }
  const suffix = normalized.slice(PROJECT_ROUTE_PREFIX.length).split("/")[0] ?? "";
  try {
    return decodeURIComponent(suffix).trim();
  } catch {
    return suffix.trim();
  }
};

const buildProjectPathname = (projectId: string): string =>
  projectId ? `${PROJECT_ROUTE_PREFIX}${encodeURIComponent(projectId)}` : "/";

const buildProjectTargetMatchKey = (processUuid: string, flowUuid: string): string =>
  `${String(processUuid ?? "").trim()}::${String(flowUuid ?? "").trim()}`;
const normalizeSourcePolicy = (value: unknown): SourcePolicy => {
  if (value === "tidas_compliant" || value === "ecoinvent_strict" || value === "explicit_mapped_mixed") {
    return value;
  }
  return "open_mixed";
};

const formatTargetProductDisplayLabel = (
  productName: string,
  processName: string,
  ptsProcessName?: string,
): string => {
  const cleanProductName = String(productName ?? "").trim();
  const cleanProcessName = String(processName ?? "").trim();
  const cleanPtsProcessName = String(ptsProcessName ?? "").trim();
  if (cleanPtsProcessName) {
    const ptsMarker = `@${cleanPtsProcessName}`;
    if (cleanProductName.includes(ptsMarker)) {
      return cleanProductName;
    }
    const atIndex = cleanProductName.lastIndexOf("@");
    if (atIndex >= 0) {
      const base = cleanProductName.slice(0, atIndex).trim();
      const suffix = cleanProductName.slice(atIndex).trim();
      return `${base}${ptsMarker} ${suffix}`;
    }
    if (cleanProcessName && cleanProcessName !== cleanPtsProcessName) {
      return `${cleanProductName} ${ptsMarker} @ ${cleanProcessName}`;
    }
    return `${cleanProductName} @ ${cleanPtsProcessName}`;
  }
  if (cleanProductName.includes("@")) {
    return cleanProductName;
  }
  return cleanProcessName ? `${cleanProductName} @ ${cleanProcessName}` : cleanProductName;
};

const parseTargetProductQuantity = (value: string): number => {
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 1;
};

const parseFunctionalUnitQuantity = (functionalUnit: string): number => {
  const match = String(functionalUnit ?? "").trim().match(/^([0-9]+(?:\.[0-9]+)?)/);
  if (!match) {
    return 1;
  }
  return parseTargetProductQuantity(match[1] ?? "1");
};

const resolveFunctionalTargetUnit = (
  functionalUnit: string,
  metadata: unknown,
  unitDefinitions: readonly UnitDefinitionRow[],
  productUnit?: string,
): string => {
  if (metadata && typeof metadata === "object" && "unit" in metadata && typeof metadata.unit === "string" && metadata.unit.trim()) {
    return metadata.unit.trim();
  }
  const token = functionalUnit.trim().match(/^\d+(?:\.\d+)?\s+(\S+)/)?.[1] ?? "";
  // Older projects use free text here. A product name alone does not establish a unit.
  return token === productUnit || unitDefinitions.some((row) => row.unit_name === token) ? token : "";
};

const readProjectTargetProductConfig = (graph?: LcaGraphPayload | null): ProjectTargetProductConfig | null => {
  const metadata = (graph?.metadata as { project_preferences?: { target_product?: Record<string, unknown> } } | undefined)
    ?.project_preferences;
  const raw = metadata?.target_product;
  if (!raw || typeof raw !== "object") {
    return null;
  }
  const processUuid = String(raw.process_uuid ?? raw.processUuid ?? "").trim();
  const flowUuid = String(raw.flow_uuid ?? raw.flowUuid ?? "").trim();
  const legacyProductKey = String(raw.product_key ?? raw.productKey ?? "").trim();
  const quantityRaw = Number(raw.quantity ?? 1);
  const unit = String(raw.unit ?? raw.quantity_unit ?? raw.quantityUnit ?? "").trim() || undefined;
  const quantityModeRaw = String(raw.quantity_mode ?? raw.quantityMode ?? (raw.lock_to_functional_unit ? "functional_unit" : "custom")).trim();
  const quantityMode: ProjectTargetQuantityMode = quantityModeRaw === "functional_unit" ? "functional_unit" : "custom";
  if (!processUuid || !flowUuid) {
    if (!legacyProductKey.includes("::")) {
      return null;
    }
    const [legacyProcessUuid, legacyFlowUuid] = legacyProductKey.split("::");
    if (!legacyProcessUuid || !legacyFlowUuid) {
      return null;
    }
    return {
      processUuid: legacyProcessUuid,
      flowUuid: legacyFlowUuid,
      quantityMode,
      quantity: Number.isFinite(quantityRaw) && quantityRaw > 0 ? quantityRaw : 1,
      unit,
    };
  }
  if (!processUuid || !flowUuid) {
    return null;
  }
  return {
    processUuid,
    flowUuid,
    quantityMode,
    quantity: Number.isFinite(quantityRaw) && quantityRaw > 0 ? quantityRaw : 1,
    unit,
  };
};

export const reconcileProjectTargetProductConfig = (
  graph: LcaGraphPayload,
  config: ProjectTargetProductConfig | null,
): ProjectTargetProductConfig | null => {
  if (!config) {
    return null;
  }
  const candidates = (graph.nodes ?? []).flatMap((node) =>
    (node.outputs ?? [])
      .filter((port) => Boolean(port.isProduct))
      .map((port) => ({
        processUuid: String(node.process_uuid ?? "").trim(),
        flowUuid: String(port.flowUuid ?? "").trim(),
        hidden: Boolean(node.hidden),
        nodeKind: String(node.node_kind ?? ""),
      })),
  );
  const foregroundCandidates = candidates.filter(
    (item) => !item.hidden && item.nodeKind !== "lci_dataset",
  );
  if (foregroundCandidates.some((item) => item.processUuid === config.processUuid && item.flowUuid === config.flowUuid)) {
    return config;
  }
  const visibleFlowMatches = foregroundCandidates.filter(
    (item) => item.flowUuid === config.flowUuid,
  );
  if (visibleFlowMatches.length !== 1) {
    return null;
  }
  return { ...config, processUuid: visibleFlowMatches[0].processUuid };
};

const applyProjectTargetProductConfig = (
  graph: LcaGraphPayload,
  config: ProjectTargetProductConfig | null,
): LcaGraphPayload => {
  const nextMetadata = { ...(graph.metadata ?? {}) } as Record<string, unknown>;
  const projectPreferences =
    nextMetadata.project_preferences && typeof nextMetadata.project_preferences === "object"
      ? { ...(nextMetadata.project_preferences as Record<string, unknown>) }
      : {};
  if (config?.processUuid && config?.flowUuid) {
    projectPreferences.target_product = {
      process_uuid: config.processUuid,
      flow_uuid: config.flowUuid,
      quantity_mode: config.quantityMode,
      lock_to_functional_unit: config.quantityMode === "functional_unit",
      quantity: config.quantity,
      ...(config.unit ? { unit: config.unit } : {}),
    };
  } else {
    delete projectPreferences.target_product;
  }
  if (Object.keys(projectPreferences).length > 0) {
    nextMetadata.project_preferences = projectPreferences;
  } else {
    delete nextMetadata.project_preferences;
  }
  return {
    ...graph,
    metadata: nextMetadata,
  };
};

const getPtsSourceSnapshotIdentityKey = (
  direction: "input" | "output",
  port: Pick<
    FlowPort,
    "flowUuid" | "sourceProcessUuid" | "sourceProcessName" | "sourceNodeId" | "portKey" | "productKey"
  >,
): string => {
  if (direction === "output") {
    const portKey = String(port.portKey ?? "").trim();
    if (portKey) {
      return `port:${portKey}`;
    }
    const productKey = String(port.productKey ?? "").trim();
    if (productKey) {
      return `product:${productKey}`;
    }
    const sourceProcessUuid = String(port.sourceProcessUuid ?? "").trim();
    if (sourceProcessUuid) {
      return `${port.flowUuid}@@${sourceProcessUuid}`;
    }
    const sourceNodeId = String(port.sourceNodeId ?? "").trim();
    if (sourceNodeId) {
      return `${port.flowUuid}@@node:${sourceNodeId}`;
    }
    const sourceProcessName = String(port.sourceProcessName ?? "").trim();
    if (sourceProcessName) {
      return `${port.flowUuid}@@name:${sourceProcessName}`;
    }
  }
  return String(port.flowUuid ?? "").trim();
};

const mergePtsPortsWithRootOverrides = (
  direction: "input" | "output",
  basePorts: FlowPort[],
  currentPorts: FlowPort[],
  options?: { preserveVisibilityFromBase?: boolean },
): FlowPort[] => {
  const currentByKey = new Map(currentPorts.map((port) => [getPtsSourceSnapshotIdentityKey(direction, port), port]));
  return basePorts.map((port) => {
    const override = currentByKey.get(getPtsSourceSnapshotIdentityKey(direction, port));
    if (!override) {
      return { ...port };
    }
    return {
      ...port,
      showOnNode:
        options?.preserveVisibilityFromBase === true ? Boolean(port.showOnNode) : Boolean(override.showOnNode),
    };
  });
};

const detectMessageLevel = (message: string): MessageLevel => {
  const text = String(message ?? "").toLowerCase();
  const infoMarkers = [
    "已恢复项目",
    "已恢复草稿",
    "项目读取中",
    "正在切换到历史版本",
    "已到最早版本",
    "已到最新版本",
  ];
  if (infoMarkers.some((key) => text.includes(key))) {
    return "info";
  }
  const warningMarkers = ["警告", "告警", "warning", "warn"];
  if (warningMarkers.some((key) => text.includes(key))) {
    return "warning";
  }
  const successMarkers = ["完成", "成功", "已保存", "已创建", "saved", "complete", "completed", "success", "created"];
  if (successMarkers.some((key) => text.includes(key))) {
    return "success";
  }
  const errorMarkers = [
    "失败",
    "错误",
    "无效",
    "无法",
    "阻止",
    "必须",
    "missing",
    "invalid",
    "failed",
    "error",
    "forbidden",
    "blocked",
    "cannot",
  ];
  if (errorMarkers.some((key) => text.includes(key))) {
    return "error";
  }
  return "warning";
};

const translateStatusText = (message: string, uiLanguage: "zh" | "en"): string => {
  const raw = String(message ?? "").trim();
  if (!raw || uiLanguage !== "en") {
    return raw;
  }
  const exactMap = new Map<string, string>([
    ["项目读取中...", "Loading project..."],
    ["项目读取失败，已保留当前草稿。", "Failed to load project. The current draft was kept."],
    ["已到最早版本。", "Already at the earliest version."],
    ["已到最新版本。", "Already at the latest version."],
    ["已同步当前项目的 flow 名称。", "Flow names for the current project have been synced."],
    ["项目列表读取失败。", "Failed to load project list."],
    ["建模协作链接无效，未打开任何模型版本。", "The modeling handoff link is invalid. No model version was opened."],
    ["建模协作链接缺少明确版本，未自动打开最新版本。", "The modeling handoff is missing an exact version. The latest version was not opened."],
    ["当前建模协作要求新建专业模型，不能改用已有项目。", "This handoff requires a new professional model and cannot use an existing project."],
    ["当前建模协作已绑定明确项目，不能切换到其他项目。", "This handoff is bound to an exact project and cannot switch to another project."],
    ["当前建模协作已绑定明确项目，不能新建其他项目。", "This handoff is bound to an exact project and cannot create another project."],
    ["正在保存模型...", "Saving model..."],
    ["模型内容未变化，尚未生成可返回的新版本。", "The model is unchanged, so no new version is available to return."],
    ["模型已保存，但服务端未返回权威图哈希，无法返回 Nebula One。", "The model was saved, but the server did not return an authoritative graph hash. The handoff cannot return."],
    ["未配置 Nebula One 返回地址，当前不能返回。", "The Nebula One return origin is not configured."],
    ["请先手动保存并生成明确的新版本，再返回 Nebula One。", "Save an explicit new version before returning to Nebula One."],
    ["仅支持在主图中解封 PTS 节点。", "Only PTS nodes on the main graph can be unpacked."],
    ["当前 PTS 缺少 pts_uuid，无法解封。", "The current PTS is missing pts_uuid and cannot be unpacked."],
    ["正在解封 PTS...", "Unpacking PTS..."],
    [
      "PTS 解封完成，已尝试自动连接并保存主图。未连上的边可后续手动补连。",
      "PTS unpacked. The main graph was auto-connected and saved where possible. Unlinked edges can be connected manually later.",
    ],
    [
      "主图暂时不能运行：存在一个空白草稿 PTS。请双击进入该 PTS，补充内部节点和连线并发布后，再回到主图运行。",
      "The main graph cannot run yet because there is an empty draft PTS. Open that PTS, add internal nodes and edges, publish it, and then run the main graph again.",
    ],
    [
      "警告：当前过程未定义产品，已关闭清单分析，可稍后继续补充。",
      "Warning: the current process has no defined product. Inventory analysis was closed and can be completed later.",
    ],
    ["正在运行求解...", "Running calculation..."],
    ["仅在 PTS 编辑模式可执行该操作。", "This action is only available in PTS editing mode."],
    ["操作失败：未定位到当前 PTS。", "Action failed: current PTS could not be located."],
    ["操作失败：缺少项目 ID。", "Action failed: missing project ID."],
    ["仅在 PTS 编辑模式可执行保存。", "Save is only available in PTS editing mode."],
    ["仅在 PTS 编辑模式可查看版本历史。", "Version history is only available in PTS editing mode."],
    ["新建项目失败: 项目名称不能为空。", "Failed to create project: project name cannot be empty."],
    ["项目已删除", "Project deleted."],
    ["已初始化空白 PTS 草稿。", "Empty PTS draft initialized."],
    ["New Process 将在下一步接入。", "New Process will be connected in a later step."],
    ["New Flow 将在下一步接入。", "New Flow will be connected in a later step."],
    ["运行完成", "Run completed"],
  ]);
  const exact = exactMap.get(raw);
  if (exact) {
    return exact;
  }
  return raw
    .replace(/^无法连线：来源过程或目标过程不存在。$/, "Cannot connect: source or target process does not exist.")
    .replace(/^无法连线：不允许同一过程自连接。$/, "Cannot connect: self-loop connections are not allowed.")
    .replace(/^无法连线：LCI 不能直接连接到 LCI。$/, "Cannot connect: LCI cannot connect directly to LCI.")
    .replace(/^无法连线：LCI provider 仅可输出到 Unit\/PTS。$/, "Cannot connect: LCI provider can only output to Unit/PTS.")
    .replace(/^无法连线：LCI waste_sink 仅可接收 Unit\/PTS 输入。$/, "Cannot connect: LCI waste_sink only accepts Unit/PTS inputs.")
    .replace(/^无法连线：来源过程没有可显示的输出端口。$/, "Cannot connect: source process has no visible output port.")
    .replace(/^无法连线：产品流不能直接连接到产品流。$/, "Cannot connect: product flows cannot connect directly to product flows.")
    .replace(/^无法连线：非产品中间流不能直接连接到非产品中间流。$/, "Cannot connect: non-product intermediate flows cannot connect directly to non-product intermediate flows.")
    .replace(/^无法连线：非产品中间流只能关联唯一产品中间流。$/, "Cannot connect: a non-product intermediate flow can only associate with a single product intermediate flow.")
    .replace(/^无法连线：多源汇聚到单一输入时请使用市场过程。$/, "Cannot connect: use a market process when multiple sources converge to one input.")
    .replace(/^无法连线：多源与多汇并存时请插入市场过程。$/, "Cannot connect: insert a market process when multiple sources and multiple sinks coexist.")
    .replace(/^无法连线：市场过程只能处理单一中间流 UUID。$/, "Cannot connect: a market process can only handle a single intermediate flow UUID.")
    .replace(/^无法连线：市场过程输入只能连接已定义为产品的来源端口。$/, "Cannot connect: market-process inputs can only connect to source ports defined as products.")
    .replace(/^无法连线：流 UUID 缺失或非法，请先从数据库引用中间流或基本流。$/, "Cannot connect: flow UUID is missing or invalid. Please reference an intermediate or elementary flow from the database first.")
    .replace(/^已恢复项目:/, "Project restored:")
    .replace(/^已恢复草稿:/, "Draft restored:")
    .replace(/^项目为空:/, "Project is empty:")
    .replace(/^正在切换到历史版本 v(.+)\.\.\.$/, "Switching to historical version v$1...")
    .replace(/^版本 (.+) 不存在（可能已到最早\/最新边界）。$/, "Version $1 does not exist (possibly already at the earliest/latest boundary).")
    .replace(/^历史版本读取失败:/, "Failed to load historical version:")
    .replace(/^同步 flow 信息失败:/, "Failed to sync flow info:")
    .replace(/^PTS 独立保存失败:/, "Failed to save standalone PTS:")
    .replace(/^未保存：PTS 输出来源绑定缺失/, "Not saved: missing PTS output source bindings")
    .replace(/^未保存：PTS 内部连线数量校验失败/, "Not saved: PTS internal edge amount validation failed for")
    .replace(/^未保存：当前模型为空图/, "Not saved: current model graph is empty")
    .replace(/^已保存项目 /, "Saved project ")
    .replace(/^保存失败:/, "Save failed:")
    .replace(/^PTS 解封失败:/, "PTS unpack failed:")
    .replace(/^运行已阻止：PTS 输出来源绑定缺失/, "Run blocked: missing PTS output source bindings")
    .replace(/^运行已阻止：PTS 内部连线数量校验失败/, "Run blocked: PTS internal edge amount validation failed for")
    .replace(/^运行已阻止：process_uuid 重复/, "Run blocked: duplicate process_uuid found in")
    .replace(/^运行已阻止：产品单位组校验失败/, "Run blocked: product unit-group validation failed for")
    .replace(/^运行已阻止：LCI 校验失败/, "Run blocked: LCI validation failed for")
    .replace(/^运行已阻止：市场过程校验失败/, "Run blocked: market-process validation failed for")
    .replace(/^运行完成:/, "Run completed:")
    .replace(/^运行失败:/, "Run failed:")
    .replace(/^正在发布 PTS:/, "Publishing PTS:")
    .replace(/^正在保存编译 PTS:/, "Saving compiled PTS:")
    .replace(/^PTS 发布完成:/, "PTS published:")
    .replace(/^PTS 保存编译完成:/, "PTS compile saved:")
    .replace(/^PTS 发布失败:/, "PTS publish failed:")
    .replace(/^PTS 保存编译失败:/, "PTS compile save failed:")
    .replace(/^PTS 版本历史已加载:/, "PTS version history loaded:")
    .replace(/^PTS 版本历史读取失败:/, "Failed to load PTS version history:")
    .replace(/^返回主图前刷新 PTS 投影失败:/, "Failed to refresh PTS projection before returning to the main graph:")
    .replace(/^PTS封装完成，已自动编译、发布并保存主图/, "PTS packaging completed. It was auto-compiled, published, and saved to the main graph")
    .replace(/^PTS 自动编译\/发布失败:/, "PTS auto compile/publish failed:")
    .replace(/^已创建项目:/, "Project created:")
    .replace(/^新建项目失败:/, "Project creation failed:")
    .replace(/^删除项目失败:/, "Project deletion failed:")
    .replace(/^PTS 读取失败:/, "Failed to load PTS:")
    .replace(/^PTS 草稿初始化失败:/, "PTS draft initialization failed:")
    .replace(/警告：/g, "Warning: ")
    .replace(/示例：/g, "Example: ")
    .replace(/ 项。/g, " items. ")
    .replace(/：/g, ": ")
    .replace(/。/g, ". ")
    .replace(/；/g, "; ")
    .replace(/（/g, "(")
    .replace(/）/g, ")");
};

const isEmptyGraph = (graph: LcaGraphPayload): boolean =>
  (graph.nodes?.length ?? 0) === 0 && (graph.exchanges?.length ?? 0) === 0;

const coerceOptionalBoolean = (value: unknown): boolean | undefined => {
  if (value == null) {
    return undefined;
  }
  if (typeof value === "boolean") {
    return value;
  }
  if (typeof value === "number") {
    return value !== 0;
  }
  const text = String(value).trim().toLowerCase();
  if (!text) {
    return undefined;
  }
  if (["false", "0", "no", "off", "null", "undefined"].includes(text)) {
    return false;
  }
  if (["true", "1", "yes", "on"].includes(text)) {
    return true;
  }
  return Boolean(value);
};

const parsePayloadHandlePortId = (
  handleId: string | null | undefined,
  direction: "input" | "output",
): string | undefined => {
  if (!handleId) {
    return undefined;
  }
  const raw = String(handleId).trim();
  const prefixes = direction === "input" ? ["in:", "inl:", "inr:", "input_"] : ["out:", "outl:", "outr:", "output_"];
  const matched = prefixes.find((prefix) => raw.startsWith(prefix));
  if (!matched) {
    return undefined;
  }
  return raw.slice(matched.length);
};

const buildPayloadHandleId = (
  handleId: string | null | undefined,
  direction: "input" | "output",
  portId: string,
): string => {
  const raw = String(handleId ?? "").trim();
  if (direction === "input") {
    if (raw.startsWith("inl:")) {
      return `inl:${portId}`;
    }
    if (raw.startsWith("inr:")) {
      return `inr:${portId}`;
    }
    return `in:${portId}`;
  }
  if (raw.startsWith("outl:")) {
    return `outl:${portId}`;
  }
  if (raw.startsWith("outr:")) {
    return `outr:${portId}`;
  }
  return `out:${portId}`;
};

const parseLegacyPayloadHandleBinding = (
  handleId: string | null | undefined,
  direction: "input" | "output",
): { flowUuid?: string; occurrence?: number } => {
  if (!handleId) {
    return {};
  }
  const raw = String(handleId).trim();
  if (direction === "input") {
    const match = /^in:in::([^:]+)::(\d+)$/.exec(raw);
    if (!match) {
      return {};
    }
    const occurrence = Number.parseInt(match[2], 10);
    return {
      flowUuid: match[1],
      occurrence: Number.isFinite(occurrence) && occurrence > 0 ? occurrence - 1 : undefined,
    };
  }
  const rest =
    raw.startsWith("outl:") ? raw.slice("outl:".length) :
      raw.startsWith("outr:") ? raw.slice("outr:".length) :
        raw.startsWith("out:") ? raw.slice("out:".length) :
          "";
  if (!rest.includes("::")) {
    return {};
  }
  const parts = rest.split("::");
  const flowUuid = parts.at(-1)?.trim();
  return flowUuid ? { flowUuid } : {};
};

const resolvePayloadEdgePort = (
  ports: FlowPort[],
  direction: "input" | "output",
  values: {
    handle?: unknown;
    portId?: unknown;
    flowUuid?: string;
  },
): FlowPort | undefined => {
  const rawPortId = String(values.portId ?? "").trim();
  const normalizedPortId = rawPortId.startsWith(":") ? rawPortId.slice(1) : rawPortId;
  const handlePortId = parsePayloadHandlePortId(String(values.handle ?? "").trim(), direction);
  const explicitPortId = normalizedPortId || handlePortId || "";
  if (explicitPortId) {
    const exact = ports.find(
      (port) =>
        (port.id === explicitPortId || String(port.legacyPortId ?? "").trim() === explicitPortId) &&
        (!values.flowUuid || port.flowUuid === values.flowUuid),
    );
    if (exact) {
      return exact;
    }
  }

  const legacy = parseLegacyPayloadHandleBinding(String(values.handle ?? "").trim(), direction);
  const flowUuid = values.flowUuid || legacy.flowUuid || "";
  if (!flowUuid) {
    return undefined;
  }
  const byFlow = ports.filter((port) => port.flowUuid === flowUuid);
  if (byFlow.length === 0) {
    return undefined;
  }
  if (typeof legacy.occurrence === "number" && legacy.occurrence >= 0 && legacy.occurrence < byFlow.length) {
    return byFlow[legacy.occurrence];
  }
  return byFlow.length === 1 ? byFlow[0] : undefined;
};

export const normalizeGraphPayload = (graph: LcaGraphPayload): LcaGraphPayload => {
  const stripDisplaySuffix = (value: string, sourceName: string) => {
    const text = value.trim();
    const suffix = sourceName.trim();
    if (suffix && text.endsWith(` @ ${suffix}`)) {
      return text.slice(0, -(` @ ${suffix}`).length).trim();
    }
    return text;
  };
  const normalizeUnitGroupSwitch = (rawSwitch: unknown): FlowPort["unitGroupSwitch"] | undefined => {
    if (!rawSwitch || typeof rawSwitch !== "object") {
      return undefined;
    }
    const raw = rawSwitch as Record<string, unknown>;
    const factor = Number(raw.factor);
    const targetUnitGroup = String(raw.targetUnitGroup ?? raw.target_unit_group ?? "").trim();
    const targetUnit = String(raw.targetUnit ?? raw.target_unit ?? "").trim();
    const targetReferenceUnit = String(raw.targetReferenceUnit ?? raw.target_reference_unit ?? targetUnit).trim();
    if (!Number.isFinite(factor) || factor <= 0 || !targetUnitGroup) {
      return undefined;
    }
    const normalized: NonNullable<FlowPort["unitGroupSwitch"]> = {
      sourceFlowUuid: String(raw.sourceFlowUuid ?? raw.source_flow_uuid ?? "").trim() || undefined,
      sourceUnitGroup: String(raw.sourceUnitGroup ?? raw.source_unit_group ?? "").trim() || undefined,
      sourceUnit: String(raw.sourceUnit ?? raw.source_unit ?? "").trim() || undefined,
      sourceReferenceUnit: String(raw.sourceReferenceUnit ?? raw.source_reference_unit ?? "").trim() || undefined,
      sourceAmount: Number.isFinite(Number(raw.sourceAmount ?? raw.source_amount))
        ? Number(raw.sourceAmount ?? raw.source_amount)
        : undefined,
      sourceExternalSaleAmount: Number.isFinite(Number(raw.sourceExternalSaleAmount ?? raw.source_external_sale_amount))
        ? Number(raw.sourceExternalSaleAmount ?? raw.source_external_sale_amount)
        : undefined,
      targetUnitGroup,
      targetUnit,
      targetReferenceUnit,
      factor,
      source: String(raw.source ?? "").trim() || undefined,
      note: String(raw.note ?? "").trim() || undefined,
    };
    return normalized;
  };

  const normalizeNode = (node: LcaGraphPayload["nodes"][number]) => {
    const normalizePorts = (ports: NonNullable<typeof node.inputs>) =>
      (ports ?? []).map((port) => {
        const raw = port as Record<string, unknown>;
        const displayName = String(raw.display_name ?? "").trim();
        const displayNameEn = String(raw.display_name_en ?? raw.displayNameEn ?? "").trim();
        const processName = String(raw.process_name ?? "").trim();
        const sourceProcessName = String(raw.source_process_name ?? raw.sourceProcessName ?? "").trim();
        const nestedSourceProcessName = String(
          raw.nested_source_process_name ?? raw.nestedSourceProcessName ?? "",
        ).trim();
        const sourceProcessUuid = String(raw.source_process_uuid ?? raw.sourceProcessUuid ?? "").trim();
        const sourceNodeId = String(raw.source_node_id ?? raw.sourceNodeId ?? "").trim();
        const sourcePortId = String(raw.source_port_id ?? raw.sourcePortId ?? "").trim();
        const portKey = String(raw.port_key ?? raw.portKey ?? "").trim();
        const productKey = String(raw.product_key ?? raw.productKey ?? "").trim();
        const flowUuid = String(raw.flow_uuid ?? raw.flowUuid ?? port.flowUuid ?? "").trim();
        const baseName = String(port.name ?? "").trim();
        const flowNameEn = String(raw.flow_name_en ?? raw.flowNameEn ?? port.flowNameEn ?? "").trim();
        const directionRaw = String(raw.direction ?? port.direction ?? "input").trim().toLowerCase();
        const direction: "input" | "output" = directionRaw === "output" ? "output" : "input";
        const typeRaw = String(raw.type ?? port.type ?? "technosphere").trim().toLowerCase();
        const type: "technosphere" | "biosphere" =
          typeRaw === "biosphere" ? "biosphere" : "technosphere";
        const identitySeed =
          portKey || productKey || sourceNodeId || sourceProcessUuid || sourceProcessName || flowUuid || "port";
        const fallbackId = `${direction}_${identitySeed}`;
        const resolvedName = stripDisplaySuffix(
          baseName || displayName || (processName && processName.includes("@") ? processName : ""),
          sourceProcessName || nestedSourceProcessName,
        );
        const rawId = String(raw.id ?? port.id ?? "").trim();
        const legacyPortId = String(raw.legacyPortId ?? raw.legacy_port_id ?? port.legacyPortId ?? "").trim();
        const showOnNode = coerceOptionalBoolean(raw.show_on_node ?? raw.showOnNode ?? port.showOnNode) ?? false;
        const internalExposed = coerceOptionalBoolean(
          raw.internal_exposed ?? raw.internalExposed ?? port.internalExposed,
        );
        const isProduct = coerceOptionalBoolean(raw.is_product ?? raw.isProduct ?? port.isProduct) ?? false;
        const unitGroupSwitch = normalizeUnitGroupSwitch(raw.unitGroupSwitch ?? raw.unit_group_switch ?? port.unitGroupSwitch);
        return {
          ...port,
          id: rawId || portKey || productKey || fallbackId,
          legacyPortId: legacyPortId || port.legacyPortId,
          flowUuid,
          flowNameEn: flowNameEn || port.flowNameEn,
          portKey: portKey || port.portKey,
          productKey: productKey || port.productKey,
          sourceProcessUuid: sourceProcessUuid || port.sourceProcessUuid,
          nestedSourceProcessName: nestedSourceProcessName || port.nestedSourceProcessName,
          sourceNodeId: sourceNodeId || port.sourceNodeId,
          sourcePortId: sourcePortId || port.sourcePortId,
          name: resolvedName || baseName,
          displayNameEn: displayNameEn || port.displayNameEn,
          sourceProcessName: sourceProcessName || port.sourceProcessName,
          amount: Number(raw.amount ?? port.amount ?? 0),
          externalSaleAmount: Number(raw.external_sale_amount ?? raw.externalSaleAmount ?? port.externalSaleAmount ?? 0),
          type,
          direction,
          unit: String(raw.unit ?? port.unit ?? "kg"),
          unitGroup: String(raw.unit_group ?? raw.unitGroup ?? port.unitGroup ?? ""),
          showOnNode,
          internalExposed,
          isProduct,
          unitGroupSwitch,
        };
      });
    return {
      ...node,
      inputs: normalizePorts(portsForDirection(node, "input")),
      outputs: normalizePorts(portsForDirection(node, "output")),
      ...(node.emissions ? { emissions: [] } : {}),
    };
  };

  const sanitizeEdges = <T extends Record<string, unknown>>(nodes: LcaGraphPayload["nodes"], edges: T[]): T[] => {
    const nodeById = new Map(nodes.map((node) => [String(node.id), node]));
    const sanitized: T[] = [];
    for (const edge of edges) {
      const sourceNodeId = String(edge.fromNode ?? edge.source ?? "").trim();
      const targetNodeId = String(edge.toNode ?? edge.target ?? "").trim();
      const sourceNode = sourceNodeId ? nodeById.get(sourceNodeId) : undefined;
      const targetNode = targetNodeId ? nodeById.get(targetNodeId) : undefined;
      const flowUuid = String(edge.flowUuid ?? edge.flow_uuid ?? "").trim();
      if (!sourceNode && !targetNode) {
        continue;
      }

      let nextEdge = edge;
      const sourcePort = sourceNode
        ? resolvePayloadEdgePort(sourceNode.outputs ?? [], "output", {
          handle: edge.sourceHandle ?? edge.source_handle,
          portId: edge.source_port_id,
          flowUuid,
        })
        : undefined;
      if (sourcePort) {
        nextEdge = {
          ...nextEdge,
          source_port_id: sourcePort.id,
          sourceHandle: buildPayloadHandleId(
            String(edge.sourceHandle ?? edge.source_handle ?? edge.source_port_id ?? ""),
            "output",
            sourcePort.id,
          ),
        };
      }

      const targetPort = targetNode
        ? resolvePayloadEdgePort(targetNode.inputs ?? [], "input", {
          handle: edge.targetHandle ?? edge.target_handle,
          portId: edge.target_port_id,
          flowUuid,
        })
        : undefined;

      let resolvedTargetPort = targetPort;
      if (!resolvedTargetPort && targetNode) {
        const consumerFlowUuid = String(edge.consumerFlowUuid ?? edge.consumer_flow_uuid ?? "").trim();
        if (consumerFlowUuid) {
          const candidate = resolvePayloadEdgePort(targetNode.inputs ?? [], "input", {
            handle: edge.targetHandle ?? edge.target_handle,
            portId: edge.target_port_id,
            flowUuid: consumerFlowUuid,
          });
          if (candidate) {
            const rawCandidate = candidate as Record<string, unknown>;
            const rawLink = (candidate.intermediateFlowLink ?? rawCandidate.intermediate_flow_link) as Record<string, unknown> | undefined;
            if (rawLink) {
              const linkStatus = String(rawLink.status ?? "").trim();
              const linkActive = linkStatus === "auto" || linkStatus === "user_confirmed";
              const linkSourceFlowUuid = String(rawLink.sourceFlowUuid ?? rawLink.source_flow_uuid ?? "").trim();
              const linkTargetFlowUuid = String(rawLink.targetFlowUuid ?? rawLink.target_flow_uuid ?? "").trim();
              const linkRuleId = String(rawLink.ruleId ?? rawLink.rule_id ?? "").trim();
              const linkAmountFactor = Number(rawLink.amountFactor ?? rawLink.amount_factor ?? NaN);
              const edgeRuleId = String(edge.intermediateFlowLinkRuleId ?? edge.intermediate_flow_link_rule_id ?? "").trim();
              const edgeFactor = Number(edge.intermediateFlowLinkFactor ?? edge.intermediate_flow_link_factor ?? NaN);
              if (
                linkActive
                && linkSourceFlowUuid === candidate.flowUuid
                && linkTargetFlowUuid === flowUuid
                && linkRuleId && linkRuleId === edgeRuleId
                && Number.isFinite(linkAmountFactor) && linkAmountFactor > 0
                && Number.isFinite(edgeFactor) && edgeFactor > 0
                && Math.abs(linkAmountFactor - edgeFactor) < 1e-9
              ) {
                resolvedTargetPort = candidate;
              }
            }
          }
        }
      }

      if (resolvedTargetPort) {
        nextEdge = {
          ...nextEdge,
          target_port_id: resolvedTargetPort.id,
          targetHandle: buildPayloadHandleId(
            String(edge.targetHandle ?? edge.target_handle ?? edge.target_port_id ?? ""),
            "input",
            resolvedTargetPort.id,
          ),
        };
      }
      if (!sourcePort || !resolvedTargetPort) {
        continue;
      }
      sanitized.push(nextEdge);
    }
    return sanitized;
  };

  const metadata = graph.metadata as { canvases?: Array<Record<string, unknown>> } | undefined;
  const normalizedRootNodes = (graph.nodes ?? []).map((node) => normalizeNode(node));
  const nextCanvases = (metadata?.canvases ?? []).map((canvas) => {
    const rawNodes = Array.isArray(canvas.nodes) ? (canvas.nodes as LcaGraphPayload["nodes"]) : [];
    const normalizedCanvasNodes = rawNodes.map((node) => normalizeNode(node));
    const rawEdges = Array.isArray(canvas.edges) ? (canvas.edges as Array<Record<string, unknown>>) : [];
    return {
      ...canvas,
      nodes: normalizedCanvasNodes,
      ...(rawEdges.length > 0 ? { edges: sanitizeEdges(normalizedCanvasNodes, rawEdges) } : {}),
    };
  });

  return {
    ...graph,
    nodes: normalizedRootNodes,
    exchanges: sanitizeEdges(normalizedRootNodes, graph.exchanges ?? []) as LcaGraphPayload["exchanges"],
    metadata: {
      ...(graph.metadata ?? {}),
      ...(nextCanvases.length > 0 ? { canvases: nextCanvases } : {}),
    },
  };
};

export const selectGraphSnapshotForRun = (
  currentGraph: LcaGraphPayload,
  savedSnapshot?: { graph?: LcaGraphPayload },
): LcaGraphPayload => savedSnapshot?.graph ?? currentGraph;

export const prepareGraphForRun = (
  graph: LcaGraphPayload,
  config: ProjectTargetProductConfig | null,
): LcaGraphPayload => applyProjectTargetProductConfig(normalizeGraphPayload(graph), config);

const normalizePortIdMap = (raw: unknown): Record<string, string> => {
  if (!raw || typeof raw !== "object") {
    return {};
  }
  return Object.fromEntries(
    Object.entries(raw as Record<string, unknown>)
      .map(([key, value]) => [String(key).trim(), String(value ?? "").trim()] as const)
      .filter(([key, value]) => key.length > 0 && value.length > 0),
  );
};

const parsePtsSyntheticProductProcessUuid = (
  rawProcessUuid: string,
): { ptsUuid: string; flowUuid: string } | null => {
  const cleaned = String(rawProcessUuid ?? "").trim().replace(/::dup\d+$/i, "");
  const parts = cleaned.split("::").map((part) => part.trim());
  if (parts.length < 3 || parts[1] !== "product") {
    return null;
  }
  const ptsUuid = String(parts[0] ?? "").trim();
  const flowUuid = String(parts[parts.length - 1] ?? "").trim();
  if (!ptsUuid || !flowUuid) {
    return null;
  }
  return { ptsUuid, flowUuid };
};

const normalizePtsProjectedPort = (
  rawPort: Record<string, unknown>,
  bucket: "inputs" | "outputs" = "inputs",
  overrides?: Record<string, unknown>,
) => {
  const normalizedOverrides = {
    ...(bucket === "outputs" ? { direction: "output" } : { direction: "input" }),
    ...overrides,
  };
  const payload = normalizeGraphPayload({
    functionalUnit: "",
    nodes: [
      {
        id: "tmp",
        node_kind: "pts_module",
        mode: "normalized",
        process_uuid: "tmp",
        name: "tmp",
        location: "",
        reference_product: "",
        inputs: bucket === "inputs" ? ([{ ...rawPort, ...normalizedOverrides }] as never) : [],
        outputs: bucket === "outputs" ? ([{ ...rawPort, ...normalizedOverrides }] as never) : [],
      },
    ],
    exchanges: [],
  });
  return bucket === "outputs" ? payload.nodes[0]?.outputs?.[0] : payload.nodes[0]?.inputs?.[0];
};

const getPtsPortIdentityKey = (port: {
  flowUuid?: string;
  isProduct?: boolean;
  type?: string;
  portKey?: string;
  productKey?: string;
  sourceNodeId?: string;
  sourceProcessUuid?: string;
  sourceProcessName?: string;
}) => {
  const flowUuid = String(port.flowUuid ?? "").trim();
  if (String(port.type ?? "").trim() === "biosphere") {
    const portKey = String(port.portKey ?? "").trim();
    if (portKey) {
      return `elem:${portKey}`;
    }
    const sourceNodeId = String(port.sourceNodeId ?? "").trim();
    if (sourceNodeId) {
      return `${flowUuid}@@elem-node:${sourceNodeId}`;
    }
    const sourceProcessUuid = String(port.sourceProcessUuid ?? "").trim();
    if (sourceProcessUuid) {
      return `${flowUuid}@@elem-proc:${sourceProcessUuid}`;
    }
    const sourceProcessName = String(port.sourceProcessName ?? "").trim();
    if (sourceProcessName) {
      return `${flowUuid}@@elem-name:${sourceProcessName}`;
    }
    return `elem:${flowUuid}`;
  }
  if (!port.isProduct) {
    return flowUuid;
  }
  const portKey = String(port.portKey ?? "").trim();
  if (portKey) {
    return `port:${portKey}`;
  }
  const productKey = String(port.productKey ?? "").trim();
  if (productKey) {
    return `product:${productKey}`;
  }
  const sourceNodeId = String(port.sourceNodeId ?? "").trim();
  if (sourceNodeId) {
    return `${flowUuid}@@node:${sourceNodeId}`;
  }
  const sourceProcessUuid = String(port.sourceProcessUuid ?? "").trim();
  if (sourceProcessUuid) {
    return `${flowUuid}@@proc:${sourceProcessUuid}`;
  }
  const sourceProcessName = String(port.sourceProcessName ?? "").trim();
  if (sourceProcessName) {
    return `${flowUuid}@@name:${sourceProcessName}`;
  }
  return flowUuid;
};

const summarizePtsPortsForDebug = (ports: FlowPort[] | undefined) =>
  (ports ?? []).map((port) => ({
    id: port.id,
    key: getPtsPortIdentityKey(port),
    flowUuid: port.flowUuid,
    showOnNode: port.showOnNode,
    internalExposed: port.internalExposed,
    isProduct: port.isProduct,
    sourceNodeId: port.sourceNodeId,
    sourceProcessUuid: port.sourceProcessUuid,
  }));

const summarizeRawPtsPortsForDebug = (ports: unknown) =>
  (Array.isArray(ports) ? ports : []).map((item) => {
    const port = typeof item === "object" && item ? (item as Record<string, unknown>) : {};
    return {
      id: port.id,
      flowUuid: port.flowUuid ?? port.flow_uuid,
      showOnNode: port.showOnNode,
      show_on_node: port.show_on_node,
      showOnNodeType:
        port.showOnNode == null ? String(port.showOnNode) : typeof port.showOnNode,
      show_on_nodeType:
        port.show_on_node == null ? String(port.show_on_node) : typeof port.show_on_node,
      internalExposed: port.internalExposed,
      internal_exposed: port.internal_exposed,
      internalExposedType:
        port.internalExposed == null ? String(port.internalExposed) : typeof port.internalExposed,
      internal_exposedType:
        port.internal_exposed == null ? String(port.internal_exposed) : typeof port.internal_exposed,
    };
  });

const mergeProjectedPortsWithRootVisibility = (
  existingPorts: FlowPort[] | undefined,
  projectedPorts: FlowPort[],
  options?: {
    resetVisibility?: boolean;
    preferredVisiblePortIds?: Iterable<string>;
    debugLabel?: string;
  },
): FlowPort[] => {
  if (options?.resetVisibility) {
    const result = projectedPorts.map((port) => ({
      ...port,
      showOnNode: true,
    }));
    if (options.debugLabel) {
      debugPts(options.debugLabel, {
        mode: "resetVisibility",
        existing: summarizePtsPortsForDebug(existingPorts),
        projected: summarizePtsPortsForDebug(projectedPorts),
        result: summarizePtsPortsForDebug(result),
      });
    }
    return result;
  }
  const preferredVisiblePortIdSet = new Set(
    Array.from(options?.preferredVisiblePortIds ?? [])
      .map((item) => String(item ?? "").trim())
      .filter((item) => item.length > 0),
  );
  const projectedByKey = new Map<string, FlowPort>();
  for (const port of projectedPorts) {
    const key = getPtsPortIdentityKey(port);
    if (!projectedByKey.has(key)) {
      projectedByKey.set(key, port);
    }
  }
  const existingByKey = new Map(
    (existingPorts ?? []).map((port) => [getPtsPortIdentityKey(port), port]),
  );
  const result = Array.from(projectedByKey.values()).map((port) => {
    if (preferredVisiblePortIdSet.size > 0) {
      return {
        ...port,
        showOnNode: preferredVisiblePortIdSet.has(String(port.id ?? "").trim()),
      };
    }
    const portKey = getPtsPortIdentityKey(port);
    const existing = existingByKey.get(portKey);
    if (!existing) {
      return {
        ...port,
        showOnNode: true,
      };
    }
    return {
      ...port,
      showOnNode: Boolean(existing.showOnNode),
    };
  });
  if (options?.debugLabel) {
    debugPts(options.debugLabel, {
      mergeMode: "existing_visible_plus_new_allowed",
      existing: summarizePtsPortsForDebug(existingPorts),
      projected: summarizePtsPortsForDebug(projectedPorts),
      result: summarizePtsPortsForDebug(result),
    });
  }
  return result;
};

const mergeProjectedPortsWithExistingEnglish = (
  existingPorts: FlowPort[] | undefined,
  projectedPorts: FlowPort[],
): FlowPort[] => {
  const existingByKey = new Map(
    (existingPorts ?? []).map((port) => [getPtsPortIdentityKey(port), port]),
  );
  return projectedPorts.map((port) => {
    const existing = existingByKey.get(getPtsPortIdentityKey(port));
    const existingFlowNameEn = String(existing?.flowNameEn ?? "").trim();
    const nextFlowNameEn = String(port.flowNameEn ?? "").trim();
    if (!existing || nextFlowNameEn || !existingFlowNameEn) {
      return port;
    }
    return {
      ...port,
      flowNameEn: existingFlowNameEn,
    };
  });
};

const buildRootPtsShellPatch = (
  currentNode: {
    data: {
      nodeKind: LcaNodeKind;
      mode: ProcessMode;
      ptsUuid?: string;
      processUuid: string;
      name: string;
      location: string;
      referenceProduct: string;
      referenceProductFlowUuid?: string;
      referenceProductDirection?: "input" | "output";
      referenceYear?: number;
      timeRepresentativeness?: string;
      technologyDescription?: string;
      ptsPublishedVersion?: number;
      ptsPublishedArtifactId?: string;
    };
  },
  shellNodeRaw: Record<string, unknown> | null | undefined,
  shellInputs: FlowPort[],
  shellOutputs: FlowPort[],
  publishedVersion?: number,
  publishedArtifactId?: string,
) => ({
  nodeKind:
    (typeof shellNodeRaw?.node_kind === "string" ? (shellNodeRaw.node_kind as LcaNodeKind) : undefined) ??
    currentNode.data.nodeKind,
  mode:
    (shellNodeRaw?.mode === "balanced" || shellNodeRaw?.mode === "normalized"
      ? shellNodeRaw.mode
      : undefined) ?? currentNode.data.mode,
  ptsUuid:
    (typeof shellNodeRaw?.pts_uuid === "string" && shellNodeRaw.pts_uuid.trim().length > 0
      ? shellNodeRaw.pts_uuid
      : undefined) ?? currentNode.data.ptsUuid,
  processUuid:
    (typeof shellNodeRaw?.process_uuid === "string" && shellNodeRaw.process_uuid.trim().length > 0
      ? shellNodeRaw.process_uuid
      : undefined) ?? currentNode.data.processUuid,
  name:
    (typeof shellNodeRaw?.name === "string" && shellNodeRaw.name.trim().length > 0 ? shellNodeRaw.name : undefined) ??
    currentNode.data.name,
  location:
    (typeof shellNodeRaw?.location === "string" ? shellNodeRaw.location : undefined) ?? currentNode.data.location,
  referenceProduct:
    (typeof shellNodeRaw?.reference_product === "string" ? shellNodeRaw.reference_product : undefined) ??
    currentNode.data.referenceProduct,
  referenceProductFlowUuid:
    (typeof shellNodeRaw?.reference_product_flow_uuid === "string"
      ? shellNodeRaw.reference_product_flow_uuid
      : undefined) ?? currentNode.data.referenceProductFlowUuid,
  referenceProductDirection:
    (shellNodeRaw?.reference_product_direction === "input" || shellNodeRaw?.reference_product_direction === "output"
      ? shellNodeRaw.reference_product_direction
      : undefined) ?? currentNode.data.referenceProductDirection,
  referenceYear:
    (typeof shellNodeRaw?.reference_year === "number" ? shellNodeRaw.reference_year : undefined) ??
    currentNode.data.referenceYear,
  timeRepresentativeness:
    (typeof shellNodeRaw?.time_representativeness === "string" ? shellNodeRaw.time_representativeness : undefined) ??
    currentNode.data.timeRepresentativeness,
  technologyDescription:
    (typeof shellNodeRaw?.technology_description === "string" ? shellNodeRaw.technology_description : undefined) ??
    currentNode.data.technologyDescription,
  inputs: shellInputs,
  outputs: shellOutputs,
  publishedVersion: publishedVersion ?? currentNode.data.ptsPublishedVersion,
  publishedArtifactId: publishedArtifactId ?? currentNode.data.ptsPublishedArtifactId,
});

const extractMarketSourceNameFromPortName = (name?: string): string | undefined => {
  const rawName = String(name ?? "").trim();
  const atIndex = rawName.lastIndexOf("@");
  if (atIndex < 0) {
    return undefined;
  }
  const suffix = rawName.slice(atIndex + 1).trim();
  return suffix || undefined;
};

const buildPtsDefaultVisiblePortHints = (ptsNode: {
  data: {
    inputs: FlowPort[];
    outputs: FlowPort[];
  };
}): Array<PtsDefaultVisiblePortHint & Record<string, unknown>> => {
  const hints: Array<PtsDefaultVisiblePortHint & Record<string, unknown>> = [];
  const append = (direction: "input" | "output", ports: FlowPort[]) => {
    ports.forEach((port) => {
      if (!port.flowUuid || !port.showOnNode) {
        return;
      }
      const sourceProcessName = port.sourceProcessName || extractMarketSourceNameFromPortName(port.name);
      hints.push({
        direction,
        flow_direction: direction,
        flowUuid: port.flowUuid,
        flow_uuid: port.flowUuid,
        name: port.name,
        flow_name: port.name,
        sourceProcessUuid: port.sourceProcessUuid,
        source_process_uuid: port.sourceProcessUuid,
        sourceProcessName,
        source_process_name: sourceProcessName,
        sourceNodeId: port.sourceNodeId,
        source_node_id: port.sourceNodeId,
      });
    });
  };
  append("input", ptsNode.data.inputs ?? []);
  append("output", ptsNode.data.outputs ?? []);
  return hints;
};

const getLciNodeValidationIssues = (graph: LcaGraphPayload): string[] => {
  const nodes = graph.nodes ?? [];
  const issues: string[] = [];
  for (const node of nodes) {
    if (node.node_kind !== "lci_dataset") {
      continue;
    }
    const intermediatesIn = (node.inputs ?? []).filter((p) => p.type !== "biosphere");
    const intermediatesOut = (node.outputs ?? []).filter((p) => p.type !== "biosphere");
    const totalIntermediate = intermediatesIn.length + intermediatesOut.length;
    if (node.mode !== "normalized") {
      issues.push(`${node.name}: LCI 必须为 normalized。`);
    }
    if (totalIntermediate !== 1) {
      issues.push(`${node.name}: LCI 必须且只能有 1 条中间流。`);
      continue;
    }
    const chosen = [...intermediatesOut, ...intermediatesIn][0];
    if (!chosen?.isProduct) {
      issues.push(`${node.name}: LCI 中间流必须定义为产品。`);
    }
  }
  return issues;
};

const getUnitProcessProductUnitGroupIssues = (graph: LcaGraphPayload): string[] => {
  const nodes = graph.nodes ?? [];
  const issues: string[] = [];
  const preferredUnitGroupByUnit: Record<string, string> = {
    pg: "Units of mass",
    ng: "Units of mass",
    ug: "Units of mass",
    mg: "Units of mass",
    g: "Units of mass",
    kg: "Units of mass",
    t: "Units of mass",
    m: "Units of length",
    km: "Units of length",
    mm: "Units of length",
    cm: "Units of length",
    m2: "Units of area",
    "m²": "Units of area",
    l: "Units of volume",
    ml: "Units of volume",
    m3: "Units of volume",
    "m³": "Units of volume",
    j: "Units of energy",
    kj: "Units of energy",
    mj: "Units of energy",
    gj: "Units of energy",
    wh: "Units of energy",
    kwh: "Units of energy",
  };
  const flowUnitGroupMap = new Map<string, string>();
  nodes.forEach((node) => {
    [...(node.inputs ?? []), ...(node.outputs ?? [])].forEach((port) => {
      const flowUuid = String(port.flowUuid ?? "").trim();
      const unitGroup = String(port.unitGroup ?? "").trim();
      if (flowUuid && unitGroup && !flowUnitGroupMap.has(flowUuid)) {
        flowUnitGroupMap.set(flowUuid, unitGroup);
      }
    });
  });

  const resolvePortUnitGroup = (
    port: NonNullable<LcaGraphPayload["nodes"]>[number]["outputs"][number] | undefined,
  ): string => {
    if (!port) {
      return "";
    }
    const switchTarget = String(port.unitGroupSwitch?.targetUnitGroup ?? "").trim();
    if (switchTarget) {
      return switchTarget;
    }
    const unitGroupByUnit = preferredUnitGroupByUnit[String(port.unit ?? "").trim().toLowerCase()];
    if (unitGroupByUnit) {
      return unitGroupByUnit;
    }
    const flowUuid = String(port.flowUuid ?? "").trim();
    return flowUuid ? flowUnitGroupMap.get(flowUuid) ?? "" : "";
  };

  for (const node of nodes) {
    if (node.node_kind !== "unit_process" && node.node_kind !== "market_process") {
      continue;
    }
    const productOutputs = (node.outputs ?? []).filter(
      (port) =>
        port.type !== "biosphere" &&
        Boolean(port.isProduct),
    );
    if (productOutputs.length <= 1) {
      continue;
    }
    const manualFactors = productOutputs.map((port) => Number(port.allocationFactor));
    const hasCompleteManualFactors =
      productOutputs.every((port) => usesManualAllocation(port) && port.allocationFactor != null) &&
      manualFactors.every((value) => Number.isFinite(value) && value >= 0) &&
      Math.abs(manualFactors.reduce((sum, value) => sum + value, 0) - 1) <= 0.01;
    if (hasCompleteManualFactors) {
      continue;
    }
    const hasLegacyTidasAllocation = productOutputs.every((port) => {
      const basis = port.allocationBasis;
      return basis?.method === "quantity" && basis.source === "tidas_import_policy";
    });
    if (hasLegacyTidasAllocation) {
      continue;
    }
    const groups = Array.from(
      new Set(
        productOutputs
          .map((port) => resolvePortUnitGroup(port))
          .filter((group) => group.length > 0),
      ),
    );
    if (groups.length > 1) {
      issues.push(`${node.name}: 未完整手填分配系数时，多产品分配仅支持同一单位组，当前包含 ${groups.join(" / ")}。`);
    }
  }
  return issues;
};

const getDuplicateProcessUuidIssues = (graph: LcaGraphPayload): string[] => {
  const rows = graph.nodes ?? [];
  const byProcessUuid = new Map<string, Array<{ id: string; name: string }>>();
  for (const node of rows) {
    const key = String(node.process_uuid ?? "").trim();
    if (!key) {
      continue;
    }
    const list = byProcessUuid.get(key) ?? [];
    list.push({ id: node.id, name: node.name });
    byProcessUuid.set(key, list);
  }
  const issues: string[] = [];
  for (const [processUuid, nodes] of byProcessUuid.entries()) {
    if (nodes.length <= 1) {
      continue;
    }
    const details = nodes.map((item) => `${item.name}(${item.id})`).join("、");
    issues.push(`process_uuid=${processUuid} 在图中重复：${details}`);
  }
  return issues;
};

const getPtsInternalEdgeAmountIssues = (graph: LcaGraphPayload): string[] => {
  const metadata = graph.metadata as { canvases?: Array<Record<string, unknown>> } | undefined;
  const canvases = Array.isArray(metadata?.canvases) ? metadata?.canvases : [];
  const issues: string[] = [];
  const parseInputPortId = (handleId: unknown): string | undefined => {
    if (typeof handleId !== "string" || !handleId) {
      return undefined;
    }
    const prefixes = ["in:", "inl:", "inr:"];
    for (const prefix of prefixes) {
      if (handleId.startsWith(prefix)) {
        return handleId.slice(prefix.length);
      }
    }
    return undefined;
  };
  for (const canvas of canvases) {
    if (canvas.kind !== "pts_internal") {
      continue;
    }
    const canvasName = String(canvas.name ?? canvas.id ?? "PTS");
    const edges = Array.isArray(canvas.edges) ? canvas.edges : [];
    const nodes = Array.isArray(canvas.nodes) ? canvas.nodes : [];
    const nodeById = new Map<string, Record<string, unknown>>();
    for (const rawNode of nodes) {
      if (!rawNode || typeof rawNode !== "object") {
        continue;
      }
      const node = rawNode as Record<string, unknown>;
      const nodeId = String(node.id ?? "");
      if (!nodeId) {
        continue;
      }
      nodeById.set(nodeId, node);
    }
    for (const raw of edges) {
      if (!raw || typeof raw !== "object") {
        continue;
      }
      const edge = raw as Record<string, unknown>;
      const quantityMode = String(edge.quantityMode ?? edge.quantity_mode ?? "single");
      const flowName = String(edge.flowName ?? edge.flow_name ?? edge.flowUuid ?? edge.flow_uuid ?? "unknown_flow");
      const edgeId = String(edge.id ?? "");
      const flowUuid = String(edge.flowUuid ?? edge.flow_uuid ?? "").trim();
      const targetNodeId = String(edge.toNode ?? edge.target ?? "").trim();
      const targetNode = targetNodeId ? nodeById.get(targetNodeId) : undefined;
      const targetHandle = edge.targetHandle ?? edge.target_handle;
      const targetPortId = parseInputPortId(targetHandle);
      const targetInputs = Array.isArray(targetNode?.inputs) ? (targetNode?.inputs as Array<Record<string, unknown>>) : [];
      const targetPort =
        (targetPortId
          ? targetInputs.find((port) => String(port.id ?? "") === targetPortId && String(port.flowUuid ?? "") === flowUuid)
          : undefined) ?? targetInputs.find((port) => String(port.flowUuid ?? "") === flowUuid);

      const targetAmount = Number(targetPort?.amount);
      const fallbackAmount =
        quantityMode === "dual"
          ? Number(edge.consumerAmount ?? edge.consumer_amount ?? edge.amount ?? 0)
          : Number(edge.amount ?? edge.consumerAmount ?? edge.consumer_amount ?? 0);
      const derivedAmount = Number.isFinite(targetAmount) ? targetAmount : fallbackAmount;
      if (!Number.isFinite(derivedAmount) || derivedAmount <= 0) {
        issues.push(`${canvasName}: 边 ${edgeId || "(no-id)"} 的数量无效（${flowName}=${derivedAmount}），必须 > 0。`);
      }
    }
  }
  return issues;
};

const getPtsOutputSourceBindingIssues = (graph: LcaGraphPayload): string[] => {
  const issues: string[] = [];
  for (const node of graph.nodes ?? []) {
    if (node.node_kind !== "pts_module") {
      continue;
    }
    const outputs = (node.outputs ?? []).filter(
      (port) =>
        port.type !== "biosphere" &&
        (Boolean((port as { internalExposed?: boolean }).internalExposed) || Boolean(port.showOnNode)),
    );
    const flowCount = new Map<string, number>();
    for (const port of outputs) {
      const flowUuid = String(port.flowUuid ?? "").trim();
      if (!flowUuid) {
        continue;
      }
      flowCount.set(flowUuid, (flowCount.get(flowUuid) ?? 0) + 1);
    }
    for (const port of outputs) {
      const flowUuid = String(port.flowUuid ?? "").trim();
      if (!flowUuid || (flowCount.get(flowUuid) ?? 0) <= 1) {
        continue;
      }
      const sourceProcessUuid = String((port as { sourceProcessUuid?: string }).sourceProcessUuid ?? "").trim();
      const sourceNodeId = String((port as { sourceNodeId?: string }).sourceNodeId ?? "").trim();
      if (!sourceProcessUuid && !sourceNodeId) {
        issues.push(`${node.name}: 已暴露输出端口 ${port.name}（${flowUuid}）存在多来源，需绑定来源过程。`);
      }
    }
  }
  return issues;
};

const toFlowNameSyncState = (
  payload:
    | {
      flow_name_sync_needed?: boolean;
      outdated_flow_refs_count?: number;
      outdated_flow_ref_examples?: Array<Record<string, unknown>>;
      evidence?: Array<Record<string, unknown>>;
    }
    | null
    | undefined,
): FlowNameSyncState => ({
  needed: Boolean(payload?.flow_name_sync_needed),
  outdatedCount: Number(payload?.outdated_flow_refs_count ?? 0),
  examples: Array.isArray((payload as { outdated_flow_ref_examples?: Array<Record<string, unknown>> } | null)?.outdated_flow_ref_examples)
    ? ((payload as { outdated_flow_ref_examples?: Array<Record<string, unknown>> }).outdated_flow_ref_examples ?? [])
    : Array.isArray((payload as { evidence?: Array<Record<string, unknown>> } | null)?.evidence)
      ? ((payload as { evidence?: Array<Record<string, unknown>> }).evidence ?? [])
      : [],
});

const EMPTY_PROJECT_INTEGRITY: ProjectIntegritySummary = {
  ok: true,
  issueCount: 0,
  autoRepairable: false,
  issues: [],
};

const toProjectIntegritySummary = (payload: { project_integrity?: Record<string, unknown> | null } | null | undefined): ProjectIntegritySummary => {
  const raw = payload?.project_integrity;
  if (!raw || typeof raw !== "object") {
    return EMPTY_PROJECT_INTEGRITY;
  }
  const issuesRaw = Array.isArray((raw as { issues?: unknown[] }).issues) ? ((raw as { issues?: unknown[] }).issues ?? []) : [];
  const issues: ProjectIntegrityIssue[] = issuesRaw.flatMap((item) => {
    if (!item || typeof item !== "object") {
      return [];
    }
    const issue = item as Record<string, unknown>;
    const details = issue.details && typeof issue.details === "object" ? issue.details : {};
    const obj = { ...issue, ...details };
    return [{
      kind: String(obj.kind ?? "").trim(),
      reason: String(obj.reason ?? "").trim(),
      nodeId: String(obj.node_id ?? obj.nodeId ?? "").trim() || undefined,
      nodeName: String(obj.node_name ?? obj.nodeName ?? "").trim() || undefined,
      ptsUuid: String(obj.pts_uuid ?? obj.ptsUuid ?? "").trim() || undefined,
      autoRepairable: Boolean(obj.auto_repairable ?? obj.autoRepairable),
    } satisfies ProjectIntegrityIssue];
  });
  return {
    ok: Boolean((raw as { ok?: unknown }).ok),
    issueCount: Number((raw as { issue_count?: unknown }).issue_count ?? issues.length),
    autoRepairable: Boolean((raw as { auto_repairable?: unknown }).auto_repairable) || issues.some((item) => item.autoRepairable),
    issues,
  };
};

const formatPtsPublishedArtifactEvidence = (payload: unknown): string => {
  const parsedPayload = payload as
    | {
      evidence?: Array<Record<string, unknown>>;
      detail?: { evidence?: Array<Record<string, unknown>> };
    }
    | null
    | undefined;
  const evidence = Array.isArray(parsedPayload?.detail?.evidence)
    ? parsedPayload?.detail?.evidence ?? []
    : Array.isArray(parsedPayload?.evidence)
      ? parsedPayload?.evidence ?? []
      : [];
  const first = evidence[0];
  if (!first || typeof first !== "object") {
    return "";
  }
  const ptsUuid = String(first.pts_uuid ?? first.ptsUuid ?? "").trim();
  const ptsNodeId = String(first.pts_node_id ?? first.ptsNodeId ?? "").trim();
  const parts: string[] = [];
  if (ptsUuid) {
    parts.push(`pts_uuid=${ptsUuid}`);
  }
  if (ptsNodeId) {
    parts.push(`pts_node_id=${ptsNodeId}`);
  }
  return parts.length > 0 ? `（${parts.join("，")}）` : "";
};


const getLciaGroupLabel = (method: string): string => {
  const text = String(method ?? "").trim();
  if (!text) {
    return "未分类";
  }
  const firstSplit = text.split(/[，,]/)[0]?.trim() ?? text;
  const climatePrefix = firstSplit.split(/[-—]/)[0]?.trim() ?? firstSplit;
  return climatePrefix || text;
};

/**
 * Scan graph biosphere ports to check if any elementary flow is non-ecoinvent.
 * Uses a cached lookup to avoid repeated API calls.
 */
const _flowSourceCache: Record<string, string> = {};
async function _collectGraphBiosphereSources(graph: any): Promise<string[]> {
  const nodes = graph?.nodes || [];
  const biosphereUuids = new Set<string>();
  for (const node of nodes) {
    const ports = [
      ...(node?.inputs || []),
      ...(node?.outputs || []),
    ];
    for (const port of ports) {
      if (port?.type === "biosphere") {
        const uuid = String(port?.flowUuid || port?.flow_uuid || "");
        if (uuid) biosphereUuids.add(uuid.toLowerCase().trim());
      }
    }
  }
  if (biosphereUuids.size === 0) return [];
  const uncached = Array.from(biosphereUuids).filter((uuid) => _flowSourceCache[uuid] === undefined);
  try {
    const promises = uncached.map((uuid) =>
      fetch(`${API_BASE}/reference/flows/${encodeURIComponent(uuid)}`, { cache: "no-store" })
        .then((r) => r.json())
        .then((data: { source?: string }) => {
          _flowSourceCache[uuid] = String(data?.source || "").toLowerCase().trim();
        })
        .catch(() => {
          _flowSourceCache[uuid] = "unknown";
        }),
    );
    await Promise.allSettled(promises);
  } catch {
    // ignore
  }
  return Array.from(biosphereUuids).map((uuid) => _flowSourceCache[uuid] || "unknown");
}

async function _checkGraphHasNonEcoElementaryFlows(graph: any): Promise<boolean> {
  const sources = await _collectGraphBiosphereSources(graph);
  return sources.some((source) => !source.startsWith("ecoinvent"));
}

async function _checkGraphHasEcoLciaContent(graph: any): Promise<boolean> {
  const nodes = graph?.nodes || [];
  const hasImportedLciDataset = nodes.some((node: any) =>
    node?.node_kind === "lci_dataset"
    && String(node?.process_uuid || "").trim()
    && !String(node?.process_uuid || "").trim().startsWith("lci_"),
  );
  if (hasImportedLciDataset) return true;
  const sources = await _collectGraphBiosphereSources(graph);
  return sources.some((source) => source.startsWith("ecoinvent"));
}

const formatApiError = (raw: unknown): string => {
  const text = String(raw ?? "");
  const jsonText = text.startsWith("Error: ") ? text.slice("Error: ".length) : text;
  try {
    const parsed = JSON.parse(jsonText) as {
      code?: string;
      message?: string;
      violations?: Array<Record<string, unknown>>;
      evidence?: Array<Record<string, unknown>>;
      detail?: { code?: string; message?: string; violations?: Array<Record<string, unknown>>; evidence?: Array<Record<string, unknown>> };
    };
    const payload = parsed.detail && typeof parsed.detail === "object" ? parsed.detail : parsed;
    if (payload.code === "EXCHANGE_AMOUNT_REQUIRED") {
      const fields = (payload.evidence ?? []).slice(0, 3).map((entry) =>
        `${entry.node_name ?? entry.node_id} · ${entry.port_name ?? entry.port_id}`);
      return `请先填写交换量${fields.length ? "（" + fields.join("、") + "）" : ""}。确定没有交换时请填 0。`;
    }
    if (payload.code === "AMBIGUOUS_PTS_OUTPUT_PRODUCER") {
      return "请为该外部输出端口指定来源过程（存在同 flowUuid 多生产者冲突）。";
    }
    if (payload.code === "INVALID_INTERNAL_EDGE_AMOUNT") {
      return "PTS 内部连线数量无效（需 > 0），请检查边数量设置。";
    }
    if (payload.code === "INVALID_EDGE_PORT_BINDING") {
      const evidence = Array.isArray(payload.evidence) ? payload.evidence : [];
      const versionMismatch = evidence.some((item) =>
        Array.isArray(item.issues)
        && item.issues.some((issue) => String(issue).includes("incompatible Flow versions")),
      );
      if (versionMismatch) {
        return "连线两端的 Flow 版本身份不一致。自动新增输入端口应继承供给端版本；请重新加载项目后再保存。";
      }
      return "连线端口绑定无效：请检查 source/target 端口与 flowUuid 是否一致。";
    }
    if (payload.code === "DUPLICATE_EDGE_BINDING") {
      return "检测到重复连线绑定：同一来源端口与目标端口的重复边不允许。";
    }
    if (payload.code === "DUPLICATE_MARKET_PORT_SOURCE_PROCESS") {
      return "市场过程输入重复：同一 flow 下，来源过程不能重复连接到同一市场端口。";
    }
    if (payload.code === "NON_PRODUCT_INPUT_MULTI_PRODUCT_SOURCE") {
      return "同一输入端口只能连接一个产品来源。请将不同来源连到不同输入端口，或先删除原连线再更换来源。";
    }
    if (payload.code === "PTS_PUBLISHED_ARTIFACT_REQUIRED_FOR_MAIN_GRAPH_SAVE") {
      const evidenceText = formatPtsPublishedArtifactEvidence(parsed);
      return `主图保存失败：存在未发布的 PTS，请先在 PTS 编辑界面完成发布。${evidenceText}`;
    }
    if (payload.code === "PTS_DRAFT_EMPTY_NOT_RUNNABLE") {
      return "主图暂时不能运行：存在一个空白草稿 PTS。请双击进入该 PTS，补充内部节点和连线并发布后，再回到主图运行。";
    }
    if (payload.code === "PTS_MAIN_GRAPH_STALE") {
      return "主图保存失败：当前 PTS 壳端口已过期，请先刷新主图中的 PTS 最新发布端口后再保存。";
    }
    if (payload.code === "PTS_MARKET_PROCESS_REQUIRES_INTERNAL_SUPPLIERS") {
      return "PTS 封装失败：市场过程必须至少包含一个内部上游供应过程，推荐将全部供应商一起封装。";
    }
    if (payload.code === "FLOW_DEFAULT_UNIT_CONVERSION_REQUIRED") {
      const first = Array.isArray(payload.violations) ? payload.violations[0] : undefined;
      if (first) {
        const flowName = String(first.flow_name ?? first.flow_uuid ?? "未知 Flow");
        const currentUnit = [first.current_unit_group, first.current_unit].filter(Boolean).join(" / ");
        const defaultUnit = [first.flow_default_unit_group, first.flow_default_unit].filter(Boolean).join(" / ");
        return `当前端口缺少单位组切换规则：${flowName} 当前建模单位 ${currentUnit || "-"}，Flow 默认单位 ${defaultUnit || "-"}。请打开该行“切换”，确认换算系数后保存。`;
      }
      return "当前端口缺少单位组切换规则：请打开相关产品行的“切换”，确认换算系数后保存。";
    }
    if (payload.code === "FLOW_UNIT_REPAIR_AVAILABLE") {
      return "检测到旧导入数据的单位与单位组不一致。请点击“保存并修复”，系统将按单位组默认单位生成新版本。";
    }
    return payload.message ? `${payload.message}` : text;
  } catch {
    return text;
  }
};

const normalizePtsModelingWarnings = (raw: unknown): PtsModelingWarning[] => {
  if (!Array.isArray(raw)) {
    return [];
  }
  const normalized: PtsModelingWarning[] = [];
  raw.forEach((item, index) => {
    if (typeof item === "string") {
      const message = item.trim();
      if (!message) {
        return;
      }
      normalized.push({
        code: `PTS_WARNING_${index + 1}`,
        severity: "warning",
        message,
        evidence: [],
      });
      return;
    }
    if (!item || typeof item !== "object") {
      return;
    }
    const obj = item as Record<string, unknown>;
    const message = String(obj.message ?? obj.detail ?? obj.code ?? "").trim();
    if (!message) {
      return;
    }
    const expectedTotalRaw = Number(obj.expected_total);
    const actualTotalRaw = Number(obj.actual_total);
    normalized.push({
      code: String(obj.code ?? `PTS_WARNING_${index + 1}`),
      severity: String(obj.severity ?? "warning"),
      message,
      ptsUuid: String(obj.pts_uuid ?? "").trim() || undefined,
      ptsNodeId: String(obj.pts_node_id ?? "").trim() || undefined,
      nodeName: String(obj.node_name ?? "").trim() || undefined,
      expectedTotal: Number.isFinite(expectedTotalRaw) ? expectedTotalRaw : undefined,
      actualTotal: Number.isFinite(actualTotalRaw) ? actualTotalRaw : undefined,
      evidence: Array.isArray(obj.evidence) ? obj.evidence : [],
    });
  });
  return normalized;
};

const formatPtsModelingWarningMessage = (warning: PtsModelingWarning, uiLanguage: "zh" | "en"): string => {
  const actualText = warning.actualTotal != null ? warning.actualTotal.toFixed(6) : "-";
  const expectedText = warning.expectedTotal != null ? `${warning.expectedTotal}` : "1";
  if (warning.code === "PTS_INPUT_SHARE_ZERO" || warning.code === "PTS_INPUT_SHARE_BELOW_TARGET") {
    return uiLanguage === "zh"
      ? `输入份额合计 ${actualText}（目标 ${expectedText}）`
      : `Input share total is ${actualText} (target ${expectedText})`;
  }
  return warning.message || warning.code;
};

const buildPtsPublishWarningStatusText = (
  warnings: PtsModelingWarning[],
  uiLanguage: "zh" | "en",
  mode: "publish" | "pack_finalize",
): string => {
  const first = warnings[0];
  const nodeLabel = first?.nodeName || first?.ptsUuid || first?.ptsNodeId || first?.code || "PTS";
  const detail = first ? formatPtsModelingWarningMessage(first, uiLanguage) : "";
  if (uiLanguage === "zh") {
    return mode === "publish"
      ? `警告：PTS保存成功，但市场份额总和不为1。示例：${nodeLabel}（${detail}）`
      : `警告：PTS封装并发布成功，但市场份额总和不为1。示例：${nodeLabel}（${detail}）`;
  }
  return mode === "publish"
    ? `Warning: PTS saved successfully, but market share total is not 1. Example: ${nodeLabel} (${detail})`
    : `Warning: PTS packed and published successfully, but market share total is not 1. Example: ${nodeLabel} (${detail})`;
};

const parsePortIdFromHandle = (handle: unknown, prefix: "in:" | "out:"): string => {
  const raw = String(handle ?? "").trim();
  if (!raw) {
    return "";
  }
  if (raw.startsWith(prefix)) {
    return raw.slice(prefix.length).trim();
  }
  if (prefix === "in:" && raw.startsWith("inr:")) {
    return raw.slice("inr:".length).trim();
  }
  if (prefix === "out:" && raw.startsWith("outl:")) {
    return raw.slice("outl:".length).trim();
  }
  return raw;
};

const getPtsMarketSupplierCoverageIssues = (ptsGraph: LcaGraphPayload | null, uiLanguage: "zh" | "en"): string[] => {
  if (!ptsGraph) {
    return [];
  }
  const nodesById = new Map((ptsGraph.nodes ?? []).map((node) => [node.id, node]));
  const inboundByPort = new Set<string>();
  const inboundByFlow = new Map<string, number>();
  (ptsGraph.exchanges ?? []).forEach((edge) => {
    if (!nodesById.has(edge.fromNode) || !nodesById.has(edge.toNode) || !edge.flowUuid) {
      return;
    }
    const targetPortId = parsePortIdFromHandle(edge.target_port_id ?? edge.targetHandle, "in:");
    const flowKey = `${edge.toNode}::${edge.flowUuid}`;
    inboundByFlow.set(flowKey, (inboundByFlow.get(flowKey) ?? 0) + 1);
    if (targetPortId) {
      inboundByPort.add(`${edge.toNode}::${targetPortId}::${edge.flowUuid}`);
    }
  });

  const issues: string[] = [];
  (ptsGraph.nodes ?? []).forEach((node) => {
    if (node.node_kind !== "market_process") {
      return;
    }
    const inputs = (node.inputs ?? []).filter((port) => port.type !== "biosphere" && port.flowUuid);
    if (inputs.length === 0) {
      return;
    }
    const flowCounts = new Map<string, number>();
    inputs.forEach((port) => {
      flowCounts.set(port.flowUuid, (flowCounts.get(port.flowUuid) ?? 0) + 1);
    });
    const covered = inputs.filter((port) => {
      const portKey = `${node.id}::${port.id}::${port.flowUuid}`;
      if (inboundByPort.has(portKey)) {
        return true;
      }
      return (flowCounts.get(port.flowUuid) ?? 0) === 1 && (inboundByFlow.get(`${node.id}::${port.flowUuid}`) ?? 0) > 0;
    });
    if (covered.length === 0) {
      issues.push(
        uiLanguage === "zh"
          ? `市场过程“${node.name}”没有任何内部供应商。请将至少一个上游供应过程一起封装，推荐封装全部供应商。`
          : `Market process "${node.name}" has no internal supplier. Package at least one upstream supplier, preferably all suppliers.`,
      );
    }
  });
  return issues;
};

export default function App() {
  const functionalUnit = useLcaGraphStore((state) => state.functionalUnit);
  const functionalUnitMetadata = useLcaGraphStore((state) => state.sourceMetadata.functional_unit);
  const nodes = useLcaGraphStore((state) => state.nodes);
  const edges = useLcaGraphStore((state) => state.edges);
  const viewport = useLcaGraphStore((state) => state.viewport);
  const exportGraph = useLcaGraphStore((state) => state.exportGraph);
  const importGraph = useLcaGraphStore((state) => state.importGraph);
  const replacePtsInternalCanvasGraph = useLcaGraphStore((state) => state.replacePtsInternalCanvasGraph);
  const replaceRootPtsShell = useLcaGraphStore((state) => state.replaceRootPtsShell);
  const applyHandleValidationIssues = useLcaGraphStore((state) => state.applyHandleValidationIssues);
  const rebindRootEdgeHandlesForPtsShell = useLcaGraphStore((state) => state.rebindRootEdgeHandlesForPtsShell);
  const repairRootEdgeHandles = useLcaGraphStore((state) => state.rebindRootEdgeHandles);
  const autoConnectByUuid = useLcaGraphStore((state) => state.autoConnectByUuid);
  const connectionHint = useLcaGraphStore((state) => state.connectionHint);
  const clearConnectionHint = useLcaGraphStore((state) => state.clearConnectionHint);
  const goToParentCanvas = useLcaGraphStore((state) => state.goToParentCanvas);
  const activeCanvasKind = useLcaGraphStore((state) => state.activeCanvasKind);
  const activeCanvasId = useLcaGraphStore((state) => state.activeCanvasId);
  const canvases = useLcaGraphStore((state) => state.canvases);
  const getBalancedWarnings = useLcaGraphStore((state) => state.getBalancedWarnings);
  const getBalancedWarningsForCanvas = useLcaGraphStore((state) => state.getBalancedWarningsForCanvas);
  const getMarketWarnings = useLcaGraphStore((state) => state.getMarketWarnings);
  const flowAnimationEnabled = useLcaGraphStore((state) => state.flowAnimationEnabled);
  const setFlowAnimationEnabled = useLcaGraphStore((state) => state.setFlowAnimationEnabled);
  const autoPopupEnabled = useLcaGraphStore((state) => state.autoPopupEnabled);
  const setAutoPopupEnabled = useLcaGraphStore((state) => state.setAutoPopupEnabled);
  const unitAutoScaleEnabled = useLcaGraphStore((state) => state.unitAutoScaleEnabled);
  const setUnitAutoScaleEnabled = useLcaGraphStore((state) => state.setUnitAutoScaleEnabled);
  const uiLanguage = useLcaGraphStore((state) => state.uiLanguage);
  const setUiLanguage = useLcaGraphStore((state) => state.setUiLanguage);
  const pendingPtsCompileNodeId = useLcaGraphStore((state) => state.pendingPtsCompileNodeId);
  const consumePendingPtsCompile = useLcaGraphStore((state) => state.consumePendingPtsCompile);
  const openNodeInspector = useLcaGraphStore((state) => state.openNodeInspector);
  const initialEditorRequest = useMemo(
    () => parseEditorHandoffRequest(window.location.pathname, window.location.search),
    [],
  );
  const fromNebulaOne = useMemo(() => new URLSearchParams(window.location.search).get("from_nebula_one") === "1", []);
  const [editorHandoff] = useState(initialEditorRequest.context);
  const [editorHandoffErrorCode, setEditorHandoffErrorCode] = useState(initialEditorRequest.errorCode);
  const [routeProjectVersion, setRouteProjectVersion] = useState<number | null>(initialEditorRequest.requestedVersion);
  const [handoffSavedCandidate, setHandoffSavedCandidate] = useState<EditorHandoffCandidate | null>(null);
  const [handoffSavedFingerprint, setHandoffSavedFingerprint] = useState("");
  const [handoffCandidateRestoring, setHandoffCandidateRestoring] = useState(false);
  const handoffReturnOrigin = useMemo(
    () => validateNebulaOneReturnOrigin(window.__NEBULA_DESKTOP__?.oneOrigin ?? import.meta.env.VITE_NEBULA_ONE_RETURN_ORIGIN),
    [],
  );

  const [projectId, setProjectId] = useState("");
  const [version, setVersion] = useState("1");
  const [projectName, setProjectName] = useState(DEFAULT_PROJECT_NAME);
  const [currentSourcePolicy, setCurrentSourcePolicy] = useState<SourcePolicy>("open_mixed");
  const [projects, setProjects] = useState<ProjectResponse[]>([]);
  const [busy, setBusy] = useState(false);
  const [statusText, setStatusText] = useState("");
  const [unitRepairRequired, setUnitRepairRequired] = useState(false);
  const [ptsHistoryOpen, setPtsHistoryOpen] = useState(false);
  const [ptsHistoryLoading, setPtsHistoryLoading] = useState(false);
  const [ptsCompileHistory, setPtsCompileHistory] = useState<PtsVersionItem[]>([]);
  const [ptsPublishedHistory, setPtsPublishedHistory] = useState<PtsVersionItem[]>([]);
  const [ptsHistoryActivePublishedVersion, setPtsHistoryActivePublishedVersion] = useState<number | null>(null);
  const [lastRun, setLastRun] = useState<RunResponse | null>(null);
  const [showRunAnalysis, setShowRunAnalysis] = useState(false);
  const [showRunWarnings, setShowRunWarnings] = useState(false);
  const [lciaMethodSelection, setLciaMethodSelection] = useState("EF v3.1");
  const [draftLciaMethodSelection, setDraftLciaMethodSelection] = useState("EF v3.1");
  const [showRunConfigDialog, setShowRunConfigDialog] = useState(false);
  const [hasNonEcoElementaryFlows, setHasNonEcoElementaryFlows] = useState(false);
  const [hasEcoLciaContent, setHasEcoLciaContent] = useState(false);
  const [ecoinventLciaRuntimeAvailable, setEcoinventLciaRuntimeAvailable] = useState(false);
  const [repairInspectorTab, setRepairInspectorTab] = useState<"external_in" | "external_out" | undefined>(undefined);
  const [repairProcessInfoNodeId, setRepairProcessInfoNodeId] = useState<string | undefined>(undefined);
  const [runIssueAssociationTarget, setRunIssueAssociationTarget] = useState<{
    nodeId: string;
    portId: string;
    requestKey: number;
  } | null>(null);
  const runIssueAssociationRequestRef = useRef(0);
  const [productDetailViewKey, setProductDetailViewKey] = useState("");
  const [lciaMethodOptions, setLciaMethodOptions] = useState<string[]>(["EF v3.1"]);
  const [lciaMethodIndicatorCounts, setLciaMethodIndicatorCounts] = useState<Record<string, number>>({});
  const refreshLciaMethodStatus = useCallback(async (): Promise<boolean | null> => {
    const response = await fetch(`${API_BASE}/reference/lcia-methods`, { cache: "no-store" });
    if (!response.ok) {
      return null;
    }
    const payload = (await response.json()) as {
      methods?: unknown[];
      default_method?: unknown;
      method_indicator_counts?: Record<string, unknown>;
      ecoinvent_lcia_runtime_available?: unknown;
    };
    const methods = (payload.methods ?? [])
      .map((item) => String(item ?? "").trim())
      .filter(Boolean);
    if (methods.length > 0) {
      setLciaMethodOptions(methods);
    }
    const counts: Record<string, number> = {};
    Object.entries(payload.method_indicator_counts ?? {}).forEach(([method, count]) => {
      const key = String(method).trim();
      const value = Number(count ?? 0);
      if (key && Number.isFinite(value)) {
        counts[key] = value;
      }
    });
    setLciaMethodIndicatorCounts(counts);
    const runtimeAvailable = Boolean(payload.ecoinvent_lcia_runtime_available);
    setEcoinventLciaRuntimeAvailable(runtimeAvailable);
    const defaultMethod = String(payload.default_method ?? "EF v3.1").trim();
    if (defaultMethod) {
      setLciaMethodSelection((current) =>
        current && (current === "all" || methods.length === 0 || methods.includes(current))
          ? current
          : defaultMethod,
      );
      setDraftLciaMethodSelection((current) =>
        current && (current === "all" || methods.length === 0 || methods.includes(current))
          ? current
          : defaultMethod,
      );
    }
    return runtimeAvailable;
  }, []);
  const lciaMethodRestrictsToEf31 = currentSourcePolicy === "tidas_compliant"
    || (currentSourcePolicy !== "ecoinvent_strict" && hasNonEcoElementaryFlows);
  const availableLciaMethodOptions = useMemo(() => {
    if (lciaMethodRestrictsToEf31) {
      return ["EF v3.1"];
    }
    return Array.from(new Set(["EF v3.1", ...lciaMethodOptions]));
  }, [lciaMethodOptions, lciaMethodRestrictsToEf31]);
  const lciaRunBlockedByStrictSource = currentSourcePolicy === "ecoinvent_strict"
    && hasNonEcoElementaryFlows
    && draftLciaMethodSelection !== "EF v3.1";
  const lciaRunBlockedByMissingEcoRuntime = hasEcoLciaContent && !ecoinventLciaRuntimeAvailable;
  useEffect(() => {
    if (!lciaMethodRestrictsToEf31) {
      return;
    }
    if (lciaMethodSelection !== "EF v3.1") {
      setLciaMethodSelection("EF v3.1");
    }
    if (draftLciaMethodSelection !== "EF v3.1") {
      setDraftLciaMethodSelection("EF v3.1");
    }
  }, [draftLciaMethodSelection, lciaMethodRestrictsToEf31, lciaMethodSelection]);
  const [ptsPublishWarnings, setPtsPublishWarnings] = useState<PtsModelingWarning[]>([]);
  const [showPtsPublishWarnings, setShowPtsPublishWarnings] = useState(false);
  const [showTargetProductDialog, setShowTargetProductDialog] = useState(false);
  const [canvasLoadKey, setCanvasLoadKey] = useState(0);
  const [selectedProductKey, setSelectedProductKey] = useState("");
  const [targetProductQuantityMode, setTargetProductQuantityMode] = useState<ProjectTargetQuantityMode>("custom");
  const [targetProductQuantity, setTargetProductQuantity] = useState("1");
  const [targetProductUnit, setTargetProductUnit] = useState("");
  const [targetProductDraftKey, setTargetProductDraftKey] = useState("");
  const [targetProductDraftQuantityMode, setTargetProductDraftQuantityMode] = useState<ProjectTargetQuantityMode>("custom");
  const [targetProductDraftQuantity, setTargetProductDraftQuantity] = useState("1");
  const [targetProductDraftUnit, setTargetProductDraftUnit] = useState("");
  const [resultProductViewKey, setResultProductViewKey] = useState("");
  const [resultProductViewMode, setResultProductViewMode] = useState<ResultProductViewMode>("target_total");
  const [expandedResultProcesses, setExpandedResultProcesses] = useState<string[]>([]);
  const [hydrated, setHydrated] = useState(false);
  const [ptsCanvasLoading, setPtsCanvasLoading] = useState(false);
  const [unitDefinitions, setUnitDefinitions] = useState<UnitDefinitionRow[]>([]);
  const unitFactorMap = useMemo(() => {
    const map = new Map<string, number>();
    unitDefinitions.forEach((row) => {
      map.set(`${row.unit_group}::${row.unit_name}`, Number(row.factor_to_reference || 0));
    });
    return map;
  }, [unitDefinitions]);
  const [resultUnitMode, setResultUnitMode] = useState<ResultUnitMode>("defined");
  const [versionTraveling, setVersionTraveling] = useState(false);
  const [appMode, setAppMode] = useState<AppMode>("management");
  const [routeProjectId, setRouteProjectId] = useState(() => getProjectIdFromPathname(window.location.pathname));
  const [missingProductNodes, setMissingProductNodes] = useState<MissingProductNode[]>([]);
  const [flowNameSyncState, setFlowNameSyncState] = useState<FlowNameSyncState>({
    needed: false,
    outdatedCount: 0,
    examples: [],
  });
  const [projectIntegrity, setProjectIntegrity] = useState<ProjectIntegritySummary>(EMPTY_PROJECT_INTEGRITY);
  const [showProjectIntegrityDialog, setShowProjectIntegrityDialog] = useState(false);
  const hydratedRef = useRef(false);
  const routeSyncRef = useRef("");
  const routeHydrationAttemptRef = useRef("");

  const syncProjectRoute = useCallback((
    nextProjectId: string,
    nextAppMode: AppMode,
    replace = false,
    nextVersion: number | null = routeProjectVersion,
  ) => {
    const nextPathname = nextAppMode === "editor" && nextProjectId ? buildProjectPathname(nextProjectId) : "/";
    const nextParams = new URLSearchParams(buildEditorHandoffSearch(editorHandoff, nextAppMode === "editor" ? nextVersion : null));
    if (fromNebulaOne && !editorHandoff) nextParams.set("from_nebula_one", "1");
    const nextSearch = nextParams.size ? `?${nextParams}` : "";
    const nextPath = `${nextPathname}${nextSearch}`;
    const currentPath = `${window.location.pathname || "/"}${window.location.search || ""}`;
    if (currentPath === nextPath) {
      routeSyncRef.current = nextPath;
      return;
    }
    const method = replace ? "replaceState" : "pushState";
    if (window.location.protocol !== "file:") window.history[method](window.history.state, "", nextPath);
    routeSyncRef.current = nextPath;
    setRouteProjectId(getProjectIdFromPathname(nextPathname));
    setRouteProjectVersion(nextAppMode === "editor" ? nextVersion : null);
  }, [editorHandoff, fromNebulaOne, routeProjectVersion]);
  const navigateToManagement = useCallback(() => {
    setStatusText("");
    setAppMode("management");
    syncProjectRoute("", "management");
  }, [syncProjectRoute]);
  const lastSavedFingerprintRef = useRef<string>("");
  const backgroundSaveInFlightRef = useRef(false);
  const suppressAutoSaveRef = useRef(false);
  const suppressAutoSaveUntilRef = useRef(0);
  const ptsResourceHydrationRef = useRef("");
  const ptsAutoPublishInFlightRef = useRef("");
  const rootPtsProjectionHydrationRef = useRef<Record<string, string>>({});
  const ptsDraftInitInFlightRef = useRef<Record<string, true>>({});
  const ptsDraftInitializedRef = useRef<Record<string, true>>({});
  const loadPerformanceSpanCounterRef = useRef(0);
  const activeProjectLoadTokenRef = useRef(0);
  const currentTargetProductConfig = useMemo<ProjectTargetProductConfig | null>(() => {
    if (!selectedProductKey) return null;
    const [processUuid = "", flowUuid = ""] = selectedProductKey.split("::");
    return {
      processUuid, flowUuid, quantityMode: targetProductQuantityMode,
      quantity: parseTargetProductQuantity(targetProductQuantity), unit: targetProductUnit || undefined,
    };
  }, [selectedProductKey, targetProductQuantityMode, targetProductQuantity, targetProductUnit]);
  const handoffCurrentFingerprint = useMemo(
    () => JSON.stringify(
      applyProjectTargetProductConfig(normalizeGraphPayload(exportGraph()), currentTargetProductConfig),
    ),
    [canvases, exportGraph, functionalUnit, currentTargetProductConfig],
  );

  useEffect(() => {
    if (!busy) window.__NEBULA_DESKTOP__?.setEditorDirty?.(Boolean(
      projectId && lastSavedFingerprintRef.current && handoffCurrentFingerprint !== lastSavedFingerprintRef.current,
    ));
  }, [busy, projectId, handoffCurrentFingerprint]);

  const startLoadPerformanceSpan = useCallback((label: string) => {
    if (typeof performance === "undefined" || typeof performance.mark !== "function") {
      return () => { };
    }
    const spanId = `${label}:${Date.now()}:${++loadPerformanceSpanCounterRef.current}`;
    const startMark = `${spanId}:start`;
    const endMark = `${spanId}:end`;
    performance.mark(startMark);
    return () => {
      performance.mark(endMark);
      performance.measure(label, startMark, endMark);
      performance.clearMarks(startMark);
      performance.clearMarks(endMark);
    };
  }, []);

  const measureLoadPerformanceSync = useCallback(
    <T,>(label: string, fn: () => T): T => {
      const endSpan = startLoadPerformanceSpan(label);
      try {
        return fn();
      } finally {
        endSpan();
      }
    },
    [startLoadPerformanceSpan],
  );

  const measureLoadPerformanceAsync = useCallback(
    async <T,>(label: string, fn: () => Promise<T>): Promise<T> => {
      const endSpan = startLoadPerformanceSpan(label);
      try {
        return await fn();
      } finally {
        endSpan();
      }
    },
    [startLoadPerformanceSpan],
  );

  const scheduleAfterNextPaint = useCallback((task: () => void) => {
    if (typeof window === "undefined" || typeof window.requestAnimationFrame !== "function") {
      setTimeout(task, 0);
      return;
    }
    window.requestAnimationFrame(() => {
      window.requestAnimationFrame(task);
    });
  }, []);

  const schedulePostLoadUiTask = useCallback((task: () => void) => {
    const runTask = () => {
      startTransition(() => {
        task();
      });
    };
    const idleCapableWindow = window as Window & {
      requestIdleCallback?: (callback: () => void) => number;
    };
    if (typeof idleCapableWindow.requestIdleCallback === "function") {
      idleCapableWindow.requestIdleCallback(() => {
        runTask();
      });
      return;
    }
    setTimeout(runTask, 0);
  }, []);

  const bumpCanvasLoadKey = useCallback(() => {
    setCanvasLoadKey((prev) => prev + 1);
  }, []);

  const importGraphWithLoadKey = useCallback(
    (graph: LcaGraphPayload) => {
      bumpCanvasLoadKey();
      importGraph(graph);
    },
    [bumpCanvasLoadKey, importGraph],
  );

  const replacePtsInternalCanvasGraphWithLoadKey = useCallback(
    (ptsNodeId: string, graph: LcaGraphPayload, options?: { name?: string }) => {
      bumpCanvasLoadKey();
      replacePtsInternalCanvasGraph(ptsNodeId, graph, options);
    },
    [bumpCanvasLoadKey, replacePtsInternalCanvasGraph],
  );

  const activeCanvas = useMemo(() => canvases[activeCanvasId], [activeCanvasId, canvases]);
  const activePtsNode = useMemo(() => {
    if (activeCanvasKind !== "pts_internal") {
      return undefined;
    }
    const ptsNodeId = activeCanvas?.parentPtsNodeId;
    if (!ptsNodeId) {
      return undefined;
    }
    return canvases.root?.nodes.find((node) => node.id === ptsNodeId && node.data.nodeKind === "pts_module");
  }, [activeCanvas, activeCanvasKind, canvases.root]);
  const activePtsUuid = activePtsNode?.data.ptsUuid ?? activePtsNode?.data.processUuid ?? "";
  const activePtsHydrationKey =
    activeCanvasKind === "pts_internal" && projectId && activePtsUuid && activeCanvasId
      ? `${projectId}:${activePtsUuid}:${activeCanvasId}`
      : "";
  const showPtsCanvasLoading =
    activeCanvasKind === "pts_internal" &&
    Boolean(activePtsHydrationKey) &&
    (ptsCanvasLoading || ptsResourceHydrationRef.current !== activePtsHydrationKey);

  const buildPtsInternalGraphPayload = useCallback((canvasId: string): LcaGraphPayload | null => {
    const canvas = canvases[canvasId];
    if (!canvas || canvas.kind !== "pts_internal") {
      return null;
    }
    return {
      functionalUnit: canvas.name || "PTS",
      metadata: {
        source: "pts_resource",
        canvas_id: canvas.id,
        parent_pts_node_id: canvas.parentPtsNodeId,
        node_positions: Object.fromEntries(
          canvas.nodes.map((node) => [
            node.id,
            {
              x: node.position.x,
              y: node.position.y,
            },
          ]),
        ),
      },
      nodes: canvas.nodes.map((node) => ({
        id: node.id,
        node_kind: node.data.nodeKind,
        mode: node.data.mode,
        market_allow_mixed_flows: node.data.marketAllowMixedFlows,
        lci_role: node.data.lciRole,
        pts_uuid: node.data.ptsUuid,
        process_uuid: node.data.processUuid,
        name: node.data.name,
        location: node.data.location,
        reference_product: node.data.referenceProduct,
        reference_product_flow_uuid: node.data.referenceProductFlowUuid,
        reference_product_direction: node.data.referenceProductDirection,
        reference_year: node.data.referenceYear,
        time_representativeness: node.data.timeRepresentativeness,
        technology_description: node.data.technologyDescription,
        inputs: node.data.inputs,
        outputs: node.data.outputs,
        position: {
          x: node.position.x,
          y: node.position.y,
        },
      })) as LcaGraphPayload["nodes"],
      exchanges: canvas.edges.map((edge) => ({
        id: edge.id,
        fromNode: edge.source,
        toNode: edge.target,
        sourceHandle: edge.sourceHandle ?? undefined,
        targetHandle: edge.targetHandle ?? undefined,
        flowUuid: edge.data?.flowUuid ?? "",
        flowName: edge.data?.flowName ?? "",
        quantityMode: edge.data?.quantityMode ?? "single",
        amount: edge.data?.amount ?? 0,
        providerAmount: edge.data?.providerAmount,
        consumerAmount: edge.data?.consumerAmount,
        unit: edge.data?.unit ?? "kg",
        type: edge.data?.type ?? "technosphere",
        allocation: edge.data?.allocation ?? "none",
        dbMapping: edge.data?.dbMapping,
      })),
    };
  }, [canvases]);

  const buildPtsCompileFallbackGraph = useCallback((params: {
    ptsCanvasId: string;
    ptsNodeId: string;
    ptsUuid: string;
  }): LcaGraphPayload | null => {
    const ptsGraph = buildPtsInternalGraphPayload(params.ptsCanvasId);
    const ptsNode = canvases.root?.nodes.find(
      (node) => node.id === params.ptsNodeId && node.data.nodeKind === "pts_module",
    );
    const ptsCanvas = canvases[params.ptsCanvasId];
    if (!ptsGraph || !ptsNode) {
      return null;
    }
    const shellNode = {
      id: ptsNode.id,
      node_kind: "pts_module" as const,
      mode: ptsNode.data.mode ?? "normalized",
      pts_uuid: params.ptsUuid,
      process_uuid: ptsNode.data.processUuid,
      name: ptsNode.data.name,
      location: ptsNode.data.location,
      reference_product: ptsNode.data.referenceProduct,
      reference_product_flow_uuid: ptsNode.data.referenceProductFlowUuid,
      reference_product_direction: ptsNode.data.referenceProductDirection,
      reference_year: ptsNode.data.referenceYear,
      time_representativeness: ptsNode.data.timeRepresentativeness,
      technology_description: ptsNode.data.technologyDescription,
      inputs: [],
      outputs: [],
    };
    return normalizeGraphPayload({
      ...ptsGraph,
      nodes: [...ptsGraph.nodes, shellNode],
      metadata: {
        ...(ptsGraph.metadata ?? {}),
        canvases: [
          {
            id: "root",
            name: "主图",
            kind: "root",
            nodes: [shellNode],
            edges: [],
          },
          {
            id: params.ptsCanvasId,
            name: ptsCanvas?.name ?? ptsGraph.functionalUnit ?? "PTS",
            kind: "pts_internal",
            parentPtsNodeId: ptsNode.id,
            nodes: ptsGraph.nodes,
            edges: ptsGraph.exchanges,
          },
        ],
      },
    });
  }, [buildPtsInternalGraphPayload, canvases.root, canvases]);

  const buildPtsResourcePayloadForNode = useCallback(async (
    params: {
      ptsNodeId: string;
      ptsCanvasId: string;
      ptsUuid: string;
    },
    options?: { includePortsPolicy?: boolean; initializeOnly?: boolean },
  ) => {
    const ptsNode = canvases.root?.nodes.find(
      (node) => node.id === params.ptsNodeId && node.data.nodeKind === "pts_module",
    );
    const ptsGraph = buildPtsInternalGraphPayload(params.ptsCanvasId);
    if (!ptsNode || !ptsGraph) {
      return null;
    }
    const currentRootInputs = (ptsNode.data.inputs ?? [])
      .map((port) => normalizePtsProjectedPort(port as unknown as Record<string, unknown>, "inputs"))
      .filter(Boolean);
    const currentRootOutputs = (ptsNode.data.outputs ?? [])
      .map((port) => normalizePtsProjectedPort(port as unknown as Record<string, unknown>, "outputs"))
      .filter(Boolean);
    let baseShellInputs = currentRootInputs;
    let baseShellOutputs = currentRootOutputs;
    const shouldFetchExistingResource = Boolean(
      options?.includePortsPolicy ||
      ptsNode.data.ptsPublishedVersion ||
      ptsNode.data.ptsPublishedArtifactId,
    );
    if (shouldFetchExistingResource) {
      try {
        const resourceResp = await fetch(`${API_BASE}/pts/${encodeURIComponent(params.ptsUuid)}`);
        // A root shell can have an empty local canvas until its draft is loaded.
        // Never replace the stored graph just because the shell is empty.
        if (options?.initializeOnly && resourceResp.status !== 404) {
          if (!resourceResp.ok) throw new Error(`PTS lookup failed (${resourceResp.status})`);
          return null;
        }
        if (resourceResp.ok) {
          const payload = (await resourceResp.json()) as PtsResourceResponse;
          const shellNode = payload.shell_node ?? {};
          const shellInputs = (Array.isArray(shellNode.inputs) ? shellNode.inputs : [])
            .map((port) => normalizePtsProjectedPort(port as Record<string, unknown>, "inputs"))
            .filter(Boolean);
          const shellOutputs = (Array.isArray(shellNode.outputs) ? shellNode.outputs : [])
            .map((port) => normalizePtsProjectedPort(port as Record<string, unknown>, "outputs"))
            .filter(Boolean);
          if (shellInputs.length > 0) {
            baseShellInputs = shellInputs;
          }
          if (shellOutputs.length > 0) {
            baseShellOutputs = shellOutputs;
          }
        }
      } catch (error) {
        if (options?.initializeOnly) throw error;
        // fall back to current root shell only when backend resource is not available yet
      }
    }
    const includePortsPolicy = options?.includePortsPolicy === true;
    const portsPolicyInputs = includePortsPolicy
      ? mergePtsPortsWithRootOverrides("input", currentRootInputs, currentRootInputs)
      : undefined;
    const portsPolicyOutputs = includePortsPolicy
      ? mergePtsPortsWithRootOverrides("output", currentRootOutputs, currentRootOutputs)
      : undefined;
    const preserveBackendShellVisibility = shouldFetchExistingResource;
    const shellInputs = mergePtsPortsWithRootOverrides("input", baseShellInputs, currentRootInputs, {
      preserveVisibilityFromBase: preserveBackendShellVisibility,
    });
    const shellOutputs = mergePtsPortsWithRootOverrides("output", baseShellOutputs, currentRootOutputs, {
      preserveVisibilityFromBase: preserveBackendShellVisibility,
    });
    const requestBody = {
      project_id: projectId,
      name: ptsNode.data.name,
      pts_node_id: ptsNode.id,
      pts_graph: ptsGraph,
      ...(includePortsPolicy
        ? {
          ports_policy: {
            inputs: portsPolicyInputs ?? [],
            outputs: portsPolicyOutputs ?? [],
          },
        }
        : {}),
      shell_node: {
        id: ptsNode.id,
        node_kind: ptsNode.data.nodeKind,
        mode: ptsNode.data.mode,
        pts_uuid: ptsNode.data.ptsUuid,
        process_uuid: ptsNode.data.processUuid,
        name: ptsNode.data.name,
        location: ptsNode.data.location,
        reference_product: ptsNode.data.referenceProduct,
        reference_product_flow_uuid: ptsNode.data.referenceProductFlowUuid,
        reference_product_direction: ptsNode.data.referenceProductDirection,
        reference_year: ptsNode.data.referenceYear,
        time_representativeness: ptsNode.data.timeRepresentativeness,
        technology_description: ptsNode.data.technologyDescription,
        inputs: shellInputs,
        outputs: shellOutputs,
        emissions: [],
      },
    };
    debugPts("buildPtsResourcePayloadForNode", {
      ptsNodeId: ptsNode.id,
      ptsUuid: params.ptsUuid,
      includePortsPolicy,
      portsPolicyInputs,
      portsPolicyOutputs,
      shellInputs,
      shellOutputs,
    });
    return requestBody;
  }, [buildPtsInternalGraphPayload, canvases.root, projectId]);

  const persistPtsResourceForNode = useCallback(async (params: {
    initializeOnly?: boolean;
    ptsNodeId: string;
    ptsCanvasId: string;
    ptsUuid: string;
  }) => {
    if (!projectId) {
      return;
    }
    const requestBody = await buildPtsResourcePayloadForNode(params, {
      includePortsPolicy: true,
      initializeOnly: params.initializeOnly,
    });
    if (!requestBody) {
      return;
    }
    const response = await fetch(`${API_BASE}/pts/${encodeURIComponent(params.ptsUuid)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(requestBody),
    });
    if (!response.ok) {
      throw new Error((await response.text()) || `persist pts failed: ${response.status}`);
    }
  }, [buildPtsResourcePayloadForNode, projectId]);

  const persistPtsResource = useCallback(async () => {
    if (activeCanvasKind !== "pts_internal" || !activeCanvas || !activePtsNode || !activePtsUuid) {
      return;
    }
    await persistPtsResourceForNode({
      ptsNodeId: activePtsNode.id,
      ptsCanvasId: activeCanvas.id,
      ptsUuid: activePtsUuid,
    });
  }, [activeCanvas, activeCanvasKind, activePtsNode, activePtsUuid, persistPtsResourceForNode]);

  const refreshSingleRootPtsProjectionFromBackend = useCallback(
    async (
      ptsNodeId: string,
      ptsUuid: string,
      targetProjectId?: string,
      options?: { rebindEdges?: boolean; resetVisibility?: boolean; preferredVisiblePortIds?: string[] },
    ) => {
      const effectiveProjectId = targetProjectId ?? projectId;
      if (!effectiveProjectId || !ptsNodeId || !ptsUuid) {
        return;
      }
      const currentNode = useLcaGraphStore
        .getState()
        .canvases.root?.nodes.find((node) => node.id === ptsNodeId && node.data.nodeKind === "pts_module");
      if (!currentNode) {
        return;
      }
      debugPts("refreshSingleRootPtsProjectionFromBackend:start", {
        projectId: effectiveProjectId,
        ptsNodeId,
        ptsUuid,
        rebindEdges: options?.rebindEdges !== false,
      });
      const resourceResp = await fetch(`${API_BASE}/pts/${encodeURIComponent(ptsUuid)}`);
      if (!resourceResp.ok) {
        return;
      }
      const resourcePayload = (await resourceResp.json()) as PtsResourceResponse;
      const params = new URLSearchParams({ project_id: effectiveProjectId });
      const portsResp = await fetch(`${API_BASE}/pts/${encodeURIComponent(ptsUuid)}/ports?${params.toString()}`);
      if (!portsResp.ok) {
        return;
      }
      const portsPayload = (await portsResp.json()) as PtsPortsResponse;
      const nextInputsRaw = (portsPayload.ports?.inputs ?? []).map((port) => normalizePtsProjectedPort(port, "inputs")).filter(Boolean);
      const nextOutputsRaw = (portsPayload.ports?.outputs ?? []).map((port) => normalizePtsProjectedPort(port, "outputs")).filter(Boolean);
      const shellNode = resourcePayload.shell_node ?? {};
      const shellPublishedArtifactId =
        typeof shellNode.pts_published_artifact_id === "string" ? shellNode.pts_published_artifact_id : undefined;
      const shellPatch = buildRootPtsShellPatch(
        currentNode,
        shellNode,
        mergeProjectedPortsWithRootVisibility(currentNode.data.inputs, nextInputsRaw, {
          resetVisibility: options?.resetVisibility,
          preferredVisiblePortIds: options?.preferredVisiblePortIds,
          debugLabel: "refreshSingleRootPtsProjectionFromBackend:mergeInputs",
        }),
        mergeProjectedPortsWithRootVisibility(currentNode.data.outputs, nextOutputsRaw, {
          resetVisibility: options?.resetVisibility,
          preferredVisiblePortIds: options?.preferredVisiblePortIds,
          debugLabel: "refreshSingleRootPtsProjectionFromBackend:mergeOutputs",
        }),
        resourcePayload.active_published_version ?? portsPayload.published_version ?? currentNode.data.ptsPublishedVersion,
        shellPublishedArtifactId ?? currentNode.data.ptsPublishedArtifactId,
      );
      replaceRootPtsShell(ptsNodeId, {
        nodeKind: shellPatch.nodeKind,
        mode: shellPatch.mode,
        ptsUuid: shellPatch.ptsUuid,
        processUuid: shellPatch.processUuid,
        name: shellPatch.name,
        location: shellPatch.location,
        referenceProduct: shellPatch.referenceProduct,
        referenceProductFlowUuid: shellPatch.referenceProductFlowUuid,
        referenceProductDirection: shellPatch.referenceProductDirection,
        inputs: shellPatch.inputs,
        outputs: shellPatch.outputs,
        publishedVersion: shellPatch.publishedVersion,
        publishedArtifactId: shellPatch.publishedArtifactId,
      });
      if (options?.rebindEdges !== false) {
        rebindRootEdgeHandlesForPtsShell(ptsNodeId, {
          inputs: shellPatch.inputs,
          outputs: shellPatch.outputs,
        });
      }
      debugPts("refreshSingleRootPtsProjectionFromBackend:end", {
        ptsNodeId,
        ptsUuid,
        inputs: nextInputsRaw.map((port) => ({ id: port.id, flowUuid: port.flowUuid, showOnNode: port.showOnNode })),
        outputs: nextOutputsRaw.map((port) => ({ id: port.id, flowUuid: port.flowUuid, showOnNode: port.showOnNode })),
      });
    },
    [projectId, rebindRootEdgeHandlesForPtsShell, replaceRootPtsShell],
  );

  const applySingleRootPtsProjection = useCallback(
    (
      ptsNodeId: string,
      shellNodeRaw: Record<string, unknown> | null | undefined,
      shellInputs: FlowPort[],
      shellOutputs: FlowPort[],
      options?: {
        publishedVersion?: number | null;
        publishedArtifactId?: string;
        rebindEdges?: boolean;
      },
    ) => {
      const currentNode = useLcaGraphStore
        .getState()
        .canvases.root?.nodes.find((node) => node.id === ptsNodeId && node.data.nodeKind === "pts_module");
      if (!currentNode) {
        return;
      }
      const shellPatch = buildRootPtsShellPatch(
        currentNode,
        shellNodeRaw,
        shellInputs,
        shellOutputs,
        options?.publishedVersion ?? currentNode.data.ptsPublishedVersion,
        options?.publishedArtifactId ?? currentNode.data.ptsPublishedArtifactId,
      );
      replaceRootPtsShell(ptsNodeId, {
        nodeKind: shellPatch.nodeKind,
        mode: shellPatch.mode,
        ptsUuid: shellPatch.ptsUuid,
        processUuid: shellPatch.processUuid,
        name: shellPatch.name,
        location: shellPatch.location,
        referenceProduct: shellPatch.referenceProduct,
        referenceProductFlowUuid: shellPatch.referenceProductFlowUuid,
        referenceProductDirection: shellPatch.referenceProductDirection,
        inputs: shellPatch.inputs,
        outputs: shellPatch.outputs,
        publishedVersion: shellPatch.publishedVersion,
        publishedArtifactId: shellPatch.publishedArtifactId,
      });
      if (options?.rebindEdges !== false) {
        rebindRootEdgeHandlesForPtsShell(ptsNodeId, {
          inputs: shellPatch.inputs,
          outputs: shellPatch.outputs,
        });
      }
    },
    [rebindRootEdgeHandlesForPtsShell, replaceRootPtsShell],
  );


  const i18n = useMemo(
    () =>
      uiLanguage === "zh"
        ? {
          appTitle: "星云LCA",
          projectNameLabel: "项目名称",
          backHome: "返回主页",
          createProject: "新建项目",
          deleteProject: "删除项目",
          atLeastOneProject: "至少保留一个项目",
          deleteCurrentProject: "删除当前项目",
          ptsMode: "PTS模块编辑模式",
          save: "保存",
          publish: "发布",
          history: "版本历史",
          saveBack: "返回主图",
          run: "计算",
          result: "结果分析",
          close: "关闭",
          summary: "Summary",
          issues: "内容",
          handoffNew: "正在为 Nebula One 新建专业模型。请新建项目并手动保存一个版本。",
          handoffExisting: "正在编辑 Nebula One 指定的模型版本。保存将生成新的专业模型版本。",
          handoffConfigMissing: "未配置 Nebula One 返回地址，保存后暂时无法返回。",
          handoffSavedReady: "新版本已保存，可返回 Nebula One 复核并确认接入。",
          cancelHandoff: "取消并返回",
          returnToOne: "返回 Nebula One",
        }
        : {
          appTitle: "Nebula LCA",
          projectNameLabel: "Project",
          backHome: "Back Home",
          createProject: "New Project",
          deleteProject: "Delete Project",
          atLeastOneProject: "Keep at least one project",
          deleteCurrentProject: "Delete current project",
          ptsMode: "PTS Module Edit Mode",
          save: "Save",
          publish: "Publish",
          history: "History",
          saveBack: "Back To Model",
          run: "Compute",
          result: "Run Analysis",
          close: "Close",
          summary: "Summary",
          issues: "Message",
          handoffNew: "Creating a professional model for Nebula One. Create a project and save one version manually.",
          handoffExisting: "Editing the exact model version selected by Nebula One. Saving creates a new professional model version.",
          handoffConfigMissing: "The Nebula One return origin is not configured, so this session cannot return yet.",
          handoffSavedReady: "The new version is saved and ready for Nebula One to verify and attach.",
          cancelHandoff: "Cancel and return",
          returnToOne: "Return to Nebula One",
        },
    [uiLanguage],
  );

  const applyTargetProductDraft = useCallback((graph: LcaGraphPayload) => {
    const targetProductConfig = reconcileProjectTargetProductConfig(graph, readProjectTargetProductConfig(graph));
    setSelectedProductKey(
      targetProductConfig ? buildProjectTargetMatchKey(targetProductConfig.processUuid, targetProductConfig.flowUuid) : "",
    );
    setTargetProductQuantityMode(targetProductConfig?.quantityMode ?? "custom");
    setTargetProductQuantity(String(targetProductConfig?.quantity ?? 1));
    setTargetProductUnit(targetProductConfig?.unit ?? "");
  }, []);

  const fetchLatestProjectGraph = useCallback(
    async (
      targetProjectId: string,
    ): Promise<
      | { kind: "fresh"; payload: ModelVersionResponse }
      | { kind: "not_modified"; payload: ModelVersionResponse }
      | { kind: "miss"; status: number }
    > => {
      const endpoint = `${API_BASE}/projects/${encodeURIComponent(targetProjectId)}/latest`;
      let useCachedEtag = true;
      for (;;) {
        const cached = readLatestProjectCache(targetProjectId);
        const cacheGeneration = getLatestProjectCacheGeneration(targetProjectId);
        const response = await fetch(endpoint, {
          cache: useCachedEtag ? "default" : "no-store",
          headers: useCachedEtag && cached?.etag ? { "If-None-Match": cached.etag } : undefined,
        });
        if (cacheGeneration !== getLatestProjectCacheGeneration(targetProjectId)) {
          useCachedEtag = false;
          continue;
        }
        if (response.status === 304 && cached?.payload) {
          return { kind: "not_modified", payload: cached.payload };
        }
        if (!response.ok) {
          return { kind: "miss", status: response.status };
        }
        const payload = (await response.json()) as ModelVersionResponse;
        if (cacheGeneration !== getLatestProjectCacheGeneration(targetProjectId)) {
          useCachedEtag = false;
          continue;
        }
        const etag = response.headers.get("ETag");
        if (etag) {
          writeLatestProjectCache(targetProjectId, {
            etag,
            payload,
            cachedAt: Date.now(),
          });
        }
        return { kind: "fresh", payload };
      }
    },
    [],
  );

  const loadProjectGraph = useCallback(
    async (
      targetProjectId: string,
      targetProjectName?: string,
      options: { announceRestore?: boolean; createdProject?: ProjectResponse } = {},
    ) => {
      const loadToken = ++activeProjectLoadTokenRef.current;
      if (options.announceRestore !== false) {
        setStatusText("项目读取中...");
      }
      const endFirstPaintReadySpan = startLoadPerformanceSpan("project-load:first-paint-ready");
      let firstPaintReadyClosed = false;
      const closeFirstPaintReadySpan = () => {
        if (firstPaintReadyClosed) {
          return;
        }
        firstPaintReadyClosed = true;
        endFirstPaintReadySpan();
      };
      try {
        const latestResult = await measureLoadPerformanceAsync("project-load:fetch-latest", async () =>
          fetchLatestProjectGraph(targetProjectId),
        );
        if (loadToken !== activeProjectLoadTokenRef.current) {
          closeFirstPaintReadySpan();
          return null;
        }
        if (latestResult.kind === "fresh" || latestResult.kind === "not_modified") {
          const latest = latestResult.payload;
          const resolvedProjectName =
            String(targetProjectName ?? latest.name ?? latest.project_name ?? "").trim() ||
            projects.find((item) => item.project_id === latest.project_id)?.name ||
            latest.project_id;
          debugPts("loadProjectGraph:latest:raw", {
            projectId: latest.project_id,
            version: latest.version,
            ptsNodeIds: ((latest.graph?.nodes ?? []) as Array<Record<string, unknown>>)
              .filter((node) => String(node.node_kind ?? "") === "pts_module")
              .map((node) => ({
                id: node.id,
                ptsUuid: node.pts_uuid,
                inputs: summarizeRawPtsPortsForDebug(node.inputs),
                outputs: summarizeRawPtsPortsForDebug(node.outputs),
              })),
          });
          const normalizedLatestGraph = measureLoadPerformanceSync("project-load:normalize", () =>
            normalizeGraphPayload(latest.graph),
          );
          debugPts("loadProjectGraph:latest", {
            projectId: latest.project_id,
            version: latest.version,
            nodeCount: normalizedLatestGraph.nodes?.length ?? 0,
            edgeCount: normalizedLatestGraph.exchanges?.length ?? 0,
            ptsNodeIds: (normalizedLatestGraph.nodes ?? [])
              .filter((node) => node.node_kind === "pts_module")
              .map((node) => ({
                id: node.id,
                ptsUuid: node.pts_uuid,
                inputs: summarizePtsPortsForDebug(node.inputs as FlowPort[] | undefined),
                outputs: summarizePtsPortsForDebug(node.outputs as FlowPort[] | undefined),
              })),
            edges: (normalizedLatestGraph.exchanges ?? []).map((edge) => ({
              id: edge.id,
              sourceHandle: edge.sourceHandle,
              targetHandle: edge.targetHandle,
              source_port_id: edge.source_port_id,
              target_port_id: edge.target_port_id,
              flowUuid: edge.flowUuid,
            })),
          });
          ptsResourceHydrationRef.current = "";
          rootPtsProjectionHydrationRef.current = {};
          measureLoadPerformanceSync("project-load:import-root", () => {
            importGraphWithLoadKey(normalizedLatestGraph);
          });
          suppressAutoSaveUntilRef.current = Date.now() + 30000;
          lastSavedFingerprintRef.current = "";
          setFlowNameSyncState(toFlowNameSyncState(latest));
          {
            const nextProjectIntegrity = toProjectIntegritySummary(latest);
            setProjectIntegrity(nextProjectIntegrity);
            setShowProjectIntegrityDialog(!nextProjectIntegrity.ok);
          }
          setSelectedProductKey("");
          setTargetProductQuantityMode("custom");
          setTargetProductQuantity("1");
          setTargetProductUnit("");
          setProjectId(latest.project_id);
          setProjectName(resolvedProjectName);
          setCurrentSourcePolicy(normalizeSourcePolicy(latest.source_policy));
          setVersion(String(latest.version));
          setRouteProjectVersion(null);
          setVersionTraveling(false);
          if (options.announceRestore !== false) {
            setStatusText(`已恢复项目: ${resolvedProjectName} (version=${latest.version})`);
          }
          scheduleAfterNextPaint(() => {
            closeFirstPaintReadySpan();
          });
          const endPostLoadUiSpan = startLoadPerformanceSpan("project-load:post-load-ui");
          schedulePostLoadUiTask(() => {
            if (loadToken !== activeProjectLoadTokenRef.current) {
              endPostLoadUiSpan();
              return;
            }
            try {
              const latestHandleValidation = (latest as { handle_validation?: { issues?: Array<Record<string, unknown>> } }).handle_validation;
              if (Array.isArray(latestHandleValidation?.issues) && latestHandleValidation.issues.length > 0) {
                applyHandleValidationIssues(
                  latestHandleValidation.issues as Array<{
                    edge_id?: string;
                    suggested_source_port_id?: string;
                    suggested_target_port_id?: string;
                  }>,
                );
              }
              applyTargetProductDraft(normalizedLatestGraph);
              lastSavedFingerprintRef.current = JSON.stringify(normalizedLatestGraph);
              localStorage.setItem(CURRENT_PROJECT_KEY, latest.project_id);
              localStorage.setItem(
                snapshotKey(latest.project_id),
                JSON.stringify({ project_id: latest.project_id, version: latest.version }),
              );
              endPostLoadUiSpan();
            } catch {
              endPostLoadUiSpan();
            }
          });
          return normalizedLatestGraph;
        }

        if (latestResult.status !== 404) {
          throw new Error(`load latest failed: ${latestResult.status}`);
        }

        const currentDraftRaw = localStorage.getItem(draftKey(targetProjectId));
        if (currentDraftRaw) {
          const draft = JSON.parse(currentDraftRaw) as LcaGraphPayload;
          ptsResourceHydrationRef.current = "";
          rootPtsProjectionHydrationRef.current = {};
          const normalizedDraft = measureLoadPerformanceSync("project-load:normalize", () => normalizeGraphPayload(draft));
          measureLoadPerformanceSync("project-load:import-root", () => {
            importGraphWithLoadKey(normalizedDraft);
          });
          setFlowNameSyncState({ needed: false, outdatedCount: 0, examples: [] });
          setProjectIntegrity(EMPTY_PROJECT_INTEGRITY);
          setShowProjectIntegrityDialog(false);
          lastSavedFingerprintRef.current = "";
          setSelectedProductKey("");
          setTargetProductQuantityMode("custom");
          setTargetProductQuantity("1");
          setTargetProductUnit("");
          setProjectId(targetProjectId);
          const resolvedDraftProjectName = String(targetProjectName ?? "").trim() || projects.find((item) => item.project_id === targetProjectId)?.name || targetProjectId;
          setProjectName(resolvedDraftProjectName);
          setCurrentSourcePolicy(normalizeSourcePolicy(projects.find((item) => item.project_id === targetProjectId)?.source_policy));
          setVersion("0");
          setRouteProjectVersion(null);
          setVersionTraveling(false);
          setStatusText(`已恢复草稿: ${resolvedDraftProjectName}`);
          scheduleAfterNextPaint(() => {
            closeFirstPaintReadySpan();
          });
          const endPostLoadUiSpan = startLoadPerformanceSpan("project-load:post-load-ui");
          schedulePostLoadUiTask(() => {
            if (loadToken !== activeProjectLoadTokenRef.current) {
              endPostLoadUiSpan();
              return;
            }
            try {
              applyTargetProductDraft(normalizedDraft);
              endPostLoadUiSpan();
            } catch {
              endPostLoadUiSpan();
            }
          });
          return normalizedDraft;
        }

        ptsResourceHydrationRef.current = "";
        rootPtsProjectionHydrationRef.current = {};
        let emptyProject = options.createdProject;
        if (!emptyProject) {
          const response = await fetch(`${API_BASE}/projects/${encodeURIComponent(targetProjectId)}`);
          if (!response.ok) {
            throw new Error(`load project metadata failed: ${response.status}`);
          }
          emptyProject = (await response.json()) as ProjectResponse;
          if (loadToken !== activeProjectLoadTokenRef.current) {
            closeFirstPaintReadySpan();
            return null;
          }
        }
        const emptyGraph = { functionalUnit: emptyProject.functional_unit ?? "", nodes: [], exchanges: [], metadata: {} };
        measureLoadPerformanceSync("project-load:import-root", () => {
          importGraphWithLoadKey(emptyGraph);
        });
        setFlowNameSyncState({ needed: false, outdatedCount: 0, examples: [] });
        setProjectIntegrity(EMPTY_PROJECT_INTEGRITY);
        setShowProjectIntegrityDialog(false);
        lastSavedFingerprintRef.current = "";
        setSelectedProductKey("");
        setTargetProductQuantityMode("custom");
        setTargetProductQuantity("1");
        setTargetProductUnit("");
        setProjectId(targetProjectId);
        const resolvedEmptyProjectName = String(targetProjectName ?? "").trim() || emptyProject.name || targetProjectId;
        setProjectName(resolvedEmptyProjectName);
        setCurrentSourcePolicy(normalizeSourcePolicy(emptyProject.source_policy));
        setVersion("0");
        setRouteProjectVersion(null);
        setVersionTraveling(false);
        setStatusText(`项目为空: ${resolvedEmptyProjectName}`);
        const endPostLoadUiSpan = startLoadPerformanceSpan("project-load:post-load-ui");
        scheduleAfterNextPaint(() => {
          closeFirstPaintReadySpan();
        });
        schedulePostLoadUiTask(() => {
          if (loadToken !== activeProjectLoadTokenRef.current) {
            endPostLoadUiSpan();
            return;
          }
          endPostLoadUiSpan();
        });
        return emptyGraph;
      } catch {
        closeFirstPaintReadySpan();
        if (loadToken === activeProjectLoadTokenRef.current) {
          setStatusText("项目读取失败，已保留当前草稿。");
        }
        return null;
      } finally {
        setTimeout(() => {
          if (loadToken === activeProjectLoadTokenRef.current) {
            setStatusText((prev) => (prev === "项目读取中..." ? "" : prev));
          }
        }, 600);
      }
    },
    [
      applyTargetProductDraft,
      importGraphWithLoadKey,
      measureLoadPerformanceAsync,
      measureLoadPerformanceSync,
      projects,
      scheduleAfterNextPaint,
      schedulePostLoadUiTask,
      startLoadPerformanceSpan,
    ],
  );

  const loadProjectVersion = useCallback(
    async (targetProjectId: string, targetVersion: number, targetProjectName?: string): Promise<boolean> => {
      const loadToken = ++activeProjectLoadTokenRef.current;
      if (!targetProjectId || !Number.isFinite(targetVersion) || targetVersion < 1) {
        return false;
      }
      setStatusText(`正在切换到历史版本 v${targetVersion}...`);
      setBusy(true);
      try {
        const resp = await fetch(
          `${API_BASE}/projects/${encodeURIComponent(targetProjectId)}/versions/${encodeURIComponent(String(targetVersion))}`,
        );
        if (resp.ok) {
          const payload = (await resp.json()) as ModelVersionResponse;
          if (loadToken !== activeProjectLoadTokenRef.current) {
            return false;
          }
          let exactGraphHash = String(payload.graph_hash || "").trim();
          if (editorHandoff && !exactGraphHash) {
            try {
              const snapshotResponse = await fetch(
                `${API_BASE}/provider/v1/models/${encodeURIComponent(payload.project_id)}/versions/${encodeURIComponent(String(payload.version))}/snapshot`,
              );
              if (snapshotResponse.ok) {
                const snapshot = (await snapshotResponse.json()) as { graph_hash?: string | null };
                exactGraphHash = String(snapshot.graph_hash || "").trim();
              }
            } catch {
              exactGraphHash = "";
            }
          }
          const normalizedPayloadGraph = normalizeGraphPayload(payload.graph);
          debugPts("loadProjectVersion:payload", {
            projectId: payload.project_id,
            version: payload.version,
            nodeCount: normalizedPayloadGraph.nodes?.length ?? 0,
            edgeCount: normalizedPayloadGraph.exchanges?.length ?? 0,
            ptsNodeIds: (normalizedPayloadGraph.nodes ?? [])
              .filter((node) => node.node_kind === "pts_module")
              .map((node) => ({
                id: node.id,
                ptsUuid: node.pts_uuid,
                inputs: summarizePtsPortsForDebug(node.inputs as FlowPort[] | undefined),
                outputs: summarizePtsPortsForDebug(node.outputs as FlowPort[] | undefined),
              })),
          });
          ptsResourceHydrationRef.current = "";
          rootPtsProjectionHydrationRef.current = {};
          importGraphWithLoadKey(normalizedPayloadGraph);
          const versionHandleValidation = (payload as { handle_validation?: { issues?: Array<Record<string, unknown>> } }).handle_validation;
          if (Array.isArray(versionHandleValidation?.issues) && versionHandleValidation.issues.length > 0) {
            applyHandleValidationIssues(versionHandleValidation.issues as Array<{ edge_id?: string; suggested_source_port_id?: string; suggested_target_port_id?: string }>);
          }
          setFlowNameSyncState(toFlowNameSyncState(payload));
          {
            const nextProjectIntegrity = toProjectIntegritySummary(payload);
            setProjectIntegrity(nextProjectIntegrity);
            setShowProjectIntegrityDialog(!nextProjectIntegrity.ok);
          }
          lastSavedFingerprintRef.current = JSON.stringify(normalizedPayloadGraph);
          if (editorHandoff) {
            const restoredCandidate = restoreEditorHandoffCandidate(
              window.sessionStorage,
              editorHandoff,
              payload.project_id,
              payload.version,
              exactGraphHash,
            );
            setHandoffSavedCandidate(restoredCandidate);
            setHandoffSavedFingerprint("");
            setHandoffCandidateRestoring(Boolean(restoredCandidate));
          }
          suppressAutoSaveUntilRef.current = Date.now() + 30000;
          {
            const targetProductConfig = readProjectTargetProductConfig(normalizedPayloadGraph);
            setSelectedProductKey(
              targetProductConfig ? buildProjectTargetMatchKey(targetProductConfig.processUuid, targetProductConfig.flowUuid) : "",
            );
            setTargetProductQuantityMode(targetProductConfig?.quantityMode ?? "custom");
            setTargetProductQuantity(String(targetProductConfig?.quantity ?? 1));
            setTargetProductUnit(targetProductConfig?.unit ?? "");
          }
          setProjectId(payload.project_id);
          const resolvedProjectName =
            String(targetProjectName ?? payload.name ?? payload.project_name ?? "").trim() ||
            projects.find((item) => item.project_id === payload.project_id)?.name ||
            projectName;
          setProjectName(resolvedProjectName);
          setCurrentSourcePolicy(normalizeSourcePolicy(payload.source_policy));
          setVersion(String(payload.version));
          setRouteProjectVersion(payload.version);
          localStorage.setItem(CURRENT_PROJECT_KEY, payload.project_id);
          localStorage.setItem(
            snapshotKey(payload.project_id),
            JSON.stringify({ project_id: payload.project_id, version: payload.version }),
          );
          setVersionTraveling(true);
          setEditorHandoffErrorCode((current) =>
            current === "EXACT_VERSION_NOT_FOUND" || current === "EXACT_VERSION_LOAD_FAILED" ? null : current,
          );
          setStatusText(`已恢复项目: ${resolvedProjectName || payload.project_id} (version=${payload.version})`);
          return true;
        }
        if (resp.status === 404) {
          if (loadToken === activeProjectLoadTokenRef.current) {
            if (editorHandoff?.mode === "existing") {
              setEditorHandoffErrorCode("EXACT_VERSION_NOT_FOUND");
            }
            setStatusText(`版本 ${targetVersion} 不存在（可能已到最早/最新边界）。`);
          }
          return false;
        }
        throw new Error(await resp.text());
      } catch (error) {
        if (loadToken === activeProjectLoadTokenRef.current) {
          if (editorHandoff?.mode === "existing") {
            setEditorHandoffErrorCode("EXACT_VERSION_LOAD_FAILED");
          }
          setStatusText(`历史版本读取失败: ${formatApiError(error)}`);
        }
        return false;
      } finally {
        if (loadToken === activeProjectLoadTokenRef.current) {
          setBusy(false);
        }
      }
    },
    [applyHandleValidationIssues, editorHandoff, importGraphWithLoadKey, projectName, projects],
  );
  const refreshProjects = useCallback(async (): Promise<ProjectResponse[]> => {
    const response = await fetch(`${API_BASE}/projects`);
    if (!response.ok) {
      throw new Error(await response.text());
    }
    const payload = (await response.json()) as ProjectResponse[] | ProjectListPagedResponse;
    const rows = Array.isArray(payload) ? payload : Array.isArray(payload.items) ? payload.items : [];
    setProjects(rows);
    return rows;
  }, []);

  useEffect(() => {
    void (async () => {
      try {
        await refreshLciaMethodStatus();
      } catch {
        // Keep built-in EF v3.1 defaults when the method index is unavailable.
      }
    })();
  }, [refreshLciaMethodStatus]);

  // Scan elementary flow sources whenever the run config dialog opens.
  useEffect(() => {
    if (!showRunConfigDialog) return;
    void (async () => {
      try {
        await refreshLciaMethodStatus();
        const graph = exportGraph();
        const [hasNonEco, hasEcoLcia] = await Promise.all([
          _checkGraphHasNonEcoElementaryFlows(graph),
          _checkGraphHasEcoLciaContent(graph),
        ]);
        setHasNonEcoElementaryFlows(hasNonEco);
        setHasEcoLciaContent(hasEcoLcia);
      } catch {
        // ignore
      }
    })();
  }, [exportGraph, refreshLciaMethodStatus, showRunConfigDialog]);

  const repairProjectIntegrity = useCallback(async () => {
    if (!projectId) {
      return;
    }
    setBusy(true);
    try {
      const response = await fetch(`${API_BASE}/projects/${encodeURIComponent(projectId)}/repair-integrity`, {
        method: "POST",
      });
      if (!response.ok) {
        throw new Error(await response.text());
      }
      const repairResult = (await response.json()) as {
        repaired_count?: number;
        skipped_count?: number;
        failed_count?: number;
        items?: Array<{ status?: string; reason?: string }>;
      };
      const repairedCount = Number(repairResult.repaired_count ?? 0);
      const skippedCount = Number(repairResult.skipped_count ?? 0);
      const failedCount = Number(repairResult.failed_count ?? 0);
      if (repairedCount <= 0 && skippedCount + failedCount > 0) {
        const firstReason = repairResult.items?.find((item) => item.status !== "repaired")?.reason;
        throw new Error(
          firstReason ||
            (uiLanguage === "zh" ? "未找到可自动修复的问题。" : "No issue could be repaired automatically."),
        );
      }
      const target = projects.find((item) => item.project_id === projectId);
      await loadProjectGraph(projectId, target?.name ?? projectName, { announceRestore: false });
      setShowProjectIntegrityDialog(false);
      setStatusText(
        skippedCount + failedCount > 0
          ? uiLanguage === "zh"
            ? `已修复 ${repairedCount} 项，另有 ${skippedCount + failedCount} 项未能自动修复。`
            : `Repaired ${repairedCount} issue(s); ${skippedCount + failedCount} could not be repaired automatically.`
          : uiLanguage === "zh"
            ? `已修复 ${repairedCount} 项项目完整性问题并重新加载。`
            : `Repaired ${repairedCount} project integrity issue(s) and reloaded.`,
      );
    } catch (error) {
      setStatusText(
        `${uiLanguage === "zh" ? "项目自动修复失败" : "Project auto-repair failed"}: ${formatApiError(error)}`,
      );
    } finally {
      setBusy(false);
    }
  }, [loadProjectGraph, projectId, projectName, projects, uiLanguage]);

  const hydrate = useCallback(async () => {
    try {
      const rows = await refreshProjects();
      if (initialEditorRequest.errorCode) {
        setStatusText("建模协作链接无效，未打开任何模型版本。");
        setAppMode(getProjectIdFromPathname(window.location.pathname) ? "editor" : "management");
        return;
      }
      if (!rows.length) {
        setAppMode("management");
        return;
      }
      const routeTargetProjectId = getProjectIdFromPathname(window.location.pathname);
      if (routeTargetProjectId) {
        const target = rows.find((item) => item.project_id === routeTargetProjectId);
        routeHydrationAttemptRef.current = `${routeTargetProjectId}@${initialEditorRequest.requestedVersion ?? "latest"}`;
        setAppMode("editor");
        if (initialEditorRequest.requestedVersion != null) {
          await loadProjectVersion(
            routeTargetProjectId,
            initialEditorRequest.requestedVersion,
            target?.name ?? routeTargetProjectId,
          );
        } else {
          await loadProjectGraph(routeTargetProjectId, target?.name ?? routeTargetProjectId);
        }
      }
    } catch {
      setStatusText("项目列表读取失败。");
    } finally {
      setHydrated(true);
    }
  }, [initialEditorRequest, loadProjectGraph, loadProjectVersion, refreshProjects]);

  const persistModel = useCallback(
    async (mode: SaveMode) => {
      const strictValidation = mode === "manual";
      const backgroundSave = mode !== "manual";
      const nonBlockingWarnings: string[] = [];
      if (backgroundSave && editorHandoff) {
        return;
      }
      if (backgroundSave && suppressAutoSaveRef.current) {
        return;
      }
      if (backgroundSave && Date.now() < suppressAutoSaveUntilRef.current) {
        return;
      }
      if (busy && mode !== "manual") {
        return;
      }
      if (backgroundSave && backgroundSaveInFlightRef.current) {
        return;
      }
      if (mode !== "manual" && versionTraveling) {
        return;
      }
      if (mode === "manual" && versionTraveling) {
        setVersionTraveling(false);
      }
      if (!projectIntegrity.ok) {
        const warningText =
          mode === "manual"
            ? uiLanguage === "zh"
              ? `未保存：当前项目存在 ${projectIntegrity.issueCount || "部分"} 项完整性问题，请先修复。`
              : `Not saved: the current project has ${projectIntegrity.issueCount || "some"} integrity issues. Please repair them first.`
            : uiLanguage === "zh"
              ? "自动保存已跳过：当前项目存在待修复的完整性问题。"
              : "Autosave skipped: the current project has integrity issues that need repair.";
        setStatusText(warningText);
        setShowProjectIntegrityDialog(true);
        return;
      }
      if (strictValidation && activeCanvasKind === "pts_internal") {
        const ptsWarnings = getBalancedWarningsForCanvas(activeCanvasId, unitFactorMap);
        if (ptsWarnings.length > 0) {
          const first = ptsWarnings[0];
          setStatusText(
            first.reason
              ? `未保存：PTS 内存在 ${ptsWarnings.length} 条未配平守恒关系。示例：${first.flowName}（${first.reason}）。`
              : `未保存：PTS 内存在 ${ptsWarnings.length} 条未配平守恒关系。示例：${first.flowName}（输出=${first.outputTotal.toFixed(
              6,
            )}，外售=${first.externalSaleTotal.toFixed(6)}，输入=${first.inputTotal.toFixed(6)}）。`,
          );
          return;
        }
      }
      if (strictValidation) {
        const marketWarnings = getMarketWarnings();
        if (marketWarnings.length > 0) {
          const first = marketWarnings[0];
          nonBlockingWarnings.push(
            `市场过程校验失败 ${marketWarnings.length} 项。示例：${first.nodeName}（${first.issues[0]}）。`,
          );
        }
        const balancedWarnings = getBalancedWarnings(unitFactorMap);
        if (balancedWarnings.length > 0) {
          const first = balancedWarnings[0];
          nonBlockingWarnings.push(
            first.reason
              ? `存在 ${balancedWarnings.length} 条未匹配流。示例：${first.flowName}（${first.reason}）。`
              : `存在 ${balancedWarnings.length} 条未匹配流。示例：${first.flowName}（输出=${first.outputTotal.toFixed(6)}，输入=${first.inputTotal.toFixed(6)}，外售=${first.externalSaleTotal.toFixed(6)}，差值=${(first.outputTotal - first.externalSaleTotal - first.inputTotal).toFixed(6)}）。`,
          );
        }
      }

      if (activeCanvasKind === "pts_internal") {
        try {
          await persistPtsResource();
          if (mode !== "manual") {
            return;
          }
        } catch (error) {
          setStatusText(`PTS 独立保存失败: ${formatApiError(error)}`);
          return;
        }
      }

      repairRootEdgeHandles();
      let graph = applyProjectTargetProductConfig(
        normalizeGraphPayload(exportGraph()), currentTargetProductConfig,
      );
      if (strictValidation) {
        const ptsOutputBindingIssues = getPtsOutputSourceBindingIssues(graph);
        if (ptsOutputBindingIssues.length > 0) {
          setStatusText(`未保存：PTS 输出来源绑定缺失 ${ptsOutputBindingIssues.length} 项。示例：${ptsOutputBindingIssues[0]}`);
          return;
        }
        const ptsAmountIssues = getPtsInternalEdgeAmountIssues(graph);
        if (ptsAmountIssues.length > 0) {
          setStatusText(`未保存：PTS 内部连线数量校验失败 ${ptsAmountIssues.length} 项。示例：${ptsAmountIssues[0]}`);
          return;
        }
      }
      const currentFingerprint = JSON.stringify(graph);
      if (isEmptyGraph(graph)) {
        if (strictValidation) {
          setStatusText("未保存：当前模型为空图（请先添加节点或连线）。");
        }
        return;
      }
      if (mode !== "manual" && lastSavedFingerprintRef.current && lastSavedFingerprintRef.current === currentFingerprint) {
        return;
      }
      try {
        if (projectId) {
          localStorage.setItem(draftKey(projectId), JSON.stringify(graph));
        }
      } catch {
        // ignore
      }

      if (mode === "manual") {
        setBusy(true);
        setStatusText("正在保存模型...");
      }
      if (backgroundSave) {
        backgroundSaveInFlightRef.current = true;
      }

      try {
        if (!projectId) {
          throw new Error("project_id missing");
        }
        const endpoint = `${API_BASE}/projects/${encodeURIComponent(projectId)}/versions`;
        const saveGraph = async (nextGraph: LcaGraphPayload) =>
          fetch(endpoint, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ graph: nextGraph }),
          });
        if (backgroundSave) {
          debugPts("persistModel:background:graph", {
            mode,
            projectId,
            ptsNodeIds: (graph.nodes ?? [])
              .filter((node) => node.node_kind === "pts_module")
              .map((node) => ({
                id: node.id,
                ptsUuid: node.pts_uuid,
                inputs: summarizePtsPortsForDebug(node.inputs as FlowPort[] | undefined),
                outputs: summarizePtsPortsForDebug(node.outputs as FlowPort[] | undefined),
              })),
          });
        }
        const response = await saveGraph(graph);
        if (!response.ok) {
          throw new Error((await response.text()) || `save failed: ${response.status}`);
        }
        const payload = (await response.json()) as ModelCreateResponse;
        setProjectId(payload.project_id);
        setVersion(String(payload.version));
        clearLatestProjectCache(payload.project_id);
        const projectNameForMessage =
          projects.find((item) => item.project_id === payload.project_id)?.name ?? projectName;
        localStorage.setItem(
          snapshotKey(payload.project_id),
          JSON.stringify({
            project_id: payload.project_id,
            version: payload.version,
          }),
        );
        lastSavedFingerprintRef.current = currentFingerprint;
        const repairedUnits = unitRepairRequired;
        const serverRepairedGraph = Number(payload.graph_repair_count ?? 0) > 0;
        setUnitRepairRequired(false);
        void refreshProjects();
        const repairedGraph =
          repairedUnits || serverRepairedGraph
            ? await loadProjectGraph(payload.project_id, projectNameForMessage, { announceRestore: false })
            : null;

        if (mode === "manual") {
          const ptsCompileCount = Number(payload.pts_compile_count ?? 0);
          const ptsFailedCount = Number(payload.pts_failed_count ?? 0);
          const ptsCompiledUuids = Array.isArray(payload.pts_compiled_uuids) ? payload.pts_compiled_uuids : [];
          const ptsFailedItems = Array.isArray(payload.pts_failed_items) ? payload.pts_failed_items : [];
          const ptsStatusParts: string[] = [];
          if (ptsCompileCount > 0) {
            ptsStatusParts.push(
              `PTS编译 ${ptsCompileCount} 个${ptsCompiledUuids.length > 0 ? `（${ptsCompiledUuids.join("，")}）` : ""}`,
            );
          }
          if (ptsFailedCount > 0) {
            const firstFailed = ptsFailedItems[0];
            const failedUuid =
              firstFailed && typeof firstFailed === "object"
                ? String((firstFailed as Record<string, unknown>).pts_uuid ?? (firstFailed as Record<string, unknown>).ptsUuid ?? "")
                : "";
            ptsStatusParts.push(`PTS编译失败 ${ptsFailedCount} 个${failedUuid ? `（示例：${failedUuid}）` : ""}`);
          }
          const ptsStatusText = ptsStatusParts.length > 0 ? `。${ptsStatusParts.join("；")}` : "";
          setStatusText(
            repairedUnits
              ? `已按单位组默认单位修复并保存项目 ${projectNameForMessage}: version=${payload.version}`
              : serverRepairedGraph
              ? `已完成项目兼容修复并保存 ${projectNameForMessage}: version=${payload.version}${ptsStatusText}`
              : nonBlockingWarnings.length > 0
              ? `已保存项目 ${projectNameForMessage}: version=${payload.version}${ptsStatusText}。警告：${nonBlockingWarnings.join("；")}`
              : `已保存项目 ${projectNameForMessage}: version=${payload.version}${ptsStatusText}`,
          );
        }
        return repairedGraph ? { ...payload, graph: repairedGraph } : payload;
      } catch (error) {
        if (mode === "manual") {
          setStatusText(`保存失败: ${formatApiError(error)}`);
        }
        return null;
      } finally {
        if (backgroundSave) {
          backgroundSaveInFlightRef.current = false;
        }
        if (mode === "manual") {
          setBusy(false);
        }
      }
    },
    [
      activeCanvasId,
      activeCanvasKind,
      busy,
      editorHandoff,
      exportGraph,
      getBalancedWarningsForCanvas,
      getBalancedWarnings,
      unitFactorMap,
      getMarketWarnings,
      loadProjectGraph,
      persistPtsResource,
      projectId,
      projectName,
      projects,
      repairRootEdgeHandles,
      refreshProjects,
      currentTargetProductConfig,
      unitRepairRequired,
      versionTraveling,
    ],
  );

  const handleManualModelSave = useCallback(async () => {
    const saved = await persistModel("manual");
    if (!saved) {
      return saved;
    }
    if ((editorHandoff || routeProjectVersion != null) && saved.created_new_version === true) {
      setRouteProjectVersion(saved.version);
      syncProjectRoute(saved.project_id, "editor", true, saved.version);
    }
    if (!editorHandoff) {
      return saved;
    }
    const upstreamGraphHash = String(saved.graph_hash || "").trim();
    if (saved.created_new_version !== true) {
      setHandoffSavedCandidate(null);
      clearEditorHandoffCandidate(window.sessionStorage, editorHandoff.handoffId);
      setStatusText("模型内容未变化，尚未生成可返回的新版本。");
      return saved;
    }
    if (!upstreamGraphHash) {
      setHandoffSavedCandidate(null);
      clearEditorHandoffCandidate(window.sessionStorage, editorHandoff.handoffId);
      setStatusText("模型已保存，但服务端未返回权威图哈希，无法返回 Nebula One。");
      return saved;
    }
    const candidate = {
      projectId: saved.project_id,
      savedVersion: saved.version,
      upstreamGraphHash,
    };
    setHandoffSavedCandidate(candidate);
    persistEditorHandoffCandidate(window.sessionStorage, editorHandoff, candidate);
    setHandoffSavedFingerprint(handoffCurrentFingerprint);
    setHandoffCandidateRestoring(false);
    return saved;
  }, [editorHandoff, handoffCurrentFingerprint, persistModel, routeProjectVersion, syncProjectRoute]);

  const returnFromEditorHandoff = useCallback((status: "cancelled" | "saved") => {
    if (!editorHandoff) {
      return;
    }
    if (!handoffReturnOrigin) {
      setEditorHandoffErrorCode("RETURN_ORIGIN_NOT_CONFIGURED");
      setStatusText("未配置 Nebula One 返回地址，当前不能返回。");
      return;
    }
    if (
      status === "saved" &&
      (!handoffSavedCandidate || handoffCandidateRestoring || handoffSavedFingerprint !== handoffCurrentFingerprint)
    ) {
      setHandoffSavedCandidate(null);
      setStatusText("请先手动保存并生成明确的新版本，再返回 Nebula One。");
      return;
    }
    const returnUrl = buildEditorHandoffReturnUrl(
      handoffReturnOrigin,
      editorHandoff,
      status === "saved"
        ? { status, candidate: handoffSavedCandidate! }
        : { status },
    );
    clearEditorHandoffCandidate(window.sessionStorage, editorHandoff.handoffId);
    window.location.assign(returnUrl);
  }, [editorHandoff, handoffCandidateRestoring, handoffCurrentFingerprint, handoffReturnOrigin, handoffSavedCandidate, handoffSavedFingerprint]);

  useEffect(() => {
    if (!editorHandoff || !handoffSavedCandidate) {
      return;
    }
    persistEditorHandoffCandidate(window.sessionStorage, editorHandoff, handoffSavedCandidate);
  }, [editorHandoff, handoffSavedCandidate]);

  useEffect(() => {
    if (!handoffCandidateRestoring || !handoffSavedCandidate) {
      return;
    }
    const timer = window.setTimeout(() => {
      setHandoffSavedFingerprint(handoffCurrentFingerprint);
      setHandoffCandidateRestoring(false);
    }, 500);
    return () => window.clearTimeout(timer);
  }, [handoffCandidateRestoring, handoffCurrentFingerprint, handoffSavedCandidate]);

  const persistRootModelSnapshot = useCallback(
    async (targetProjectId: string) => {
      repairRootEdgeHandles();
      let graph = normalizeGraphPayload(exportGraph());
      debugPts("persistRootModelSnapshot:graph", {
        projectId: targetProjectId,
        ptsNodeIds: (graph.nodes ?? [])
          .filter((node) => node.node_kind === "pts_module")
          .map((node) => ({
            id: node.id,
            ptsUuid: node.pts_uuid,
            inputs: summarizePtsPortsForDebug(node.inputs as FlowPort[] | undefined),
            outputs: summarizePtsPortsForDebug(node.outputs as FlowPort[] | undefined),
          })),
      });
      if (isEmptyGraph(graph)) {
        return null;
      }
      const saveBody = JSON.stringify({ graph });
      let response: Response | null = null;
      let lastErrorText = "";
      const retryDelaysMs = [0, 180, 320];
      for (const retryDelayMs of retryDelaysMs) {
        if (retryDelayMs > 0) {
          await new Promise((resolve) => window.setTimeout(resolve, retryDelayMs));
        }
        response = await fetch(`${API_BASE}/projects/${encodeURIComponent(targetProjectId)}/versions`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: saveBody,
        });
        if (response.ok) {
          break;
        }
        lastErrorText = (await response.text()) || `save failed: ${response.status}`;
        if (!(response.status === 409 && isPtsPublishedArtifactRaceError(lastErrorText))) {
          throw new Error(lastErrorText);
        }
      }
      if (!response || !response.ok) {
        throw new Error(lastErrorText || "save failed");
      }
      const payload = (await response.json()) as ModelCreateResponse;
      debugPts("persistRootModelSnapshot:saved", {
        projectId: payload.project_id,
        version: payload.version,
      });
      setProjectId(payload.project_id);
      setVersion(String(payload.version));
      clearLatestProjectCache(payload.project_id);
      try {
        localStorage.setItem(
          snapshotKey(payload.project_id),
          JSON.stringify({
            project_id: payload.project_id,
            version: payload.version,
          }),
        );
      } catch {
        // ignore
      }
      lastSavedFingerprintRef.current = JSON.stringify(graph);
      suppressAutoSaveUntilRef.current = Date.now() + 15000;
      void refreshProjects();
      return payload;
    },
    [exportGraph, refreshProjects, repairRootEdgeHandles],
  );

  const handleUnpackPts = useCallback(
    async (ptsNodeId: string) => {
      const currentGraph = normalizeGraphPayload(exportGraph());
      const ptsNode = (currentGraph.nodes ?? []).find((node) => node.id === ptsNodeId && node.node_kind === "pts_module");
      if (!ptsNode) {
        setStatusText("仅支持在主图中解封 PTS 节点。");
        return;
      }
      const ptsUuid = String(ptsNode.pts_uuid ?? "").trim();
      if (!ptsUuid) {
        setStatusText("当前 PTS 缺少 pts_uuid，无法解封。");
        return;
      }

      setBusy(true);
      setStatusText("正在解封 PTS...");
      try {
        const response = await fetch(`${API_BASE}/pts/${encodeURIComponent(ptsUuid)}/unpack`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
        });
        if (!response.ok) {
          throw new Error((await response.text()) || `unpack failed: ${response.status}`);
        }
        const payload = (await response.json()) as PtsUnpackResponse;
        if (!payload.pts_graph || typeof payload.pts_graph !== "object") {
          throw new Error("unpack response missing pts_graph");
        }
        const targetProjectId = String(payload.project_id ?? projectId ?? "").trim();
        if (!targetProjectId) {
          throw new Error("unpack response missing project_id");
        }

        const unpackGraph = normalizeGraphPayload(payload.pts_graph as LcaGraphPayload);
        const unpackNodes = (unpackGraph.nodes ?? []).filter((node) => node.node_kind !== "pts_module");
        const unpackEdges = unpackGraph.exchanges ?? [];
        if (unpackNodes.length === 0) {
          throw new Error("PTS 内部没有可恢复节点。");
        }

        const currentNodes = currentGraph.nodes ?? [];
        const currentEdges = currentGraph.exchanges ?? [];
        const avgPosition = unpackNodes.reduce(
          (acc, node) => {
            const rawNode = node as typeof node & { position?: { x?: number; y?: number } };
            acc.x += Number(rawNode.position?.x ?? 0);
            acc.y += Number(rawNode.position?.y ?? 0);
            return acc;
          },
          { x: 0, y: 0 },
        );
        const avgX = avgPosition.x / unpackNodes.length;
        const avgY = avgPosition.y / unpackNodes.length;
        const ptsRawNode = ptsNode as typeof ptsNode & { position?: { x?: number; y?: number } };
        const dx = Number(ptsRawNode.position?.x ?? 0) - avgX;
        const dy = Number(ptsRawNode.position?.y ?? 0) - avgY;

        const restoredNodes = unpackNodes.map((node) => {
          const rawNode = node as typeof node & { position?: { x?: number; y?: number } };
          return {
            ...node,
            position: {
              x: Number(rawNode.position?.x ?? 0) + dx,
              y: Number(rawNode.position?.y ?? 0) + dy,
            },
          };
        });

        const unaffectedEdges = currentEdges.filter((edge) => edge.fromNode !== ptsNodeId && edge.toNode !== ptsNodeId);

        const nextMetadata = {
          ...(currentGraph.metadata ?? {}),
          canvases: Array.isArray((currentGraph.metadata as { canvases?: Array<Record<string, unknown>> } | undefined)?.canvases)
            ? (((currentGraph.metadata as { canvases?: Array<Record<string, unknown>> } | undefined)?.canvases ?? []).filter(
              (canvas) =>
                !(canvas.kind === "pts_internal" && String(canvas.parentPtsNodeId ?? "") === ptsNodeId),
            ))
            : undefined,
        };
        if (!nextMetadata.canvases || nextMetadata.canvases.length === 0) {
          delete (nextMetadata as Record<string, unknown>).canvases;
        }

        const nextGraph = normalizeGraphPayload({
          ...currentGraph,
          nodes: [...currentNodes.filter((node) => node.id !== ptsNodeId), ...restoredNodes],
          exchanges: [...unaffectedEdges, ...unpackEdges],
          metadata: nextMetadata,
        });

        importGraphWithLoadKey(nextGraph);
        autoConnectByUuid({ silentNoCandidate: true, silentSuccess: true });
        await persistRootModelSnapshot(targetProjectId);
        setStatusText("PTS 解封完成，已尝试自动连接并保存主图。未连上的边可后续手动补连。");
      } catch (error) {
        setStatusText(`PTS 解封失败: ${formatApiError(error)}`);
      } finally {
        setBusy(false);
      }
    },
    [autoConnectByUuid, exportGraph, importGraphWithLoadKey, persistRootModelSnapshot, projectId],
  );

  const runModel = useCallback(async (
    methodSelection = lciaMethodSelection,
    savedSnapshot?: ModelCreateResponse,
  ) => {
    repairRootEdgeHandles();
    const graph = prepareGraphForRun(
      selectGraphSnapshotForRun(exportGraph(), savedSnapshot),
      currentTargetProductConfig,
    );
    const nodesMissingProduct = (graph.nodes ?? [])
      .filter((node) => node.node_kind === "unit_process" && !String(node.process_uuid ?? "").startsWith("market_"))
      .filter((node) => {
        const ports = [...(node.inputs ?? []), ...(node.outputs ?? [])].filter((port) => port.type !== "biosphere");
        return !ports.some((port) => Boolean(port.isProduct));
      })
      .map((node) => ({
        nodeId: String(node.id),
        processUuid: String(node.process_uuid ?? ""),
        name: String(node.name ?? node.process_uuid ?? node.id),
      }));
    setMissingProductNodes(nodesMissingProduct);
    if (nodesMissingProduct.length > 0) {
      setStatusText(
        `运行警告：存在 ${nodesMissingProduct.length} 个过程未定义产品，计算继续执行。可点击下方提示快速定位。`,
      );
    }
    const draft = graph.nodes.find(node =>
      node.node_kind === "pts_module" && !node.pts_published_version && !node.pts_published_artifact_id);
    if (draft) {
      setStatusText(uiLanguage === "zh"
        ? `请先进入 PTS「${draft.name}」补全并发布，再计算主图。`
        : `Complete and publish PTS “${draft.name}” before calculating the main model.`);
      return;
    }
    const ptsOutputBindingIssues = getPtsOutputSourceBindingIssues(graph);
    if (ptsOutputBindingIssues.length > 0) {
      setStatusText(`运行已阻止：PTS 输出来源绑定缺失 ${ptsOutputBindingIssues.length} 项。示例：${ptsOutputBindingIssues[0]}`);
      return;
    }
    const ptsAmountIssues = getPtsInternalEdgeAmountIssues(graph);
    if (ptsAmountIssues.length > 0) {
      setStatusText(`运行已阻止：PTS 内部连线数量校验失败 ${ptsAmountIssues.length} 项。示例：${ptsAmountIssues[0]}`);
      return;
    }
    const duplicateProcessUuidIssues = getDuplicateProcessUuidIssues(graph);
    if (duplicateProcessUuidIssues.length > 0) {
      setStatusText(`运行已阻止：process_uuid 重复 ${duplicateProcessUuidIssues.length} 项。示例：${duplicateProcessUuidIssues[0]}`);
      return;
    }
    const unitGroupIssues = getUnitProcessProductUnitGroupIssues(graph);
    if (unitGroupIssues.length > 0) {
      setStatusText(`运行已阻止：产品单位组校验失败 ${unitGroupIssues.length} 项。示例：${unitGroupIssues[0]}`);
      return;
    }
    const lciIssues = getLciNodeValidationIssues(graph);
    if (lciIssues.length > 0) {
      setStatusText(`运行已阻止：LCI 校验失败 ${lciIssues.length} 项。示例：${lciIssues[0]}`);
      return;
    }
    const runtimeAvailable = (await refreshLciaMethodStatus().catch(() => null)) ?? ecoinventLciaRuntimeAvailable;
    const hasEcoLcia = await _checkGraphHasEcoLciaContent(graph);
    setHasEcoLciaContent(hasEcoLcia);
    if (hasEcoLcia && !runtimeAvailable) {
      setStatusText(
        uiLanguage === "zh"
          ? "运行已阻止：模型使用 ecoinvent 基本流或 ecoinvent LCI 数据集，但尚未导入 ecoinvent LCIA method。请先导入 LCIA_implementation.7z 并生成 LCIA Runtime。"
          : "Run blocked: this model uses ecoinvent elementary flows or ecoinvent LCI datasets, but the ecoinvent LCIA method runtime has not been imported. Import LCIA_implementation.7z and generate the LCIA Runtime first.",
      );
      return;
    }
    const balancedWarnings = getBalancedWarnings(unitFactorMap);
    if (balancedWarnings.length > 0) {
      const first = balancedWarnings[0];
      setStatusText(
        first.reason
          ? `运行已阻止：存在 ${balancedWarnings.length} 条未配平守恒关系。示例：${first.flowName}（${first.reason}）。`
          : `运行已阻止：存在 ${balancedWarnings.length} 条未配平守恒关系。示例：${first.flowName}（输出=${first.outputTotal.toFixed(
          6,
        )}，外售=${first.externalSaleTotal.toFixed(6)}，输入=${first.inputTotal.toFixed(6)}）。`,
      );
      return;
    }
    const marketWarnings = getMarketWarnings();
    if (marketWarnings.length > 0) {
      const first = marketWarnings[0];
      setStatusText(`运行已阻止：市场过程校验失败 ${marketWarnings.length} 项。示例：${first.nodeName}（${first.issues[0]}）。`);
      return;
    }
    setBusy(true);
    setStatusText("正在运行求解...");
    setLastRun(null);
    try {
      const lciaMethods = [methodSelection || "EF v3.1"];
      const runProjectId = savedSnapshot?.project_id ?? projectId;
      const runVersion = savedSnapshot?.version != null ? String(savedSnapshot.version) : version;
      const body = JSON.stringify({
        graph,
        model_version_id: runProjectId && runVersion ? `${runProjectId}:${runVersion}` : undefined,
        project_id: runProjectId || undefined,
        lcia_methods: lciaMethods,
      });
      const runCandidates = [`${API_BASE}/model/run`, `${API_BASE_NO_PREFIX}/model/run`];
      let payload: RunResponse | null = null;
      let lastErrorText = "";
      for (const endpoint of runCandidates) {
        const response = await fetch(endpoint, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body,
        });
        if (response.ok) {
          payload = (await response.json()) as RunResponse;
          break;
        }
        const text = await response.text();
        const failure = classifyRunEndpointFailure(response.status, text);
        lastErrorText = failure.message;
        if (failure.ptsPublicationMissing) {
          throw new Error("PTS 尚未发布可运行版本。请先在 PTS 编辑界面执行“发布”，再回主图运行。");
        }
        if (!failure.tryNextEndpoint) {
          throw new Error(failure.message);
        }
      }
      if (!payload) {
        throw new Error(lastErrorText || "run failed");
      }
      setLastRun(payload);
      setShowRunAnalysis(true);
      setStatusText(APP_DEBUG ? `运行完成: run_id=${payload.run_id}` : "运行完成");
    } catch (error) {
      if (String(error).includes("FLOW_UNIT_REPAIR_AVAILABLE")) {
        setUnitRepairRequired(true);
      }
      setStatusText(`运行失败: ${formatApiError(error)}`);
    } finally {
      setBusy(false);
    }
  }, [currentTargetProductConfig, ecoinventLciaRuntimeAvailable, exportGraph, getBalancedWarnings, getMarketWarnings, lciaMethodSelection, projectId, refreshLciaMethodStatus, repairRootEdgeHandles, uiLanguage, unitFactorMap, version]);

  const compileCurrentPts = useCallback(async (mode: "save_compile" | "publish") => {
    if (activeCanvasKind !== "pts_internal") {
      setStatusText("仅在 PTS 编辑模式可执行该操作。");
      return false;
    }
    const activeCanvas = canvases[activeCanvasId];
    const ptsNodeId = activeCanvas?.parentPtsNodeId;
    const ptsNode =
      ptsNodeId && canvases.root
        ? canvases.root.nodes.find((node) => node.id === ptsNodeId && node.data.nodeKind === "pts_module")
        : undefined;
    const ptsUuid = ptsNode?.data.ptsUuid ?? ptsNode?.data.processUuid;
    if (!ptsNode || !ptsUuid) {
      setStatusText("操作失败：未定位到当前 PTS。");
      return false;
    }
    if (!projectId) {
      setStatusText("操作失败：缺少项目 ID。");
      return false;
    }
    setBusy(true);
    setStatusText(mode === "publish" ? `正在发布 PTS: ${ptsUuid}` : `正在保存编译 PTS: ${ptsUuid}`);
    try {
      if (mode === "publish") {
        const requestBody = await buildPtsResourcePayloadForNode({
          ptsNodeId: ptsNode.id,
          ptsCanvasId: activeCanvas.id,
          ptsUuid,
        }, { includePortsPolicy: false });
        if (!requestBody) {
          throw new Error("missing pts resource payload");
        }
        const finalizeResp = await fetch(`${API_BASE}/pts/${encodeURIComponent(ptsUuid)}/pack-finalize`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            ...requestBody,
            defaultVisiblePortHints: buildPtsDefaultVisiblePortHints(ptsNode),
            default_visible_port_hints: buildPtsDefaultVisiblePortHints(ptsNode),
            force_recompile: false,
            set_active: true,
          }),
        });
        if (!finalizeResp.ok) {
          throw new Error(await finalizeResp.text());
        }
        const finalized = (await finalizeResp.json()) as PtsPackFinalizeResponse;
        const modelingWarnings = normalizePtsModelingWarnings(finalized.warnings);
        setPtsPublishWarnings(modelingWarnings);
        setShowPtsPublishWarnings(false);
        const shellNode = finalized.shell_node ?? {};
        const shellInputsRaw = Array.isArray(finalized.shell_inputs)
          ? finalized.shell_inputs
          : Array.isArray((shellNode as Record<string, unknown>).inputs)
            ? ((shellNode as Record<string, unknown>).inputs as Array<Record<string, unknown>>)
            : [];
        const shellOutputsRaw = Array.isArray(finalized.shell_outputs)
          ? finalized.shell_outputs
          : Array.isArray((shellNode as Record<string, unknown>).outputs)
            ? ((shellNode as Record<string, unknown>).outputs as Array<Record<string, unknown>>)
            : [];
        const shellPublishedArtifactId =
          typeof (shellNode as Record<string, unknown>).pts_published_artifact_id === "string"
            ? ((shellNode as Record<string, unknown>).pts_published_artifact_id as string)
            : undefined;
        const shellInputs = shellInputsRaw
          .map((port) => normalizePtsProjectedPort(port, "inputs"))
          .filter(Boolean);
        const shellOutputs = shellOutputsRaw
          .map((port) => normalizePtsProjectedPort(port, "outputs"))
          .filter(Boolean);
        const projectedShellInputs = mergeProjectedPortsWithExistingEnglish(ptsNode.data.inputs, shellInputs);
        const projectedShellOutputs = mergeProjectedPortsWithExistingEnglish(ptsNode.data.outputs, shellOutputs);
        const defaultVisiblePortIdsRaw = Array.isArray(finalized.defaultVisiblePortIds)
          ? finalized.defaultVisiblePortIds
          : Array.isArray(finalized.default_visible_port_ids)
            ? finalized.default_visible_port_ids
            : [];
        const defaultVisiblePortIds = defaultVisiblePortIdsRaw
          .map((item) => String(item ?? "").trim())
          .filter((item) => item.length > 0);
        const portIdMap = normalizePortIdMap(finalized.port_id_map);
        debugPts("packFinalize:manual:response", {
          ptsUuid,
          publishedVersion: finalized.published_version ?? null,
          activePublishedVersion: finalized.active_published_version ?? null,
          portIdMap,
          shellInputs: shellInputs.map((port) => ({
            id: port.id,
            legacyPortId: port.legacyPortId,
            flowUuid: port.flowUuid,
            showOnNode: port.showOnNode,
            internalExposed: port.internalExposed,
          })),
          shellOutputs: shellOutputs.map((port) => ({
            id: port.id,
            legacyPortId: port.legacyPortId,
            flowUuid: port.flowUuid,
            showOnNode: port.showOnNode,
            internalExposed: port.internalExposed,
            isProduct: port.isProduct,
          })),
          defaultVisiblePortIds,
        });
        suppressAutoSaveRef.current = true;
        clearLatestProjectCache(projectId);
        applySingleRootPtsProjection(ptsNode.id, shellNode as Record<string, unknown>, projectedShellInputs, projectedShellOutputs, {
          rebindEdges: true,
          publishedVersion: finalized.active_published_version ?? finalized.published_version,
          publishedArtifactId: shellPublishedArtifactId,
        });
        const versionText = finalized.published_version != null ? `，published_version=${finalized.published_version}` : "";
        const compileText =
          finalized.compile_version != null ? `，compile_version=${finalized.compile_version}` : "";
        const activeText =
          finalized.active_published_version != null ? `，active=${finalized.active_published_version}` : "";
        setStatusText(
          modelingWarnings.length > 0
            ? buildPtsPublishWarningStatusText(modelingWarnings, uiLanguage, "publish")
            : `PTS 发布完成: ${ptsUuid}${versionText}${compileText}${activeText}`,
        );
      } else {
        await persistPtsResource();
        const graph: LcaGraphPayload = {
          functionalUnit: "PTS",
          nodes: [],
          exchanges: [],
          metadata: {},
        };
        const ptsOutputBindingIssues = getPtsOutputSourceBindingIssues(graph);
        if (ptsOutputBindingIssues.length > 0) {
          throw new Error(ptsOutputBindingIssues[0]);
        }
        const ptsAmountIssues = getPtsInternalEdgeAmountIssues(graph);
        if (ptsAmountIssues.length > 0) {
          throw new Error(ptsAmountIssues[0]);
        }
        const compileBody = (nextGraph: LcaGraphPayload) =>
          JSON.stringify({
            project_id: projectId,
            pts_uuid: ptsUuid,
            graph: nextGraph,
            force_recompile: true,
          });
        let compileResp = await fetch(`${API_BASE}/pts/compile`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: compileBody(graph),
        });
        if (!compileResp.ok) {
          const errorText = await compileResp.text();
          if (errorText.includes("PTS_NODE_NOT_FOUND_BY_UUID")) {
            const retryGraph =
              buildPtsCompileFallbackGraph({
                ptsCanvasId: activeCanvas.id,
                ptsNodeId: ptsNode.id,
                ptsUuid,
              }) ?? graph;
            compileResp = await fetch(`${API_BASE}/pts/compile`, {
              method: "POST",
              headers: { "Content-Type": "application/json" },
              body: compileBody(retryGraph),
            });
            if (!compileResp.ok) {
              throw new Error((await compileResp.text()) || errorText);
            }
          } else {
            throw new Error(errorText);
          }
        }
        const compiled = (await compileResp.json()) as PtsCompileResponse;
        const compileText = compiled.compile_version != null ? `，compile_version=${compiled.compile_version}` : "";
        const cacheText = compiled.cached ? "，使用缓存" : "";
        setStatusText(`PTS 保存编译完成: ${ptsUuid}${compileText}${cacheText}`);
      }
      return true;
    } catch (error) {
      if (mode === "publish") {
        setPtsPublishWarnings([]);
        setShowPtsPublishWarnings(false);
      }
      setStatusText(`${mode === "publish" ? "PTS 发布失败" : "PTS 保存编译失败"}: ${formatApiError(error)}`);
      return false;
    } finally {
      suppressAutoSaveRef.current = false;
      setBusy(false);
    }
  }, [
    activeCanvasId,
    activeCanvasKind,
    canvases,
    buildPtsCompileFallbackGraph,
    buildPtsResourcePayloadForNode,
    exportGraph,
    persistPtsResource,
    projectId,
    refreshSingleRootPtsProjectionFromBackend,
    uiLanguage,
  ]);

  const emptyPtsDraft = activeCanvasKind === "pts_internal" && activeCanvas?.nodes.length === 0 &&
    activeCanvas.edges.length === 0 && !activePtsNode?.data.ptsPublishedArtifactId &&
    !activePtsNode?.data.ptsPublishedVersion;

  const saveCurrentPts = useCallback(async () => {
    if (activeCanvasKind !== "pts_internal") {
      setStatusText("仅在 PTS 编辑模式可执行保存。");
      return false;
    }
    if (showPtsCanvasLoading || busy) return false;
    if (emptyPtsDraft) {
      // An empty module is editable but has no product to compile or publish.
      setBusy(true);
      try {
        await persistPtsResource();
        setStatusText(uiLanguage === "zh" ? "已保存空白 PTS 草稿。" : "Empty PTS draft saved.");
        return true;
      } catch (error) {
        setStatusText(formatApiError(error));
        return false;
      } finally {
        setBusy(false);
      }
    }
    return compileCurrentPts("publish");
  }, [activeCanvasKind, busy, compileCurrentPts, emptyPtsDraft, persistPtsResource, showPtsCanvasLoading, uiLanguage]);

  // 开源版先隐藏版本历史入口，后续可直接恢复顶部按钮。
  const openPtsHistory = useCallback(async () => {
    if (activeCanvasKind !== "pts_internal" || !activePtsUuid || !projectId) {
      setStatusText("仅在 PTS 编辑模式可查看版本历史。");
      return;
    }
    setPtsHistoryOpen(true);
    setPtsHistoryLoading(true);
    try {
      const [compileResp, publishedResp] = await Promise.all([
        fetch(`${API_BASE}/pts/${encodeURIComponent(activePtsUuid)}/compile-history?project_id=${encodeURIComponent(projectId)}`),
        fetch(`${API_BASE}/pts/${encodeURIComponent(activePtsUuid)}/published-history?project_id=${encodeURIComponent(projectId)}`),
      ]);
      if (!compileResp.ok) {
        throw new Error(await compileResp.text());
      }
      if (!publishedResp.ok) {
        throw new Error(await publishedResp.text());
      }
      const compilePayload = (await compileResp.json()) as PtsCompileHistoryResponse;
      const publishedPayload = (await publishedResp.json()) as PtsPublishedHistoryResponse;
      setPtsCompileHistory(Array.isArray(compilePayload.items) ? compilePayload.items : []);
      setPtsPublishedHistory(Array.isArray(publishedPayload.items) ? publishedPayload.items : []);
      setPtsHistoryActivePublishedVersion(publishedPayload.active_published_version ?? null);
      setStatusText(`PTS 版本历史已加载: ${activePtsUuid}`);
    } catch (error) {
      setPtsHistoryOpen(false);
      setStatusText(`PTS 版本历史读取失败: ${formatApiError(error)}`);
    } finally {
      setPtsHistoryLoading(false);
    }
  }, [activeCanvasKind, activePtsUuid, projectId]);
  void openPtsHistory;

  const saveAndReturnToModeling = useCallback(async () => {
    const ok = await saveCurrentPts();
    if (!ok) {
      return;
    }
    try {
      if (!emptyPtsDraft && projectId && activePtsNode?.id && activePtsUuid) {
        await refreshSingleRootPtsProjectionFromBackend(activePtsNode.id, activePtsUuid, projectId, {
          rebindEdges: true,
        });
      }
    } catch (error) {
      setStatusText(`返回主图前刷新 PTS 投影失败: ${formatApiError(error)}`);
      return;
    }
    goToParentCanvas();
  }, [activePtsNode?.id, activePtsUuid, emptyPtsDraft, goToParentCanvas, projectId, refreshSingleRootPtsProjectionFromBackend, saveCurrentPts]);

  useEffect(() => {
    if (!pendingPtsCompileNodeId) {
      return;
    }
    if (!projectId) {
      consumePendingPtsCompile();
      return;
    }
    const autoPublishKey = `${projectId}:${pendingPtsCompileNodeId}`;
    if (ptsAutoPublishInFlightRef.current === autoPublishKey) {
      return;
    }
    ptsAutoPublishInFlightRef.current = autoPublishKey;
    setStatusText(uiLanguage === "zh" ? "正在封装并自动发布 PTS..." : "Packing and auto-publishing PTS...");
    consumePendingPtsCompile();
    const runCompile = async () => {
      try {
        const ptsNode = canvases.root?.nodes.find(
          (node) => node.id === pendingPtsCompileNodeId && node.data.nodeKind === "pts_module",
        );
        const ptsUuid = ptsNode?.data.ptsUuid ?? ptsNode?.data.processUuid;
        if (!ptsNode || !ptsUuid) {
          throw new Error("missing pts_uuid for compile");
        }
        const ptsCanvasId = ptsNode.data.ptsCanvasId;
        if (!ptsCanvasId) {
          throw new Error("missing pts internal canvas for auto publish");
        }
        const requestBody = await buildPtsResourcePayloadForNode({
          ptsNodeId: ptsNode.id,
          ptsCanvasId,
          ptsUuid,
        }, { includePortsPolicy: false });
        if (!requestBody) {
          throw new Error("missing pts resource payload");
        }
        const marketSupplierIssues = getPtsMarketSupplierCoverageIssues(
          requestBody.pts_graph as LcaGraphPayload,
          uiLanguage,
        );
        if (marketSupplierIssues.length > 0) {
          throw new Error(marketSupplierIssues[0]);
        }
        const response = await fetch(`${API_BASE}/pts/${encodeURIComponent(ptsUuid)}/pack-finalize`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            ...requestBody,
            defaultVisiblePortHints: buildPtsDefaultVisiblePortHints(ptsNode),
            default_visible_port_hints: buildPtsDefaultVisiblePortHints(ptsNode),
            force_recompile: false,
            set_active: true,
          }),
        });
        if (!response.ok) {
          const lastErrorText = await response.text();
          throw new Error(lastErrorText || `pack finalize failed: ${response.status}`);
        }
        const published = (await response.json()) as PtsPackFinalizeResponse;
        const modelingWarnings = normalizePtsModelingWarnings(published.warnings);
        setPtsPublishWarnings(modelingWarnings);
        setShowPtsPublishWarnings(false);
        const shellNode = published.shell_node ?? {};
        const shellInputsRaw = Array.isArray(published.shell_inputs)
          ? published.shell_inputs
          : Array.isArray((shellNode as Record<string, unknown>).inputs)
            ? ((shellNode as Record<string, unknown>).inputs as Array<Record<string, unknown>>)
            : [];
        const shellOutputsRaw = Array.isArray(published.shell_outputs)
          ? published.shell_outputs
          : Array.isArray((shellNode as Record<string, unknown>).outputs)
            ? ((shellNode as Record<string, unknown>).outputs as Array<Record<string, unknown>>)
            : [];
        const shellPublishedArtifactId =
          typeof (shellNode as Record<string, unknown>).pts_published_artifact_id === "string"
            ? ((shellNode as Record<string, unknown>).pts_published_artifact_id as string)
            : undefined;
        const shellInputs = shellInputsRaw
          .map((port) => normalizePtsProjectedPort(port, "inputs"))
          .filter(Boolean);
        const shellOutputs = shellOutputsRaw
          .map((port) => normalizePtsProjectedPort(port, "outputs"))
          .filter(Boolean);
        const projectedShellInputs = mergeProjectedPortsWithExistingEnglish(ptsNode.data.inputs, shellInputs);
        const projectedShellOutputs = mergeProjectedPortsWithExistingEnglish(ptsNode.data.outputs, shellOutputs);
        const defaultVisiblePortIdsRaw = Array.isArray(published.defaultVisiblePortIds)
          ? published.defaultVisiblePortIds
          : Array.isArray(published.default_visible_port_ids)
            ? published.default_visible_port_ids
            : [];
        const defaultVisiblePortIds = defaultVisiblePortIdsRaw
          .map((item) => String(item ?? "").trim())
          .filter((item) => item.length > 0);
        const portIdMap = normalizePortIdMap(published.port_id_map);
        debugPts("packFinalize:auto:response", {
          ptsUuid,
          publishedVersion: published.published_version ?? null,
          activePublishedVersion: published.active_published_version ?? null,
          portIdMap,
          shellInputs: shellInputs.map((port) => ({
            id: port.id,
            legacyPortId: port.legacyPortId,
            flowUuid: port.flowUuid,
            showOnNode: port.showOnNode,
            internalExposed: port.internalExposed,
          })),
          shellOutputs: shellOutputs.map((port) => ({
            id: port.id,
            legacyPortId: port.legacyPortId,
            flowUuid: port.flowUuid,
            showOnNode: port.showOnNode,
            internalExposed: port.internalExposed,
            isProduct: port.isProduct,
          })),
          defaultVisiblePortIds,
        });
        suppressAutoSaveRef.current = true;
        applySingleRootPtsProjection(ptsNode.id, shellNode as Record<string, unknown>, projectedShellInputs, projectedShellOutputs, {
          rebindEdges: true,
          publishedVersion: published.active_published_version ?? published.published_version,
          publishedArtifactId: shellPublishedArtifactId,
        });
        autoConnectByUuid({ silentNoCandidate: true, silentSuccess: true });
        await persistRootModelSnapshot(projectId);
        const publishText =
          published.published_version != null ? `，published_version=${published.published_version}` : "";
        setStatusText(
          modelingWarnings.length > 0
            ? buildPtsPublishWarningStatusText(modelingWarnings, uiLanguage, "pack_finalize")
            : `PTS封装完成，已自动编译、发布并保存主图${publishText}。`,
        );
      } catch (error) {
        setPtsPublishWarnings([]);
        setShowPtsPublishWarnings(false);
        setStatusText(`PTS 自动编译/发布失败: ${formatApiError(error)}`);
      } finally {
        suppressAutoSaveRef.current = false;
        if (ptsAutoPublishInFlightRef.current === autoPublishKey) {
          ptsAutoPublishInFlightRef.current = "";
        }
      }
    };
    void runCompile();
  }, [
    buildPtsResourcePayloadForNode,
    canvases,
    autoConnectByUuid,
    consumePendingPtsCompile,
    exportGraph,
    pendingPtsCompileNodeId,
    persistRootModelSnapshot,
    applySingleRootPtsProjection,
    refreshSingleRootPtsProjectionFromBackend,
    projectId,
    uiLanguage,
  ]);

  const handleSwitchProject = useCallback(
    async (nextProjectId: string, nextProjectName?: string) => {
      if (!nextProjectId) {
        return;
      }
      if (
        editorHandoff &&
        (editorHandoff.mode === "new" || nextProjectId !== editorHandoff.baseProjectId)
      ) {
        setStatusText(
          editorHandoff.mode === "new"
            ? "当前建模协作要求新建专业模型，不能改用已有项目。"
            : "当前建模协作已绑定明确项目，不能切换到其他项目。",
        );
        return;
      }
      if (nextProjectId === projectId && appMode === "editor") {
        return;
      }
      const target = projects.find((p) => p.project_id === nextProjectId);
      await loadProjectGraph(nextProjectId, nextProjectName ?? target?.name);
    },
    [appMode, editorHandoff, loadProjectGraph, projectId, projects],
  );

  const handleCreateProject = useCallback(async (form: CreateProjectForm) => {
    if (editorHandoff?.mode === "existing") {
      setStatusText("当前建模协作已绑定明确项目，不能新建其他项目。");
      return;
    }
    const name = form.projectName.trim();
    if (!name) {
      setStatusText("新建项目失败: 项目名称不能为空。");
      return;
    }
    setBusy(true);
    try {
      const response = await fetch(`${API_BASE}/projects`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(projectMetadataPayload(form)),
      });
      if (!response.ok) {
        throw new Error(await response.text());
      }
      const created = (await response.json()) as ProjectResponse;
      try {
        localStorage.removeItem(draftKey(created.project_id));
        localStorage.removeItem(snapshotKey(created.project_id));
      } catch {
        // ignore
      }
      await refreshProjects();
      await loadProjectGraph(created.project_id, created.name, { createdProject: created });
      setCurrentSourcePolicy(normalizeSourcePolicy(created.source_policy ?? form.sourcePolicy));
      setAppMode("editor");
      setStatusText(`已创建项目: ${created.name}`);
    } catch (error) {
      setStatusText(`新建项目失败: ${String(error)}`);
    } finally {
      setBusy(false);
    }
  }, [editorHandoff, loadProjectGraph, refreshProjects]);

  const handleDeleteProjectById = useCallback(async (targetProjectId: string) => {
    if (!targetProjectId) {
      return;
    }
    const target = projects.find((p) => p.project_id === targetProjectId);
    const name = target?.name ?? targetProjectId;
    const msg = uiLanguage === "zh"
      ? `删除项目 "${name}"？此操作不可恢复。`
      : `Delete project "${name}"? This action cannot be undone.`;
    const ok = window.confirm(msg);
    if (!ok) {
      return;
    }
    setBusy(true);
    try {
      const response = await fetch(`${API_BASE}/projects/${encodeURIComponent(targetProjectId)}`, { method: "DELETE" });
      if (!response.ok) {
        throw new Error(await response.text());
      }
      const rows = await refreshProjects();
      if (!rows.length) {
        setProjectId("");
        setProjectName("");
        setCurrentSourcePolicy("open_mixed");
        setVersion("0");
        setAppMode("management");
        syncProjectRoute("", "management", true);
      } else {
        const next = rows[0];
        setProjectName(next.name);
        await loadProjectGraph(next.project_id, next.name);
      }
      setStatusText("项目已删除");
    } catch (error) {
      setStatusText(`删除项目失败: ${String(error)}`);
    } finally {
      setBusy(false);
    }
  }, [loadProjectGraph, projects, refreshProjects, syncProjectRoute]);

  const loadUnits = useCallback(async (): Promise<boolean> => {
    try {
      const resp = await fetch(`${API_BASE}/reference/units`);
      if (!resp.ok) {
        return false;
      }
      const rows = (await resp.json()) as UnitDefinitionRow[];
      setUnitDefinitions(Array.isArray(rows) ? rows : []);
      return Array.isArray(rows) && rows.length > 0;
    } catch {
      return false;
    }
  }, []);

  useEffect(() => {
    void loadUnits();
  }, [loadUnits]);

  const switchToReferenceUnits = useCallback(() => {
    void (async () => {
      if (!unitDefinitions.length) {
        await loadUnits();
      }
      setResultUnitMode("reference");
    })();
  }, [loadUnits, unitDefinitions.length]);

  const referenceUnitByGroup = useMemo(() => {
    const map = new Map<string, string>();
    unitDefinitions.forEach((row) => {
      if (row.is_reference && row.unit_group && row.unit_name) {
        map.set(row.unit_group, row.unit_name);
      }
    });
    return map;
  }, [unitDefinitions]);

  const toDisplayResultValueByUnit = useCallback(
    (
      rawValue: number,
      unit: string,
      unitGroup?: string,
      flowDefault?: { unit?: string; unitGroup?: string; factor?: number },
      mode = resultUnitMode,
    ): { value: number; unit: string } => {
      if (!unit) {
        return { value: rawValue, unit: "reference unit" };
      }
      const flowDefaultUnit = String(flowDefault?.unit ?? "").trim();
      const flowDefaultUnitGroup = String(flowDefault?.unitGroup ?? "").trim();
      const flowDefaultFactor = Number(flowDefault?.factor);
      const crossesUnitGroup =
        Boolean(unitGroup && flowDefaultUnitGroup) &&
        String(unitGroup).trim().toLowerCase() !== flowDefaultUnitGroup.toLowerCase();
      if (
        crossesUnitGroup &&
        flowDefaultUnit &&
        Number.isFinite(flowDefaultFactor) &&
        flowDefaultFactor > 0
      ) {
        if (mode === "defined") {
          return {
            value: rawValue / flowDefaultFactor,
            unit,
          };
        }
        return {
          value: rawValue,
          unit: flowDefaultUnit,
        };
      }
      if (mode === "defined") {
        return { value: rawValue, unit };
      }
      if (flowDefaultUnit && Number.isFinite(flowDefaultFactor) && flowDefaultFactor > 0) {
        return {
          value: rawValue * flowDefaultFactor,
          unit: flowDefaultUnit,
        };
      }
      const referenceUnit = unitGroup ? referenceUnitByGroup.get(unitGroup) : undefined;
      if (!unitGroup || !referenceUnit) {
        return { value: rawValue, unit };
      }
      const factor = unitFactorMap.get(`${unitGroup}::${unit}`);
      if (!factor || !Number.isFinite(factor) || factor <= 0) {
        return { value: rawValue, unit };
      }
      return {
        value: rawValue / factor,
        unit: referenceUnit,
      };
    },
    [referenceUnitByGroup, resultUnitMode, unitFactorMap],
  );

  useEffect(() => {
    try {
      const uiLangCached = localStorage.getItem(UI_LANG_KEY);
      if (uiLangCached === "zh" || uiLangCached === "en") {
        setUiLanguage(uiLangCached);
      }
      const flowAnimCached = localStorage.getItem(FLOW_ANIM_KEY);
      if (flowAnimCached === "0") {
        setFlowAnimationEnabled(false);
      } else if (flowAnimCached === "1") {
        setFlowAnimationEnabled(true);
      }
      const autoPopupCached = localStorage.getItem(AUTO_POPUP_KEY);
      if (autoPopupCached === "0") {
        setAutoPopupEnabled(false);
      } else if (autoPopupCached === "1") {
        setAutoPopupEnabled(true);
      }
      const unitScaleCached = localStorage.getItem(UNIT_AUTOSCALE_KEY);
      if (unitScaleCached === "0") {
        setUnitAutoScaleEnabled(false);
      } else if (unitScaleCached === "1") {
        setUnitAutoScaleEnabled(true);
      }
    } catch {
      // ignore
    }
  }, [setAutoPopupEnabled, setFlowAnimationEnabled, setUiLanguage, setUnitAutoScaleEnabled]);

  useEffect(() => {
    try {
      localStorage.setItem(UI_LANG_KEY, uiLanguage);
    } catch {
      // ignore
    }
  }, [uiLanguage]);

  useEffect(() => {
    if (activeCanvasKind !== "pts_internal") {
      ptsResourceHydrationRef.current = "";
      setPtsCanvasLoading(false);
    }
  }, [activeCanvasKind, activeCanvasId]);

  useEffect(() => {
    if (activeCanvasKind !== "pts_internal" || !projectId || !activePtsUuid || !activePtsNode) {
      return;
    }
    const hydrationKey = `${projectId}:${activePtsUuid}:${activeCanvasId}`;
    if (ptsResourceHydrationRef.current === hydrationKey) {
      setPtsCanvasLoading(false);
      return;
    }
    let cancelled = false;
    setPtsCanvasLoading(true);
    const hydratePtsResource = async () => {
      try {
        const response = await fetch(`${API_BASE}/pts/${encodeURIComponent(activePtsUuid)}`);
        if (response.status === 404) {
          await persistPtsResourceForNode({
            initializeOnly: true,
            ptsNodeId: activePtsNode.id,
            ptsCanvasId: activeCanvasId,
            ptsUuid: activePtsUuid,
          });
          if (!cancelled) {
            ptsResourceHydrationRef.current = hydrationKey;
            setStatusText("已初始化空白 PTS 草稿。");
            setPtsCanvasLoading(false);
          }
          return;
        }
        if (!response.ok) {
          throw new Error((await response.text()) || `load pts failed: ${response.status}`);
        }
        const payload = (await response.json()) as PtsResourceResponse;
        const ptsGraph = payload.pts_graph;
        if (!cancelled && ptsGraph && typeof ptsGraph === "object") {
          const rawPtsGraph = normalizeGraphPayload(ptsGraph as LcaGraphPayload);
          const sanitizedPtsGraph: LcaGraphPayload = {
            ...rawPtsGraph,
            nodes: (rawPtsGraph.nodes ?? []).filter(
              (node) =>
                !(
                  node.node_kind === "pts_module" &&
                  (String(node.pts_uuid ?? node.process_uuid ?? "") === activePtsUuid || String(node.id ?? "") === activePtsNode.id)
                ),
            ),
            exchanges: (rawPtsGraph.exchanges ?? []).filter(
              (edge) => String(edge.fromNode ?? "") !== activePtsNode.id && String(edge.toNode ?? "") !== activePtsNode.id,
            ),
          };
          replacePtsInternalCanvasGraphWithLoadKey(activePtsNode.id, sanitizedPtsGraph, {
            name: payload.name ?? activePtsNode.data.name,
          });
          ptsResourceHydrationRef.current = hydrationKey;
          setPtsCanvasLoading(false);
        }
      } catch (error) {
        if (!cancelled) {
          setStatusText(`PTS 读取失败: ${formatApiError(error)}`);
          setPtsCanvasLoading(false);
        }
      }
    };
    void hydratePtsResource();
    return () => {
      cancelled = true;
    };
  }, [
    activeCanvasId,
    activeCanvasKind,
    activePtsNode,
    activePtsUuid,
    persistPtsResourceForNode,
    projectId,
    replacePtsInternalCanvasGraphWithLoadKey,
  ]);

  useEffect(() => {
    if (!projectId || !canvases.root) {
      return;
    }
    const draftPtsNodes = canvases.root.nodes.filter(
      (node) => {
        if (
          node.data.nodeKind !== "pts_module" ||
          !node.data.ptsUuid ||
          !node.data.ptsCanvasId ||
          node.data.ptsPublishedVersion ||
          node.data.ptsPublishedArtifactId
        ) {
          return false;
        }
        if (pendingPtsCompileNodeId && node.id === pendingPtsCompileNodeId) {
          return false;
        }
        const internalCanvas = canvases[node.data.ptsCanvasId];
        if (!internalCanvas) {
          return false;
        }
        return (internalCanvas.nodes?.length ?? 0) === 0 && (internalCanvas.edges?.length ?? 0) === 0;
      },
    );
    if (draftPtsNodes.length === 0) {
      return;
    }
    let cancelled = false;
    const initDrafts = async () => {
      for (const ptsNode of draftPtsNodes) {
        const ptsUuid = ptsNode.data.ptsUuid ?? ptsNode.data.processUuid;
        const ptsCanvasId = ptsNode.data.ptsCanvasId;
        if (!ptsUuid || !ptsCanvasId) {
          continue;
        }
        const initKey = `${projectId}:${ptsNode.id}:${ptsUuid}`;
        if (ptsDraftInitializedRef.current[initKey]) {
          continue;
        }
        if (ptsDraftInitInFlightRef.current[initKey]) {
          continue;
        }
        ptsDraftInitInFlightRef.current[initKey] = true;
        try {
          await persistPtsResourceForNode({
            initializeOnly: true,
            ptsNodeId: ptsNode.id,
            ptsCanvasId,
            ptsUuid,
          });
          ptsDraftInitializedRef.current[initKey] = true;
        } catch {
          if (!cancelled) {
            setStatusText(`PTS 草稿初始化失败: ${ptsNode.data.name}`);
          }
        } finally {
          delete ptsDraftInitInFlightRef.current[initKey];
        }
      }
    };
    void initDrafts();
    return () => {
      cancelled = true;
    };
  }, [canvases, canvases.root, pendingPtsCompileNodeId, persistPtsResourceForNode, projectId]);

  useEffect(() => {
    try {
      localStorage.setItem(FLOW_ANIM_KEY, flowAnimationEnabled ? "1" : "0");
    } catch {
      // ignore
    }
  }, [flowAnimationEnabled]);

  useEffect(() => {
    try {
      localStorage.setItem(AUTO_POPUP_KEY, autoPopupEnabled ? "1" : "0");
    } catch {
      // ignore
    }
  }, [autoPopupEnabled]);

  useEffect(() => {
    try {
      localStorage.setItem(UNIT_AUTOSCALE_KEY, unitAutoScaleEnabled ? "1" : "0");
    } catch {
      // ignore
    }
  }, [unitAutoScaleEnabled]);

  useEffect(() => {
    const text = String(statusText ?? "").trim();
    if (!text || text.startsWith("正在")) {
      return;
    }
    const snapshot = text;
    const timer = window.setTimeout(() => {
      setStatusText((prev) => (String(prev ?? "").trim() === snapshot ? "" : prev));
    }, 5000);
    return () => window.clearTimeout(timer);
  }, [statusText]);

  useEffect(() => {
    if (appMode !== "management") {
      return;
    }
    setStatusText("");
  }, [appMode]);

  useEffect(() => {
    const text = String(connectionHint ?? "").trim();
    if (!text) {
      return;
    }
    setStatusText(text);
    clearConnectionHint();
  }, [clearConnectionHint, connectionHint]);

  useEffect(() => {
    if (hydratedRef.current) {
      return;
    }
    hydratedRef.current = true;
    void hydrate();
  }, [hydrate]);

  useEffect(() => {
    const onPopState = () => {
      const parsed = parseEditorHandoffRequest(window.location.pathname, window.location.search);
      const nextRouteProjectId = getProjectIdFromPathname(window.location.pathname);
      const handoffChanged = Boolean(
        editorHandoff &&
          (!parsed.context ||
            parsed.context.handoffId !== editorHandoff.handoffId ||
            parsed.context.state !== editorHandoff.state ||
            parsed.context.returnTarget !== editorHandoff.returnTarget),
      );
      setEditorHandoffErrorCode(handoffChanged ? "HANDOFF_STATE_CHANGED" : parsed.errorCode);
      routeSyncRef.current = `${window.location.pathname || "/"}${window.location.search || ""}`;
      setRouteProjectId(nextRouteProjectId);
      setRouteProjectVersion(parsed.requestedVersion);
      if (!nextRouteProjectId) {
        setAppMode("management");
      }
    };
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, [editorHandoff]);

  useEffect(() => {
    if (!hydrated || !routeProjectId) {
      return;
    }
    const routeLoadKey = `${routeProjectId}@${routeProjectVersion ?? "latest"}`;
    if (routeHydrationAttemptRef.current === routeLoadKey) {
      routeHydrationAttemptRef.current = "";
      return;
    }
    if (
      routeProjectId === projectId &&
      appMode === "editor" &&
      (routeProjectVersion == null || routeProjectVersion === Number(version))
    ) {
      return;
    }
    const target = projects.find((item) => item.project_id === routeProjectId);
    setAppMode("editor");
    if (routeProjectVersion != null) {
      void loadProjectVersion(routeProjectId, routeProjectVersion, target?.name ?? routeProjectId);
    } else if (editorHandoff?.mode === "existing") {
      setEditorHandoffErrorCode("EXACT_VERSION_REQUIRED");
      setStatusText("建模协作链接缺少明确版本，未自动打开最新版本。");
    } else {
      void loadProjectGraph(routeProjectId, target?.name ?? routeProjectId);
    }
  }, [appMode, editorHandoff, hydrated, loadProjectGraph, loadProjectVersion, projectId, projects, routeProjectId, routeProjectVersion, version]);

  useEffect(() => {
    if (!hydrated) {
      return;
    }
    if (editorHandoffErrorCode || (editorHandoff?.mode === "existing" && routeProjectId && !projectId)) {
      return;
    }
    const nextPathname = appMode === "editor" && projectId ? buildProjectPathname(projectId) : "/";
    const nextPath = `${nextPathname}${buildEditorHandoffSearch(editorHandoff, appMode === "editor" ? routeProjectVersion : null)}`;
    if (routeSyncRef.current === nextPath) {
      return;
    }
    syncProjectRoute(projectId, appMode, true, appMode === "editor" ? routeProjectVersion : null);
  }, [appMode, editorHandoff, editorHandoffErrorCode, hydrated, projectId, routeProjectId, routeProjectVersion, syncProjectRoute]);

  useEffect(() => {
    if (!hydrated || !projectId) {
      return;
    }
    const timer = window.setTimeout(() => {
      try {
        localStorage.setItem(
          draftKey(projectId),
          JSON.stringify(
            applyProjectTargetProductConfig(exportGraph(), currentTargetProductConfig),
          ),
        );
      } catch {
        // ignore
      }
    }, LOCAL_DRAFT_SAVE_DEBOUNCE_MS);
    return () => window.clearTimeout(timer);
  }, [
      edges,
      editorHandoff,
      exportGraph,
    functionalUnit,
    hydrated,
    nodes,
    projectId,
    currentTargetProductConfig,
    viewport,
  ]);

  useEffect(() => {
    if (!hydrated || appMode !== "editor" || !projectId || activeCanvasKind === "pts_internal") {
      return;
    }
    const timer = window.setTimeout(() => {
      void persistModel("auto");
    }, AUTO_SAVE_DEBOUNCE_MS);
    return () => window.clearTimeout(timer);
  }, [activeCanvasKind, appMode, edges, functionalUnit, nodes, persistModel, hydrated, projectId, viewport]);

  useEffect(() => {
    if (!hydrated || appMode !== "editor" || !projectId || activeCanvasKind === "pts_internal") {
      return;
    }
    const interval = window.setInterval(() => {
      void persistModel("interval");
    }, INTERVAL_SAVE_MS);
    return () => window.clearInterval(interval);
  }, [activeCanvasKind, appMode, persistModel, hydrated, projectId]);

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (appMode !== "editor" || !hydrated || busy || event.isComposing || document.querySelector("dialog[open]")) return;
      const isMac = navigator.platform.toUpperCase().includes("MAC");
      const hasPrimary = isMac ? event.metaKey : event.ctrlKey;
      if (!hasPrimary || event.altKey) {
        return;
      }
      const target = event.target as HTMLElement | null;
      const tag = target?.tagName?.toLowerCase();
      const isTyping = target?.isContentEditable || tag === "input" || tag === "textarea" || tag === "select";
      if (isTyping) {
        return;
      }

      const key = String(event.key ?? "").toLowerCase();
      const code = String(event.code ?? "");
      const wantsUndo = (key === "z" || code === "KeyZ") && !event.shiftKey;
      const wantsRedo =
        key === "y" ||
        code === "KeyY" ||
        key === "redo" ||
        code === "F4" ||
        ((key === "z" || code === "KeyZ") && event.shiftKey);
      if (!wantsUndo && !wantsRedo) {
        return;
      }

      event.preventDefault();
      event.stopPropagation();
      const editor = useLcaGraphStore.getState();
      if (wantsUndo) editor.undoEdit();
      else editor.redoEdit();
    };

    window.addEventListener("keydown", onKeyDown, true);
    document.addEventListener("keydown", onKeyDown, true);
    return () => {
      window.removeEventListener("keydown", onKeyDown, true);
      document.removeEventListener("keydown", onKeyDown, true);
    };
  }, [appMode, hydrated, busy]);

  const runIssues = useMemo(() => {
    if (!lastRun) {
      return [];
    }
    const issues = lastRun.lci_result?.issues;
    return Array.isArray(issues) ? issues : [];
  }, [lastRun]);

  const calculationCoverage = useMemo(
    () => assessCalculationCoverage(lastRun?.summary, lastRun?.lci_result),
    [lastRun],
  );
  const characterizationIncomplete = !calculationCoverage.characterizationComplete;
  const calculationCoverageNotice = useMemo(
    () => formatCalculationCoverageNotice(calculationCoverage, uiLanguage),
    [calculationCoverage, uiLanguage],
  );

  const warningBannerText = useMemo(() => {
    return formatRunWarningBanner(runIssues, uiLanguage);
  }, [runIssues, uiLanguage]);

  const openRunIssueAssociation = (issue: unknown) => {
    const target = getRunIssueAssociationTarget(issue);
    if (!target) {
      return;
    }
    const rootNodes = canvases.root?.nodes ?? [];
    const node = rootNodes.find((item) => item.id === target.nodeId || item.data.processUuid === target.nodeId);
    const port = node?.data.inputs.find((item) => item.id === target.portId && item.type !== "biosphere");
    if (!node || !port) {
      setStatusText(uiLanguage === "zh" ? "无法定位该未关联输入，请重新计算后再试。" : "Unable to locate this unlinked input. Run the calculation again and retry.");
      return;
    }
    runIssueAssociationRequestRef.current += 1;
    setRunIssueAssociationTarget({ nodeId: node.id, portId: port.id, requestKey: runIssueAssociationRequestRef.current });
    setRepairInspectorTab("external_in");
    setRepairProcessInfoNodeId(undefined);
    setShowRunWarnings(false);
    setShowRunAnalysis(false);
    openNodeInspector(node.id);
  };

  const ptsResultContextByUuid = useMemo(() => {
    const map = new Map<
      string,
      {
        processName: string;
        outputs: FlowPort[];
      }
    >();
    const rootNodes = canvases.root?.nodes ?? [];
    rootNodes.forEach((node) => {
      if (node.data.nodeKind !== "pts_module") {
        return;
      }
      const ptsUuid = String(node.data.ptsUuid ?? node.data.processUuid ?? "").trim();
      if (!ptsUuid) {
        return;
      }
      const outputs = (node.data.outputs ?? []).filter((port) => String(port.flowUuid ?? "").trim());
      map.set(ptsUuid, {
        processName: node.data.name,
        outputs,
      });
    });
    return map;
  }, [canvases.root?.nodes]);

  const rootProductPortByPortKey = useMemo(() => {
    const map = new Map<string, FlowPort>();
    const rootNodes = canvases.root?.nodes ?? [];
    rootNodes.forEach((node) => {
      const processUuid = String(node.data.processUuid ?? "").trim();
      if (!processUuid) {
        return;
      }
      (node.data.outputs ?? []).forEach((port) => {
        const addKey = (portId: string) => {
          if (!portId) {
            return;
          }
          const key = `${processUuid}::${portId}`;
          if (!map.has(key)) {
            map.set(key, port);
          }
        };
        addKey(String(port.id ?? "").trim());
        addKey(String(port.legacyPortId ?? "").trim());
        addKey(String(port.sourcePortId ?? "").trim());
      });
    });
    return map;
  }, [canvases.root?.nodes]);

  const rootProductPortsByMatchKey = useMemo(() => {
    const map = new Map<string, FlowPort[]>();
    const rootNodes = canvases.root?.nodes ?? [];
    rootNodes.forEach((node) => {
      const processUuid = String(node.data.processUuid ?? "").trim();
      if (!processUuid) {
        return;
      }
      (node.data.outputs ?? []).forEach((port) => {
        const flowUuid = String(port.flowUuid ?? "").trim();
        if (!flowUuid) {
          return;
        }
        const key = buildProjectTargetMatchKey(processUuid, flowUuid);
        const list = map.get(key) ?? [];
        list.push(port);
        map.set(key, list);
      });
    });
    return map;
  }, [canvases.root?.nodes]);

  const rootProductPortsByFlowUuid = useMemo(() => {
    const map = new Map<string, FlowPort[]>();
    const rootNodes = canvases.root?.nodes ?? [];
    rootNodes.forEach((node) => {
      (node.data.outputs ?? []).forEach((port) => {
        const flowUuid = String(port.flowUuid ?? "").trim();
        if (!flowUuid) {
          return;
        }
        const list = map.get(flowUuid) ?? [];
        list.push(port);
        map.set(flowUuid, list);
      });
    });
    return map;
  }, [canvases.root?.nodes]);

  const foregroundProductProcessUuids = useMemo(
    () => new Set(
      (canvases.root?.nodes ?? [])
        .filter((node) => !node.hidden && node.data.nodeKind !== "lci_dataset")
        .map((node) => String(node.data.processUuid ?? "").trim())
        .filter(Boolean),
    ),
    [canvases.root?.nodes],
  );

  const productColumns = useMemo(() => {
    if (!lastRun) {
      return [] as ProductResultRow[];
    }
    const rowsRaw = lastRun.lci_result?.product_result_index;
    const unitMapRaw = lastRun.lci_result?.product_unit_map;
    const unitMap =
      unitMapRaw && typeof unitMapRaw === "object" ? (unitMapRaw as Record<string, Record<string, unknown>>) : {};
    if (!Array.isArray(rowsRaw)) {
      return [] as ProductResultRow[];
    }
    return rowsRaw.map((item, idx) => {
      const obj = typeof item === "object" && item !== null ? (item as Record<string, unknown>) : {};
      const productKey = String(obj.product_key ?? `product_${idx}`);
      const rawProcessUuid = String(obj.process_uuid ?? "");
      const parsedPtsProduct = parsePtsSyntheticProductProcessUuid(rawProcessUuid);
      const productFlowUuid = String(obj.product_flow_uuid ?? parsedPtsProduct?.flowUuid ?? "");
      const productPortId = String(obj.product_port_id ?? "").trim();
      const unitRow = unitMap[productKey] && typeof unitMap[productKey] === "object" ? unitMap[productKey] : {};
      const unitMapSwitch =
        unitRow.unit_group_switch && typeof unitRow.unit_group_switch === "object"
          ? (unitRow.unit_group_switch as Record<string, unknown>)
          : null;
      const productNameZh = String(obj.product_name_zh ?? obj.product_name ?? obj.product_flow_uuid ?? productKey).trim();
      const productNameEn = String(obj.product_name_en ?? "").trim();
      let processUuid = rawProcessUuid;
      let processName = String(obj.process_name ?? obj.process_uuid ?? "");
      const processLocation = String(obj.process_location ?? "").trim();
      let ptsProcessName = "";
      let productName =
        (uiLanguage === "en" ? productNameEn || productNameZh : productNameZh) || productKey;
      if (parsedPtsProduct) {
        processUuid = parsedPtsProduct.ptsUuid;
        const ptsContext = ptsResultContextByUuid.get(parsedPtsProduct.ptsUuid);
        if (ptsContext) {
          ptsProcessName = ptsContext.processName || "";
          processName = ptsContext.processName || processName || parsedPtsProduct.ptsUuid;
          const matchedPort = resolvePtsResultPort(obj, ptsContext.outputs);
          if (matchedPort) {
            const sourceProcessName = String(matchedPort.sourceProcessName ?? "").trim();
            const matchedPortBaseName =
              uiLanguage === "en"
                ? String(matchedPort.flowNameEn ?? "").trim() ||
                String(obj.product_name_en ?? "").trim() ||
                String(matchedPort.name ?? "").trim() ||
                String(obj.product_name ?? "").trim()
                : String(obj.product_name_zh ?? "").trim() ||
                String(matchedPort.name ?? "").trim() ||
                String(obj.product_name ?? "").trim() ||
                String(matchedPort.flowNameEn ?? "").trim() ||
                String(obj.product_name_en ?? "").trim();
            const resolvedBaseName =
              matchedPortBaseName ||
              String(matchedPort.productKey ?? "").trim() ||
              productName;
            if (sourceProcessName) {
              const cleanName = resolvedBaseName.replace(/\s*@\s*pts_[^@]+$/i, "").trim();
              productName = cleanName.includes(`@ ${sourceProcessName}`) ? cleanName : `${cleanName} @ ${sourceProcessName}`;
            } else {
              productName = resolvedBaseName.replace(/\s*@\s*pts_[^@]+$/i, "").trim() || productName;
            }
          }
        }
      }
      const matchedRootPortById = rootProductPortByPortKey.get(`${processUuid}::${productPortId}`);
      const productFlowKey = String(productFlowUuid ?? unitRow.flow_uuid ?? "");
      const rootPortsByFlow =
        rootProductPortsByMatchKey.get(buildProjectTargetMatchKey(processUuid, productFlowKey)) ?? [];
      const switchedRootPortsByFlow = rootProductPortsByFlowUuid.get(productFlowKey)?.filter((port) => port.unitGroupSwitch) ?? [];
      const switchedRootPortByFlow = switchedRootPortsByFlow.length === 1 ? switchedRootPortsByFlow[0] : undefined;
      const matchedRootPort =
        (matchedRootPortById?.unitGroupSwitch ? matchedRootPortById : undefined) ??
        rootPortsByFlow.find((port) => port.unitGroupSwitch) ??
        switchedRootPortByFlow ??
        matchedRootPortById ??
        (parsedPtsProduct
          ? rootPortsByFlow.length === 1
            ? rootPortsByFlow[0]
            : undefined
          : rootPortsByFlow[0]) ??
        (rootProductPortsByFlowUuid.get(productFlowKey)?.length === 1
          ? rootProductPortsByFlowUuid.get(productFlowKey)?.[0]
          : undefined);
      if (matchedRootPort && !parsedPtsProduct) {
        const rootProductName =
          uiLanguage === "en"
            ? String(matchedRootPort.flowNameEn ?? "").trim() || String(matchedRootPort.name ?? "").trim()
            : String(obj.product_name_zh ?? "").trim() ||
              String(matchedRootPort.name ?? "").trim() ||
              String(matchedRootPort.flowNameEn ?? "").trim();
        if (rootProductName) {
          productName = rootProductName;
        }
      }
      const switchSnapshot = (unitMapSwitch ?? matchedRootPort?.unitGroupSwitch ?? null) as Record<string, unknown> | null;
      return {
        resultColumn: idx,
        productKey,
        viewKey: productKey,
        matchKey: buildProjectTargetMatchKey(processUuid, productFlowKey),
        processUuid,
        rawProcessUuid,
        processName,
        processLocation,
        productPortId,
        productFlowUuid: productFlowKey,
        productName,
        isReferenceProduct: Boolean(obj.is_reference_product),
        unit: String(unitRow.current_unit ?? unitRow.unit ?? obj.unit ?? "").trim(),
        unitGroup: String(unitRow.current_unit_group ?? unitRow.unit_group ?? obj.unit_group ?? "").trim() || undefined,
        sourceUnitGroup: String(switchSnapshot?.sourceUnitGroup ?? switchSnapshot?.source_unit_group ?? "").trim() || undefined,
        sourceReferenceUnit: String(switchSnapshot?.sourceReferenceUnit ?? switchSnapshot?.source_reference_unit ?? "").trim() || undefined,
        unitGroupSwitchFactor: Number.isFinite(Number(switchSnapshot?.factor)) ? Number(switchSnapshot?.factor) : undefined,
        flowDefaultUnit: String(unitRow.flow_default_unit ?? "").trim() || undefined,
        flowDefaultUnitGroup: String(unitRow.flow_default_unit_group ?? "").trim() || undefined,
        resultFactorToFlowDefaultUnit: Number.isFinite(Number(unitRow.result_factor_to_flow_default_unit))
          ? Number(unitRow.result_factor_to_flow_default_unit)
          : undefined,
        ptsProcessName,
      };
    }).filter((item) => foregroundProductProcessUuids.has(item.processUuid));
  }, [foregroundProductProcessUuids, lastRun, ptsResultContextByUuid, rootProductPortsByFlowUuid, rootProductPortsByMatchKey, rootProductPortByPortKey, uiLanguage]);

  const selectedProduct = useMemo(() => {
    if (!selectedProductKey) {
      return productColumns[0];
    }
    const matches = productColumns.filter((item) => item.matchKey === selectedProductKey);
    return matches.length === 1 ? matches[0] : undefined;
  }, [productColumns, selectedProductKey]);
  const productDetailRow = useMemo(
    () => productColumns.find((item) => item.viewKey === productDetailViewKey) ?? null,
    [productColumns, productDetailViewKey],
  );
  const targetProductQuantityValue = useMemo(() => {
    if (targetProductQuantityMode === "functional_unit") {
      return parseFunctionalUnitQuantity(functionalUnit);
    }
    return parseTargetProductQuantity(targetProductQuantity);
  }, [functionalUnit, targetProductQuantity, targetProductQuantityMode]);
  const targetDisplayUnit = targetProductQuantityMode === "functional_unit"
    ? resolveFunctionalTargetUnit(functionalUnit, functionalUnitMetadata, unitDefinitions, selectedProduct?.unit) || targetProductUnit
    : targetProductUnit;
  const targetQuantityInProductUnit = useMemo(() => selectedProduct
    ? targetQuantityInProductUnits(targetProductQuantityValue, targetDisplayUnit, selectedProduct, unitFactorMap, referenceUnitByGroup)
    : null, [selectedProduct, targetProductQuantityValue, targetDisplayUnit, unitFactorMap, referenceUnitByGroup]);
  const targetUnitUnavailable = Boolean(selectedProduct && targetDisplayUnit && targetQuantityInProductUnit === null);
  const viewedProduct = useMemo(
    () => resultProductViewMode === "target_total"
      ? selectedProduct
      : productColumns.find((item) => item.viewKey === resultProductViewKey),
    [productColumns, resultProductViewKey, resultProductViewMode, selectedProduct],
  );
  const runUsesEf31CfpView = lciaMethodSelection === "EF v3.1";
  const runProcessCount = useMemo(() => getRunProcessCount(lastRun), [lastRun]);

  const indicatorRows = useMemo(() => {
    if (!lastRun) {
      return [] as IndicatorDisplayRow[];
    }
    const index = lastRun.lci_result?.indicator_index;
    const productValuesRaw = lastRun.lci_result?.product_values;
    const fallbackValuesRaw = lastRun.lci_result?.values;
    const usingProductValues = Array.isArray(productValuesRaw) && productValuesRaw.length > 0;
    const values = usingProductValues
      ? productValuesRaw
      : Array.isArray(fallbackValuesRaw)
        ? fallbackValuesRaw
        : [];
    const indicators = Array.isArray(index) ? index : [];
    const rows: IndicatorDisplayRow[] = indicators.map((indicator, i) => {
      const obj = typeof indicator === "object" && indicator !== null ? (indicator as Record<string, unknown>) : {};
      const methodZh = String(obj.method_zh ?? "").trim();
      const methodEn = String(obj.method_en ?? "").trim();
      const methodGeneric = String(obj.method ?? "").trim();
      const method =
        uiLanguage === "zh"
          ? methodZh || methodEn || methodGeneric || `method_${i}`
          : methodEn || methodZh || methodGeneric || `method_${i}`;
      const nameZh = String(obj.indicator_zh ?? "").trim();
      const nameEn = String(obj.indicator_en ?? "").trim();
      const nameGeneric = String(obj.indicator ?? "").trim();
      const name =
        uiLanguage === "zh"
          ? nameZh || nameEn || nameGeneric || `indicator_${i}`
          : nameEn || nameZh || nameGeneric || `indicator_${i}`;
      const numeratorUnit = String(obj.indicator_unit ?? obj.unit ?? "").trim();
      const valueRaw = values[i];
      const isTargetTotal = resultProductViewMode === "target_total";
      const quantityInProductUnit = isTargetTotal ? targetQuantityInProductUnit : 1;
      let selectedValue: number | null = null;
      if (viewedProduct && usingProductValues && quantityInProductUnit !== null) {
        selectedValue = readProductIndicatorValue(valueRaw, viewedProduct.resultColumn);
      } else if (!viewedProduct && !usingProductValues) {
        selectedValue = (Array.isArray(valueRaw) ? valueRaw : [valueRaw]).reduce((sum, value) => {
          const numericValue = Number(value ?? 0);
          return sum + (Number.isFinite(numericValue) ? numericValue : 0);
        }, 0);
      }
      const display = viewedProduct && selectedValue !== null && quantityInProductUnit !== null
        ? toDisplayResultValueByUnit(
          selectedValue * quantityInProductUnit,
          viewedProduct.unit,
          viewedProduct.unitGroup,
          {
            unit: viewedProduct.flowDefaultUnit,
            unitGroup: viewedProduct.flowDefaultUnitGroup,
            factor: viewedProduct.resultFactorToFlowDefaultUnit,
          },
          isTargetTotal ? "defined" : undefined,
        )
        : { value: selectedValue, unit: "reference unit" };
      const denominatorUnit = isTargetTotal && viewedProduct ? targetDisplayUnit || display.unit : display.unit;
      const denominator = isTargetTotal && viewedProduct && targetProductQuantityValue !== 1
        ? `${targetProductQuantityValue} ${denominatorUnit}`
        : denominatorUnit;
      return {
        idx: i + 1,
        method,
        name,
        unit: numeratorUnit && selectedValue !== null ? `${numeratorUnit} / ${denominator}` : "-",
        selectedValue: display.value,
      };
    });
    return rows;
  }, [lastRun, resultProductViewMode, targetDisplayUnit, targetProductQuantityValue, targetQuantityInProductUnit,
    toDisplayResultValueByUnit, uiLanguage, viewedProduct]);

  const groupedIndicatorRows = useMemo(() => {
    const rows: Array<{ type: "group"; method: string } | ({ type: "row" } & IndicatorDisplayRow)> = [];
    let currentMethod = "";
    indicatorRows.forEach((row) => {
      const groupLabel = getLciaGroupLabel(row.method);
      if (groupLabel !== currentMethod) {
        currentMethod = groupLabel;
        rows.push({ type: "group", method: currentMethod });
      }
      rows.push({ type: "row", ...row });
    });
    return rows;
  }, [indicatorRows]);

  const productCfpRows = useMemo(() => {
    if (!lastRun) {
      return [] as Array<{
        productKey: string;
        viewKey: string;
        processUuid: string;
        processName: string;
        processLocation?: string;
        productFlowUuid: string;
        productName: string;
        isReferenceProduct: boolean;
        rawValue: number | null;
        value: number | null;
        unitLabel: string;
      }>;
    }
    const indicatorIndexRaw = lastRun.lci_result?.indicator_index;
    const indicatorIndex = Array.isArray(indicatorIndexRaw) ? indicatorIndexRaw : [];
    const valuesRaw = lastRun.lci_result?.product_values;
    const values = Array.isArray(valuesRaw) ? valuesRaw : [];

    const climateIdx = findClimateChangeIndicatorIndex(indicatorIndex);

    if (climateIdx < 0 || climateIdx >= values.length) {
      return [];
    }
    return productColumns.map((product) => {
      const rawValue = readProductIndicatorValue(values[climateIdx], product.resultColumn);
      const display = toDisplayResultValueByUnit(rawValue ?? 0, product.unit, product.unitGroup, {
        unit: product.flowDefaultUnit,
        unitGroup: product.flowDefaultUnitGroup,
        factor: product.resultFactorToFlowDefaultUnit,
      });
      return {
        productKey: product.productKey,
        viewKey: product.viewKey,
        processUuid: product.processUuid,
        processName: product.processName,
        processLocation: product.processLocation,
        productFlowUuid: product.productFlowUuid,
        productName: product.productName,
        isReferenceProduct: product.isReferenceProduct,
        rawValue,
        value: rawValue === null ? null : display.value,
        unitLabel: `kg CO2-eq / ${display.unit}`,
      };
    });
  }, [lastRun, productColumns, toDisplayResultValueByUnit]);

  const groupedProductCfpRows = useMemo(() => {
    const groups = new Map<
      string,
      {
        processUuid: string;
        processName: string;
        items: typeof productCfpRows;
      }
    >();
    productCfpRows.forEach((row) => {
      const existed = groups.get(row.processUuid);
      if (existed) {
        existed.items.push(row);
        return;
      }
      groups.set(row.processUuid, {
        processUuid: row.processUuid,
        processName: row.processName,
        items: [row],
      });
    });
    return Array.from(groups.values());
  }, [productCfpRows]);

  const displayedStatusText = useMemo(() => translateStatusText(statusText, uiLanguage), [statusText, uiLanguage]);
  const statusLevel = useMemo(() => detectMessageLevel(statusText), [statusText]);
  const handoffBlocked = Boolean(editorHandoffErrorCode || (editorHandoff && !handoffReturnOrigin));
  const handoffSavedCandidateCurrent = Boolean(
    handoffSavedCandidate &&
      !handoffCandidateRestoring &&
      handoffSavedFingerprint === handoffCurrentFingerprint,
  );
  const handoffBannerText = editorHandoff
    ? !handoffReturnOrigin
      ? i18n.handoffConfigMissing
      : handoffSavedCandidateCurrent
        ? i18n.handoffSavedReady
        : editorHandoff.mode === "new"
          ? i18n.handoffNew
          : i18n.handoffExisting
    : "";
  const formatProjectIntegrityIssue = useCallback(
    (issue: ProjectIntegrityIssue) => {
      if (issue.kind === "pts_publication") {
        const nodeLabel = issue.nodeName || issue.ptsUuid || issue.nodeId || "PTS";
        return uiLanguage === "zh"
          ? `${nodeLabel} 的发布态异常（${issue.reason || "published artifact missing"}）`
          : `${nodeLabel} has a broken publication state (${issue.reason || "published artifact missing"})`;
      }
      if (issue.kind === "flow_name_sync") {
        const first = flowNameSyncState.examples[0] ?? {};
        const expected = String(first.expected_flow_name ?? "");
        const actual = String(first.actual_port_name ?? "");
        if (expected && actual) {
          return uiLanguage === "zh"
            ? `流名称未同步：当前为“${actual}”，标准流名应为“${expected}”`
            : `Flow name mismatch: current is "${actual}", standard flow name should be "${expected}"`;
        }
        return uiLanguage === "zh" ? "存在 flow 名称未同步问题" : "Flow names are out of sync";
      }
      return issue.reason || (uiLanguage === "zh" ? "存在项目完整性问题" : "Project integrity issue detected");
    },
    [flowNameSyncState.examples, uiLanguage],
  );

  const projectIntegrityBannerText = useMemo(() => {
    if (projectIntegrity.ok) {
      return "";
    }
    const countLabel = projectIntegrity.issueCount || (uiLanguage === "zh" ? "部分" : "some");
    const base =
      uiLanguage === "zh"
        ? `检测到当前项目存在 ${countLabel} 项完整性问题，当前保存可能失败。`
        : `Detected ${countLabel} project integrity issues. Saving may fail until they are repaired.`;
    const firstIssue = projectIntegrity.issues[0];
    return firstIssue ? `${base} ${formatProjectIntegrityIssue(firstIssue)}` : base;
  }, [formatProjectIntegrityIssue, projectIntegrity, uiLanguage]);


  const targetProductCandidates = useMemo(() => {
    const rootNodes = canvases.root?.nodes ?? [];
    return rootNodes.flatMap((node) => {
      if (node.hidden || node.data.nodeKind === "lci_dataset") {
        return [];
      }
      const outputs = node.data.outputs ?? [];
      return outputs
        .filter((port) => {
          if (!port.flowUuid) {
            return false;
          }
          if (port.isProduct) {
            return true;
          }
          return (
            node.data.referenceProductFlowUuid &&
            port.flowUuid === node.data.referenceProductFlowUuid &&
            (node.data.referenceProductDirection ?? "output") === "output"
          );
        })
        .map((port) => ({
          productKey: buildProjectTargetMatchKey(node.data.processUuid, port.flowUuid),
          nodeId: node.id,
          processUuid: node.data.processUuid,
          processName: node.data.name,
          productFlowUuid: port.flowUuid,
          productName: port.name,
          unit: port.unit || "",
          unitGroup: port.unitGroup,
          ptsProcessName: node.data.nodeKind === "pts_module" ? node.data.name : undefined,
        }));
    });
  }, [canvases.root?.nodes]);

  const draftTargetProduct = useMemo(
    () => targetProductCandidates.find((item) => item.productKey === targetProductDraftKey) ?? null,
    [targetProductCandidates, targetProductDraftKey],
  );
  const configuredTargetProductKey = useMemo(
    () => selectedProductKey || targetProductCandidates[0]?.productKey || "",
    [selectedProductKey, targetProductCandidates],
  );

  useEffect(() => {
    setResultProductViewMode("target_total");
  }, [lastRun?.run_id, selectedProduct?.viewKey]);
  const openTargetProductDialog = useCallback(() => {
    setTargetProductDraftKey(configuredTargetProductKey);
    setTargetProductDraftQuantityMode(targetProductQuantityMode);
    setTargetProductDraftQuantity(targetProductQuantity);
    setTargetProductDraftUnit(targetProductUnit);
    setResultProductViewMode("target_total");
    setShowTargetProductDialog(true);
  }, [configuredTargetProductKey, targetProductQuantity, targetProductQuantityMode, targetProductUnit]);
  const focusTargetProductTotalView = useCallback(() => {
    setResultProductViewMode("target_total");
  }, []);
  const saveTargetProductConfig = useCallback(() => {
    setSelectedProductKey(targetProductDraftKey || targetProductCandidates[0]?.productKey || "");
    setTargetProductQuantityMode(targetProductDraftQuantityMode);
    setTargetProductQuantity(targetProductDraftQuantity || "1");
    setTargetProductUnit(targetProductDraftUnit);
    setResultProductViewMode("target_total");
    setShowTargetProductDialog(false);
  }, [targetProductCandidates, targetProductDraftKey, targetProductDraftQuantity, targetProductDraftQuantityMode, targetProductDraftUnit]);
  const hasProductResultView = productColumns.length > 0 && Array.isArray(lastRun?.lci_result?.product_values);
  const selectedProductClimateRow = useMemo(
    () => productCfpRows.find((row) => row.viewKey === selectedProduct?.viewKey) ?? null,
    [productCfpRows, selectedProduct?.viewKey],
  );
  const targetProductClimate = useMemo(() => {
    const rawValue = selectedProductClimateRow?.rawValue;
    if (rawValue == null || !selectedProduct || targetQuantityInProductUnit === null) {
      return null;
    }
    const display = toDisplayResultValueByUnit(rawValue * targetQuantityInProductUnit, selectedProduct.unit, selectedProduct.unitGroup, {
      unit: selectedProduct.flowDefaultUnit,
      unitGroup: selectedProduct.flowDefaultUnitGroup,
      factor: selectedProduct.resultFactorToFlowDefaultUnit,
    }, "defined");
    const denominatorUnit = targetDisplayUnit || display.unit;
    const denominator = targetProductQuantityValue === 1 ? denominatorUnit : `${targetProductQuantityValue} ${denominatorUnit}`;
    return { value: display.value, unitLabel: `kg CO2-eq / ${denominator}` };
  }, [selectedProduct, selectedProductClimateRow, targetDisplayUnit, targetProductQuantityValue,
    targetQuantityInProductUnit, toDisplayResultValueByUnit]);
  const targetProductSummaryLabel = useMemo(() => {
    if (!selectedProduct) {
      return uiLanguage === "zh" ? "未选择产品" : "No product selected";
    }
    return formatTargetProductDisplayLabel(
      selectedProduct.productName,
      selectedProduct.processName,
      selectedProduct.ptsProcessName,
    );
  }, [selectedProduct, uiLanguage]);
  const draftTargetProductQuantityValue = useMemo(() => {
    if (targetProductDraftQuantityMode === "functional_unit") {
      return parseFunctionalUnitQuantity(functionalUnit);
    }
    return parseTargetProductQuantity(targetProductDraftQuantity);
  }, [functionalUnit, targetProductDraftQuantity, targetProductDraftQuantityMode]);
  const draftTargetEffectiveUnit = targetProductDraftQuantityMode === "functional_unit"
    ? resolveFunctionalTargetUnit(functionalUnit, functionalUnitMetadata, unitDefinitions, draftTargetProduct?.unit) || targetProductDraftUnit
    : targetProductDraftUnit;
  const draftTargetUnits = [...new Set([
    targetProductDraftUnit, draftTargetProduct?.unit,
    ...unitDefinitions.filter((row) => row.unit_group === draftTargetProduct?.unitGroup).map((row) => row.unit_name),
  ].filter((unit): unit is string => Boolean(unit)))];
  useEffect(() => {
    setExpandedResultProcesses((prev) => {
      const available = new Set(groupedProductCfpRows.map((group) => group.processUuid));
      if (!available.size) {
        return [];
      }
      if (!prev.length) {
        return Array.from(available);
      }
      const next = prev.filter((key) => available.has(key));
      if (next.length === available.size) {
        return next;
      }
      for (const key of available) {
        if (!next.includes(key)) {
          next.push(key);
        }
      }
      return next;
    });
  }, [groupedProductCfpRows]);

  useEffect(() => {
    setPtsPublishWarnings([]);
    setShowPtsPublishWarnings(false);
  }, [projectId]);

  if (appMode === "management") {
    return (
      <>
        {displayedStatusText && <div className={`status-toast status-bar--${statusLevel}`}>{displayedStatusText}</div>}
        {editorHandoff && (
          <div className={`handoff-session-banner${handoffBlocked ? " handoff-session-banner--error" : ""}`}>
            <span>{handoffBannerText}</span>
            <button
              type="button"
              className="pm-ghost-btn"
              onClick={() => returnFromEditorHandoff("cancelled")}
              disabled={!handoffReturnOrigin}
            >
              {i18n.cancelHandoff}
            </button>
          </div>
        )}
        <ProjectManagement
          projects={projects}
          busy={busy}
          uiLanguage={uiLanguage}
          oneReturnOrigin={fromNebulaOne ? handoffReturnOrigin ?? undefined : undefined}
          onChangeLanguage={setUiLanguage}
          onStatus={setStatusText}
          onOpenProject={(targetProjectId, targetProjectName, repairTarget?: TidasRepairTarget) => {
            void (async () => {
              await handleSwitchProject(targetProjectId, targetProjectName);
              setAppMode("editor");
              const nodeId = String(repairTarget?.node_id ?? repairTarget?.process_uuid ?? "");
              if (nodeId) {
                const desiredTab = repairTarget?.desired_inspector_tab;
                setRepairInspectorTab(desiredTab === "external_out" ? "external_out" : desiredTab === "external_in" ? "external_in" : undefined);
                setRepairProcessInfoNodeId(repairTarget?.desired_process_modal === "metadata" ? nodeId : undefined);
                window.setTimeout(() => openNodeInspector(nodeId), 0);
              } else {
                setRepairInspectorTab(undefined);
                setRepairProcessInfoNodeId(undefined);
              }
            })();
          }}
          onCreateProject={handleCreateProject}
          onDeleteProject={(targetProjectId) => {
            void handleDeleteProjectById(targetProjectId);
          }}
          onCreateProcess={() => setStatusText("New Process 将在下一步接入。")}
        />
      </>
    );
  }

  return (
    <div className="layout">
      {handoffCandidateRestoring && (
        <div className="handoff-restore-overlay" role="status" aria-live="polite">
          <span>{uiLanguage === "zh" ? "正在核验已保存版本…" : "Verifying the saved version…"}</span>
        </div>
      )}
      <header className="topbar">
        <div className="topbar-brand">
          <button
            type="button"
            className="topbar-home-link"
            onClick={navigateToManagement}
            title={uiLanguage === "zh" ? "返回主页" : "Back home"}
          >
            <img className="topbar-logo" src={nebulaLogoUrl} alt="Nebula logo" />
            <span className="topbar-brand-copy">
              <span className="title">{i18n.appTitle}</span>
              <span className="topbar-brand-hint">{uiLanguage === "zh" ? "点击返回主页" : "Click to return home"}</span>
            </span>
          </button>
          <div className="project-name-strong" title={projectName || "-"}>
            <span>{i18n.projectNameLabel}：</span>
            <strong>{projectName || "-"}</strong>
          </div>
        </div>
        {activeCanvasKind === "pts_internal" && <span className="topbar-mode-badge">{i18n.ptsMode}</span>}
        <div className="topbar-actions">
          {window.__NEBULA_DESKTOP__?.integratedOne ? <button type="button" className="topbar-secondary-action" onClick={() => void window.__NEBULA_DESKTOP__?.returnToOne?.()}>{i18n.returnToOne}</button> : fromNebulaOne && !editorHandoff && handoffReturnOrigin && <a className="topbar-secondary-action" href={handoffReturnOrigin}>{i18n.returnToOne}</a>}
          {editorHandoff && (
            <button
              type="button"
              className="topbar-secondary-action"
              onClick={() => returnFromEditorHandoff("cancelled")}
              disabled={busy || !handoffReturnOrigin}
            >
              {i18n.cancelHandoff}
            </button>
          )}
          {activeCanvasKind === "pts_internal" ? (
            <>
              <button onClick={() => void saveCurrentPts()} disabled={busy}>
                {i18n.save}
              </button>
              {/* 开源版暂隐藏“发布 / 版本历史”入口，后续可直接恢复这两个按钮。 */}
              <button onClick={() => void saveAndReturnToModeling()} disabled={busy}>
                {i18n.saveBack}
              </button>
            </>
          ) : (
            <>
              <button onClick={() => void handleManualModelSave()} disabled={busy || handoffBlocked}>
                {unitRepairRequired
                  ? uiLanguage === "zh" ? "保存并修复" : "Save and Repair"
                  : i18n.save}
              </button>
              {editorHandoff && handoffSavedCandidateCurrent && (
                <button
                  type="button"
                  onClick={() => returnFromEditorHandoff("saved")}
                  disabled={busy || handoffBlocked}
                >
                  {i18n.returnToOne}
                </button>
              )}
              <button
                onClick={async () => {
                  setDraftLciaMethodSelection(lciaMethodSelection);
                  // Scan graph biosphere ports for source info (async, result updates dialog on next open)
                  try {
                    const hasNonEco = await _checkGraphHasNonEcoElementaryFlows(exportGraph());
                    setHasNonEcoElementaryFlows(hasNonEco);
                  } catch {
                    // ignore scan errors; dialog will default to showing all methods
                  }
                  setShowRunConfigDialog(true);
                }}
                disabled={busy || handoffBlocked}
              >
                {i18n.run}
              </button>
            </>
          )}
          <div className="lang-switch">
            <button type="button" className={uiLanguage === "zh" ? "active" : ""} onClick={() => setUiLanguage("zh")}>
              中文
            </button>
            <button type="button" className={uiLanguage === "en" ? "active" : ""} onClick={() => setUiLanguage("en")}>
              EN
            </button>
          </div>
        </div>
      </header>
      {displayedStatusText && <div className={`status-toast status-bar--${statusLevel}`}>{displayedStatusText}</div>}
      {editorHandoff && (
        <div className={`inline-banner inline-banner--action${handoffBlocked ? " inline-banner--warning" : ""}`}>
          <span>{handoffBannerText}</span>
        </div>
      )}
      {missingProductNodes.length > 0 && (
        <div className="inline-banner inline-banner--warning missing-product-banner">
          <span>{`未定义产品节点（${missingProductNodes.length}）：`}</span>
          {missingProductNodes.slice(0, 5).map((item) => (
            <button key={item.nodeId} type="button" className="link-btn" onClick={() => openNodeInspector(item.nodeId)}>
              {item.name}
            </button>
          ))}
        </div>
      )}
      {versionTraveling && (
        <div className="inline-banner inline-banner--warning">
          {uiLanguage === "zh"
            ? `当前处于历史版本浏览模式（v${version}），自动保存已暂停。确认回退结果后，请尽快点击“保存”生成最新版本。`
            : `History browse mode (v${version}) is active. Auto-save is paused. Please click Save to create a new latest version after confirming.`}
        </div>
      )}
      {lastRun && showRunAnalysis && (
        <div
          className="run-analysis-overlay"
          onClick={() => {
            setShowRunWarnings(false);
            setShowRunAnalysis(false);
          }}
        >
          <section className="run-analysis run-analysis-modal" onClick={(event) => event.stopPropagation()}>
            <div className="run-analysis-head">
              <strong>{i18n.result}</strong>
              <div className="run-analysis-head-actions">
                <span className="run-analysis-head-status">
                  {lastRun.status === "completed"
                    ? uiLanguage === "zh"
                      ? "计算已完成"
                      : "Run completed"
                    : lastRun.status}
                </span>
                <button
                  type="button"
                  className="drawer-close-btn"
                  onClick={() => {
                    setShowRunWarnings(false);
                    setShowRunAnalysis(false);
                  }}
                >
                  {i18n.close}
                </button>
              </div>
            </div>
            {calculationCoverageNotice ? (
              <div className="run-analysis-warning-banner">{calculationCoverageNotice}</div>
            ) : (
              warningBannerText && <div className="run-analysis-warning-banner">{warningBannerText}</div>
            )}
            <div className="run-analysis-summary">
              <div className="run-analysis-summary-card">
                <span className="run-analysis-summary-label">{uiLanguage === "zh" ? "LCIA 方法" : "LCIA Method"}</span>
                <strong className="run-analysis-summary-value">
                  {lciaMethodSelection === "all" ? (uiLanguage === "zh" ? "全部" : "All") : lciaMethodSelection}
                </strong>
              </div>
              <div className="run-analysis-summary-card">
                <span className="run-analysis-summary-label">{uiLanguage === "zh" ? "过程数" : "Processes"}</span>
                <strong className="run-analysis-summary-value">{runProcessCount}</strong>
              </div>
              <div className="run-analysis-summary-card">
                <span className="run-analysis-summary-label">{uiLanguage === "zh" ? "产品数" : "Products"}</span>
                <strong className="run-analysis-summary-value">{productColumns.length}</strong>
              </div>
              <div className="run-analysis-summary-card">
                <span className="run-analysis-summary-label">{uiLanguage === "zh" ? "警告数" : "Warnings"}</span>
                <strong className="run-analysis-summary-value">{runIssues.length}</strong>
                <button
                  type="button"
                  className="run-analysis-summary-link"
                  onClick={() => setShowRunWarnings(true)}
                  disabled={runIssues.length === 0}
                >
                  {uiLanguage === "zh" ? "查看详情" : "View details"}
                </button>
              </div>
              <button
                type="button"
                className="run-analysis-summary-card run-analysis-summary-card--result run-analysis-summary-card--clickable"
                onClick={focusTargetProductTotalView}
              >
                <span className="run-analysis-summary-label">
                  {runUsesEf31CfpView
                    ? uiLanguage === "zh" ? "目标产品 / 目标产量" : "Target Product / Target Quantity"
                    : uiLanguage === "zh" ? "指标数 / 查看产品" : "Indicators / Viewed Product"}
                </span>
                <strong className="run-analysis-summary-value">
                  {runUsesEf31CfpView && characterizationIncomplete
                    ? "—"
                    : runUsesEf31CfpView && targetProductClimate !== null
                      ? `${targetProductClimate.value.toExponential(3)} ${targetProductClimate.unitLabel}`
                      : runUsesEf31CfpView
                        ? "-"
                        : indicatorRows.length}
                </strong>
                <span
                  className="run-analysis-summary-meta"
                  title={characterizationIncomplete ? undefined : targetProductSummaryLabel}
                >
                  {characterizationIncomplete
                    ? uiLanguage === "zh"
                      ? "缺少表征因子，结果不完整"
                      : "Missing characterization factors; results incomplete"
                    : targetUnitUnavailable
                      ? uiLanguage === "zh" ? `无法换算目标单位 ${targetDisplayUnit}` : `Cannot convert target unit ${targetDisplayUnit}`
                      : targetProductSummaryLabel}
                </span>
              </button>
            </div>
            <div className="run-analysis-grid">
              {runUsesEf31CfpView && (
                <div className="run-analysis-card run-analysis-card--wide">
                <div className="run-analysis-title run-analysis-title-flex">
                  <span>
                    {uiLanguage === "zh"
                      ? "单位产品碳足迹结果（Climate change）"
                      : "Unit Product CFP Results (Climate change)"}
                  </span>
                  <span className="run-analysis-segment">
                    <button
                      type="button"
                      onClick={() => setResultUnitMode("defined")}
                      className={resultUnitMode === "defined" ? "active" : ""}
                    >
                      {uiLanguage === "zh" ? "清单定义单位" : "Inventory unit"}
                    </button>
                    <button
                      type="button"
                      onClick={switchToReferenceUnits}
                      className={resultUnitMode === "reference" ? "active" : ""}
                    >
                      {uiLanguage === "zh" ? "单位组默认单位" : "Default unit group unit"}
                    </button>
                  </span>
                </div>
                <div className="run-analysis-table-wrap run-analysis-table-wrap-tall">
                  <table className="run-analysis-table run-analysis-table--product-cfp">
                    <colgroup>
                      <col className="run-analysis-col-process" />
                      <col className="run-analysis-col-product" />
                      <col className="run-analysis-col-value" />
                      <col className="run-analysis-col-unit" />
                      <col className="run-analysis-col-actions" />
                    </colgroup>
                    <thead>
                      <tr>
                        <th>{uiLanguage === "zh" ? "过程" : "Process"}</th>
                        <th>{uiLanguage === "zh" ? "产品" : "Product"}</th>
                        <th className="numeric">{uiLanguage === "zh" ? "单位产品结果" : "Unit product result"}</th>
                        <th>{uiLanguage === "zh" ? "单位" : "Unit"}</th>
                        <th>{uiLanguage === "zh" ? "操作" : "Actions"}</th>
                      </tr>
                    </thead>
                    <tbody>
                      {groupedProductCfpRows.map((group) => {
                        const expanded = expandedResultProcesses.includes(group.processUuid);
                        return [
                          <tr key={`group-${group.processUuid}`} className="run-analysis-process-group-row">
                            <td colSpan={5}>
                              <button
                                type="button"
                                className="run-analysis-process-toggle"
                                aria-expanded={expanded}
                                onClick={() =>
                                  setExpandedResultProcesses((prev) =>
                                    prev.includes(group.processUuid)
                                      ? prev.filter((key) => key !== group.processUuid)
                                      : [...prev, group.processUuid],
                                  )
                                }
                              >
                                <span className="run-analysis-process-toggle-icon">{expanded ? "▾" : "▸"}</span>
                                <span className="run-analysis-process-toggle-label" title={group.processName}>
                                  {group.processName}
                                </span>
                                <span className="run-analysis-process-toggle-count">
                                  {uiLanguage === "zh" ? `${group.items.length} 个产品` : `${group.items.length} product(s)`}
                                </span>
                              </button>
                            </td>
                          </tr>,
                          ...(expanded
                            ? group.items.map((row) => (
                              <tr key={row.productKey}>
                                <td title={row.processName}>
                                  <span className="run-analysis-process-cell">{row.processName}</span>
                                </td>
                                <td title={[
                                  row.productName,
                                  row.processLocation ? `location=${row.processLocation}` : "",
                                  row.processUuid ? `process_uuid=${row.processUuid}` : "",
                                  row.productFlowUuid ? `flow_uuid=${row.productFlowUuid}` : "",
                                ].filter(Boolean).join("\n")}>
                                  <div className="run-analysis-product-cell">
                                    <span className="run-analysis-product-name">{row.productName}</span>
                                  </div>
                                </td>
                                <td className={`numeric ${!characterizationIncomplete && row.value === 0 ? "run-analysis-value--zero" : ""}`}>
                                  {characterizationIncomplete || row.value === null ? "—" : row.value.toExponential(3)}
                                </td>
                                <td className="run-analysis-unit-cell">{row.unitLabel}</td>
                                <td>
                                  <div className="run-analysis-row-actions">
                                    <button
                                      type="button"
                                      className={`run-analysis-view-switch${resultProductViewMode === "unit_product" &&
                                        viewedProduct &&
                                        row.viewKey === viewedProduct.viewKey
                                        ? " active"
                                        : ""
                                        }`}
                                      onClick={() => {
                                        setResultProductViewKey(row.viewKey);
                                        setResultProductViewMode("unit_product");
                                      }}
                                      title={
                                        uiLanguage === "zh"
                                          ? `${row.productName}（点击查看全指标）`
                                          : `${row.productName} (click to view full indicators)`
                                      }
                                    >
                                      {resultProductViewMode === "unit_product" &&
                                        viewedProduct &&
                                        row.viewKey === viewedProduct.viewKey
                                        ? uiLanguage === "zh"
                                          ? "查看中"
                                          : "Viewing"
                                        : uiLanguage === "zh"
                                          ? "查看"
                                          : "View"}
                                    </button>
                                    <button
                                      type="button"
                                      className="run-analysis-view-switch"
                                      onClick={() => setProductDetailViewKey(row.viewKey)}
                                      title={uiLanguage === "zh" ? "查看过程和产品详情" : "View process and product details"}
                                    >
                                      {uiLanguage === "zh" ? "详情" : "Details"}
                                    </button>
                                  </div>
                                </td>
                              </tr>
                            ))
                            : []),
                        ];
                      })}
                      {groupedProductCfpRows.length === 0 && (
                        <tr>
                          <td colSpan={5}>
                            {!hasProductResultView
                              ? "后端尚未返回产品结果视图（product_result_index / product_values）。"
                              : "未找到 Climate change / GWP100 指标结果，请检查 indicator_index。"}
                          </td>
                        </tr>
                      )}
                    </tbody>
                  </table>
                </div>
                </div>
              )}
              <div className={`run-analysis-card run-analysis-indicators${runUsesEf31CfpView ? "" : " run-analysis-card--wide"}`}>
                <div className="run-analysis-title">
                  {`${runUsesEf31CfpView
                    ? uiLanguage === "zh" ? "指标结果" : "Indicator Results"
                    : uiLanguage === "zh" ? "LCIA 指标结果" : "LCIA Indicator Results"} (${indicatorRows.length})${viewedProduct
                    ? resultProductViewMode === "target_total"
                      ? ` · ${uiLanguage === "zh" ? "目标产品总量全指标" : "Target-total full indicators"}：${viewedProduct.productName}`
                      : ` · ${uiLanguage === "zh" ? "单位产品全指标" : "Unit-product full indicators"}：${viewedProduct.productName}`
                    : ""
                    }`}
                </div>
                <div className="run-analysis-table-wrap">
                  <table className="run-analysis-table">
                    <thead>
                      <tr>
                        <th>#</th>
                        <th>{uiLanguage === "zh" ? "方法" : "Method"}</th>
                        <th>{uiLanguage === "zh" ? "指标" : "Indicator"}</th>
                        <th>{uiLanguage === "zh" ? "单位" : "Unit"}</th>
                        <th className="numeric">
                          {resultProductViewMode === "target_total"
                            ? uiLanguage === "zh"
                              ? "目标产品总量结果"
                              : "Target-total result"
                            : uiLanguage === "zh"
                              ? "该单位产品结果"
                              : "This unit-product result"}
                        </th>
                      </tr>
                    </thead>
                    <tbody>
                      {groupedIndicatorRows.map((row, rowIndex) =>
                        row.type === "group" ? (
                          <tr key={`group-${row.method}-${rowIndex}`} className="run-analysis-group-row">
                            <td colSpan={5}>{row.method}</td>
                          </tr>
                        ) : (
                          <tr key={`${row.idx}-${row.method}-${row.name}`}>
                            <td>{row.idx}</td>
                            <td title={row.method}>
                              <span className="run-analysis-method-cell">{row.method}</span>
                            </td>
                            <td title={row.name}>
                              <span className="run-analysis-indicator-cell">{row.name}</span>
                            </td>
                            <td className="run-analysis-unit-cell">{row.unit || "-"}</td>
                            <td className={`numeric ${!characterizationIncomplete && row.selectedValue === 0 ? "run-analysis-value--zero" : ""}`}>
                              {characterizationIncomplete || row.selectedValue === null ? "—" : row.selectedValue.toExponential(3)}
                            </td>
                          </tr>
                        ),
                      )}
                      {indicatorRows.length === 0 && (
                        <tr>
                          <td colSpan={5}>
                            {!hasProductResultView && runUsesEf31CfpView
                              ? "后端尚未返回产品结果视图，暂不展示产品指标。"
                              : "无指标数值"}
                          </td>
                        </tr>
                      )}
                    </tbody>
                  </table>
                </div>
              </div>
            </div>
            {showRunWarnings && (
              <div className="run-analysis-subdialog-mask" onClick={() => setShowRunWarnings(false)}>
                <section className="run-analysis-subdialog" onClick={(event) => event.stopPropagation()}>
                  <div className="run-analysis-subdialog-head">
                    <strong>{uiLanguage === "zh" ? `计算警告 (${runIssues.length})` : `Calculation Warnings (${runIssues.length})`}</strong>
                    <button type="button" className="drawer-close-btn" onClick={() => setShowRunWarnings(false)}>
                      {i18n.close}
                    </button>
                  </div>
                  <div className="run-analysis-table-wrap run-analysis-table-wrap-warning-dialog">
                    <table className="run-analysis-table">
                      <thead>
                        <tr>
                          <th style={{ width: 64 }}>#</th>
                          <th>{uiLanguage === "zh" ? "过程" : "Process"}</th>
                          <th>{uiLanguage === "zh" ? "未关联中间流" : "Unlinked Intermediate Flow"}</th>
                          <th style={{ width: 116 }}>{uiLanguage === "zh" ? "数量" : "Amount"}</th>
                          <th style={{ width: 152 }}>{uiLanguage === "zh" ? "计算处理" : "Calculation"}</th>
                          <th style={{ width: 132 }}>{uiLanguage === "zh" ? "操作" : "Action"}</th>
                        </tr>
                      </thead>
                      <tbody>
                        {runIssues.map((issue, idx) => {
                          const associationTarget = getRunIssueAssociationTarget(issue);
                          const matchedNode = associationTarget
                            ? nodes.find((node) => node.id === associationTarget.nodeId)
                            : undefined;
                          const matchedPort = associationTarget
                            ? matchedNode?.data.inputs.find((port) => port.id === associationTarget.portId)
                            : undefined;
                          const presentation = getRunIssuePresentation(issue, uiLanguage, {
                            nodeName: matchedNode?.data.name,
                            flowName: uiLanguage === "zh"
                              ? matchedPort?.name
                              : matchedPort?.flowNameEn || matchedPort?.displayNameEn || matchedPort?.name,
                          });
                          const text = formatRunIssue(issue, uiLanguage);
                          return (
                            <tr key={`warn_dialog_${idx}`}>
                              <td className="run-analysis-warning-index">{idx + 1}</td>
                              <td title={presentation.processName}><div className="run-analysis-warning-cell">{presentation.processName}</div></td>
                              <td title={text}><div className="run-analysis-warning-cell run-analysis-warning-flow">{presentation.flowName}</div></td>
                              <td className="run-analysis-warning-amount">{presentation.amount}</td>
                              <td><span className="run-analysis-warning-status">{presentation.status}</span></td>
                              <td>
                                {associationTarget ? (
                                  <button type="button" className="link-btn" onClick={() => openRunIssueAssociation(issue)}>
                                    {uiLanguage === "zh" ? "选择背景供应" : "Choose Provider"}
                                  </button>
                                ) : "-"}
                              </td>
                            </tr>
                          );
                        })}
                        {runIssues.length === 0 && (
                          <tr>
                            <td colSpan={6}>{uiLanguage === "zh" ? "无警告" : "No warnings"}</td>
                          </tr>
                        )}
                      </tbody>
                    </table>
                  </div>
                </section>
              </div>
            )}
            {productDetailRow && (
              <div className="run-analysis-subdialog-mask" onClick={() => setProductDetailViewKey("")}>
                <section className="run-analysis-subdialog" onClick={(event) => event.stopPropagation()}>
                  <div className="run-analysis-subdialog-head">
                    <strong>{uiLanguage === "zh" ? "产品详情" : "Product Details"}</strong>
                    <button type="button" className="drawer-close-btn" onClick={() => setProductDetailViewKey("")}>
                      {i18n.close}
                    </button>
                  </div>
                  <div className="run-analysis-detail-list">
                    <div><span>{uiLanguage === "zh" ? "产品" : "Product"}</span><strong>{productDetailRow.productName || "-"}</strong></div>
                    <div><span>{uiLanguage === "zh" ? "过程" : "Process"}</span><strong>{productDetailRow.processName || "-"}</strong></div>
                    <div><span>{uiLanguage === "zh" ? "地区" : "Location"}</span><code>{productDetailRow.processLocation || "-"}</code></div>
                    <div><span>process UUID</span><code>{productDetailRow.processUuid || "-"}</code></div>
                    <div><span>flow UUID</span><code>{productDetailRow.productFlowUuid || "-"}</code></div>
                    <div><span>port ID</span><code>{productDetailRow.productPortId || "-"}</code></div>
                    <div><span>{uiLanguage === "zh" ? "单位" : "Unit"}</span><code>{productDetailRow.unit || "-"}</code></div>
                    <div><span>{uiLanguage === "zh" ? "单位组" : "Unit group"}</span><code>{productDetailRow.unitGroup || "-"}</code></div>
                  </div>
                </section>
              </div>
            )}
          </section>
        </div>
      )}
      {showRunConfigDialog && (
        <div className="overlay-modal" onClick={() => setShowRunConfigDialog(false)}>
          <section className="pm-modal run-config-modal" onClick={(event) => event.stopPropagation()}>
            <div className="pm-modal-head">
              <strong>{uiLanguage === "zh" ? "计算参数" : "Run Parameters"}</strong>
              <button type="button" className="drawer-close-btn" onClick={() => setShowRunConfigDialog(false)}>
                {i18n.close}
              </button>
            </div>
            <div className="target-product-form">
              <label className="span-2">
                {uiLanguage === "zh" ? "LCIA 方法" : "LCIA method"}
                <select
                  value={draftLciaMethodSelection}
                  onChange={(event) => setDraftLciaMethodSelection(event.target.value)}
                  disabled={busy}
                >
                  {availableLciaMethodOptions.map((method) => (
                    <option key={method} value={method}>
                      {method}{lciaMethodIndicatorCounts[method] ? ` (${lciaMethodIndicatorCounts[method]} ${uiLanguage === "zh" ? "指标" : "indicators"})` : ""}
                    </option>
                  ))}
                </select>
              </label>
              <div className={`target-product-preview span-2${lciaRunBlockedByMissingEcoRuntime ? " warning" : ""}`}>
                <span className="target-product-preview-label">
                  {uiLanguage === "zh" ? "基本流兼容性" : "Elementary flow compatibility"}
                </span>
                <strong>
                  {lciaRunBlockedByMissingEcoRuntime
                    ? uiLanguage === "zh"
                      ? "已使用 ecoinvent 基本流，但尚未导入 ecoinvent LCIA method"
                      : "Ecoinvent flows are used, but the ecoinvent LCIA method runtime is not imported"
                    : hasNonEcoElementaryFlows
                    ? currentSourcePolicy === "ecoinvent_strict"
                      ? uiLanguage === "zh"
                        ? "ecoinvent strict 下存在非 ecoinvent 基本流，非 EF v3.1 会被阻断"
                        : "Ecoinvent strict has non-ecoinvent elementary flows: non-EF v3.1 runs are blocked"
                      : uiLanguage === "zh"
                        ? "模型包含 TIDAS/EF/天工基本流，只能使用 EF v3.1"
                        : "Model contains non-ecoinvent elementary flows: only EF v3.1 available"
                    : uiLanguage === "zh"
                      ? "当前使用 ecoinvent 基本流，可选择 ecoinvent LCIA 方法集"
                      : "Ecoinvent elementary flows can use ecoinvent LCIA method sets"}
                </strong>
                <span>
                  {lciaRunBlockedByMissingEcoRuntime
                    ? uiLanguage === "zh"
                      ? "请先在 LCI/LCIA 导入中上传 LCIA_implementation.7z 并生成 LCIA Runtime；内置 EF v3.1 只用于 TIDAS/ILCD/EF 基本流。"
                      : "Import LCIA_implementation.7z and generate the LCIA Runtime first. The built-in EF v3.1 fallback is only for TIDAS/ILCD/EF elementary flows."
                    : hasNonEcoElementaryFlows
                    ? currentSourcePolicy === "ecoinvent_strict"
                      ? uiLanguage === "zh"
                        ? "请先替换为 ecoinvent 基本流，或改用 EF v3.1。"
                        : "Replace these with ecoinvent elementary flows, or use EF v3.1."
                      : uiLanguage === "zh"
                        ? "非 ecoinvent 基本流需要 EF v3.1 指标集。选择其他方法将导致结果偏低或不可比。"
                        : "Non-ecoinvent elementary flows require EF v3.1 indicators. Using other methods will produce incomplete results."
                    : uiLanguage === "zh"
                      ? "默认 EF v3.1；每次只计算当前选中的方法集。"
                      : "Default is EF v3.1; each run uses only the selected method set."}
                </span>
              </div>
            </div>
            <div className="pm-modal-actions">
              <button type="button" className="pm-ghost-btn" onClick={() => setShowRunConfigDialog(false)}>
                {uiLanguage === "zh" ? "取消" : "Cancel"}
              </button>
              <button
                type="button"
                onClick={async () => {
                  setLciaMethodSelection(draftLciaMethodSelection);
                  setShowRunConfigDialog(false);
                  const saved = await handleManualModelSave();
                  if (!saved) {
                    return;
                  }
                  await runModel(draftLciaMethodSelection, saved);
                }}
                disabled={busy || lciaRunBlockedByStrictSource || lciaRunBlockedByMissingEcoRuntime}
              >
                {lciaRunBlockedByMissingEcoRuntime
                  ? uiLanguage === "zh" ? "需先导入 LCIA" : "Import LCIA first"
                  : i18n.run}
              </button>
            </div>
          </section>
        </div>
      )}
      {showProjectIntegrityDialog && (
        <div className="overlay-modal" onClick={() => setShowProjectIntegrityDialog(false)}>
          <section className="pm-modal target-product-modal" onClick={(event) => event.stopPropagation()}>
            <div className="pm-modal-head">
              <strong>{uiLanguage === "zh" ? "项目完整性检查" : "Project Integrity"}</strong>
              <button type="button" className="drawer-close-btn" onClick={() => setShowProjectIntegrityDialog(false)}>
                {i18n.close}
              </button>
            </div>
            <div className="target-product-form">
              <div className="target-product-preview span-2">
                <span className="target-product-preview-label">
                  {uiLanguage === "zh" ? "当前状态" : "Current status"}
                </span>
                <strong>{projectIntegrityBannerText}</strong>
                <span>
                  {uiLanguage === "zh"
                    ? "这些问题来自项目读取时的后端完整性校验，修复后会重新加载当前项目。"
                    : "These issues come from the backend integrity check during project load. The project will be reloaded after repair."}
                </span>
              </div>
              <div className="target-product-preview span-2">
                <span className="target-product-preview-label">{uiLanguage === "zh" ? "问题列表" : "Issues"}</span>
                {projectIntegrity.issues.length > 0 ? (
                  projectIntegrity.issues.map((issue, index) => (
                    <span key={`${issue.kind}:${issue.nodeId ?? issue.ptsUuid ?? index}`}>
                      {index + 1}. {formatProjectIntegrityIssue(issue)}
                    </span>
                  ))
                ) : (
                  <span>{uiLanguage === "zh" ? "暂无明细。" : "No issue details."}</span>
                )}
              </div>
            </div>
            <div className="pm-modal-actions">
              <button type="button" className="pm-ghost-btn" onClick={() => setShowProjectIntegrityDialog(false)}>
                {uiLanguage === "zh" ? "稍后处理" : "Later"}
              </button>
              {projectIntegrity.autoRepairable && (
                <button type="button" onClick={() => void repairProjectIntegrity()} disabled={busy}>
                  {uiLanguage === "zh" ? "自动修复" : "Auto Repair"}
                </button>
              )}
            </div>
          </section>
        </div>
      )}
      {showTargetProductDialog && (
        <div className="overlay-modal" onClick={() => setShowTargetProductDialog(false)}>
          <section className="pm-modal target-product-modal" onClick={(event) => event.stopPropagation()}>
            <div className="pm-modal-head">
              <strong>{uiLanguage === "zh" ? "目标产品设置" : "Target Product"}</strong>
              <button type="button" className="drawer-close-btn" onClick={() => setShowTargetProductDialog(false)}>
                {i18n.close}
              </button>
            </div>
            <div className="target-product-form">
              <label className="span-2">
                {uiLanguage === "zh" ? "目标产品" : "Target product"}
                <select
                  value={targetProductDraftKey}
                  onChange={(event) => {
                    setTargetProductDraftKey(event.target.value);
                    setTargetProductDraftUnit("");
                  }}
                  disabled={targetProductCandidates.length === 0}
                >
                  {targetProductCandidates.map((candidate) => (
                    <option key={candidate.productKey} value={candidate.productKey}>
                      {`${candidate.processName} / ${formatTargetProductDisplayLabel(
                        candidate.productName,
                        candidate.processName,
                        candidate.ptsProcessName,
                      )}`}
                    </option>
                  ))}
                </select>
              </label>
              <label className="span-2">
                {uiLanguage === "zh" ? "总量来源" : "Quantity source"}
                <select
                  value={targetProductDraftQuantityMode}
                  onChange={(event) => setTargetProductDraftQuantityMode(event.target.value as ProjectTargetQuantityMode)}
                >
                  <option value="functional_unit">{uiLanguage === "zh" ? "跟随清单界面数量" : "Follow inventory quantity"}</option>
                  <option value="custom">{uiLanguage === "zh" ? "自定义输入" : "Custom input"}</option>
                </select>
              </label>
              <label>
                {uiLanguage === "zh" ? "目标产量" : "Target quantity"}
                <input
                  type="number"
                  min="0"
                  step="any"
                  value={targetProductDraftQuantity}
                  onChange={(event) => setTargetProductDraftQuantity(event.target.value)}
                  disabled={targetProductDraftQuantityMode === "functional_unit"}
                />
              </label>
              <label>
                {uiLanguage === "zh" ? "目标单位" : "Target unit"}
                <select value={targetProductDraftUnit} onChange={(event) => setTargetProductDraftUnit(event.target.value)}
                  disabled={targetProductDraftQuantityMode === "functional_unit"}>
                  <option value="">{uiLanguage === "zh" ? "跟随产品单位" : "Use product unit"}</option>
                  {draftTargetUnits.map((unit) => <option key={unit} value={unit}>{unit}</option>)}
                </select>
              </label>
              <div className="target-product-preview">
                <span className="target-product-preview-label">{uiLanguage === "zh" ? "当前说明" : "Preview"}</span>
                <strong>
                  {draftTargetProduct
                    ? `${draftTargetProduct.processName} / ${formatTargetProductDisplayLabel(
                      draftTargetProduct.productName,
                      draftTargetProduct.processName,
                      draftTargetProduct.ptsProcessName,
                    )}`
                    : uiLanguage === "zh"
                      ? "默认首个产品"
                      : "Default first product"}
                </strong>
                <span>
                  {draftTargetProduct
                    ? uiLanguage === "zh"
                      ? `结果展示将按 ${draftTargetProductQuantityValue} ${draftTargetEffectiveUnit || draftTargetProduct.unit || "单位"} 计算。`
                      : `Results will be displayed for ${draftTargetProductQuantityValue} ${draftTargetEffectiveUnit || draftTargetProduct.unit || "unit"}.`
                    : uiLanguage === "zh"
                      ? "请选择目标产品。"
                      : "Please choose a target product."}
                </span>
                <span>
                  {targetProductDraftQuantityMode === "functional_unit"
                    ? uiLanguage === "zh"
                      ? "数量来源：跟随清单界面数量"
                      : "Quantity source: follow inventory quantity"
                    : uiLanguage === "zh"
                      ? "数量来源：自定义输入"
                      : "Quantity source: custom input"}
                </span>
              </div>
            </div>
            <div className="pm-modal-actions">
              <button type="button" className="pm-ghost-btn" onClick={() => setShowTargetProductDialog(false)}>
                {uiLanguage === "zh" ? "取消" : "Cancel"}
              </button>
              <button type="button" onClick={saveTargetProductConfig}>
                {uiLanguage === "zh" ? "保存" : "Save"}
              </button>
            </div>
          </section>
        </div>
      )}
      <ReactFlowProvider>
        <main className="main">
          <NodePalette key={activeCanvasId} />
          <section className="workspace">
            {hydrated ? (
              <>
                {showPtsCanvasLoading ? (
                  <div className="workspace-loading">{uiLanguage === "zh" ? "正在加载 PTS..." : "Loading PTS..."}</div>
                ) : (
                  <GraphCanvas
                    canvasLoadKey={canvasLoadKey}
                    onOpenProjectTarget={openTargetProductDialog}
                    onRequestUnpackPts={handleUnpackPts}
                  />
                )}
                <UnitProcessImportDialog />
                {showPtsPublishWarnings && (
                  <div className="run-analysis-subdialog-mask" onClick={() => setShowPtsPublishWarnings(false)}>
                    <section className="run-analysis-subdialog pts-warning-subdialog" onClick={(event) => event.stopPropagation()}>
                      <div className="run-analysis-subdialog-head">
                        <strong>
                          {uiLanguage === "zh"
                            ? `PTS 建模提醒 (${ptsPublishWarnings.length})`
                            : `PTS Modeling Warnings (${ptsPublishWarnings.length})`}
                        </strong>
                        <button type="button" className="drawer-close-btn" onClick={() => setShowPtsPublishWarnings(false)}>
                          {i18n.close}
                        </button>
                      </div>
                      <div className="run-analysis-table-wrap run-analysis-table-wrap-warning-dialog">
                        <table className="run-analysis-table">
                          <thead>
                            <tr>
                              <th style={{ width: 64 }}>#</th>
                              <th>{uiLanguage === "zh" ? "节点" : "Node"}</th>
                              <th>{uiLanguage === "zh" ? "提醒" : "Warning"}</th>
                              <th>{uiLanguage === "zh" ? "定位" : "Locate"}</th>
                            </tr>
                          </thead>
                          <tbody>
                            {ptsPublishWarnings.map((warning, idx) => {
                              const warningText = formatPtsModelingWarningMessage(warning, uiLanguage);
                              const metrics =
                                warning.actualTotal != null || warning.expectedTotal != null
                                  ? `actual=${warning.actualTotal ?? "-"}, expected=${warning.expectedTotal ?? "-"}`
                                  : "";
                              const ptsNodeId = warning.ptsNodeId;
                              return (
                                <tr key={`pts_publish_warning_${warning.code}_${idx}`}>
                                  <td className="run-analysis-warning-index">{idx + 1}</td>
                                  <td title={warning.nodeName || warning.ptsUuid || warning.ptsNodeId || warning.code}>
                                    {warning.nodeName || warning.ptsUuid || warning.ptsNodeId || warning.code}
                                  </td>
                                  <td title={warningText}>
                                    <div>{warningText}</div>
                                    <div className="pts-warning-meta">
                                      {[warning.code, metrics].filter(Boolean).join(" | ")}
                                    </div>
                                  </td>
                                  <td>
                                    {ptsNodeId ? (
                                      <button
                                        type="button"
                                        className="link-btn"
                                        onClick={() => {
                                          openNodeInspector(ptsNodeId);
                                          setShowPtsPublishWarnings(false);
                                        }}
                                      >
                                        {uiLanguage === "zh" ? "定位 PTS" : "Locate PTS"}
                                      </button>
                                    ) : (
                                      "-"
                                    )}
                                  </td>
                                </tr>
                              );
                            })}
                            {ptsPublishWarnings.length === 0 && (
                              <tr>
                                <td colSpan={4}>{uiLanguage === "zh" ? "无提醒" : "No warnings"}</td>
                              </tr>
                            )}
                          </tbody>
                        </table>
                      </div>
                    </section>
                  </div>
                )}
                <InspectorPanel
                  onStatus={setStatusText}
                  sourcePolicy={currentSourcePolicy}
                  initialNodeTab={repairInspectorTab}
                  initialProcessInfoNodeId={repairProcessInfoNodeId}
                  initialAssociationNodeId={runIssueAssociationTarget?.nodeId}
                  initialAssociationPortId={runIssueAssociationTarget?.portId}
                  initialAssociationRequestKey={runIssueAssociationTarget?.requestKey}
                />
                <FlowBalanceDialog />
                <PtsPortEditorDialog />
                <PtsVersionHistoryDialog
                  open={ptsHistoryOpen}
                  loading={ptsHistoryLoading}
                  projectId={projectId}
                  ptsName={activePtsNode?.data.name ?? ""}
                  ptsUuid={activePtsUuid ?? ""}
                  compileItems={ptsCompileHistory}
                  publishedItems={ptsPublishedHistory}
                  activePublishedVersion={ptsHistoryActivePublishedVersion}
                  uiLanguage={uiLanguage}
                  onClose={() => setPtsHistoryOpen(false)}
                />
              </>
            ) : (
              <div className="workspace-loading">正在恢复项目视图...</div>
            )}
          </section>
        </main>
      </ReactFlowProvider>
    </div>
  );
}
