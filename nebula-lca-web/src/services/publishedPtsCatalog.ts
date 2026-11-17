import { getApiBase } from "../apiBase";

export type PublishedPtsProduct = {
  name: string;
  name_en?: string | null;
  flow_uuid: string;
  unit: string;
  unit_group?: string;
  source_process_uuid?: string;
  source_process_name?: string;
  source_node_id?: string;
  source_port_id?: string;
  product_key?: string;
};

export type PublishedPtsSource = {
  project_id: string;
  project_name: string;
  model_version_id?: string | null;
  source_version?: number | null;
};

export type PublishedPtsCatalogItem = {
  artifact_id: string;
  pts_uuid: string;
  name: string;
  published_version: number;
  source_project_id: string;
  source_project_name: string;
  source_model_version_id?: string | null;
  source_version?: number | null;
  product_count: number;
  products: PublishedPtsProduct[];
};

export type PublishedPtsCatalogPage = {
  items: PublishedPtsCatalogItem[];
  total: number;
  page: number;
  page_size: number;
};

export type PublishedPtsShellNode = {
  id?: string;
  node_kind?: string;
  mode?: string;
  pts_uuid?: string;
  pts_published_version?: number;
  pts_published_artifact_id?: string;
  process_uuid?: string;
  name?: string;
  location?: string;
  reference_product?: string;
  inputs?: Array<Record<string, unknown>>;
  outputs?: Array<Record<string, unknown>>;
} & Record<string, unknown>;

export type PublishedPtsShell = {
  artifact_id: string;
  pts_uuid: string;
  published_version: number;
  source: PublishedPtsSource;
  shell_node: PublishedPtsShellNode;
};

type UnknownRecord = Record<string, unknown>;

const asRecord = (value: unknown): UnknownRecord =>
  value && typeof value === "object" && !Array.isArray(value) ? (value as UnknownRecord) : {};

const asText = (value: unknown): string => (typeof value === "string" ? value.trim() : "");

const asOptionalText = (value: unknown): string | null => asText(value) || null;

const asOptionalInteger = (value: unknown): number | null => {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const number = Number(value);
  return Number.isSafeInteger(number) ? number : null;
};

const errorMessageFromPayload = (payload: unknown, status: number): string => {
  const body = asRecord(payload);
  const detail = body.detail;
  if (typeof detail === "string" && detail.trim()) {
    return detail.trim();
  }
  const detailRecord = asRecord(detail);
  if (typeof detailRecord.message === "string" && detailRecord.message.trim()) {
    return detailRecord.message.trim();
  }
  if (typeof body.message === "string" && body.message.trim()) {
    return body.message.trim();
  }
  return `Request failed with HTTP ${status}`;
};

const throwHttpError = async (response: Response): Promise<never> => {
  const payload = await response.json().catch(() => null);
  throw new Error(errorMessageFromPayload(payload, response.status));
};

const normalizeProduct = (raw: unknown): PublishedPtsProduct | null => {
  const row = asRecord(raw);
  const flowUuid = asText(row.flow_uuid);
  const name = asText(row.name);
  if (!flowUuid && !name) {
    return null;
  }
  return {
    name: name || "Product",
    name_en: asOptionalText(row.name_en),
    flow_uuid: flowUuid,
    unit: asText(row.unit),
    unit_group: asText(row.unit_group),
    source_process_uuid: asText(row.source_process_uuid),
    source_process_name: asText(row.source_process_name),
    source_node_id: asText(row.source_node_id),
    source_port_id: asText(row.source_port_id),
    product_key: asText(row.product_key),
  };
};

const normalizeSource = (raw: unknown, fallbackProjectId = ""): PublishedPtsSource => {
  const row = asRecord(raw);
  return {
    project_id: asText(row.project_id) || fallbackProjectId,
    project_name: asText(row.project_name),
    model_version_id: asOptionalText(row.model_version_id),
    source_version: asOptionalInteger(row.source_version),
  };
};

const normalizeItem = (raw: unknown): PublishedPtsCatalogItem | null => {
  const row = asRecord(raw);
  const artifactId = asText(row.artifact_id);
  const ptsUuid = asText(row.pts_uuid);
  const publishedVersion = asOptionalInteger(row.published_version);
  if (!artifactId || !ptsUuid || publishedVersion === null || publishedVersion < 1) {
    return null;
  }
  const products = Array.isArray(row.products)
    ? row.products.map((item) => normalizeProduct(item)).filter((item): item is PublishedPtsProduct => Boolean(item))
    : [];
  return {
    artifact_id: artifactId,
    pts_uuid: ptsUuid,
    name: asText(row.name) || products[0]?.name || "",
    published_version: publishedVersion,
    source_project_id: asText(row.source_project_id),
    source_project_name: asText(row.source_project_name),
    source_model_version_id: asOptionalText(row.source_model_version_id),
    source_version: asOptionalInteger(row.source_version),
    product_count: Number.isSafeInteger(Number(row.product_count)) ? Number(row.product_count) : products.length,
    products,
  };
};

const catalogUrl = (params: { search?: string; page: number; pageSize: number }): string => {
  const searchParams = new URLSearchParams();
  searchParams.set("page", String(params.page));
  searchParams.set("page_size", String(params.pageSize));
  const search = String(params.search ?? "").trim();
  if (search) {
    searchParams.set("search", search);
  }
  return `${getApiBase()}/published-pts?${searchParams.toString()}`;
};

export const listPublishedPts = async (
  params: { search?: string; page?: number; pageSize?: number } = {},
  signal?: AbortSignal,
): Promise<PublishedPtsCatalogPage> => {
  const page = Number.isSafeInteger(Number(params.page)) && Number(params.page) >= 1 ? Number(params.page) : 1;
  const pageSizeRaw = Number(params.pageSize);
  const pageSize =
    Number.isSafeInteger(pageSizeRaw) && pageSizeRaw >= 1 && pageSizeRaw <= 50 ? pageSizeRaw : 12;

  const response = await fetch(catalogUrl({ search: params.search, page, pageSize }), {
    method: "GET",
    headers: { Accept: "application/json" },
    signal,
  });
  if (!response.ok) {
    return throwHttpError(response);
  }

  const payload = await response.json().catch(() => null);
  const body = asRecord(payload);
  if (!Array.isArray(body.items)) {
    throw new Error("Published PTS catalog response was not readable.");
  }
  const items = body.items
    .map((item) => normalizeItem(item))
    .filter((item): item is PublishedPtsCatalogItem => Boolean(item));
  return {
    items,
    total: Number.isSafeInteger(Number(body.total)) ? Number(body.total) : items.length,
    page: Number.isSafeInteger(Number(body.page)) ? Number(body.page) : page,
    page_size: Number.isSafeInteger(Number(body.page_size)) ? Number(body.page_size) : pageSize,
  };
};

export const getPublishedPtsShell = async (
  artifactId: string,
  signal?: AbortSignal,
): Promise<PublishedPtsShell> => {
  const resolvedArtifactId = String(artifactId ?? "").trim();
  if (!resolvedArtifactId) {
    throw new Error("A published PTS artifact id is required.");
  }
  const response = await fetch(`${getApiBase()}/published-pts/${encodeURIComponent(resolvedArtifactId)}/shell`, {
    method: "GET",
    headers: { Accept: "application/json" },
    signal,
  });
  if (!response.ok) {
    return throwHttpError(response);
  }

  const payload = await response.json().catch(() => null);
  const body = asRecord(payload);
  const shellNode = asRecord(body.shell_node);
  const publishedVersion = asOptionalInteger(body.published_version);
  if (!asText(body.artifact_id) || !asText(body.pts_uuid) || publishedVersion === null || !shellNode.node_kind) {
    throw new Error("Published PTS shell response was not readable.");
  }
  return {
    artifact_id: asText(body.artifact_id),
    pts_uuid: asText(body.pts_uuid),
    published_version: publishedVersion,
    source: normalizeSource(body.source, asText(body.source_project_id)),
    shell_node: shellNode as PublishedPtsShellNode,
  };
};
