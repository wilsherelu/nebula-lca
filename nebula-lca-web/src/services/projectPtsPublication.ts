import { getApiBase } from "../apiBase";

export type PublishableProjectVersion = {
  model_version_id: string;
  version: number;
  created_at: string;
};

export type ProjectPtsPublication = {
  project_id: string;
  pts_uuid: string;
  pts_node_id: string;
  published_artifact_id: string;
  published_version: number;
  graph_hash: string;
  set_active: boolean;
  published_at: string | null;
  source: Record<string, unknown>;
};

type UnknownRecord = Record<string, unknown>;

const asRecord = (value: unknown): UnknownRecord =>
  value && typeof value === "object" && !Array.isArray(value) ? (value as UnknownRecord) : {};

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

const projectVersionsUrl = (projectId: string): string =>
  `${getApiBase()}/projects/${encodeURIComponent(projectId)}/versions`;

const publishUrl = (projectId: string, modelVersionId: string): string =>
  `${projectVersionsUrl(projectId)}/${encodeURIComponent(modelVersionId)}/publish-pts`;

export const listPublishableProjectVersions = async (
  projectId: string,
  signal?: AbortSignal,
): Promise<PublishableProjectVersion[]> => {
  const response = await fetch(projectVersionsUrl(projectId), {
    method: "GET",
    headers: { Accept: "application/json" },
    signal,
  });
  if (!response.ok) {
    return throwHttpError(response);
  }

  const payload = await response.json().catch(() => null);
  if (!Array.isArray(payload)) {
    throw new Error("Version catalog response was not a list.");
  }

  const versions: PublishableProjectVersion[] = [];
  for (const raw of payload) {
    const row = asRecord(raw);
    const modelVersionId = typeof row.model_version_id === "string" ? row.model_version_id.trim() : "";
    const version = Number(row.version);
    if (!modelVersionId || !Number.isSafeInteger(version) || version <= 0) {
      continue;
    }
    versions.push({
      model_version_id: modelVersionId,
      version,
      created_at: typeof row.created_at === "string" ? row.created_at : "",
    });
  }
  return versions;
};

export const publishProjectVersionPts = async (
  projectId: string,
  modelVersionId: string,
  signal?: AbortSignal,
): Promise<ProjectPtsPublication> => {
  const response = await fetch(publishUrl(projectId, modelVersionId), {
    method: "POST",
    headers: { "Content-Type": "application/json", Accept: "application/json" },
    body: JSON.stringify({ set_active: true }),
    signal,
  });
  if (!response.ok) {
    return throwHttpError(response);
  }

  const payload = await response.json().catch(() => null);
  const row = asRecord(payload);
  const publishedVersion = Number(row.published_version);
  if (!Number.isSafeInteger(publishedVersion) || publishedVersion <= 0) {
    throw new Error("Publication response did not include a readable published version.");
  }

  return {
    project_id: typeof row.project_id === "string" ? row.project_id : projectId,
    pts_uuid: typeof row.pts_uuid === "string" ? row.pts_uuid : "",
    pts_node_id: typeof row.pts_node_id === "string" ? row.pts_node_id : "",
    published_artifact_id:
      typeof row.published_artifact_id === "string" ? row.published_artifact_id : "",
    published_version: publishedVersion,
    graph_hash: typeof row.graph_hash === "string" ? row.graph_hash : "",
    set_active: row.set_active !== false,
    published_at: typeof row.published_at === "string" ? row.published_at : null,
    source: asRecord(row.source),
  };
};
