import { useEffect, useId, useRef, useState } from "react";
import {
  listPublishableProjectVersions,
  publishProjectVersionPts,
  type ProjectPtsPublication,
  type PublishableProjectVersion,
} from "../../services/projectPtsPublication";
import "./ProjectPtsPublishDialog.css";

type Props = {
  projectId: string;
  projectName: string;
  uiLanguage: "zh" | "en";
  onClose: () => void;
  onPublished?: (result: ProjectPtsPublication, sourceVersion: number) => void;
};

type LoadState = "loading" | "ready" | "empty" | "error";
type PublishState = "idle" | "publishing" | "error" | "success";

const messageOf = (error: unknown, fallback: string): string =>
  error instanceof Error && error.message.trim() ? error.message.trim() : fallback;

const formatSavedAt = (raw: string, uiLanguage: "zh" | "en"): string => {
  if (!raw) {
    return "";
  }
  const parsed = new Date(raw);
  if (Number.isNaN(parsed.getTime())) {
    return raw;
  }
  return parsed.toLocaleString(uiLanguage === "zh" ? "zh-CN" : "en-US");
};

export function ProjectPtsPublishDialog({
  projectId,
  projectName,
  uiLanguage,
  onClose,
  onPublished,
}: Props) {
  const zh = uiLanguage === "zh";
  const dialogRef = useRef<HTMLDivElement>(null);
  const loadControllerRef = useRef<AbortController | null>(null);
  const publishControllerRef = useRef<AbortController | null>(null);
  const publishingRef = useRef(false);
  const titleId = useId();
  const selectId = useId();
  const [versions, setVersions] = useState<PublishableProjectVersion[]>([]);
  const [loadState, setLoadState] = useState<LoadState>("loading");
  const [loadError, setLoadError] = useState("");
  const [selectedVersionId, setSelectedVersionId] = useState("");
  const [publishState, setPublishState] = useState<PublishState>("idle");
  const [publishError, setPublishError] = useState("");
  const [publication, setPublication] = useState<ProjectPtsPublication | null>(null);
  const [publishedSourceVersion, setPublishedSourceVersion] = useState<number | null>(null);
  const [sourceDetailsOpen, setSourceDetailsOpen] = useState(false);

  const loadVersions = (signal: AbortSignal): void => {
    setVersions([]);
    setSelectedVersionId("");
    setLoadState("loading");
    setLoadError("");
    setPublishState("idle");
    setPublishError("");
    setPublication(null);
    setPublishedSourceVersion(null);
    setSourceDetailsOpen(false);
    listPublishableProjectVersions(projectId, signal)
      .then((list) => {
        if (signal.aborted) {
          return;
        }
        setVersions(list);
        setLoadState(list.length > 0 ? "ready" : "empty");
      })
      .catch((error) => {
        if (signal.aborted) {
          return;
        }
        setLoadState("error");
        setLoadError(messageOf(error, zh ? "版本列表加载失败" : "Could not load saved versions"));
      });
  };

  useEffect(() => {
    publishControllerRef.current?.abort();
    publishingRef.current = false;
    const controller = new AbortController();
    loadControllerRef.current = controller;
    loadVersions(controller.signal);
    return () => {
      controller.abort();
      publishControllerRef.current?.abort();
    };
    // Reloading is keyed to the exact project only.
  }, [projectId]);

  useEffect(() => {
    dialogRef.current?.focus();
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key !== "Escape") {
        return;
      }
      if (publishingRef.current) {
        return;
      }
      event.preventDefault();
      onClose();
    };
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [onClose]);

  const retryLoad = () => {
    loadControllerRef.current?.abort();
    const controller = new AbortController();
    loadControllerRef.current = controller;
    loadVersions(controller.signal);
  };

  const isPublishing = publishState === "publishing";
  const selectedVersion = versions.find((row) => row.model_version_id === selectedVersionId) ?? null;
  const canSubmit =
    loadState === "ready" && selectedVersion !== null && !isPublishing && publishState !== "success";

  const requestClose = () => {
    if (isPublishing) {
      return;
    }
    onClose();
  };

  const handlePublish = async () => {
    if (!selectedVersion || publishingRef.current) {
      return;
    }
    publishingRef.current = true;
    publishControllerRef.current?.abort();
    const controller = new AbortController();
    publishControllerRef.current = controller;
    setPublishState("publishing");
    setPublishError("");
    try {
      const result = await publishProjectVersionPts(
        projectId,
        selectedVersion.model_version_id,
        controller.signal,
      );
      if (controller.signal.aborted) {
        return;
      }
      setPublication(result);
      setPublishedSourceVersion(selectedVersion.version);
      setPublishState("success");
      onPublished?.(result, selectedVersion.version);
    } catch (error) {
      if (controller.signal.aborted) {
        return;
      }
      setPublishError(messageOf(error, zh ? "发布失败，请重试" : "Publish failed. Please try again."));
      setPublishState("error");
    } finally {
      if (!controller.signal.aborted) {
        publishingRef.current = false;
      }
    }
  };

  const successHeadline =
    publication && publishedSourceVersion != null
      ? zh
        ? `已发布 PTS，来源版本 v${publishedSourceVersion}，发布版本 v${publication.published_version}`
        : `PTS published. Source version v${publishedSourceVersion}, published version v${publication.published_version}`
      : "";

  return (
    <div className="pm-modal-mask">
      <div
        ref={dialogRef}
        className="pm-modal pts-publish-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        tabIndex={-1}
      >
        <div className="pm-modal-head">
          <div className="pts-publish-head-text">
            <h3 id={titleId}>{zh ? "发布为 PTS" : "Publish as PTS"}</h3>
            <div className="pts-publish-project-name" title={projectName}>
              {projectName}
            </div>
          </div>
          <button
            type="button"
            className="pm-icon-btn"
            onClick={requestClose}
            disabled={isPublishing}
            aria-label={zh ? "关闭" : "Close"}
          >
            ×
          </button>
        </div>

        <div className="pts-publish-body">
          {publishState === "success" && publication ? (
            <>
              <p className="pts-publish-success" role="status">
                {successHeadline}
              </p>
              <details
                className="pts-publish-source-details"
                open={sourceDetailsOpen}
                onToggle={(event) => setSourceDetailsOpen(event.currentTarget.open)}
              >
                <summary>{zh ? "来源详情" : "Source details"}</summary>
                <dl>
                  <div>
                    <dt>{zh ? "来源版本" : "Source version"}</dt>
                    <dd>v{publishedSourceVersion}</dd>
                  </div>
                  <div>
                    <dt>{zh ? "发布版本" : "Published version"}</dt>
                    <dd>v{publication.published_version}</dd>
                  </div>
                  <div>
                    <dt>{zh ? "发布记录" : "Publication record"}</dt>
                    <dd>{publication.published_artifact_id}</dd>
                  </div>
                  <div>
                    <dt>{zh ? "图哈希" : "Graph hash"}</dt>
                    <dd>{publication.graph_hash}</dd>
                  </div>
                </dl>
              </details>
            </>
          ) : (
            <>
              <p className="pts-publish-note">
                {zh
                  ? "发布保存的版本；未保存的修改不包含在内。"
                  : "Publishes a saved version; unsaved changes are not included."}
              </p>

              {loadState === "loading" && (
                <p className="pts-publish-status" role="status">
                  {zh ? "正在加载已保存版本..." : "Loading saved versions..."}
                </p>
              )}

              {loadState === "error" && (
                <div className="pts-publish-load-error">
                  <p role="alert">{loadError}</p>
                  <button type="button" className="pm-link-btn" onClick={retryLoad}>
                    {zh ? "重试加载" : "Reload"}
                  </button>
                </div>
              )}

              {loadState === "empty" && (
                <p className="pts-publish-status" role="status">
                  {zh ? "该项目暂无已保存版本，无法发布。" : "This project has no saved versions to publish."}
                </p>
              )}

              {loadState === "ready" && (
                <label className="pts-publish-field" htmlFor={selectId}>
                  <span>{zh ? "已保存版本" : "Saved version"}</span>
                  <select
                    id={selectId}
                    value={selectedVersionId}
                    onChange={(event) => {
                      setSelectedVersionId(event.target.value);
                      setPublishError("");
                      setPublishState("idle");
                    }}
                    disabled={isPublishing}
                  >
                    <option value="">{zh ? "请选择版本" : "Select a version"}</option>
                    {versions.map((row) => {
                      const savedAt = formatSavedAt(row.created_at, uiLanguage);
                      return (
                        <option key={row.model_version_id} value={row.model_version_id}>
                          {savedAt ? `v${row.version} · ${savedAt}` : `v${row.version}`}
                        </option>
                      );
                    })}
                  </select>
                </label>
              )}

              {publishState === "publishing" && (
                <p className="pts-publish-status" role="status">
                  {zh ? "正在发布..." : "Publishing..."}
                </p>
              )}

              {publishState === "error" && (
                <p className="pts-publish-error" role="alert">
                  {publishError}
                </p>
              )}
            </>
          )}
        </div>

        <div className="pm-modal-actions pts-publish-actions">
          {publishState === "success" ? (
            <button type="button" className="pm-primary-btn" onClick={onClose}>
              {zh ? "完成" : "Done"}
            </button>
          ) : (
            <>
              <button type="button" className="pm-ghost-btn" onClick={requestClose} disabled={isPublishing}>
                {zh ? "取消" : "Cancel"}
              </button>
              <button type="button" className="pm-primary-btn" onClick={() => void handlePublish()} disabled={!canSubmit}>
                {isPublishing
                  ? zh
                    ? "发布中..."
                    : "Publishing..."
                  : zh
                    ? "发布为 PTS"
                    : "Publish as PTS"}
              </button>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
