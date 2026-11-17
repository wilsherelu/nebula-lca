import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type {
  ProjectPtsPublication,
  PublishableProjectVersion,
} from "../../services/projectPtsPublication";
import { ProjectPtsPublishDialog } from "./ProjectPtsPublishDialog";

vi.mock("../../services/projectPtsPublication", () => ({
  listPublishableProjectVersions: vi.fn(),
  publishProjectVersionPts: vi.fn(),
}));

import {
  listPublishableProjectVersions,
  publishProjectVersionPts,
} from "../../services/projectPtsPublication";

const listMock = vi.mocked(listPublishableProjectVersions);
const publishMock = vi.mocked(publishProjectVersionPts);

const versions: PublishableProjectVersion[] = [
  { model_version_id: "db-version-2", version: 2, created_at: "2026-02-02T10:00:00" },
  { model_version_id: "db-version-1", version: 1, created_at: "2026-02-01T10:00:00" },
];

const publication = (publishedVersion = 5): ProjectPtsPublication => ({
  project_id: "project-1",
  pts_uuid: "pts-uuid-1",
  pts_node_id: "pts-node-1",
  published_artifact_id: "artifact-1",
  published_version: publishedVersion,
  graph_hash: "graph-hash-1",
  set_active: true,
  published_at: "2026-02-03T10:00:00",
  source: { model_version_id: "db-version-1" },
});

const deferred = <T,>() => {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
};

const renderDialog = (
  overrides: Partial<{
    projectId: string;
    projectName: string;
    onClose: () => void;
    onPublished: (result: ProjectPtsPublication, sourceVersion: number) => void;
  }> = {},
) => {
  const onClose = overrides.onClose ?? vi.fn();
  const onPublished = overrides.onPublished ?? vi.fn();
  const view = render(
    <ProjectPtsPublishDialog
      projectId={overrides.projectId ?? "project-1"}
      projectName={overrides.projectName ?? "Project One"}
      uiLanguage="zh"
      onClose={onClose}
      onPublished={onPublished}
    />,
  );
  return { ...view, onClose, onPublished };
};

const selectVersion = async (label = "v1"): Promise<HTMLSelectElement> => {
  const select = (await screen.findByLabelText("已保存版本")) as HTMLSelectElement;
  const option = Array.from(select.options).find((item) => item.textContent?.includes(label));
  expect(option).toBeTruthy();
  fireEvent.change(select, { target: { value: option?.value } });
  return select;
};

beforeEach(() => {
  vi.resetAllMocks();
});

describe("ProjectPtsPublishDialog", () => {
  it("shows a loading state before the saved versions arrive", async () => {
    const pending = deferred<PublishableProjectVersion[]>();
    listMock.mockReturnValueOnce(pending.promise);

    renderDialog();

    expect(screen.getByRole("status").textContent).toContain("正在加载已保存版本");
    expect(
      (screen.getByRole("button", { name: "发布为 PTS" }) as HTMLButtonElement).disabled,
    ).toBe(true);

    pending.resolve(versions);
    expect(await screen.findByLabelText("已保存版本")).toBeTruthy();
  });

  it("explains the empty state and keeps publishing unavailable", async () => {
    listMock.mockResolvedValueOnce([]);
    renderDialog();

    expect(await screen.findByText(/暂无已保存版本/)).toBeTruthy();
    expect(
      (screen.getByRole("button", { name: "发布为 PTS" }) as HTMLButtonElement).disabled,
    ).toBe(true);
  });

  it("publishes the selected old version with its exact database id, not the numeric version", async () => {
    listMock.mockResolvedValueOnce(versions);
    publishMock.mockResolvedValueOnce(publication(5));
    const { onPublished } = renderDialog();

    await selectVersion("v1");
    fireEvent.click(screen.getByRole("button", { name: "发布为 PTS" }));

    await waitFor(() => expect(publishMock).toHaveBeenCalledTimes(1));
    expect(publishMock).toHaveBeenCalledWith("project-1", "db-version-1", expect.any(AbortSignal));

    const success = await screen.findByText(/已发布 PTS/);
    expect(success.textContent).toContain("来源版本 v1");
    expect(success.textContent).toContain("发布版本 v5");
    expect(success.textContent).not.toContain("db-version-1");
    expect(onPublished).toHaveBeenCalledWith(expect.objectContaining({ published_version: 5 }), 1);
  });

  it("sends only one publish request when the button is double-clicked", async () => {
    listMock.mockResolvedValueOnce(versions);
    const pending = deferred<ProjectPtsPublication>();
    publishMock.mockReturnValueOnce(pending.promise);
    renderDialog();

    await selectVersion("v2");
    const button = screen.getByRole("button", { name: "发布为 PTS" });
    fireEvent.click(button);
    fireEvent.click(button);

    expect(publishMock).toHaveBeenCalledTimes(1);
    expect(publishMock).toHaveBeenCalledWith("project-1", "db-version-2", expect.any(AbortSignal));

    pending.resolve(publication(6));
    expect(await screen.findByText(/已发布 PTS.*发布版本 v6/)).toBeTruthy();
  });

  it("keeps the selected version and allows a retry after a failed publish", async () => {
    listMock.mockResolvedValueOnce(versions);
    publishMock
      .mockRejectedValueOnce(new Error("版本检查失败"))
      .mockResolvedValueOnce(publication(7));
    renderDialog();

    const select = await selectVersion("v1");
    fireEvent.click(screen.getByRole("button", { name: "发布为 PTS" }));

    expect((await screen.findByRole("alert")).textContent).toContain("版本检查失败");
    expect(select.value).toBe("db-version-1");

    const retry = screen.getByRole("button", { name: "发布为 PTS" }) as HTMLButtonElement;
    expect(retry.disabled).toBe(false);
    fireEvent.click(retry);

    await waitFor(() => expect(publishMock).toHaveBeenCalledTimes(2));
    expect(publishMock.mock.calls[1][1]).toBe("db-version-1");
    expect(await screen.findByText(/已发布 PTS.*发布版本 v7/)).toBeTruthy();
  });

  it("ignores a stale version list when the project changes", async () => {
    const firstProject = deferred<PublishableProjectVersion[]>();
    const secondProject = deferred<PublishableProjectVersion[]>();
    listMock
      .mockReturnValueOnce(firstProject.promise)
      .mockReturnValueOnce(secondProject.promise);

    const { rerender } = renderDialog({ projectId: "project-a", projectName: "Project A" });
    rerender(
      <ProjectPtsPublishDialog
        projectId="project-b"
        projectName="Project B"
        uiLanguage="zh"
        onClose={vi.fn()}
      />,
    );

    const firstSignal = listMock.mock.calls[0][1] as AbortSignal;
    expect(firstSignal.aborted).toBe(true);

    secondProject.resolve([
      { model_version_id: "db-b-1", version: 1, created_at: "2026-02-02T10:00:00" },
    ]);
    expect(await screen.findByText(/v1/)).toBeTruthy();

    firstProject.resolve([
      { model_version_id: "db-a-9", version: 9, created_at: "2026-02-03T10:00:00" },
    ]);
    await waitFor(() => expect(screen.queryByText(/v9/)).toBeNull());
  });

  it("closes on Escape when idle", async () => {
    listMock.mockResolvedValueOnce(versions);
    const { onClose } = renderDialog();

    await selectVersion("v1");
    fireEvent.keyDown(window, { key: "Escape" });

    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it("closes on Escape but not while publishing", async () => {
    listMock.mockResolvedValueOnce(versions);
    const pending = deferred<ProjectPtsPublication>();
    publishMock.mockReturnValueOnce(pending.promise);
    const { onClose } = renderDialog();

    await selectVersion("v1");
    fireEvent.click(screen.getByRole("button", { name: "发布为 PTS" }));
    fireEvent.keyDown(window, { key: "Escape" });
    expect(onClose).not.toHaveBeenCalled();

    pending.resolve(publication(4));
    await screen.findByText(/已发布 PTS.*发布版本 v4/);
  });
});
