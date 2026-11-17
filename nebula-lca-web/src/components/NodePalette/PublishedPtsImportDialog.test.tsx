import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type {
  PublishedPtsCatalogItem,
  PublishedPtsCatalogPage,
  PublishedPtsShell,
} from "../../services/publishedPtsCatalog";
import { useLcaGraphStore } from "../../store/lcaGraphStore";
import { PublishedPtsImportDialog } from "./PublishedPtsImportDialog";

vi.mock("../../services/publishedPtsCatalog", () => ({
  listPublishedPts: vi.fn(),
  getPublishedPtsShell: vi.fn(),
}));

import {
  getPublishedPtsShell,
  listPublishedPts,
} from "../../services/publishedPtsCatalog";

const listMock = vi.mocked(listPublishedPts);
const shellMock = vi.mocked(getPublishedPtsShell);

const item = (publishedVersion: number, sourceVersion: number, artifactId: string): PublishedPtsCatalogItem => ({
  artifact_id: artifactId,
  pts_uuid: `pts-${publishedVersion}`,
  name: "Steel module",
  published_version: publishedVersion,
  source_project_id: "project-source",
  source_project_name: "Source Project",
  source_model_version_id: `version-${sourceVersion}`,
  source_version: sourceVersion,
  product_count: 2,
  products: [
    {
      name: "Steel plate",
      flow_uuid: "flow-shared",
      unit: "kg",
      source_node_id: "node-a",
      source_port_id: "port-a",
    },
    {
      name: "Steel scrap",
      flow_uuid: "flow-scrap",
      unit: "kg",
      source_node_id: "node-b",
      source_port_id: "port-b",
    },
  ],
});

const itemV5 = item(5, 3, "artifact-5");
const itemV6 = item(6, 4, "artifact-6");

const page = (items: PublishedPtsCatalogItem[]): PublishedPtsCatalogPage => ({
  items,
  total: items.length,
  page: 1,
  page_size: 12,
});

const shellFor = (artifactId: string, publishedVersion: number): PublishedPtsShell => ({
  artifact_id: artifactId,
  pts_uuid: `pts-${publishedVersion}`,
  published_version: publishedVersion,
  source: {
    project_id: "project-source",
    project_name: "Source Project",
    model_version_id: `version-${publishedVersion - 2}`,
    source_version: publishedVersion - 2,
  },
  shell_node: {
    node_kind: "pts_module",
    mode: "normalized",
    name: "Steel module",
    location: "GLO",
    reference_product: "Steel plate",
    pts_published_artifact_id: artifactId,
    pts_published_version: publishedVersion,
    inputs: [],
    outputs: [
      {
        id: "port-a",
        flowUuid: "flow-shared",
        name: "Steel plate",
        unit: "kg",
        amount: 1,
        type: "technosphere",
        direction: "output",
        isProduct: true,
        showOnNode: true,
      },
      {
        id: "port-b",
        flowUuid: "flow-shared",
        name: "Steel scrap",
        unit: "kg",
        amount: 1,
        type: "technosphere",
        direction: "output",
        isProduct: true,
        showOnNode: true,
      },
    ],
  },
});

const deferred = <T,>() => {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((res) => {
    resolve = res;
  });
  return { promise, resolve };
};

const renderDialog = (
  overrides: Partial<{ open: boolean; projectId: string; onClose: () => void; onAdded: (id: string) => void }> = {},
) => {
  const onClose = overrides.onClose ?? vi.fn();
  const onAdded = overrides.onAdded ?? vi.fn();
  const view = render(
    <PublishedPtsImportDialog
      open={overrides.open ?? true}
      projectId={overrides.projectId ?? "project-target"}
      onClose={onClose}
      onAdded={onAdded}
    />,
  );
  return { ...view, onClose, onAdded };
};

const selectedNodes = () => useLcaGraphStore.getState().nodes;

beforeEach(() => {
  vi.resetAllMocks();
  window.localStorage.clear();
  window.localStorage.setItem("nebula:current_project_id", "project-target");
  useLcaGraphStore.setState({ uiLanguage: "zh" });
  useLcaGraphStore.getState().importGraph({
    functionalUnit: "1 kg product",
    nodes: [],
    exchanges: [],
    metadata: {},
  });
});

describe("PublishedPtsImportDialog", () => {
  it("lists each saved version, keeps raw identity hidden until expanded, and adds only the selected publication", async () => {
    const pending = deferred<PublishedPtsCatalogPage>();
    listMock.mockReturnValueOnce(pending.promise);
    shellMock.mockResolvedValueOnce(shellFor("artifact-5", 5));
    const { onClose } = renderDialog();

    expect(screen.getByRole("status").textContent).toContain("正在加载已发布 PTS");
    expect(
      (screen.getByRole("button", { name: "加入当前项目" }) as HTMLButtonElement).disabled,
    ).toBe(true);

    pending.resolve(page([itemV5, itemV6]));

    expect(await screen.findAllByText("Steel module")).toHaveLength(2);
    expect(screen.getByText(/保存版本 v3/)).toBeTruthy();
    expect(screen.getByText(/保存版本 v4/)).toBeTruthy();
    expect(screen.getAllByText(/发布版本 v5/).length).toBeGreaterThan(0);
    expect(screen.getAllByText(/发布版本 v6/).length).toBeGreaterThan(0);
    expect(screen.queryByText("artifact-5")).toBeNull();

    fireEvent.click(screen.getAllByRole("button", { name: "来源与标识详情" })[0]);
    expect(screen.getByText("artifact-5")).toBeTruthy();
    expect(screen.getByText("pts-5")).toBeTruthy();

    fireEvent.click(
      screen.getByRole("radio", { name: /Steel module.*Source Project.*保存版本 v3.*发布版本 v5/ }),
    );
    fireEvent.click(screen.getByRole("button", { name: "加入当前项目" }));

    await waitFor(() => expect(shellMock).toHaveBeenCalledTimes(1));
    expect(shellMock.mock.calls[0][0]).toBe("artifact-5");
    await waitFor(() => expect(onClose).toHaveBeenCalledTimes(1));

    const node = selectedNodes().find(
      (candidate) => candidate.data.ptsPublishedArtifactId === "artifact-5",
    );
    expect(node).toBeTruthy();
    expect(node?.data.ptsPublishedVersion).toBe(5);
    expect(node?.data.ptsUuid).toBe("pts-5");
    expect(node?.data.outputs.filter((port) => port.flowUuid === "flow-shared")).toHaveLength(2);
  });

  it("explains the empty state and keeps adding unavailable", async () => {
    listMock.mockResolvedValueOnce(page([]));
    renderDialog();

    expect(await screen.findByText(/暂无已发布的 PTS/)).toBeTruthy();
    expect(
      (screen.getByRole("button", { name: "加入当前项目" }) as HTMLButtonElement).disabled,
    ).toBe(true);
  });

  it("distinguishes an empty search result and sends the trimmed query", async () => {
    listMock.mockResolvedValueOnce(page([itemV5])).mockResolvedValueOnce(page([]));
    renderDialog();

    await screen.findByText("Steel module");
    fireEvent.change(screen.getByPlaceholderText(/按名称、来源项目或产品检索/), {
      target: { value: " missing " },
    });
    fireEvent.click(screen.getByRole("button", { name: "检索" }));

    expect(await screen.findByText(/没有匹配的已发布 PTS/)).toBeTruthy();
    expect(listMock.mock.calls[1][0]).toEqual({ search: "missing", page: 1, pageSize: 12 });
  });

  it("shows a readable load error and lets the user retry", async () => {
    listMock
      .mockRejectedValueOnce(new Error("Catalog unavailable"))
      .mockResolvedValueOnce(page([itemV5]));
    renderDialog();

    expect((await screen.findByRole("alert")).textContent).toContain("Catalog unavailable");
    fireEvent.click(screen.getByRole("button", { name: "重试加载" }));

    expect(await screen.findByText("Steel module")).toBeTruthy();
    expect(listMock).toHaveBeenCalledTimes(2);
  });

  it("sends only one shell request when the add button is double-clicked", async () => {
    listMock.mockResolvedValueOnce(page([itemV5]));
    const pendingShell = deferred<PublishedPtsShell>();
    shellMock.mockReturnValueOnce(pendingShell.promise);
    const { onClose } = renderDialog();

    await screen.findByText("Steel module");
    fireEvent.click(
      screen.getByRole("radio", { name: /Steel module.*Source Project.*保存版本 v3.*发布版本 v5/ }),
    );
    const addButton = screen.getByRole("button", { name: "加入当前项目" });
    fireEvent.click(addButton);
    fireEvent.click(addButton);

    expect(shellMock).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("button", { name: "正在加入..." })).toBeTruthy();

    pendingShell.resolve(shellFor("artifact-5", 5));
    await waitFor(() => expect(onClose).toHaveBeenCalledTimes(1));
    expect(
      selectedNodes().filter((node) => node.data.ptsPublishedArtifactId === "artifact-5"),
    ).toHaveLength(1);
  });

  it("does not apply a stale catalog response after the dialog is closed", async () => {
    const pending = deferred<PublishedPtsCatalogPage>();
    listMock.mockReturnValueOnce(pending.promise);
    const { rerender, onClose } = renderDialog();

    fireEvent.click(screen.getByRole("button", { name: "关闭" }));
    expect(onClose).toHaveBeenCalledTimes(1);
    rerender(
      <PublishedPtsImportDialog
        open={false}
        projectId="project-target"
        onClose={onClose}
      />,
    );
    const signal = listMock.mock.calls[0][1] as AbortSignal;
    expect(signal.aborted).toBe(true);

    listMock.mockResolvedValueOnce(page([]));
    pending.resolve(page([{ ...itemV5, name: "Stale module" }]));
    rerender(
      <PublishedPtsImportDialog
        open
        projectId="project-target"
        onClose={onClose}
      />,
    );

    expect(await screen.findByText(/暂无已发布的 PTS/)).toBeTruthy();
    expect(screen.queryByText("Stale module")).toBeNull();
  });

  it("rejects adding when the target project changed while the dialog was open", async () => {
    listMock.mockResolvedValueOnce(page([itemV5]));
    renderDialog();

    await screen.findByText("Steel module");
    window.localStorage.setItem("nebula:current_project_id", "project-other");
    fireEvent.click(
      screen.getByRole("radio", { name: /Steel module.*Source Project.*保存版本 v3.*发布版本 v5/ }),
    );
    fireEvent.click(screen.getByRole("button", { name: "加入当前项目" }));

    expect((await screen.findByRole("alert")).textContent).toContain("当前项目已切换");
    expect(shellMock).not.toHaveBeenCalled();
    expect(selectedNodes()).toHaveLength(0);
  });

  it("closes on Escape when idle", async () => {
    listMock.mockResolvedValueOnce(page([itemV5]));
    const { onClose } = renderDialog();

    await screen.findByText("Steel module");
    fireEvent.keyDown(window, { key: "Escape" });

    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it("does not close on Escape while adding", async () => {
    listMock.mockResolvedValueOnce(page([itemV5]));
    const pendingShell = deferred<PublishedPtsShell>();
    shellMock.mockReturnValueOnce(pendingShell.promise);
    const { onClose } = renderDialog();

    await screen.findByText("Steel module");
    fireEvent.click(
      screen.getByRole("radio", { name: /Steel module.*Source Project.*保存版本 v3.*发布版本 v5/ }),
    );
    fireEvent.click(screen.getByRole("button", { name: "加入当前项目" }));
    fireEvent.keyDown(window, { key: "Escape" });
    expect(onClose).not.toHaveBeenCalled();

    pendingShell.resolve(shellFor("artifact-5", 5));
    await waitFor(() => expect(onClose).toHaveBeenCalledTimes(1));
  });
});
