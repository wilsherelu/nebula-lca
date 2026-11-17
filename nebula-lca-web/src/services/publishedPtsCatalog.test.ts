import { afterEach, describe, expect, it, vi } from "vitest";
import { getPublishedPtsShell, listPublishedPts } from "./publishedPtsCatalog";

const jsonResponse = (payload: unknown, status = 200): Response =>
  new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });

afterEach(() => {
  vi.unstubAllGlobals();
});

const catalogPayload = {
  items: [
    {
      artifact_id: "artifact-2",
      pts_uuid: "pts-2",
      name: "Steel module",
      published_version: 5,
      source_project_id: "project-a",
      source_project_name: "Project A",
      source_model_version_id: "version-3",
      source_version: 3,
      product_count: 2,
      products: [
        {
          name: "Steel",
          flow_uuid: "flow-steel",
          unit: "kg",
          source_node_id: "node-1",
          source_port_id: "port-1",
        },
        {
          name: "Slag",
          flow_uuid: "flow-slag",
          unit: "kg",
          source_node_id: "node-2",
          source_port_id: "port-2",
        },
      ],
    },
    {
      artifact_id: "bad-row",
    },
  ],
  total: 9,
  page: 2,
  page_size: 12,
};

describe("listPublishedPts", () => {
  it("requests paginated catalog rows and keeps only readable publication identities", async () => {
    const fetchMock = vi.fn(async () => jsonResponse(catalogPayload));
    vi.stubGlobal("fetch", fetchMock);
    const controller = new AbortController();

    const result = await listPublishedPts(
      { search: " steel module ", page: 2, pageSize: 50 },
      controller.signal,
    );

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("/api/published-pts?page=2&page_size=50&search=steel+module");
    expect(url).not.toContain("/api/api");
    expect(init.method).toBe("GET");
    expect(init.signal).toBe(controller.signal);
    expect(result.total).toBe(9);
    expect(result.page).toBe(2);
    expect(result.items).toHaveLength(1);
    expect(result.items[0]).toMatchObject({
      artifact_id: "artifact-2",
      pts_uuid: "pts-2",
      published_version: 5,
      source_project_name: "Project A",
      source_version: 3,
      product_count: 2,
    });
    expect(result.items[0].products.map((product) => product.flow_uuid)).toEqual([
      "flow-steel",
      "flow-slag",
    ]);
  });

  it("falls back to safe pagination defaults and omits an empty search", async () => {
    const fetchMock = vi.fn(async () =>
      jsonResponse({ items: [], total: 0, page: 1, page_size: 12 }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await listPublishedPts({ search: "   ", page: 0, pageSize: 999 });

    const [url] = fetchMock.mock.calls[0] as unknown as [string];
    expect(url).toBe("/api/published-pts?page=1&page_size=12");
  });

  it("surfaces the readable server detail instead of raw JSON", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        jsonResponse({ detail: { code: "CATALOG_DOWN", message: "Catalog unavailable" } }, 503),
      ),
    );

    await expect(listPublishedPts()).rejects.toThrow("Catalog unavailable");
  });

  it("rejects a catalog response without an items array", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => jsonResponse({ total: 0 })));

    await expect(listPublishedPts()).rejects.toThrow("not readable");
  });
});

describe("getPublishedPtsShell", () => {
  it("requests the exact encoded artifact id and returns its frozen identity", async () => {
    const fetchMock = vi.fn(async () =>
      jsonResponse({
        artifact_id: "artifact/2",
        pts_uuid: "pts-2",
        published_version: 5,
        source: {
          project_id: "project-a",
          project_name: "Project A",
          model_version_id: "version-3",
          source_version: 3,
        },
        shell_node: {
          node_kind: "pts_module",
          pts_uuid: "pts-2",
          pts_published_version: 5,
          pts_published_artifact_id: "artifact/2",
          inputs: [],
          outputs: [{ id: "port-1", flowUuid: "flow-steel" }],
        },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);
    const controller = new AbortController();

    const result = await getPublishedPtsShell("artifact/2", controller.signal);

    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("/api/published-pts/artifact%2F2/shell");
    expect(init.method).toBe("GET");
    expect(init.signal).toBe(controller.signal);
    expect(result.artifact_id).toBe("artifact/2");
    expect(result.published_version).toBe(5);
    expect(result.source.source_version).toBe(3);
    expect(result.shell_node.pts_published_artifact_id).toBe("artifact/2");
  });

  it("requires an artifact id and reports a missing publication as an HTTP error", async () => {
    await expect(getPublishedPtsShell("   ")).rejects.toThrow("artifact id is required");

    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        jsonResponse(
          { detail: { code: "PUBLISHED_PTS_ARTIFACT_NOT_FOUND", message: "Artifact not found" } },
          404,
        ),
      ),
    );

    await expect(getPublishedPtsShell("missing")).rejects.toThrow("Artifact not found");
  });

  it("rejects a shell response without a published version", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        jsonResponse({
          artifact_id: "artifact-1",
          pts_uuid: "pts-1",
          shell_node: { node_kind: "pts_module" },
        }),
      ),
    );

    await expect(getPublishedPtsShell("artifact-1")).rejects.toThrow("not readable");
  });
});
