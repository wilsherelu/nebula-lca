import { afterEach, describe, expect, it, vi } from "vitest";
import {
  listPublishableProjectVersions,
  publishProjectVersionPts,
} from "./projectPtsPublication";

const jsonResponse = (payload: unknown, status = 200): Response =>
  new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("listPublishableProjectVersions", () => {
  it("requests encoded project versions and keeps only rows with an exact database id", async () => {
    const fetchMock = vi.fn(async () =>
      jsonResponse([
        {
          project_id: "project 1",
          model_version_id: "db-version-22",
          version: 2,
          created_at: "2026-02-02T10:00:00",
        },
        {
          project_id: "project 1",
          version: 1,
          created_at: "2026-02-01T10:00:00",
        },
      ]),
    );
    vi.stubGlobal("fetch", fetchMock);
    const controller = new AbortController();

    const versions = await listPublishableProjectVersions("project 1", controller.signal);

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("/api/projects/project%201/versions");
    expect(init.method).toBe("GET");
    expect(init.signal).toBe(controller.signal);
    expect(versions).toEqual([
      {
        model_version_id: "db-version-22",
        version: 2,
        created_at: "2026-02-02T10:00:00",
      },
    ]);
  });

  it("reports the server detail message without dumping raw JSON", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        jsonResponse({ detail: { code: "INTERNAL", message: "Version catalog unavailable" } }, 500),
      ),
    );

    await expect(listPublishableProjectVersions("project-1")).rejects.toThrow(
      "Version catalog unavailable",
    );
  });
});

describe("publishProjectVersionPts", () => {
  it("posts only set_active to the exact encoded version id", async () => {
    const fetchMock = vi.fn(async () =>
      jsonResponse({
        project_id: "project/1",
        pts_uuid: "pts-uuid-1",
        pts_node_id: "pts-node-1",
        published_artifact_id: "artifact-1",
        published_version: 4,
        graph_hash: "graph-hash",
        set_active: true,
        published_at: "2026-02-03T10:00:00",
        source: { model_version_id: "version/7" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);
    const controller = new AbortController();

    const result = await publishProjectVersionPts("project/1", "version/7", controller.signal);

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("/api/projects/project%2F1/versions/version%2F7/publish-pts");
    expect(url).not.toContain("/api/api");
    expect(init.method).toBe("POST");
    expect(init.signal).toBe(controller.signal);
    expect(JSON.parse(String(init.body))).toEqual({ set_active: true });
    expect(result.published_version).toBe(4);
    expect(result.source).toEqual({ model_version_id: "version/7" });
  });

  it("surfaces publish HTTP failures with the server message", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        jsonResponse({ detail: { code: "PROJECT_PTS_NO_PRODUCTS", message: "No publishable products" } }, 422),
      ),
    );

    await expect(publishProjectVersionPts("project-1", "version-1")).rejects.toThrow(
      "No publishable products",
    );
  });

  it("rejects a publication response without a readable published version", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => jsonResponse({ project_id: "project-1", pts_uuid: "pts-uuid-1" })),
    );

    await expect(publishProjectVersionPts("project-1", "version-1")).rejects.toThrow(
      "readable published version",
    );
  });
});
