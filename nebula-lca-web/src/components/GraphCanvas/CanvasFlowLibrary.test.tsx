import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useLcaGraphStore } from "../../store/lcaGraphStore";
import { CanvasFlowLibrary } from "./CanvasFlowLibrary";

const flow = {
  flow_id: "ebb4ac8f-cc31-4e8c-969f-f4a7b745b67b",
  flow_name: "废蒸汽",
  flow_name_en: "Waste steam",
  type: "waste_flow",
  unit: "MJ",
  unit_group: "Units of energy",
  source: "Tiangong",
  source_namespace: "tiangong_open_data",
  source_version: "01.02.003",
  tidas_flow_property_uuid: "energy-property",
  flow_property_version: "01.00.000",
  unit_group_uuid: "energy-units",
  unit_group_version: "03.00.003",
};

const expectedPort = {
  flowUuid: flow.flow_id,
  name: "废蒸汽",
  flowNameEn: "Waste steam",
  unit: "MJ",
  unitGroup: "Units of energy",
  sourceSystem: "Tiangong",
  flowSourceNamespace: "tiangong_open_data",
  flowVersion: "01.02.003",
  flowPropertyUuid: "energy-property",
  flowPropertyVersion: "01.00.000",
  unitGroupUuid: "energy-units",
  unitGroupVersion: "03.00.003",
  metadata: { flow_subtype: "waste_flow" },
  amount: 0,
  isProduct: false,
  direction: "input",
  type: "technosphere",
  showOnNode: true,
};

const fetchMock = vi.fn<typeof fetch>();

function response(items: Array<Partial<typeof flow>>, total = items.length) {
  return new Response(JSON.stringify({ items, total, page_size: 20 }), {
    headers: { "Content-Type": "application/json" },
  });
}

function searchRequest(call: number) {
  return new URL(String(fetchMock.mock.calls[call][0]), "http://localhost");
}

describe("CanvasFlowLibrary", () => {
  beforeEach(() => {
    useLcaGraphStore.setState({ uiLanguage: "zh" });
    fetchMock.mockReset();
    vi.stubGlobal("fetch", fetchMock);
  });

  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
  });

  it("searches intermediate flows by name and UUID and resets the page for a new search", async () => {
    useLcaGraphStore.setState({ uiLanguage: "en" });
    fetchMock
      .mockResolvedValueOnce(response([]))
      .mockResolvedValueOnce(response([flow], 21))
      .mockResolvedValueOnce(response([{ ...flow, flow_name_en: "More steam" }], 21))
      .mockResolvedValueOnce(response([]));
    render(<CanvasFlowLibrary onClose={vi.fn()} onInsert={vi.fn()} />);

    expect(await screen.findByText("No matching intermediate flows.")).toBeTruthy();
    const search = screen.getByRole("searchbox", { name: "Search by name or UUID" });
    fireEvent.change(search, { target: { value: "  Waste steam  " } });
    fireEvent.click(screen.getByRole("button", { name: "Search" }));
    expect(await screen.findByRole("button", { name: /Waste steam/ })).toBeTruthy();
    const nameRequest = searchRequest(1);
    expect(nameRequest.pathname).toMatch(/\/api\/flows$/);
    expect(Object.fromEntries(nameRequest.searchParams)).toEqual({
      type: "intermediate_flow",
      page: "1",
      page_size: "20",
      search: "Waste steam",
    });

    fireEvent.click(screen.getByRole("button", { name: "Next" }));
    expect(await screen.findByRole("button", { name: /More steam/ })).toBeTruthy();
    expect(searchRequest(2).searchParams.get("page")).toBe("2");
    expect((screen.getByRole("button", { name: "Next" }) as HTMLButtonElement).disabled).toBe(true);
    fireEvent.change(search, { target: { value: flow.flow_id } });
    fireEvent.click(screen.getByRole("button", { name: "Search" }));
    expect(await screen.findByText("No matching intermediate flows.")).toBeTruthy();
    expect(searchRequest(3).searchParams.get("search")).toBe(flow.flow_id);
    expect(searchRequest(3).searchParams.get("page")).toBe("1");
  });

  it("inserts and drags the same flow semantics with a fresh zero-quantity input port", async () => {
    fetchMock.mockResolvedValueOnce(response([flow]));
    const onInsert = vi.fn();
    const onClose = vi.fn();
    render(<CanvasFlowLibrary onClose={onClose} onInsert={onInsert} />);

    const option = await screen.findByRole("button", { name: /废蒸汽/ });
    fireEvent.click(option);
    expect(onInsert).toHaveBeenCalledTimes(1);
    const clicked = onInsert.mock.calls[0][0];
    expect(clicked).toMatchObject({ ...expectedPort, id: expect.stringMatching(/^input_/) });
    const dataTransfer = { setData: vi.fn(), effectAllowed: "" };
    fireEvent.dragStart(option, { dataTransfer });
    const [mime, payload] = dataTransfer.setData.mock.calls[0];
    expect(mime).toBe("application/lca-intermediate-flow");
    expect(dataTransfer.effectAllowed).toBe("copy");
    const dragged = JSON.parse(payload);
    expect(dragged).toMatchObject(expectedPort);
    expect(dragged.id).not.toBe(clicked.id);
    expect(onInsert).toHaveBeenCalledTimes(1);

    fireEvent.click(screen.getByRole("button", { name: "关闭流库" }));
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it("keeps an old request from overwriting current results and supports retry after an error", async () => {
    let finishOldRequest!: (reply: Response) => void;
    fetchMock.mockReturnValueOnce(new Promise((resolve) => { finishOldRequest = resolve; }));
    fetchMock.mockResolvedValueOnce(new Response(null, { status: 503 }));
    fetchMock.mockResolvedValueOnce(response([flow]));
    render(<CanvasFlowLibrary onClose={vi.fn()} onInsert={vi.fn()} />);

    expect(screen.getByRole("status").textContent).toBe("正在加载中间流…");
    const search = screen.getByRole("searchbox");
    fireEvent.change(search, { target: { value: "废蒸汽" } });
    fireEvent.click(screen.getByRole("button", { name: "搜索" }));
    expect(await screen.findByRole("alert")).toBeTruthy();
    expect(fetchMock.mock.calls[0][1]?.signal?.aborted).toBe(true);

    fireEvent.click(screen.getByRole("button", { name: "重试" }));
    expect(await screen.findByRole("button", { name: /废蒸汽/ })).toBeTruthy();
    expect(searchRequest(2).searchParams.get("search")).toBe("废蒸汽");
    await act(async () => finishOldRequest(response([{ ...flow, flow_name: "旧结果" }])));
    expect(screen.queryByText("旧结果")).toBeNull();
    expect(screen.getByRole("button", { name: /废蒸汽/ })).toBeTruthy();
  });
});
