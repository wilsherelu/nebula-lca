import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import App from "./App";
import { useLcaGraphStore } from "./store/lcaGraphStore";

vi.mock("./components/GraphCanvas/GraphCanvas", () => ({ GraphCanvas: () => null }));

afterEach(() => {
  cleanup();
  localStorage.clear();
  window.history.replaceState({}, "", "/");
  vi.unstubAllGlobals();
});

it("keeps LCIA impacts on the selected product and its target quantity when earlier background columns are hidden", async () => {
  useLcaGraphStore.getState().setUiLanguage("en");
  window.history.replaceState({}, "", "/projects/energy");
  const graph = {
    functionalUnit: "2.5 kWh electricity",
    nodes: [{
      id: "generator", node_kind: "unit_process", process_uuid: "generator", name: "Generator",
      reference_product: "Electricity", reference_product_flow_uuid: "electricity", inputs: [],
      outputs: [{
        id: "out-electricity", flowUuid: "electricity", name: "Electricity", direction: "output",
        type: "technosphere", amount: 1, unit: "kWh", unitGroup: "Energy", isProduct: true,
      }],
    }],
    exchanges: [],
    metadata: { project_preferences: { target_product: {
      process_uuid: "generator", flow_uuid: "electricity", quantity_mode: "custom", quantity: 2.5,
    } } },
  };
  const project = { project_id: "energy", name: "Electricity model", version: 1, graph };
  const result = {
    run_id: "energy-run", status: "completed", summary: {},
    lci_result: {
      indicator_index: [
        { method: "EF v3.1", indicator: "Climate change", indicator_unit: "kg CO2-eq" },
        { method: "EF v3.1", indicator: "Acidification", indicator_unit: "mol H+-eq" },
      ],
      product_result_index: [
        { product_key: "upstream::fuel", process_uuid: "upstream", product_name: "Upstream fuel", unit: "kg" },
        {
          product_key: "generator::out-electricity", process_uuid: "generator", product_port_id: "out-electricity",
          product_flow_uuid: "electricity", product_name: "Electricity", process_name: "Generator",
        },
      ],
      product_unit_map: { "generator::out-electricity": {
        current_unit: "kWh", current_unit_group: "Energy", flow_default_unit: "MJ", flow_default_unit_group: "Energy",
        result_factor_to_flow_default_unit: 1 / 3.6,
      } },
      product_values: [[99, 4.16], [8]],
    },
  };
  vi.stubGlobal("fetch", vi.fn(async (input: string) => {
    const path = new URL(input, window.location.origin).pathname;
    if (path.endsWith("/projects")) return Response.json([project]);
    if (path.endsWith("/energy/latest")) return Response.json(project);
    if (path.endsWith("/energy/versions")) return Response.json({ ...project, version: 2 });
    if (path.endsWith("/reference/lcia-methods")) return Response.json({ methods: ["EF v3.1"] });
    if (path.endsWith("/reference/units")) return Response.json([]);
    if (path.endsWith("/model/run")) return Response.json(result);
    return new Response(null, { status: 404 });
  }));

  render(<App />);
  fireEvent.click(await screen.findByRole("button", { name: "Compute" }));
  await screen.findByText("Run Parameters");
  fireEvent.click(screen.getAllByRole("button", { name: "Compute" })[1]);
  await screen.findByRole("button", { name: "Inventory unit" });

  const summary = screen.getByRole("button", { name: /Target Product \/ Target Quantity/ });
  await screen.findByRole("button", { name: /Generator.*product/, expanded: true });
  const productRow = await screen.findByRole("row", { name: /Electricity.*View.*Details/ });
  expect(screen.queryByText("Upstream fuel")).toBeNull();
  expect(summary.textContent).toContain("1.040e+1 kg CO2-eq / 2.5 kWh");
  expect(within(productRow).getByText("4.160e+0")).toBeDefined();
  expect(screen.getByRole("row", { name: /Climate change/ }).textContent).toContain("kg CO2-eq / 2.5 kWh");
  expect(within(screen.getByRole("row", { name: /Acidification/ })).getByText("—")).toBeDefined();

  fireEvent.click(screen.getByRole("button", { name: "Default unit group unit" }));
  await waitFor(() => expect(within(productRow).getByText("1.156e+0")).toBeDefined());
  expect(summary.textContent).toContain("1.040e+1 kg CO2-eq / 2.5 kWh");
  expect(screen.getByRole("row", { name: /Climate change/ }).textContent).toContain("kg CO2-eq / 2.5 kWh1.040e+1");

  fireEvent.click(within(productRow).getByRole("button", { name: "View" }));
  expect(screen.getByRole("row", { name: /Climate change/ }).textContent).toContain("kg CO2-eq / MJ1.156e+0");
});

it.each([
  [{ quantity_mode: "custom", quantity: 3000, unit: "g" }, "1.331e+1 kg CO2-eq / 3000 g"],
  [{ quantity_mode: "functional_unit", quantity: 1 }, "1.331e+1 kg CO2-eq / 3000 g"],
  [{ quantity_mode: "custom", quantity: 3000, unit: "unknown-unit" }, "Cannot convert target unit unknown-unit"],
])("keeps the target quantity and unit separate from product intensity (%j)", async (target, expected) => {
  useLcaGraphStore.getState().setUiLanguage("en");
  window.history.replaceState({}, "", "/projects/mass-result");
  const graph = {
    functionalUnit: "3000 g intermediate",
    nodes: [{
      id: "generator", node_kind: "unit_process", process_uuid: "generator", name: "Generator",
      reference_product: "Intermediate", reference_product_flow_uuid: "intermediate", inputs: [],
      outputs: [{ id: "out", flowUuid: "intermediate", name: "Intermediate", direction: "output",
        type: "technosphere", amount: 2, unit: "kg", unitGroup: "Units of mass", isProduct: true }],
    }],
    exchanges: [],
    metadata: { project_preferences: { target_product: {
      process_uuid: "generator", flow_uuid: "intermediate", ...target,
    } } },
  };
  const project = { project_id: "mass-result", name: "Mass result", version: 2, graph };
  const result = {
    run_id: "mass-run", status: "completed", summary: {},
    lci_result: {
      indicator_index: [{ method: "EF v3.1", indicator: "Climate change", indicator_unit: "kg CO2-eq" }],
      product_result_index: [
        { product_key: "upstream::fuel", process_uuid: "upstream", product_name: "Fuel", unit: "kg" },
        { product_key: "generator::out", process_uuid: "generator", product_port_id: "out",
          product_flow_uuid: "intermediate", product_name: "Intermediate", process_name: "Generator" },
      ],
      product_unit_map: { "generator::out": { current_unit: "kg", current_unit_group: "Units of mass",
        flow_default_unit: "kg", flow_default_unit_group: "Units of mass", result_factor_to_flow_default_unit: 1 } },
      product_values: [[999, 4.4375]],
    },
  };
  let sentGraph: typeof graph | undefined;
  vi.stubGlobal("fetch", vi.fn(async (input: string, options?: RequestInit) => {
    const path = new URL(input, window.location.origin).pathname;
    if (path.endsWith("/projects")) return Response.json([project]);
    if (path.endsWith("/mass-result/latest")) return Response.json(project);
    if (path.endsWith("/mass-result/versions")) return Response.json({ ...project, version: 3 });
    if (path.endsWith("/reference/lcia-methods")) return Response.json({ methods: ["EF v3.1"] });
    if (path.endsWith("/reference/units")) return Response.json([
      { unit_group: "Units of mass", unit_name: "kg", factor_to_reference: 1, is_reference: true },
      { unit_group: "Units of mass", unit_name: "g", factor_to_reference: 0.001 },
    ]);
    if (path.endsWith("/model/run")) {
      sentGraph = JSON.parse(String(options?.body)).graph;
      return Response.json(result);
    }
    return new Response(null, { status: 404 });
  }));

  render(<App />);
  fireEvent.click(await screen.findByRole("button", { name: "Compute" }));
  await screen.findByText("Run Parameters");
  fireEvent.click(screen.getAllByRole("button", { name: "Compute" })[1]);
  const summary = await screen.findByRole("button", { name: /Target Product \/ Target Quantity/ });
  expect(summary.textContent).toContain(expected);
  expect(sentGraph?.metadata.project_preferences.target_product).toMatchObject(target);
  expect(screen.queryByText(/1\.331e\+4/)).toBeNull();
  const productRow = await screen.findByRole("row", { name: /Intermediate.*View.*Details/ });
  expect(within(productRow).getByText("4.438e+0")).toBeDefined();
  const climateRow = screen.getByRole("row", { name: /Climate change/ });
  if ("unit" in target && target.unit === "unknown-unit") {
    expect(within(climateRow).getByText("—")).toBeDefined();
  } else {
    expect(climateRow.textContent).toContain("kg CO2-eq / 3000 g");
  }
  fireEvent.click(within(productRow).getByRole("button", { name: "View" }));
  expect(screen.getByRole("row", { name: /Climate change/ }).textContent).toContain("kg CO2-eq / kg4.438e+0");
});
