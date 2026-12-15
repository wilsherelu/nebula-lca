import json
from importlib import import_module
from urllib.request import ProxyHandler, Request, build_opener

import numpy as np
import pytest

from app.solver_adapter import _ensure_embedded_solver_core
from project_case_runner import _indicator_index_by_category
from test_dual_waste_routes import dense, run_version, save_graph
from test_waste_unit_conversion import solver_url, treatment_graph, workspace


PROCESS_ORDER = ["proc-a", "proc-0-recovery", "proc-c"]


def reuse_with_waste():
    graph = treatment_graph("kg", 0.3, "g", 1000)
    graph["functionalUnit"] = "3000 g intermediate"
    graph["metadata"]["project_preferences"] = {
        "target_product": {
            "node_id": "node-a", "process_uuid": "proc-a", "port_id": "out-intermediate",
            "flow_uuid": "flow-intermediate", "quantity": 3000, "unit": "g",
        },
    }
    generator, treatment = graph["nodes"]
    product = generator["outputs"][0]
    product["amount"] = 2
    generator["emissions"][0]["amount"] = 4
    treatment.update(id="node-c", process_uuid="proc-c")
    treatment["emissions"][0]["amount"] = 9
    waste_route, = graph["exchanges"]
    waste_route.update(id="waste-treatment", toNode="node-c", consumerAmount=300)

    recovered = {**product, "id": "out-recovery", "flowUuid": "flow-final", "name": "Recovered material", "amount": 1}
    generator["inputs"] = [{**recovered, "id": "in-recovery", "direction": "input", "unit": "g", "amount": 400, "isProduct": False}]
    graph["nodes"].append({
        **generator, "id": "node-b", "process_uuid": "proc-0-recovery", "name": "Recovery",
        "reference_product": "Recovered material", "reference_product_flow_uuid": "flow-final", "reference_product_direction": "output",
        "outputs": [recovered],
        "inputs": [{**product, "id": "in-intermediate", "direction": "input", "unit": "g", "amount": 500, "isProduct": False}],
        "emissions": [{**generator["emissions"][0], "id": "em-recovery", "amount": 0.5}],
    })
    graph["exchanges"].extend([
        {
            **waste_route, "id": "to-recovery", "toNode": "node-b",
            "sourceHandle": "out:out-intermediate", "targetHandle": "in:in-intermediate",
            "flowUuid": "flow-intermediate", "flowName": "intermediate",
            "providerAmount": 2, "consumerAmount": 500, "amount": 500,
        },
        {
            **waste_route, "id": "from-recovery", "fromNode": "node-b", "toNode": "node-a",
            "sourceHandle": "out:out-recovery", "targetHandle": "in:in-recovery",
            "flowUuid": "flow-final", "flowName": "Recovered material",
            "providerAmount": 1, "consumerAmount": 400, "amount": 400,
        },
    ])
    return graph


def matrix_receipt(solver_url, graph, run):
    snapshot = run["tiangong_like_input"]
    assert run["summary"]["missing_ef31_flow_count"] == 0
    assert run["summary"].get("unlinked_technosphere_input_count", 0) == 0
    request = Request(solver_url + "/v1/technosphere", data=json.dumps({"snapshot": snapshot}).encode("utf-8"),
                      headers={"Content-Type": "application/json"}, method="POST")
    with build_opener(ProxyHandler({})).open(request, timeout=5) as response:
        remote_a = json.load(response)
    _ensure_embedded_solver_core()
    matrix_builder = import_module("app.core.matrix_builder")
    matrices = matrix_builder.build_matrices_from_snapshot(snapshot)
    assert remote_a == matrices["A"]
    solver_order = remote_a["rows"]
    positions = [solver_order.index(process) for process in PROCESS_ORDER]
    a = dense(remote_a)[np.ix_(positions, positions)]
    b = dense(matrices["B"])[:, positions]

    target = graph["metadata"]["project_preferences"]["target_product"]
    assert target["unit"] == "g" and target["quantity"] == 3000
    target_node = next(node for node in graph["nodes"] if node["id"] == target["node_id"])
    reuse_input = next(port for port in target_node["inputs"] if port["id"] == "in-recovery")
    assert reuse_input["unit"] == "g"
    demand_kg = target["quantity"] * 0.001
    activity_unit = np.linalg.solve(a, [1, 0, 0])
    activity_target = np.linalg.solve(a, [demand_kg, 0, 0])
    # The synthetic climate factor is one for the only characterized flow.
    assert b.shape == (1, 3)
    contributions_unit = b[0] * activity_unit
    contributions_target = b[0] * activity_target

    lcia = run["lci_result"]
    climate_index = _indicator_index_by_category(lcia["indicator_index"], "climate change")
    product_index = next(i for i, row in enumerate(lcia["product_result_index"])
                         if row["process_uuid"] == target["process_uuid"] and row["product_port_id"] == target["port_id"])
    assert product_index > 0
    product = lcia["product_result_index"][product_index]
    assert product["product_flow_uuid"] == target["flow_uuid"]
    assert lcia["product_unit_map"][product["product_key"]]["flow_default_unit"] == "kg"
    assert snapshot["model"]["functional_unit"] == graph["functionalUnit"] == "3000 g intermediate"
    return {
        "functional_unit": graph["functionalUnit"], "target": target, "reuse_per_batch_g": reuse_input["amount"],
        "api_product_denominator_unit": "kg", "demand_kg": demand_kg,
        "api_product_column": product_index, "api_climate_kg_co2e_per_kg": lcia["product_values"][climate_index][product_index],
        "matrix_process_order": PROCESS_ORDER, "solver_process_order": solver_order,
        "activity_units": ["kg product", "kg recovered material", "g waste treated"],
        "characterization_factor": 1,
        "A_remote": a.tolist(), "B_snapshot": b.tolist(),
        "activity_for_1kg": activity_unit.tolist(), "activity_for_target": activity_target.tolist(),
        "contributions_for_1kg": contributions_unit.tolist(), "contributions_for_target": contributions_target.tolist(),
        "target_impact": float(contributions_target.sum()),
        "links": snapshot["links"], "reference_products": matrices["reference_products"],
    }


def test_partial_reuse_with_waste_treatment_reopens_each_version(workspace, solver_url, tmp_path):
    graph = reuse_with_waste()
    created = workspace.post("/api/projects", json={"name": "Partial reuse and waste treatment", "functional_unit": graph["functionalUnit"]})
    assert created.status_code == 200, created.text
    project_id = created.json()["project_id"]
    assert save_graph(workspace, project_id, graph) == 1
    edited, run = run_version(workspace, project_id, 1)
    assert run.status_code == 200, run.text
    generator = next(node for node in edited["nodes"] if node["id"] == "node-a")
    generator["inputs"][0]["amount"] = 800
    return_link = next(edge for edge in edited["exchanges"] if edge["id"] == "from-recovery")
    return_link.update(amount=800, consumerAmount=800)
    edited["exchanges"].reverse()
    assert save_graph(workspace, project_id, edited) == 2

    receipts = {}
    for version, fraction, expected_intensity, expected_total in [(2, 0.4, 4.4375, 13.3125), (1, 0.2, 23 / 6, 11.5)]:
        reloaded, response = run_version(workspace, project_id, version)
        (tmp_path / f"v{version}-reopened.json").write_text(json.dumps(reloaded, indent=2), encoding="utf-8")
        (tmp_path / f"v{version}-run.json").write_text(json.dumps(response.json(), indent=2), encoding="utf-8")
        assert response.status_code == 200, response.text
        receipt = matrix_receipt(solver_url, reloaded, response.json())
        receipts[str(version)] = receipt
        (tmp_path / "matrices.json").write_text(json.dumps(receipts, indent=2), encoding="utf-8")

        expected_a = [[1, -0.5, 0], [-fraction, 1, 0], [-150, 0, 1]]
        leading_activity = 1 / (1 - 0.5 * fraction)
        expected_activity = [leading_activity, fraction * leading_activity, 150 * leading_activity]
        np.testing.assert_allclose(receipt["A_remote"], expected_a, rtol=0, atol=1e-10)
        np.testing.assert_allclose(receipt["B_snapshot"], [[2, 0.5, 0.009]], rtol=0, atol=1e-10)
        np.testing.assert_allclose(receipt["activity_for_1kg"], expected_activity, rtol=0, atol=1e-10)
        np.testing.assert_allclose(receipt["activity_for_target"], np.array(expected_activity) * 3, rtol=0, atol=1e-10)
        np.testing.assert_allclose(receipt["contributions_for_target"], np.array(expected_activity) * [6, 1.5, 0.027],
                                   rtol=0, atol=1e-10)
        assert receipt["api_climate_kg_co2e_per_kg"] == pytest.approx(expected_intensity, rel=0, abs=1e-10)
        assert receipt["target_impact"] == pytest.approx(expected_total, rel=0, abs=1e-10)
