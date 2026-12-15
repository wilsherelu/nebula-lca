import json
from copy import deepcopy
from importlib import import_module
from urllib.request import ProxyHandler, Request, build_opener

import numpy as np
import pytest

from app.solver_adapter import _ensure_embedded_solver_core
from project_case_runner import _indicator_index_by_category
from test_waste_unit_conversion import solver_url, treatment_graph, workspace


def split_waste_graph(first_grams, second_kilograms, reverse_edges):
    graph = treatment_graph("g", first_grams, "kg", 2)
    graph["functionalUnit"] = "3 kg intermediate"
    generator, first_treatment = graph["nodes"]
    generator["outputs"][0]["amount"] = 2
    generator["emissions"][0]["amount"] = 4
    first_route = generator["outputs"][1]
    first_route.update(id="out-waste-first", unit="g", amount=first_grams)
    first_treatment["emissions"][0]["amount"] = 10

    second_route = {**first_route, "id": "out-waste-second", "amount": second_kilograms, "unit": "kg"}
    generator["outputs"].append(second_route)
    second_treatment = deepcopy(first_treatment)
    second_treatment.update(id="node-c", process_uuid="proc-c", name="Second treatment")
    second_treatment["inputs"][0].update(id="in-waste-second", amount=1000, unit="g")
    second_treatment["emissions"][0].update(id="em-c-co2", amount=9)
    graph["nodes"].append(second_treatment)

    first_edge, = graph["exchanges"]
    first_edge.update(
        id="edge-first", sourceHandle="out:out-waste-first", unit="g", provider_unit="g",
        consumer_unit="kg", amount=first_grams, providerAmount=first_grams,
        consumerAmount=first_grams / 1000,
    )
    graph["exchanges"].append({
        **first_edge,
        "id": "edge-second", "sourceHandle": "out:out-waste-second", "targetHandle": "in:in-waste-second",
        "toNode": "node-c", "unit": "kg", "provider_unit": "kg", "consumer_unit": "g",
        "amount": second_kilograms, "providerAmount": second_kilograms,
        # The persisted treatment reference stays positive even when the route carries no waste.
        "consumerAmount": second_kilograms * 1000,
    })
    if reverse_edges:
        graph["exchanges"].reverse()
    return graph


def dense(matrix):
    result = np.zeros(matrix["shape"])
    for entry in matrix["data"]:
        result[entry["row_index"], entry["col_index"]] = entry["value"]
    return result


def create_project(client, graph):
    created = client.post("/api/projects", json={"name": "Split waste treatment", "functional_unit": graph["functionalUnit"]})
    assert created.status_code == 200, created.text
    return created.json()["project_id"]


def save_graph(client, project_id, graph):
    saved = client.post(f"/api/projects/{project_id}/versions", json={"graph": graph})
    assert saved.status_code == 200, saved.text
    return saved.json()["version"]


def run_version(client, project_id, version):
    reopened = client.get(f"/api/projects/{project_id}/versions/{version}")
    assert reopened.status_code == 200, reopened.text
    reloaded_graph = reopened.json()["graph"]
    run = client.post("/api/model/run", json={
        "project_id": project_id, "model_version_id": f"{project_id}:{version}",
        "graph": reloaded_graph, "lcia_methods": ["EF v3.1"],
    })
    return reloaded_graph, run


def climate_intensity(run):
    lcia = run["lci_result"]
    climate = _indicator_index_by_category(lcia["indicator_index"], "climate change")
    (product_value,) = lcia["product_values"][climate]
    return product_value


@pytest.mark.parametrize("first_grams,second_kilograms,reverse_edges,stale_consumer_amount,expected", [
    (300, 0.1, False, None, 3.2),
    (300, 0.1, True, None, 3.2),
    (100, 0.3, False, None, 3.6),
    (100, 0.3, True, None, 3.6),
    (300, 0, True, None, 2.75),
    (300, 0, True, 1000, 2.75),
])
def test_two_waste_routes_are_bound_to_ports(
    workspace, solver_url, tmp_path, first_grams, second_kilograms, reverse_edges, stale_consumer_amount, expected,
):
    graph = split_waste_graph(first_grams, second_kilograms, reverse_edges)
    if stale_consumer_amount is not None:
        second_edge = next(edge for edge in graph["exchanges"] if edge["id"] == "edge-second")
        second_edge["consumerAmount"] = stale_consumer_amount
    project_id = create_project(workspace, graph)
    version = save_graph(workspace, project_id, graph)
    reloaded_graph, run = run_version(workspace, project_id, version)
    (tmp_path / "run.json").write_text(json.dumps(run.json(), indent=2), encoding="utf-8")
    (tmp_path / "reopened.json").write_text(json.dumps(reloaded_graph, indent=2), encoding="utf-8")
    assert run.status_code == 200, run.text

    snapshot = run.json()["tiangong_like_input"]
    request = Request(solver_url + "/v1/technosphere", data=json.dumps({"snapshot": snapshot}).encode("utf-8"),
                      headers={"Content-Type": "application/json"}, method="POST")
    with build_opener(ProxyHandler({})).open(request, timeout=5) as response:
        technosphere = json.load(response)
    _ensure_embedded_solver_core()
    matrices = import_module("app.core.matrix_builder").build_matrices_from_snapshot(snapshot)
    assert matrices["A"] == technosphere
    a, b = dense(technosphere), dense(matrices["B"])
    activity = np.linalg.solve(a, [1, 0, 0])
    activity_3kg = np.linalg.solve(a, [3, 0, 0])
    contributions = b[0] * activity
    contributions_3kg = b[0] * activity_3kg
    product_value = climate_intensity(run.json())
    evidence = {
        "first_waste_g": first_grams, "second_waste_kg": second_kilograms, "reversed_edge_order": reverse_edges,
        "stale_consumer_edge_amount": stale_consumer_amount,
        "functional_unit": reloaded_graph["functionalUnit"], "process_order": technosphere["rows"],
        "A_remote": a.tolist(), "B_snapshot": b.tolist(),
        "activity_per_kg": activity.tolist(), "activity_for_3kg": activity_3kg.tolist(),
        "contributions_per_kg": contributions.tolist(), "contributions_for_3kg": contributions_3kg.tolist(),
        "api_per_kg": product_value, "matrix_total_for_3kg": float(contributions_3kg.sum()),
        "links": snapshot["links"], "reference_products": matrices["reference_products"],
        "link_bindings": {edge["id"]: [edge["sourceHandle"], edge["targetHandle"]] for edge in reloaded_graph["exchanges"]},
    }
    (tmp_path / "matrices.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")

    assert evidence["link_bindings"] == {
        "edge-first": ["out:out-waste-first", "in:in-waste"],
        "edge-second": ["out:out-waste-second", "in:in-waste-second"],
    }
    assert technosphere["rows"] == ["proc-a", "proc-b", "proc-c"]
    expected_activity = [1, first_grams / 2000, second_kilograms * 500]
    np.testing.assert_allclose(a, [[1, 0, 0], [-expected_activity[1], 1, 0], [-expected_activity[2], 0, 1]],
                               rtol=0, atol=1e-10)
    np.testing.assert_allclose(b, [[2, 5, 0.009]], rtol=0, atol=1e-10)
    np.testing.assert_allclose(activity, expected_activity, rtol=0, atol=1e-10)
    np.testing.assert_allclose(contributions, [2, first_grams / 2000 * 5, second_kilograms / 2 * 9], rtol=0, atol=1e-10)
    assert product_value == pytest.approx(expected, rel=0, abs=1e-10)
    assert float(contributions_3kg.sum()) == pytest.approx(3 * expected, rel=0, abs=1e-10)
    links = {link["provider_process_uuid"]: link for link in snapshot["links"]}
    assert links["proc-b"]["provider_product_exchange_id"] == "node-b::in-waste"
    assert links["proc-c"]["provider_product_exchange_id"] == "node-c::in-waste-second"
    assert links["proc-c"]["amount"] == pytest.approx(second_kilograms * 1000, rel=0, abs=1e-10)
    assert matrices["reference_products"]["proc-b"]["amount"] == 2
    assert matrices["reference_products"]["proc-c"]["amount"] == 1000


def test_reopening_older_waste_split_after_saving_new_versions(workspace, solver_url, tmp_path):
    versions = [
        split_waste_graph(300, 0.1, False),
        split_waste_graph(100, 0.3, True),
        split_waste_graph(300, 0, True),
    ]
    project_id = create_project(workspace, versions[0])
    assert [save_graph(workspace, project_id, graph) for graph in versions] == [1, 2, 3]
    receipt = []
    for version, expected in [(3, 2.75), (1, 3.2), (2, 3.6)]:
        _, run = run_version(workspace, project_id, version)
        assert run.status_code == 200, run.text
        value = climate_intensity(run.json())
        assert value == pytest.approx(expected, rel=0, abs=1e-10)
        receipt.append({"version": version, "api_kg_co2e_per_kg": value, "run": run.json()})
    (tmp_path / "frozen-versions.json").write_text(json.dumps(receipt, indent=2), encoding="utf-8")
