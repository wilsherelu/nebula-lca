import json
from importlib import import_module
from urllib.request import ProxyHandler, Request, build_opener

import numpy as np
import pytest

from app import solver_adapter
from app.config import settings
from project_case_runner import _indicator_index_by_category
from test_dual_waste_routes import dense, run_version, save_graph
from test_reuse_loop_with_waste_treatment import PROCESS_ORDER, reuse_with_waste
from test_waste_unit_conversion import solver_url, workspace


def dump(path, payload):
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def solver_request(url, endpoint, snapshot):
    payload = {"snapshot": snapshot, "lcia_methods": ["EF v3.1"]}
    request = Request(url + endpoint, data=json.dumps(payload).encode(),
                      headers={"Content-Type": "application/json"}, method="POST")
    with build_opener(ProxyHandler({})).open(request, timeout=5) as response:
        return json.load(response)


def snapshot_matrices(url, snapshot):
    remote_a = solver_request(url, "/v1/technosphere", snapshot)
    solver_adapter._ensure_embedded_solver_core()
    matrices = import_module("app.core.matrix_builder").build_matrices_from_snapshot(snapshot)
    assert remote_a == matrices["A"]
    positions = [remote_a["rows"].index(process) for process in PROCESS_ORDER]
    return dense(remote_a)[np.ix_(positions, positions)], dense(matrices["B"])[:, positions]


def run_fixture(client, graph):
    created = client.post("/api/projects", json={"name": "Reuse matrix boundary", "functional_unit": graph["functionalUnit"]})
    assert created.status_code == 200, created.text
    project_id = created.json()["project_id"]
    version = save_graph(client, project_id, graph)
    return run_version(client, project_id, version)


def target_intensity(body):
    lcia = body["lci_result"]
    climate = _indicator_index_by_category(lcia["indicator_index"], "climate change")
    index = next(i for i, item in enumerate(lcia["product_result_index"]) if item["process_uuid"] == "proc-a")
    return lcia["product_values"][climate][index]


@pytest.mark.parametrize("reuse_grams,expected_gain,expected_impact", [
    (3960, 0.99, 434.0),
    (4000, 1.0, None),
    (4400, 1.1, -44.5),
])
def test_matrix_boundaries_and_debug_classification(
    workspace, solver_url, monkeypatch, tmp_path, reuse_grams, expected_gain, expected_impact,
):
    graph = reuse_with_waste()
    graph["nodes"][0]["inputs"][0]["amount"] = reuse_grams
    recovered_link = next(edge for edge in graph["exchanges"] if edge["id"] == "from-recovery")
    recovered_link.update(amount=reuse_grams, consumerAmount=reuse_grams)
    monkeypatch.setattr(settings, "debug", True)

    # Observe the real independent solver request even when calculation returns a singularity error.
    original_request = solver_adapter._open_solver_request
    observed = []

    def observe(request, *, timeout):
        if request.full_url == solver_url + "/v1/lcia":
            observed.append(json.loads(request.data)["snapshot"])
        return original_request(request, timeout=timeout)

    monkeypatch.setattr(solver_adapter, "_open_solver_request", observe)
    reloaded, run = run_fixture(workspace, graph)
    dump(tmp_path / "reopened.json", reloaded)
    dump(tmp_path / "run.json", run.json())
    snapshot, = observed
    a, b = snapshot_matrices(solver_url, snapshot)
    diagnostic = workspace.post("/debug/solver/check-snapshot", json={"snapshot": snapshot})
    assert diagnostic.status_code == 200, diagnostic.text
    diagnosis = diagnostic.json()
    dump(tmp_path / "debug.json", diagnosis)

    report = {"process_order": PROCESS_ORDER, "gain": expected_gain, "A": a.tolist(), "B": b.tolist(),
              "solve_status": run.status_code, "debug_matrix": diagnosis["matrix"], "cycles": diagnosis["suspect_cycles"]}
    assert diagnosis["suspect_cycles"] == [["proc-a", "proc-0-recovery", "proc-a"]]
    assert "persisted_diagnostic_id" not in diagnosis
    assert diagnosis["matrix"]["invertible"] == (expected_impact is not None)
    np.testing.assert_allclose(a, [[1, -0.5, 0], [-2 * expected_gain, 1, 0], [-150, 0, 1]], rtol=0, atol=1e-10)
    np.testing.assert_allclose(b, [[2, 0.5, 0.009]], rtol=0, atol=1e-10)

    if expected_impact is None:
        assert run.status_code == 422, run.text
        assert run.json()["detail"]["code"] == "TECHNOSPHERE_MATRIX_SINGULAR"
        assert diagnosis["matrix"]["rank"] == 2
        assert diagnosis["singular_reason_classification"]["unresolved_provider_cycle"] == 1
    else:
        assert run.status_code == 200, run.text
        assert target_intensity(run.json()) == pytest.approx(expected_impact, rel=0, abs=1e-8)
        demand = np.array([1, 0, 0])
        activity = np.linalg.solve(a, demand)
        np.testing.assert_allclose(a @ activity, demand, rtol=0, atol=1e-10)
        report.update(activity=activity.tolist(), contributions=(b[0] * activity).tolist(), target_impact=expected_impact)
        if expected_gain > 1:
            assert np.all(activity < 0)
        else:
            assert np.all(activity > 0)
        dump(tmp_path / "matrix.json", report)
        # A valid topological cycle can be inspected without assigning a singularity reason or changing the job result.
        assert diagnosis["singular_reason_classification"]["unresolved_provider_cycle"] == 0
    dump(tmp_path / "matrix.json", report)


def test_signed_avoided_service_term_keeps_negative_activity_in_solver(workspace, solver_url, tmp_path):
    _, run = run_fixture(workspace, reuse_with_waste())
    assert run.status_code == 200, run.text
    snapshot = run.json()["tiangong_like_input"]
    avoided_service = next(link for link in snapshot["links"] if link.get("is_waste_treatment"))
    # This is an explicit signed solver fixture, independent of the full .com substitution-credit workflow.
    avoided_service.update(amount=-300, provider_amount=-300, consumer_amount=-300)
    a, b = snapshot_matrices(solver_url, snapshot)
    activity = np.linalg.solve(a, [1, 0, 0])
    lcia = solver_request(solver_url, "/v1/lcia", snapshot)
    climate = _indicator_index_by_category(lcia["indicator_index"], "climate change")
    impact = lcia["values"][climate][lcia["process_index"].index("proc-a")]
    dump(tmp_path / "signed-matrix.json", {"process_order": PROCESS_ORDER, "A": a.tolist(), "B": b.tolist(),
                                         "activity": activity.tolist(), "contributions": (b[0] * activity).tolist(),
                                         "target_impact": impact})
    assert activity[0] > 0 and activity[1] > 0 and activity[2] < 0
    assert impact == pytest.approx(5 / 6, rel=0, abs=1e-10)
