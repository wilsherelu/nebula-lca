import json
from copy import deepcopy

import pytest

from app.schemas import HybridGraph
from app.services.calculation_integrity import collect_unlinked_positive_technosphere_inputs
from test_dual_waste_routes import create_project, run_version, save_graph, split_waste_graph
from test_reuse_matrix_boundaries import target_intensity
from test_waste_unit_conversion import solver_url, workspace


def graph_with_unused_treatment(subtype=None):
    graph = split_waste_graph(300, 0.1, False)
    unused_treatment = graph["nodes"][2]
    replacement = deepcopy(unused_treatment)
    replacement.update(id="node-d", process_uuid="proc-d", name="Replacement treatment")
    graph["nodes"].append(replacement)
    graph["exchanges"][1]["toNode"] = "node-d"
    if subtype:
        unused_treatment["inputs"][0]["metadata"] = {"flow_subtype": subtype}
    return graph


@pytest.mark.parametrize("subtype,needs_material", [(None, False), ("waste_flow", False), ("waste", True)])
def test_unused_treatment_reference_does_not_create_a_provider_gap(workspace, solver_url, tmp_path, subtype, needs_material):
    graph = graph_with_unused_treatment(subtype)
    if needs_material:
        graph["nodes"][0]["inputs"].append({
            "id": "unbound-material", "flowUuid": "flow-final", "name": "Input material",
            "direction": "input", "type": "technosphere", "isProduct": False,
            "amount": 2, "unit": "kg", "unitGroup": "Units of mass",
        })
    project_id = create_project(workspace, graph)
    version = save_graph(workspace, project_id, graph)
    reloaded, response = run_version(workspace, project_id, version)
    (tmp_path / "reopened.json").write_text(json.dumps(reloaded, indent=2), encoding="utf-8")
    result = response.json()
    (tmp_path / "run.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    assert response.status_code == 200, response.text
    assert target_intensity(result) == pytest.approx(3.2, abs=1e-10, rel=0)
    assert result["summary"]["missing_ef31_flow_count"] == 0
    gaps = [issue["port_id"] for issue in result["lci_result"]["issues"] if isinstance(issue, dict)
            and issue.get("code") == "UNLINKED_POSITIVE_TECHNOSPHERE_INPUT"]
    assert gaps == (["unbound-material"] if needs_material else [])
    assert result["summary"]["unlinked_technosphere_input_count"] == int(needs_material)


def test_only_declared_waste_reference_port_is_excluded():
    graph = graph_with_unused_treatment("waste_flow")
    unused = graph["nodes"][2]
    reference, = unused["inputs"]
    unused["inputs"].append({**reference, "id": "ordinary-waste-requirement", "isProduct": False})
    unrelated = deepcopy(unused)
    unrelated.update(id="other", process_uuid="other", reference_product_flow_uuid="in-nonwaste")
    unrelated["inputs"] = [{**reference, "id": "in-nonwaste", "metadata": {"flow_subtype": "product_flow"}}]
    graph["nodes"].append(unrelated)
    issues = collect_unlinked_positive_technosphere_inputs(HybridGraph.model_validate(graph))
    assert [(issue["node_id"], issue["port_id"]) for issue in issues] == [
        ("node-c", "ordinary-waste-requirement"), ("other", "in-nonwaste"),
    ]
