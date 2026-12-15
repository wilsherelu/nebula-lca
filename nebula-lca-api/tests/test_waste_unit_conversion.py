import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app import main
from app.config import settings
from app.database import Base, get_db
from app.services.catalog_cache import invalidate_management_caches
from app.services.flow_versions import create_flow_version_snapshot
import project_case_runner as case_runner


FIXTURE = Path(__file__).parent / "fixtures" / "project_cases" / "chain_two_processes"
WASTE = {
    "flow_uuid": "cross-unit-waste", "flow_name": "Synthetic waste", "flow_type": "Waste flow",
    "default_unit": "kg", "unit_group": "Units of mass", "source": "test",
}


@pytest.fixture(scope="module")
def solver_url(tmp_path_factory):
    runtime = tmp_path_factory.mktemp("waste_solver")
    legacy = runtime / "legacy"
    legacy.mkdir()
    case_runner._write_runtime(legacy, {case_runner.REAL_CO2_FOSSIL_FLOW_UUID: 1}, method_name="EF v3.1")
    (runtime / main.ACTIVE_MANIFEST_NAME).write_text(json.dumps({
        "artifact_dir": "eco", "flows_count": 2, "factors_count": 2,
    }), encoding="utf-8")
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(case_runner, "LEGACY_EF31_DIR", legacy)
        patch.setattr(main, "DEFAULT_EF31_RUNTIME_ROOT", runtime)
        patch.setattr(settings, "desktop_mode", False)
        with case_runner.solver_server(runtime) as url:
            yield url


@pytest.fixture()
def workspace(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{(tmp_path / 'model.sqlite').as_posix()}")
    Base.metadata.create_all(bind=engine)
    session = sessionmaker(bind=engine)

    def test_db():
        with session() as db:
            yield db

    monkeypatch.setitem(main.app.dependency_overrides, get_db, test_db)
    catalog = json.loads((FIXTURE / "seed_catalog.json").read_text(encoding="utf-8"))
    catalog["unit_definitions"].extend([
        {"unit_group": "Units of mass", "unit_name": "g", "factor_to_reference": 0.001},
        {"unit_group": "Units of mass", "unit_name": "bad", "factor_to_reference": -1},
    ])
    catalog["flows"][-1]["compartment"] = "air"
    catalog["flows"].append(WASTE)
    with session() as db:
        case_runner.seed_catalog(db, catalog)
        create_flow_version_snapshot(db, flow_record=WASTE, source_namespace="fixture", source_version="1")
        db.commit()
    yield TestClient(main.app)
    engine.dispose()
    invalidate_management_caches(projects=True, flows=True, reference_processes=True, stats=True)


def treatment_graph(source_unit, source_amount, target_unit, target_amount, *, mode="normalized", pinned=False):
    graph = json.loads((FIXTURE / "case.json").read_text(encoding="utf-8"))["graph"]
    graph["functionalUnit"] = "1 kg intermediate"
    generator, treatment = graph["nodes"]
    generator["mode"] = treatment["mode"] = mode
    generator["emissions"][0]["amount"] = 2
    product, = generator["outputs"]
    waste = {**product, "id": "out-waste", "flowUuid": WASTE["flow_uuid"], "name": WASTE["flow_name"],
             "amount": source_amount, "unit": source_unit, "isProduct": False}
    if pinned:
        waste.update(flow_source_namespace="fixture", flow_version="1")
    generator["outputs"].append(waste)
    treatment.update(outputs=[], reference_product_flow_uuid=WASTE["flow_uuid"], reference_product_direction="input")
    treatment["inputs"] = [{**waste, "id": "in-waste", "direction": "input", "isProduct": True,
                            "amount": target_amount, "unit": target_unit}]
    (edge,) = graph["exchanges"]
    edge.update(
        sourceHandle="out:out-waste", targetHandle="in:in-waste", flowUuid=WASTE["flow_uuid"],
        flowName=WASTE["flow_name"], quantityMode="dual" if mode == "normalized" else "single", unit=source_unit,
        amount=source_amount, providerAmount=source_amount, provider_unit=source_unit, consumer_unit=target_unit,
        consumerAmount=target_amount if mode == "normalized" else source_amount,
    )
    return graph


def run_saved_graph(client, graph):
    created = client.post("/api/projects", json={"name": "Cross-unit waste treatment"})
    assert created.status_code == 200, created.text
    project_id = created.json()["project_id"]
    saved = client.post(f"/api/projects/{project_id}/versions", json={"graph": graph})
    if saved.status_code != 200:
        return saved
    reopened = client.get(f"/api/projects/{project_id}/versions/1")
    assert reopened.status_code == 200, reopened.text
    return client.post("/api/model/run", json={
        "project_id": project_id, "model_version_id": f"{project_id}:1",
        "graph": reopened.json()["graph"], "lcia_methods": ["EF v3.1"],
    })


@pytest.mark.parametrize("source_unit,source_amount,target_unit,target_amount,mode,pinned,solver_quantity", [
    ("kg", 1, "kg", 1, "normalized", False, 1),
    ("kg", 1, "g", 1000, "normalized", False, 1000),
    ("g", 1000, "kg", 1, "normalized", False, 1),
    ("kg", 1, "g", 1000, "balanced", False, 1000),
    ("kg", 1, "g", 1000, "normalized", True, 1),
    ("kg", 1, "g", 1000, "balanced", True, 1),
])
def test_waste_treatment_uses_one_unit_basis(
    workspace, solver_url, source_unit, source_amount, target_unit, target_amount, mode, pinned, solver_quantity,
):
    response = run_saved_graph(workspace, treatment_graph(
        source_unit, source_amount, target_unit, target_amount, mode=mode, pinned=pinned,
    ))
    assert response.status_code == 200, response.text
    result = response.json()
    snapshot = result["tiangong_like_input"]
    link, = snapshot["links"]
    assert (link["provider_process_uuid"], link["consumer_process_uuid"]) == ("proc-b", "proc-a")
    assert link["amount"] == pytest.approx(solver_quantity)
    reference = next(exchange for exchange in snapshot["exchanges"] if exchange["exchange_id"] == "node-b::in-waste")
    assert reference["amount"] == pytest.approx(solver_quantity)
    assert link["provider_unit"] == reference["unit"]
    assert link["consumer_unit"] == reference["unit"]
    assert link["consumer_amount"] == pytest.approx(solver_quantity)
    lcia = result["lci_result"]
    climate = case_runner._indicator_index_by_category(lcia["indicator_index"], "climate change")
    assert lcia["product_values"][climate] == pytest.approx([7.0])


@pytest.mark.parametrize("source_unit,target_unit,pinned,expected_code", [
    ("", "g", False, "FLOW_DEFAULT_UNIT_CONVERSION_REQUIRED"),
    ("kg", "", False, "FLOW_DEFAULT_UNIT_CONVERSION_REQUIRED"),
    ("", "g", True, "WASTE_TREATMENT_UNIT_CONVERSION_REQUIRED"),
    ("kg", "", True, "WASTE_TREATMENT_UNIT_CONVERSION_REQUIRED"),
    ("kg", "unknown", False, "WASTE_TREATMENT_UNIT_CONVERSION_REQUIRED"),
    ("kg", "bad", False, "WASTE_TREATMENT_UNIT_CONVERSION_REQUIRED"),
])
def test_waste_treatment_rejects_missing_or_invalid_units(workspace, solver_url, source_unit, target_unit, pinned, expected_code):
    response = run_saved_graph(workspace, treatment_graph(source_unit, 1, target_unit, 1000, pinned=pinned))
    assert response.status_code == 400, response.text
    assert response.json()["detail"]["code"] == expected_code
