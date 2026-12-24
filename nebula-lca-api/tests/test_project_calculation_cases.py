import json
import zipfile
from copy import deepcopy
from importlib import import_module
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import app.database as _db_module
from app.config import settings
from app.database import Base
from app.main import app
from app.models import FlowRecord, Model, ModelVersion, ReferenceProcess, RunJob, UnitDefinition, UnitGroup
from app.services.catalog_cache import invalidate_management_caches
from app.solver_adapter import _ensure_embedded_solver_core
from project_case_runner import (
    REAL_CO2_FOSSIL_FLOW_UUID,
    _indicator_index_by_category,
    _write_runtime,
    assert_case_result,
    run_project_case,
    seed_catalog,
    solver_server,
)


CASES_ROOT = Path(__file__).resolve().parent / "fixtures" / "project_cases"


@pytest.fixture(autouse=True)
def setup_db():
    Base.metadata.drop_all(bind=_db_module.engine)
    Base.metadata.create_all(bind=_db_module.engine)
    invalidate_management_caches(projects=True, flows=True, reference_processes=True, stats=True)
    yield
    db = _db_module.SessionLocal()
    try:
        for model in (RunJob, ModelVersion, Model, ReferenceProcess, FlowRecord, UnitDefinition, UnitGroup):
            db.query(model).delete()
        db.commit()
    finally:
        db.close()
    invalidate_management_caches(projects=True, flows=True, reference_processes=True, stats=True)
    _db_module.engine.dispose()


@pytest.fixture()
def client():
    return TestClient(app)


@pytest.fixture(scope="module")
def solver_url(tmp_path_factory):
    runtime = tmp_path_factory.mktemp("project_case_solver_runtime")
    main = import_module("app.main")
    with solver_server(runtime) as url, pytest.MonkeyPatch.context() as patch:
        # Point API readiness at the same synthetic EF tables used by the test solver.
        patch.setattr(main, "DEFAULT_EF31_RUNTIME_ROOT", runtime)
        (runtime / main.ACTIVE_MANIFEST_NAME).write_text(json.dumps({
            "artifact_dir": "eco", "flows_count": 2, "factors_count": 2,
        }), encoding="utf-8")
        yield url


@pytest.mark.parametrize(
    "case_name",
    [
        "single_process",
        "chain_two_processes",
        "ecoinvent_lci_provider",
        "parallel_merge",
        "multi_product_same_unit_group",
        "mixed_tiangong_ecoinvent_ef31",
        "eco_lci_to_custom_process",
        # ── real-project regression fixtures ──
        "real_multi_process_multi_product_no_cycle",
    ],
)
def test_project_case_closed_loop_calculation(client, solver_url, case_name):
    db = _db_module.SessionLocal()
    try:
        result = run_project_case(client, db, CASES_ROOT / case_name)
        assert_case_result(result)
    finally:
        db.close()


@pytest.mark.parametrize("compartment,reason", [(None, "MISSING"), ("unrecognized;air", "UNKNOWN")])
def test_unclassified_foreground_exchange_fails_before_solving(client, compartment, reason):
    case = CASES_ROOT / "chain_two_processes"
    catalog = json.loads((case / "seed_catalog.json").read_text(encoding="utf-8"))
    graph = json.loads((case / "case.json").read_text(encoding="utf-8"))["graph"]
    flow = next(f for f in catalog["flows"] if f["flow_type"] == "Elementary flow")
    flow.update(flow_uuid="unclassified-test-flow", compartment=compartment)
    for node in graph["nodes"]:
        for port in node["emissions"]:
            port["flowUuid"] = flow["flow_uuid"]
    with _db_module.SessionLocal() as db:
        seed_catalog(db, catalog)
    response = client.post("/api/model/run", json={"graph": graph, "lcia_methods": ["EF v3.1"]})
    assert response.status_code == 422, response.text
    detail = response.json()["detail"]
    assert detail["code"] == "ELEMENTARY_FLOW_CLASSIFICATION_" + reason
    assert detail["flow_uuid"] == flow["flow_uuid"]


def _write_purchased_electricity_case(tmp_path, purchase_mj, expected_total, has_edge_units):
    source_case = CASES_ROOT / "chain_two_processes"
    case = json.loads((source_case / "case.json").read_text(encoding="utf-8"))
    catalog = json.loads((source_case / "seed_catalog.json").read_text(encoding="utf-8"))
    expected = json.loads((source_case / "expected.json").read_text(encoding="utf-8"))

    case["name"] = "purchased_electricity"
    graph = case["graph"]
    graph["functionalUnit"] = "1 item final product"
    graph["metadata"]["node_positions"] = {"node-a": {"x": 115, "y": 230}}
    supplier, manufacturer = graph["nodes"]
    supplier.update(name="electricity supplier", reference_product="electricity")
    supplier["outputs"][0].update(name="electricity", unit="kWh", unitGroup="Units of energy")
    supplier["emissions"][0]["amount"] = 0.4
    manufacturer["inputs"][0].update(name="electricity", unit="MJ", unitGroup="Units of energy", amount=purchase_mj)
    manufacturer["outputs"][0].update(unit="item", unitGroup="Units of items")
    manufacturer["emissions"][0]["amount"] = 10.0
    graph["exchanges"][0].update(
        flowName="electricity", unit="MJ", amount=purchase_mj,
        providerAmount=purchase_mj, consumerAmount=purchase_mj,
    )
    if has_edge_units:
        graph["exchanges"][0].update(providerUnit="kWh", consumerUnit="MJ")

    catalog["unit_groups"].extend([
        {"name": "Units of energy", "reference_unit": "kWh"},
        {"name": "Units of items", "reference_unit": "item"},
    ])
    catalog["unit_definitions"].extend([
        {"unit_group": "Units of energy", "unit_name": "kWh", "factor_to_reference": 1.0, "is_reference": True},
        {"unit_group": "Units of energy", "unit_name": "MJ", "factor_to_reference": 1 / 3.6, "is_reference": False},
        {"unit_group": "Units of items", "unit_name": "item", "factor_to_reference": 1.0, "is_reference": True},
    ])
    catalog["flows"][0].update(flow_name="electricity", default_unit="kWh", unit_group="Units of energy")
    catalog["flows"][1].update(default_unit="item", unit_group="Units of items")
    expected["climate_change"] = expected_total

    for filename, document in (("case.json", case), ("seed_catalog.json", catalog), ("expected.json", expected)):
        (tmp_path / filename).write_text(json.dumps(document), encoding="utf-8")


@pytest.mark.parametrize(("purchase_mj", "expected_total"), [(3.6, 10.4), (1.8, 10.2)])
@pytest.mark.parametrize("has_edge_units", [False, True], ids=["legacy", "explicit-units"])
def test_purchased_electricity_is_converted_to_supplier_unit(
    client, solver_url, tmp_path, monkeypatch, purchase_mj, expected_total, has_edge_units,
):
    _write_purchased_electricity_case(tmp_path, purchase_mj, expected_total, has_edge_units)
    case_path = tmp_path / "case.json"
    case = json.loads(case_path.read_text(encoding="utf-8"))
    case["graph"]["nodes"].reverse()
    case_path.write_text(json.dumps(case), encoding="utf-8")
    with _db_module.SessionLocal() as db:
        result = run_project_case(client, db, tmp_path)

    assert_case_result(result)
    snapshot = result["response"]["tiangong_like_input"]
    (link,) = snapshot["links"]
    assert (link["provider_unit"], link["consumer_unit"]) == ("kWh", "MJ")
    assert link["provider_amount"] == pytest.approx(purchase_mj / 3.6)
    assert link["consumer_amount"] == pytest.approx(purchase_mj)

    _ensure_embedded_solver_core()
    matrix_builder = import_module("app.core.matrix_builder")
    matrices = matrix_builder.build_matrices_from_snapshot(snapshot)
    technosphere = {(row["row"], row["col"]): row["value"] for row in matrices["A"]["data"]}
    assert technosphere == pytest.approx({
        ("proc-a", "proc-a"): 1.0, ("proc-b", "proc-b"): 1.0,
        ("proc-a", "proc-b"): -purchase_mj / 3.6,
    })
    (elementary_flow,) = matrices["B"]["rows"]
    biosphere = {(row["row"], row["col"]): row["value"] for row in matrices["B"]["data"]}
    assert biosphere == pytest.approx({(elementary_flow, "proc-a"): 0.4, (elementary_flow, "proc-b"): 10.0})

    monkeypatch.setattr(settings, "debug", True)
    diagnostic = client.post("/debug/solver/check-snapshot", json={"snapshot": snapshot})
    assert diagnostic.status_code == 200, diagnostic.text
    (entry,) = diagnostic.json()["matrix"]["a_matrix_preview"]["non_zero_entries"]
    assert (entry["provider_process_uuid"], entry["consumer_process_uuid"]) == ("proc-a", "proc-b")
    assert entry["value"] == pytest.approx(-technosphere[("proc-a", "proc-b")])
    lcia = result["response"]["lci_result"]
    climate = _indicator_index_by_category(lcia["indicator_index"], "climate change")
    supplier = next(i for i, item in enumerate(lcia["product_result_index"]) if item["process_uuid"] == "proc-a")
    assert lcia["process_unit_map"]["proc-a"]["solver_reference_unit"] == "kWh"
    assert lcia["product_values"][climate][supplier] == pytest.approx(0.4)
    product = next(i for i, item in enumerate(lcia["product_result_index"]) if item["process_uuid"] == "proc-b")
    product_value = lcia["product_values"][climate][product]
    assert product_value == pytest.approx(expected_total)
    (tmp_path / f"electricity-{purchase_mj}-MJ-matrices.json").write_text(json.dumps({
        "functional_unit": snapshot["model"]["functional_unit"],
        "technosphere": matrices["A"],
        "biosphere": matrices["B"],
        "preview": diagnostic.json()["matrix"],
        "climate_change_product_value": product_value,
    }, indent=2), encoding="utf-8")


def _export_checked_purchased_electricity(client, tmp_path, project_id, purchase_mj):
    exported = client.post("/api/export/tidas/bundle", json={
        "project_id": project_id, "bundle_mode": "self_contained",
    })
    assert exported.status_code == 200, exported.text
    package = tmp_path / f"purchased-electricity-{purchase_mj}-MJ.zip"
    package.write_bytes(exported.content)
    with zipfile.ZipFile(package) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        (entry,) = [row for row in manifest["entries"] if row["table"] == "lifecyclemodels"]
        lifecycle = json.loads(archive.read(entry["file_path"]))
        (flow_entry,) = [row for row in manifest["entries"] if row["id"] == "flow-intermediate"]
        electricity = json.loads(archive.read(flow_entry["file_path"]))
        process_documents = [
            json.loads(archive.read(row["file_path"]))["processDataSet"]
            for row in manifest["entries"] if row["table"] == "processes"
        ]
    info = lifecycle["lifeCycleModelDataSet"]["lifeCycleModelInformation"]
    xflow = lifecycle["json_tg"]["xflow"]
    assert {node["id"] for node in xflow["nodes"]} == {"0", "1"}
    edge, = xflow["edges"]
    assert edge["source"] == {"cell": "0", "port": "out-intermediate"}
    assert edge["target"] == {"cell": "1", "port": "in-intermediate"}
    assert lifecycle["json_tg"]["graph"]["functionalUnit"] == "1 item final product"
    instance_id = info["quantitativeReference"]["referenceToReferenceProcess"]
    assert type(instance_id) is int
    instance_to_node = {row["internal_id"]: row["node_id"] for row in lifecycle["process_instances"]}
    assert instance_to_node[str(instance_id)] == "node-b"
    assert electricity["flowDataSet"]["flowInformation"]["referenceUnit"] == "kWh"
    (purchase,) = [
        exchange for process in process_documents for exchange in process["exchanges"]["exchange"]
        if exchange["exchangeDirection"] == "Input"
        and exchange["referenceToFlowDataSet"]["@refObjectId"] == "flow-intermediate"
    ]
    assert float(purchase["meanAmount"]) == pytest.approx(purchase_mj / 3.6)
    return package


def _import_tidas_project_copy(client, package):
    imported = client.post(
        "/api/import/tidas/bundle",
        files={"file": (package.name, package.read_bytes(), "application/zip")},
        data={"strict_mode": "true", "upsert_mode": "skip"},
    )
    assert imported.status_code == 200, imported.text
    (project,) = imported.json()["created_projects"]
    return project["project_id"]


def _run_saved_version(client, project_id, version, graph):
    with _db_module.SessionLocal() as db:
        saved_version = db.query(ModelVersion).filter_by(model_id=project_id, version=version).one()
        response = client.post("/api/model/run", json={
            "project_id": project_id, "model_version_id": f"{project_id}:{version}",
            "graph": graph, "lcia_methods": ["EF v3.1"],
        })
        assert response.status_code == 200, response.text
        job = db.get(RunJob, response.json()["run_id"])
        assert job.model_version_id == job.request_json["model_version_id"] == saved_version.id
    return response.json()


def test_zero_burden_coproduct_remains_linked_without_upstream_impact(client, solver_url, tmp_path, monkeypatch):
    case_dir = CASES_ROOT / "chain_two_processes"
    graph = json.loads((case_dir / "case.json").read_text(encoding="utf-8"))["graph"]
    graph["functionalUnit"] = "3 kg final product"
    provider, _ = graph["nodes"]
    (supplied,) = provider["outputs"]
    supplied.update(allocationFactor=0.0, allocationBasis={"method": "manual_factor"})
    provider["outputs"].append({
        **supplied, "id": "out-coproduct", "flowUuid": "flow-coproduct", "name": "coproduct",
        "allocationFactor": 1.0,
    })
    catalog = json.loads((case_dir / "seed_catalog.json").read_text(encoding="utf-8"))
    catalog["flows"].append({**catalog["flows"][0], "flow_uuid": "flow-coproduct", "flow_name": "coproduct"})
    with _db_module.SessionLocal() as db:
        seed_catalog(db, catalog)

    project = client.post("/api/projects", json={"name": "Zero-burden coproduct"})
    assert project.status_code == 200, project.text
    project_id = project.json()["project_id"]
    version = client.post(f"/api/projects/{project_id}/versions", json={"graph": graph})
    assert version.status_code == 200, version.text
    reopened = client.get(f"/api/projects/{project_id}/versions/1")
    assert reopened.status_code == 200, reopened.text
    result = _run_saved_version(client, project_id, 1, reopened.json()["graph"])
    snapshot = result["tiangong_like_input"]
    (link,) = snapshot["links"]
    _ensure_embedded_solver_core()
    matrix_builder = import_module("app.core.matrix_builder")
    matrices = matrix_builder.build_matrices_from_snapshot(snapshot)
    lcia = result["lci_result"]
    climate = _indicator_index_by_category(lcia["indicator_index"], "climate change")
    products = {
        row["product_port_id"]: lcia["product_values"][climate][i]
        for i, row in enumerate(lcia["product_result_index"])
    }
    (tmp_path / "zero-burden-coproduct.json").write_text(json.dumps({
        "functional_unit": snapshot["model"]["functional_unit"],
        "link": link,
        "technosphere": matrices["A"],
        "biosphere": matrices["B"],
        "product_rows": lcia["product_result_index"],
        "climate_change_per_kg": products,
    }, indent=2), encoding="utf-8")

    assert products == pytest.approx({"out-intermediate": 0.0, "out-coproduct": 3.0, "out-final": 5.0})
    assert link["provider_product_exchange_id"] == "node-a::out-intermediate"
    assert link["consumer_amount"] == 2.0
    assert link["provider_allocation_scale"] == 0.0
    technosphere = {(row["row"], row["col"]): row["value"] for row in matrices["A"]["data"]}
    assert technosphere == {("proc-a", "proc-a"): 1.0, ("proc-b", "proc-b"): 1.0}
    assert matrices["issues"] == []
    monkeypatch.setattr(settings, "debug", True)
    diagnostic = client.post("/debug/solver/check-snapshot", json={"snapshot": snapshot})
    assert diagnostic.status_code == 200, diagnostic.text
    assert diagnostic.json()["matrix"]["a_matrix_preview"]["non_zero_entries"] == []


def _waste_case(mode, treatment_batch):
    case_dir = CASES_ROOT / "chain_two_processes"
    graph = json.loads((case_dir / "case.json").read_text(encoding="utf-8"))["graph"]
    graph["functionalUnit"] = "3 kg intermediate"
    generator, treatment = graph["nodes"]
    generator["mode"] = treatment["mode"] = mode
    product, = generator["outputs"]
    product["amount"] = 2.0
    waste_output = {**product, "id": "out-waste", "flowUuid": "flow-waste", "name": "waste",
                    "amount": 0.4, "isProduct": False}
    generator["outputs"].append(waste_output)
    generator["emissions"][0]["amount"] = 4.0
    treatment.update(
        name="Waste treatment", reference_product="waste", reference_product_flow_uuid="flow-waste",
        reference_product_direction="input", outputs=[],
    )
    treatment["inputs"] = [{**waste_output, "id": "in-waste", "direction": "input",
                            "amount": treatment_batch, "isProduct": True}]
    treatment["emissions"][0]["amount"] = 5.0 * treatment_batch
    graph["exchanges"][0].update(
        sourceHandle="out:out-waste", targetHandle="in:in-waste", flowUuid="flow-waste", flowName="waste",
        quantityMode="single" if mode == "balanced" else "dual", amount=0.4,
        providerAmount=0.4, consumerAmount=treatment_batch,
    )
    catalog = json.loads((case_dir / "seed_catalog.json").read_text(encoding="utf-8"))
    catalog["flows"].append({**catalog["flows"][0], "flow_uuid": "flow-waste", "flow_name": "waste",
                             "flow_type": "Waste flow"})
    return graph, catalog


@pytest.mark.parametrize("mode,treatment_batch", [("balanced", 0.4), ("normalized", 2.0)])
def test_waste_treatment_follows_waste_generated_per_product(
    client, solver_url, tmp_path, mode, treatment_batch, monkeypatch,
):
    graph, catalog = _waste_case(mode, treatment_batch)
    with _db_module.SessionLocal() as db:
        seed_catalog(db, catalog)

    project = client.post("/api/projects", json={"name": "Foreground waste treatment"})
    assert project.status_code == 200, project.text
    project_id = project.json()["project_id"]
    version = client.post(f"/api/projects/{project_id}/versions", json={"graph": graph})
    assert version.status_code == 200, version.text
    reopened = client.get(f"/api/projects/{project_id}/versions/1")
    assert reopened.status_code == 200, reopened.text
    result = _run_saved_version(client, project_id, 1, reopened.json()["graph"])
    snapshot = result["tiangong_like_input"]
    link, = snapshot["links"]
    _ensure_embedded_solver_core()
    matrix_builder = import_module("app.core.matrix_builder")
    matrices = matrix_builder.build_matrices_from_snapshot(snapshot)
    lcia = result["lci_result"]
    climate = _indicator_index_by_category(lcia["indicator_index"], "climate change")
    product_value, = lcia["product_values"][climate]
    (tmp_path / f"waste-treatment-{mode}.json").write_text(json.dumps({
        "functional_unit": snapshot["model"]["functional_unit"],
        "link": link,
        "technosphere": matrices["A"],
        "biosphere": matrices["B"],
        "climate_change_per_kg": product_value,
    }, indent=2), encoding="utf-8")

    assert product_value == pytest.approx(3.0)
    assert (link["provider_process_uuid"], link["consumer_process_uuid"]) == ("proc-b", "proc-a")
    assert link["provider_product_exchange_id"] == "node-b::in-waste"
    technosphere = {(row["row"], row["col"]): row["value"] for row in matrices["A"]["data"]}
    assert technosphere == pytest.approx({("proc-a", "proc-a"): 1.0, ("proc-b", "proc-b"): 1.0,
                                         ("proc-b", "proc-a"): -0.2})
    biosphere = {row["col"]: row["value"] for row in matrices["B"]["data"]}
    assert biosphere == pytest.approx({"proc-a": 2.0, "proc-b": 5.0})

    if mode == "normalized":
        def missing_embedded_core():
            raise RuntimeError("separate solver installation")

        monkeypatch.setattr("app.solver_adapter._ensure_embedded_solver_core", missing_embedded_core)
    monkeypatch.setattr(settings, "debug", True)
    diagnostic = client.post("/debug/solver/check-snapshot", json={"snapshot": snapshot})
    assert diagnostic.status_code == 200, diagnostic.text
    (entry,) = diagnostic.json()["matrix"]["a_matrix_preview"]["non_zero_entries"]
    assert (entry["provider_process_uuid"], entry["consumer_process_uuid"]) == ("proc-b", "proc-a")
    assert entry["value"] == pytest.approx(0.2)


@pytest.mark.parametrize("layer", ["full", "canvas", "scientific"])
def test_tidas_waste_input_reference_and_separate_treatment_batch(
    client, solver_url, tmp_path, licensed_ghg_package_path, layer,
):
    graph, catalog = _waste_case("normalized", 2.0)
    graph["nodes"][0]["outputs"][1].update(amount=400.0, unit="g")
    graph["exchanges"][0].update(providerAmount=400.0, provider_unit="g", consumer_unit="kg", amount=2.0)
    catalog["unit_definitions"].append({
        "unit_group": "Units of mass", "unit_name": "g", "factor_to_reference": 0.001, "is_reference": False,
    })
    with _db_module.SessionLocal() as db:
        seed_catalog(db, catalog)
    project = client.post("/api/projects", json={"name": "Waste treatment TIDAS"}).json()["project_id"]
    saved = client.post(f"/api/projects/{project}/versions", json={"graph": graph})
    assert saved.status_code == 200, saved.text
    exported = client.post("/api/export/tidas/bundle", json={"project_id": project, "bundle_mode": "self_contained"})
    assert exported.status_code == 200, exported.text
    original = tmp_path / "treatment.zip"
    original.write_bytes(exported.content)
    package = tmp_path / f"treatment-{layer}.zip"
    references = set()
    with zipfile.ZipFile(original) as source, zipfile.ZipFile(package, "w") as dest:
        for name in source.namelist():
            content = source.read(name)
            if name.startswith("processes/"):
                process = json.loads(content)["processDataSet"]
                ref = process["processInformation"]["quantitativeReference"]["referenceToReferenceFlow"]
                match, = [e for e in process["exchanges"]["exchange"] if e["@dataSetInternalID"] == ref]
                references.add((match["exchangeDirection"], match["referenceToFlowDataSet"]["@refObjectId"]))
            if name.startswith("lifecyclemodels/") and layer != "full":
                model = json.loads(content)
                model["json_tg"].pop("graph")
                model["lifeCycleModelDataSet"]["lifeCycleModelInformation"]["dataSetInformation"].pop("json_tg", None)
                if layer == "scientific":
                    for key in ("json_tg", "xflow_nodes", "xflow_edges", "process_instances", "process_refs"):
                        model.pop(key, None)
                content = json.dumps(model).encode()
            dest.writestr(name, content)
    assert references == {("Output", "flow-intermediate"), ("Input", "flow-waste")}
    copy_id = _import_tidas_project_copy(client, package)
    reopened = client.get(f"/api/projects/{copy_id}/latest").json()
    treatment, = [n for n in reopened["graph"]["nodes"] if n["reference_product_direction"] == "input"]
    metadata = reopened["graph"]["metadata"]
    assert metadata["project_preferences"]["target_product"]["quantity"] == 3
    supplier, = [n for n in reopened["graph"]["nodes"] if n["id"] != treatment["id"]]
    assert metadata["node_positions"][supplier["id"]] != metadata["node_positions"][treatment["id"]]
    assert treatment["reference_product_flow_uuid"] == "flow-waste"
    assert treatment["inputs"][0]["isProduct"]
    assert not any(port["isProduct"] for port in treatment["outputs"])
    edge, = reopened["graph"]["exchanges"]
    assert edge["providerAmount"] == pytest.approx(0.4 if layer == "scientific" else 400)
    assert edge["consumerAmount"] == 2
    result = _run_saved_version(client, copy_id, reopened["version"], reopened["graph"])
    lci = result["lci_result"]
    climate = _indicator_index_by_category(lci["indicator_index"], "climate change")
    # 4 kg direct plus 0.4 / 2 of a 10 kg treatment batch, per 2 kg product.
    assert lci["product_values"][climate] == pytest.approx([3.0])


def _assert_saved_purchase(client, project_id, version, purchase_mj, expected_total):
    reopened = client.get(f"/api/projects/{project_id}/versions/{version}")
    assert reopened.status_code == 200, reopened.text
    graph = reopened.json()["graph"]
    assert graph["functionalUnit"] == "1 item final product"
    assert graph["metadata"]["node_positions"]["node-a"] == {"x": 115, "y": 230}
    (edge,) = graph["exchanges"]
    assert (edge["fromNode"], edge["toNode"]) == ("node-a", "node-b")
    assert graph["nodes"][1]["inputs"][0]["amount"] == purchase_mj

    with _db_module.SessionLocal() as db:
        imported_model = db.get(Model, project_id)
        assert imported_model.reference_product == "final product"
        assert imported_model.functional_unit == "1 item final product"
    response = _run_saved_version(client, project_id, version, graph)
    (link,) = response["tiangong_like_input"]["links"]
    assert link["provider_amount"] == pytest.approx(purchase_mj / 3.6)
    results = response["lci_result"]
    climate = _indicator_index_by_category(results["indicator_index"], "climate change")
    product = results["process_index"].index("proc-b")
    assert results["values"][climate][product] == pytest.approx(expected_total)
    return graph


@pytest.mark.parametrize("generated", [False, True], ids=["ordinary-emission", "carbon-accounting-input"])
def test_purchased_electricity_tidas_roundtrip(client, solver_url, tmp_path, licensed_ghg_package_path, generated):
    _write_purchased_electricity_case(tmp_path, 3.6, 10.4, has_edge_units=True)
    if generated:
        case_path = tmp_path / "case.json"
        case = json.loads(case_path.read_text(encoding="utf-8"))
        manufacturer = case["graph"]["nodes"][1]
        release = manufacturer["emissions"].pop()
        release.update(direction="input", metadata={"generated_by": "carbon_accounting_core"})
        manufacturer["inputs"].append(release)
        case_path.write_text(json.dumps(case), encoding="utf-8")
    with _db_module.SessionLocal() as db:
        source = run_project_case(client, db, tmp_path)
    assert_case_result(source)
    initial = _export_checked_purchased_electricity(client, tmp_path, source["project_id"], 3.6)
    if generated:
        with zipfile.ZipFile(initial) as archive:
            emissions = [
                ex for name in archive.namelist() if name.startswith("processes/")
                for ex in json.loads(archive.read(name))["processDataSet"]["exchanges"]["exchange"]
                if ex["referenceToFlowDataSet"]["@refObjectId"] == REAL_CO2_FOSSIL_FLOW_UUID
                and float(ex["resultingAmount"]) == 10
            ]
        assert [ex["exchangeDirection"] for ex in emissions] == ["Output"]

    # The receiving catalog has standard units and characterization data, but
    # the package must carry the two project-authored product flows itself.
    with _db_module.SessionLocal() as db:
        db.query(FlowRecord).filter(FlowRecord.flow_uuid.in_(["flow-intermediate", "flow-final"])).delete()
        db.commit()
    invalidate_management_caches(flows=True)

    imported_project_id = _import_tidas_project_copy(client, initial)
    graph = _assert_saved_purchase(client, imported_project_id, 1, 3.6, 10.4)
    if generated:
        saved = next(p for p in graph["nodes"][1]["inputs"] if p["id"] == release["id"])
        assert saved["direction"] == "input" and saved["metadata"]["generated_by"] == "carbon_accounting_core"
    graph["nodes"][1]["inputs"][0]["amount"] = 1.8
    graph["exchanges"][0].update(amount=1.8, consumerAmount=1.8, providerAmount=1.8)
    stale = client.post("/api/model/run", json={
        "project_id": imported_project_id, "model_version_id": f"{imported_project_id}:1",
        "graph": graph, "lcia_methods": ["EF v3.1"],
    })
    assert stale.status_code == 409, stale.text
    assert stale.json()["detail"]["code"] == "MODEL_VERSION_EXCHANGE_MISMATCH"
    saved = client.post(f"/api/projects/{imported_project_id}/versions", json={"graph": graph})
    assert saved.status_code == 200, saved.text
    _assert_saved_purchase(client, imported_project_id, 2, 1.8, 10.2)

    updated = _export_checked_purchased_electricity(client, tmp_path, imported_project_id, 1.8)
    returned_project_id = _import_tidas_project_copy(client, updated)
    _assert_saved_purchase(client, returned_project_id, 1, 1.8, 10.2)


@pytest.mark.parametrize("keep_graph", [True, False], ids=["embedded-graph", "scientific-datasets"])
def test_workspace_edit_survives_opaque_graph_and_versioned_unit_conversion(
    client, solver_url, tmp_path, licensed_ghg_package_path, keep_graph,
):
    from app.services.flow_versions import TG_LEGACY_NAMESPACE, TG_LEGACY_VERSION

    _write_purchased_electricity_case(tmp_path, 3.6, 10.4, has_edge_units=True)
    with _db_module.SessionLocal() as db:
        source = run_project_case(client, db, tmp_path)
    original = _export_checked_purchased_electricity(client, tmp_path, source["project_id"], 3.6)
    edited = tmp_path / "edited-in-workspace.zip"
    with zipfile.ZipFile(original) as src, zipfile.ZipFile(edited, "w") as dest:
        for path in src.namelist():
            body = src.read(path)
            if path.startswith("lifecyclemodels/"):
                model = json.loads(body)
                graph = model["json_tg"]["graph"]
                supplier, customer = graph["nodes"]
                for port in (supplier["outputs"][0], customer["inputs"][0]):
                    port.update(flow_source_namespace=TG_LEGACY_NAMESPACE, flow_version=TG_LEGACY_VERSION)
                customer["reference_product_flow_uuid"] = "flow-final"
                # A workspace save updates the canvas but preserves unknown extensions.
                index = next(p["internal_id"] for p in model["process_instances"] if p["node_id"] == customer["id"])
                cell = next(c for c in model["json_tg"]["xflow"]["nodes"] if c["id"] == index)
                cell["position"] = {"x": 711, "y": 236}
                cell["data"].update(targetAmount=2, targetUnit="item")
                purchase = next(p for p in cell["ports"]["items"] if p["id"] == "in-intermediate")
                purchase["data"]["amount"] = 1.8
                if not keep_graph:
                    del model["json_tg"]["graph"]
                    info = model["lifeCycleModelDataSet"]["lifeCycleModelInformation"]["dataSetInformation"]
                    del info["json_tg"]
                body = json.dumps(model).encode()
            dest.writestr(path, body)
    with _db_module.SessionLocal() as db:
        db.query(FlowRecord).filter(FlowRecord.flow_uuid.in_(["flow-intermediate", "flow-final"])).delete()
        db.commit()
    invalidate_management_caches(flows=True)
    pid = _import_tidas_project_copy(client, edited)
    reopened = client.get(f"/api/projects/{pid}/latest").json()["graph"]
    assert reopened["metadata"]["node_positions"]["node-b"] == {"x": 711, "y": 236}
    assert reopened["metadata"]["project_preferences"]["target_product"]["quantity"] == 2
    assert reopened["nodes"][1]["inputs"][0]["amount"] == 1.8
    edge, = reopened["exchanges"]
    assert (edge["providerAmount"], edge["consumerAmount"]) == (1.0, 1.8)
    response = _run_saved_version(client, pid, 1, reopened)
    link, = response["tiangong_like_input"]["links"]
    assert link["provider_unit"] == link["consumer_unit"] == "kWh"
    assert link["consumer_amount"] == pytest.approx(0.5)
    result = response["lci_result"]
    climate = _indicator_index_by_category(result["indicator_index"], "climate change")
    final = next(i for i, row in enumerate(result["product_result_index"]) if row["product_flow_uuid"] == "flow-final")
    assert result["product_values"][climate][final] == pytest.approx(10.2)


def _assert_manual_product_rows(response):
    snapshot = response["tiangong_like_input"]
    (process,) = snapshot["processes"]
    assert process["reference_product_flow_uuid"] == "node-mp::out-b"
    lcia = response["lci_result"]
    climate = _indicator_index_by_category(lcia["indicator_index"], "climate change")
    rows = {
        item["product_flow_uuid"]: (item["is_reference_product"], lcia["product_values"][climate][index])
        for index, item in enumerate(lcia["product_result_index"])
    }
    assert not rows["flow-product-a"][0]
    assert rows["flow-product-b"][0]
    assert rows["flow-product-a"][1] == pytest.approx(1.125)
    assert rows["flow-product-b"][1] == pytest.approx(6.75)
    return rows


def test_multi_product_reference_and_allocation_match_saved_selection(
    client, solver_url, tmp_path, licensed_ghg_package_path,
):
    source_case = CASES_ROOT / "multi_product_same_unit_group"
    for filename in ("seed_catalog.json", "expected.json"):
        (tmp_path / filename).write_bytes((source_case / filename).read_bytes())
    case = json.loads((source_case / "case.json").read_text(encoding="utf-8"))
    graph = case["graph"]
    graph["functionalUnit"] = "1 kg product-b"
    (node,) = graph["nodes"]
    node.update(reference_product_flow_uuid="flow-product-b", reference_product_direction="output")
    for port, fraction in zip(node["outputs"], (0.25, 0.75), strict=True):
        port.update(allocationFactor=fraction, allocationBasis={"method": "manual_factor"})
    (tmp_path / "case.json").write_text(json.dumps(case), encoding="utf-8")

    with _db_module.SessionLocal() as db:
        source = run_project_case(client, db, tmp_path)
    assert_case_result(source)
    source_rows = _assert_manual_product_rows(source["response"])

    exported = client.post("/api/export/tidas/bundle", json={
        "project_id": source["project_id"], "bundle_mode": "self_contained",
    })
    assert exported.status_code == 200, exported.text
    package = tmp_path / "multi-product-allocation.zip"
    package.write_bytes(exported.content)
    with zipfile.ZipFile(package) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        (entry,) = [row for row in manifest["entries"] if row["table"] == "processes"]
        process_doc = json.loads(archive.read(entry["file_path"]))
        process_data = process_doc["processDataSet"]
    ref_id = process_data["processInformation"]["quantitativeReference"]["referenceToReferenceFlow"]
    (reference,) = [row for row in process_data["exchanges"]["exchange"] if row["@dataSetInternalID"] == ref_id]
    assert reference["referenceToFlowDataSet"]["@refObjectId"] == "flow-product-b"
    allocations = {
        row["referenceToFlowDataSet"]["@refObjectId"]: float(row["allocations"]["allocation"]["@allocatedFraction"])
        for row in process_data["exchanges"]["exchange"] if "allocations" in row
    }
    assert allocations == {"flow-product-a": 25.0, "flow-product-b": 75.0}
    flat = process_doc["json_tg"]["exchanges"]
    assert [row["flow_uuid"] for row in flat if row.get("is_reference_flow")] == ["flow-product-b"]
    assert {row["flow_uuid"]: row["allocatedFraction"] for row in flat if row.get("is_product")} == {
        "flow-product-a": 0.25, "flow-product-b": 0.75,
    }

    imported_project_id = _import_tidas_project_copy(client, package)
    reopened = client.get(f"/api/projects/{imported_project_id}/versions/1")
    assert reopened.status_code == 200, reopened.text
    imported_rows = _assert_manual_product_rows(
        _run_saved_version(client, imported_project_id, 1, reopened.json()["graph"]),
    )
    # A port ID and its flow UUID are equivalent, but changing the reference
    # product must not relabel the saved result even if both intensities match.
    by_port = deepcopy(reopened.json()["graph"])
    node = by_port["nodes"][0]
    node["reference_product_flow_uuid"] = next(
        port["id"] for port in node["outputs"] if port["flowUuid"] == "flow-product-b"
    )
    _assert_manual_product_rows(_run_saved_version(client, imported_project_id, 1, by_port))
    node["reference_product_flow_uuid"] = "flow-product-a"
    wrong_reference = client.post("/api/model/run", json={
        "project_id": imported_project_id, "model_version_id": f"{imported_project_id}:1",
        "graph": by_port, "lcia_methods": ["EF v3.1"],
    })
    assert wrong_reference.status_code == 409, wrong_reference.text
    assert wrong_reference.json()["detail"]["code"] == "MODEL_VERSION_EXCHANGE_MISMATCH"
    changed = deepcopy(reopened.json()["graph"])
    for port in changed["nodes"][0]["outputs"]:
        if port["flowUuid"] in allocations:
            port["allocationBasis"] = {"method": "quantity"}
    stale = client.post("/api/model/run", json={
        "project_id": imported_project_id, "model_version_id": f"{imported_project_id}:1",
        "graph": changed, "lcia_methods": ["EF v3.1"],
    })
    assert stale.status_code == 409, stale.text
    assert stale.json()["detail"]["code"] == "MODEL_VERSION_EXCHANGE_MISMATCH"
    saved = client.post(f"/api/projects/{imported_project_id}/versions", json={"graph": changed})
    assert saved.status_code == 200 and saved.json()["version"] == 2, saved.text
    updated = client.get(f"/api/projects/{imported_project_id}/versions/2").json()["graph"]
    lci = _run_saved_version(client, imported_project_id, 2, updated)["lci_result"]
    climate = next(i for i, row in enumerate(lci["indicator_index"]) if row["canonical_indicator_key"] == "climate change")
    assert lci["product_values"][climate] == pytest.approx([3.0, 3.0])
    (tmp_path / "multi-product-allocation-results.json").write_text(json.dumps({
        "functional_unit": graph["functionalUnit"],
        "reference_flow": reference["referenceToFlowDataSet"]["@refObjectId"],
        "allocation_pct": allocations,
        "product_rows_reference_flag_and_climate_change": {"before": source_rows, "after": imported_rows},
    }, indent=2), encoding="utf-8")


def test_distinct_suppliers_for_the_same_flow_keep_their_input_ports(
    client, solver_url, tmp_path, licensed_ghg_package_path,
):
    source_case = CASES_ROOT / "chain_two_processes"
    (tmp_path / "seed_catalog.json").write_bytes((source_case / "seed_catalog.json").read_bytes())
    case = json.loads((source_case / "case.json").read_text(encoding="utf-8"))
    graph = case["graph"]
    first_supplier, consumer = graph["nodes"]
    second_supplier = deepcopy(first_supplier)
    second_supplier.update(id="node-c", process_uuid="proc-c", name="second supplier")
    second_supplier["emissions"][0]["amount"] = 1.0
    graph["nodes"].append(second_supplier)
    second_input = deepcopy(consumer["inputs"][0])
    second_input.update(id="second-input", amount=3.0)
    consumer["inputs"].append(second_input)
    second_edge = deepcopy(graph["exchanges"][0])
    second_edge.update(id="edge-c-b", fromNode="node-c", targetHandle="in:second-input",
                       amount=3.0, providerAmount=3.0, consumerAmount=3.0)
    graph["exchanges"].append(second_edge)
    expected = json.loads((source_case / "expected.json").read_text(encoding="utf-8"))
    expected["climate_change"] = 14.0
    expected["snapshot"].update(process_count=3, link_count=2)
    for filename, document in (("case.json", case), ("expected.json", expected)):
        (tmp_path / filename).write_text(json.dumps(document), encoding="utf-8")

    with _db_module.SessionLocal() as db:
        source = run_project_case(client, db, tmp_path)
    assert_case_result(source)
    snapshot = source["response"]["tiangong_like_input"]
    inputs = {
        exchange["exchange_id"]: exchange["amount"] for exchange in snapshot["exchanges"]
        if exchange["process_uuid"] == "proc-b" and exchange["direction"] == "input"
    }
    assert inputs == {"node-b::in-intermediate": 2.0, "node-b::second-input": 3.0}
    supplier_amounts = {link["provider_process_uuid"]: link["consumer_amount"] for link in snapshot["links"]}
    assert supplier_amounts == {"proc-a": 2.0, "proc-c": 3.0}

    exported = client.post("/api/export/tidas/bundle", json={
        "project_id": source["project_id"], "bundle_mode": "self_contained",
    })
    assert exported.status_code == 200, exported.text
    package = tmp_path / "same-flow-distinct-suppliers.zip"
    package.write_bytes(exported.content)
    with zipfile.ZipFile(package) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        (entry,) = [row for row in manifest["entries"] if row["table"] == "lifecyclemodels"]
        lifecycle = json.loads(archive.read(entry["file_path"]))
    instances = lifecycle["lifeCycleModelDataSet"]["lifeCycleModelInformation"]["technology"]["processes"]["processInstance"]
    bindings = {}
    for instance in instances:
        if "connections" in instance:
            output = instance["connections"]["outputExchange"]
            assert output["@id"] == "0"
            assert output["@version"] == "01.01.000"
            bindings[instance["@dataSetInternalID"]] = output["downstreamProcess"]
    assert bindings == {
        "0": {"@id": "1", "@flowUUID": "flow-intermediate", "@exchangeID": "0", "@version": "01.01.000"},
        "2": {"@id": "1", "@flowUUID": "flow-intermediate", "@exchangeID": "1", "@version": "01.01.000"},
    }
    imported_project_id = _import_tidas_project_copy(client, package)
    reopened = client.get(f"/api/projects/{imported_project_id}/versions/1")
    assert reopened.status_code == 200, reopened.text
    imported_graph = reopened.json()["graph"]
    assert [(edge["fromNode"], edge["targetHandle"]) for edge in imported_graph["exchanges"]] == [
        ("node-a", "in:in-intermediate"), ("node-c", "in:second-input"),
    ]
    rerun = _run_saved_version(client, imported_project_id, 1, imported_graph)
    assert_case_result({"response": rerun, "expected": expected})
    lcia = rerun["lci_result"]
    climate = _indicator_index_by_category(lcia["indicator_index"], "climate change")
    consumer_index = lcia["process_index"].index("proc-b")
    (tmp_path / "same-flow-distinct-supplier-results.json").write_text(json.dumps({
        "functional_unit": graph["functionalUnit"],
        "input_amounts_kg": inputs,
        "supplier_amounts_kg": supplier_amounts,
        "lifecycle_bindings": bindings,
        "imported_climate_change_kg_co2e_per_kg": lcia["values"][climate][consumer_index],
    }, indent=2), encoding="utf-8")

    # Exercise the standard lifecycle and Process datasets without any editable
    # graph extensions, as a TIDAS-only receiver would see them.
    scientific = tmp_path / "same-flow-distinct-suppliers-scientific.zip"
    lifecycle.pop("json_tg", None)
    lifecycle.pop("xflow_nodes", None)
    lifecycle.pop("xflow_edges", None)
    lifecycle.pop("process_instances", None)
    lifecycle["lifeCycleModelDataSet"]["lifeCycleModelInformation"]["dataSetInformation"].pop("json_tg", None)
    with zipfile.ZipFile(package) as archive, zipfile.ZipFile(scientific, "w", zipfile.ZIP_DEFLATED) as target:
        for path in archive.namelist():
            body = json.dumps(lifecycle) if path == entry["file_path"] else archive.read(path)
            target.writestr(path, body)

    scientific_project_id = _import_tidas_project_copy(client, scientific)
    reopened = client.get(f"/api/projects/{scientific_project_id}/versions/1")
    assert reopened.status_code == 200, reopened.text
    scientific_graph = reopened.json()["graph"]
    assert scientific_graph["functionalUnit"] == "1 kg final product"
    (consumer_node,) = [node for node in scientific_graph["nodes"] if node["id"] == "node-tidas-instance-1"]
    ports = {port["id"]: port["amount"] for port in consumer_node["inputs"]}
    scientific_supplies = {
        edge["fromNode"]: ports[edge["targetHandle"].removeprefix("in:")]
        for edge in scientific_graph["exchanges"]
    }
    assert scientific_supplies == {
        "node-tidas-instance-0": 2.0, "node-tidas-instance-2": 3.0,
    }
    scientific_result = _run_saved_version(client, scientific_project_id, 1, scientific_graph)
    scientific_expected = {**expected, "target_process_uuid": consumer_node["process_uuid"]}
    assert_case_result({"response": scientific_result, "expected": scientific_expected})
    lcia = scientific_result["lci_result"]
    climate = _indicator_index_by_category(lcia["indicator_index"], "climate change")
    consumer_index = lcia["process_index"].index(consumer_node["process_uuid"])
    (tmp_path / "same-flow-distinct-suppliers-scientific-results.json").write_text(json.dumps({
        "functional_unit": scientific_graph["functionalUnit"],
        "supplier_inputs_kg": scientific_supplies,
        "climate_change_kg_co2e_per_kg": lcia["values"][climate][consumer_index],
    }, indent=2), encoding="utf-8")


def test_reuse_loop_roundtrip_and_singular_feedback(client, solver_url, tmp_path, monkeypatch, licensed_ghg_package_path):
    source_case = CASES_ROOT / "chain_two_processes"
    (tmp_path / "seed_catalog.json").write_bytes((source_case / "seed_catalog.json").read_bytes())
    case = json.loads((source_case / "case.json").read_text(encoding="utf-8"))
    graph = case["graph"]
    upstream, downstream = graph["nodes"]
    reused_product = downstream["outputs"][0]
    upstream["inputs"].append({**reused_product, "id": "reuse-input", "direction": "input", "amount": 0.25, "isProduct": False})
    base_edge = graph["exchanges"][0]
    graph["exchanges"].append({
        **base_edge, "id": "feedback-edge", "fromNode": "node-b", "toNode": "node-a",
        "sourceHandle": "out:out-final", "targetHandle": "in:reuse-input", "flowUuid": "flow-final",
        "flowName": "final product", "amount": 0.25, "providerAmount": 0.25, "consumerAmount": 0.25,
    })
    expected = json.loads((source_case / "expected.json").read_text(encoding="utf-8"))
    expected["climate_change"] = 22.0
    expected["snapshot"]["link_count"] = 2
    for filename, document in (("case.json", case), ("expected.json", expected)):
        (tmp_path / filename).write_text(json.dumps(document), encoding="utf-8")

    with _db_module.SessionLocal() as db:
        source = run_project_case(client, db, tmp_path)
    assert_case_result(source)
    snapshot = source["response"]["tiangong_like_input"]
    _ensure_embedded_solver_core()
    matrix_builder = import_module("app.core.matrix_builder")
    matrix = matrix_builder.build_matrices_from_snapshot(snapshot)["A"]
    coefficients = {(entry["row"], entry["col"]): entry["value"] for entry in matrix["data"]}
    assert coefficients == {("proc-a", "proc-a"): 1.0, ("proc-a", "proc-b"): -2.0,
                            ("proc-b", "proc-a"): -0.25, ("proc-b", "proc-b"): 1.0}

    exported = client.post("/api/export/tidas/bundle", json={
        "project_id": source["project_id"], "bundle_mode": "self_contained",
    })
    assert exported.status_code == 200, exported.text
    package = tmp_path / "reusable-flow-cycle.zip"
    package.write_bytes(exported.content)
    project_id = _import_tidas_project_copy(client, package)
    opened = client.get(f"/api/projects/{project_id}/versions/1")
    assert opened.status_code == 200, opened.text
    imported_graph = opened.json()["graph"]
    imported = _run_saved_version(client, project_id, 1, imported_graph)
    assert_case_result({"response": imported, "expected": expected})

    # Reuse all output on both sides, leaving a singular technosphere matrix.
    for node in imported_graph["nodes"]:
        node["inputs"][0]["amount"] = 1.0
    for edge in imported_graph["exchanges"]:
        edge.update(amount=1.0, providerAmount=1.0, consumerAmount=1.0)
    version = client.post(f"/api/projects/{project_id}/versions", json={"graph": imported_graph})
    assert version.status_code == 200, version.text
    with _db_module.SessionLocal() as db:
        saved = db.query(ModelVersion).filter_by(model_id=project_id, version=2).one()
        request = {
            "project_id": project_id, "model_version_id": saved.id, "graph": imported_graph,
            "lcia_methods": ["EF v3.1"],
        }

    isolated_runtime = tmp_path / "embedded-runtime"
    isolated_runtime.mkdir()
    _write_runtime(isolated_runtime, {REAL_CO2_FOSSIL_FLOW_UUID: 1.0}, method_name="EF v3.1")
    remote_error = client.post("/api/model/run", json=request)
    with monkeypatch.context() as desktop:
        desktop.setattr(settings, "desktop_mode", True)
        desktop.setattr(settings, "public_characterization_only", True)
        desktop.setattr(settings, "nebula_lca_ef31_dir", str(isolated_runtime))
        embedded_error = client.post("/api/model/run", json=request)
    for error in (remote_error, embedded_error):
        assert error.status_code == 422, error.text
        assert error.json()["detail"]["code"] == "TECHNOSPHERE_MATRIX_SINGULAR"
    with _db_module.SessionLocal() as db:
        assert db.query(RunJob).filter_by(model_version_id=request["model_version_id"]).count() == 0

    lcia = imported["lci_result"]
    climate = _indicator_index_by_category(lcia["indicator_index"], "climate change")
    product = lcia["process_index"].index("proc-b")
    (tmp_path / "reusable-flow-cycle-results.json").write_text(json.dumps({
        "functional_unit": snapshot["model"]["functional_unit"],
        "technosphere": matrix,
        "climate_change_kg_co2e_per_kg": lcia["values"][climate][product],
        "singular_errors": {"remote": remote_error.json()["detail"], "embedded": embedded_error.json()["detail"]},
    }, indent=2, ensure_ascii=False), encoding="utf-8")


def test_missing_background_inventory_blocks_calculation_and_incomplete_package(client, tmp_path, licensed_ghg_package_path):
    source_case = CASES_ROOT / "chain_two_processes"
    catalog = json.loads((source_case / "seed_catalog.json").read_text(encoding="utf-8"))
    case = json.loads((source_case / "case.json").read_text(encoding="utf-8"))
    graph = case["graph"]
    graph["nodes"][0].update(node_kind="lci_dataset", lci_role="provider", emissions=[])
    with _db_module.SessionLocal() as db:
        seed_catalog(db, catalog)

    created = client.post("/api/projects", json={"name": "Missing background inventory"})
    assert created.status_code == 200, created.text
    project_id = created.json()["project_id"]
    version = client.post(f"/api/projects/{project_id}/versions", json={"graph": graph})
    assert version.status_code == 200, version.text
    run = client.post("/api/model/run", json={"project_id": project_id, "graph": graph, "lcia_methods": ["EF v3.1"]})
    assert run.status_code == 409, run.text
    run_error = run.json()["detail"]
    assert run_error["code"] == "LCI_BACKGROUND_VECTOR_MISSING"
    assert run_error["process_uuids"] == ["proc-a"]

    export_request = {"project_id": project_id, "bundle_mode": "self_contained"}
    readiness = client.post("/api/export/tidas/bundle/readiness", json=export_request)
    assert readiness.status_code == 200, readiness.text
    assert readiness.json()["can_export"] is False, readiness.text
    (issue,) = [issue for issue in readiness.json()["blocking"] if issue["code"] == "LCI_BACKGROUND_VECTOR_MISSING"]
    assert issue["details"]["process_uuids"] == ["proc-a"]
    assert issue["details"]["node_ids"] == ["node-a"]
    exported = client.post("/api/export/tidas/bundle", json=export_request)
    assert exported.status_code == 400, exported.text
    opened = client.get(f"/api/projects/{project_id}/versions/1")
    assert opened.status_code == 200, opened.text
    (tmp_path / "missing-background-results.json").write_text(json.dumps({
        "calculation_status": run.status_code, "calculation_error": run_error,
        "export_status": exported.status_code, "export_issue": issue,
    }, indent=2, ensure_ascii=False), encoding="utf-8")


# ── PTS single-module smoke test ──────────────────────────────────────────

def test_project_case_pts_single_module_smoke(client, solver_url):
    """PTS smoke: 1 pts_module, 1 product VP, CO2 emission, no secondary process.

    Verifies: PTS seed → version save → /api/model/run → RunJob completes.
    Expected: Climate change = 0.5 (direct CO2 fossil emission).
    """
    db = _db_module.SessionLocal()
    try:
        result = run_project_case(
            client, db, CASES_ROOT / "pts_single_module_smoke", use_pts=True,
        )
        assert_case_result(result)
    finally:
        db.close()


# ── PTS two-module coupled regression ─────────────────────────────────────

def test_project_case_real_pts_two_modules_coupled(client, solver_url):
    """PTS coupling: two coupled PTS modules (diesel + electricity) with inter-supply edges.

    Verifies the full PTS coupling pipeline:
      - 2 pts_module nodes with internal canvases
      - 2 inter-PTS technosphere edges (diesel→electricity, electricity→diesel)
      - Pre-seeded PTS resources / definitions / compile artifacts / external artifacts
      - Dynamic graph hash computation

    Expected results (verified from manual calculation):
      - diesel PTS climate change: 0.9616985845129058
      - electricity PTS climate change: 0.9983347210657786
    """
    db = _db_module.SessionLocal()
    try:
        result = run_project_case(
            client, db, CASES_ROOT / "real_pts_two_modules_coupled", use_pts=True,
            pts_graph_hashes={
                "pts_37e7db4a": "graph-hash-diesel-coupled",
                "pts_66c6ed27": "graph-hash-electricity-coupled",
            },
        )
        assert_case_result(result)
    finally:
        db.close()
