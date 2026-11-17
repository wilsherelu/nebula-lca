"""Phase 1: publish one frozen project ModelVersion as a reusable PTS."""

from __future__ import annotations

import copy
import hashlib
import json
import uuid
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import app.database as _db_module
from app import solver_adapter
from app.api.pts import _pts_api_router, _pts_base_router
from app.database import Base
from app.models import (
    FlowRecord,
    Model,
    ModelVersion,
    PtsCompileArtifact,
    PtsDefinition,
    PtsExternalArtifact,
    PtsResource,
)
from app.services.catalog_cache import invalidate_management_caches
from app.services.graph_contract import _normalize_graph_json_for_storage
from app.services.graph_storage import (
    compute_graph_hash_from_slim_graph,
    slim_graph_for_storage,
)
from app.services.project_pts_publication import (
    ProjectPtsGraphError,
    build_project_version_pts_graph,
)
from app.services import pts_operations as _po
from app.services import pts_resources as _pr
from app.schemas import HybridGraph
from project_case_runner import load_case, seed_catalog, seed_pts_tables


CASES_ROOT = Path(__file__).resolve().parent / "fixtures" / "project_cases"
COUPLED_CASE = CASES_ROOT / "real_pts_two_modules_coupled"
CO2_FOSSIL = "08a91e70-3ddc-11dd-923d-0050c2490048"
DIESEL = "flow-diesel"
ELECTRICITY = "flow-electricity"
NATURAL_GAS = "flow-natural-gas"


# ── fixtures ────────────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def setup_db(monkeypatch):
    Base.metadata.drop_all(bind=_db_module.engine)
    Base.metadata.create_all(bind=_db_module.engine)
    invalidate_management_caches(projects=True, flows=True, reference_processes=True, stats=True)
    # Use the real embedded solver core; nothing in these tests mocks compile output.
    monkeypatch.setattr(solver_adapter.settings, "desktop_mode", True)
    yield
    db = _db_module.SessionLocal()
    try:
        for model in (
            PtsExternalArtifact,
            PtsCompileArtifact,
            PtsDefinition,
            PtsResource,
            ModelVersion,
            Model,
        ):
            db.query(model).delete()
        db.commit()
    finally:
        db.close()
    invalidate_management_caches(projects=True, flows=True, reference_processes=True, stats=True)


@pytest.fixture()
def client():
    # Importing ``app.main`` would drag in optional ingestion dependencies
    # (pandas) that this suite does not need; the PTS routers are self-contained.
    application = FastAPI()
    application.include_router(_pts_base_router)
    application.include_router(_pts_api_router)
    return TestClient(application)


def _seed_catalog(db) -> None:
    seed_catalog(db, load_case(COUPLED_CASE)["seed_catalog"])
    db.merge(
        FlowRecord(
            flow_uuid=NATURAL_GAS,
            flow_name="natural gas",
            flow_type="Product flow",
            default_unit="kg",
            unit_group="Units of mass",
            source="test",
            is_custom=False,
        )
    )
    db.commit()
    invalidate_management_caches(projects=True, flows=True, reference_processes=True, stats=True)


# ── graph helpers ───────────────────────────────────────────────────────────

def _product_port(port_id: str, flow_uuid: str, name: str, unit: str, unit_group: str, amount: float = 1.0) -> dict:
    return {
        "id": port_id,
        "flowUuid": flow_uuid,
        "name": name,
        "unit": unit,
        "unitGroup": unit_group,
        "amount": amount,
        "type": "technosphere",
        "direction": "output",
        "isProduct": True,
    }


def _input_port(port_id: str, flow_uuid: str, name: str, unit: str, unit_group: str, amount: float) -> dict:
    return {
        "id": port_id,
        "flowUuid": flow_uuid,
        "name": name,
        "unit": unit,
        "unitGroup": unit_group,
        "amount": amount,
        "type": "technosphere",
        "direction": "input",
        "isProduct": False,
    }


def _emission_port(port_id: str, amount: float) -> dict:
    return {
        "id": port_id,
        "flowUuid": CO2_FOSSIL,
        "name": "carbon dioxide (fossil)",
        "unit": "kg",
        "unitGroup": "Units of mass",
        "amount": amount,
        "type": "biosphere",
        "direction": "output",
    }


def _node(
    *,
    node_id: str,
    process_uuid: str,
    name: str,
    inputs: list[dict],
    outputs: list[dict],
    emissions: list[dict],
) -> dict:
    return {
        "id": node_id,
        "node_kind": "unit_process",
        "mode": "normalized",
        "process_uuid": process_uuid,
        "name": name,
        "location": "GLO",
        "reference_product": outputs[0]["name"] if outputs else "",
        "inputs": inputs,
        "outputs": outputs,
        "emissions": emissions,
    }


def _source_graph(*, diesel_emission: float = 0.5, electricity_2_emission: float = 0.3) -> dict:
    return {
        "functionalUnit": "1 kg diesel",
        "nodes": [
            _node(
                node_id="node-diesel",
                process_uuid="process-diesel",
                name="Diesel production",
                inputs=[],
                outputs=[_product_port("out-diesel", DIESEL, "diesel", "kg", "Units of mass")],
                emissions=[_emission_port("em-diesel", diesel_emission)],
            ),
            _node(
                node_id="node-electricity",
                process_uuid="process-electricity",
                name="Electricity production",
                inputs=[_input_port("in-natural-gas", NATURAL_GAS, "natural gas", "kg", "Units of mass", 0.1)],
                outputs=[_product_port("out-electricity", ELECTRICITY, "electricity", "kWh", "Units of energy")],
                emissions=[_emission_port("em-electricity", 0.2)],
            ),
            _node(
                node_id="node-electricity-2",
                process_uuid="process-electricity-2",
                name="Electricity production (alt)",
                inputs=[],
                outputs=[_product_port("out-electricity-2", ELECTRICITY, "electricity", "kWh", "Units of energy")],
                emissions=[_emission_port("em-electricity-2", electricity_2_emission)],
            ),
        ],
        "exchanges": [],
        "metadata": {},
    }


def _no_product_graph() -> dict:
    return {
        "functionalUnit": "1 kg diesel",
        "nodes": [
            _node(
                node_id="node-no-product",
                process_uuid="process-no-product",
                name="No product process",
                inputs=[_input_port("in-diesel", DIESEL, "diesel", "kg", "Units of mass", 0.1)],
                outputs=[],
                emissions=[_emission_port("em-none", 0.1)],
            )
        ],
        "exchanges": [],
        "metadata": {},
    }


def _zero_amount_product_graph() -> dict:
    graph = _source_graph()
    graph["nodes"] = [graph["nodes"][0]]
    graph["nodes"][0]["outputs"][0]["amount"] = 0.0
    return graph


def _normalized_slim(graph: dict) -> tuple[dict, dict, str]:
    normalized = _normalize_graph_json_for_storage(copy.deepcopy(graph))
    slim = slim_graph_for_storage(normalized)
    graph_hash = compute_graph_hash_from_slim_graph(slim)
    return normalized, slim, graph_hash


def _create_project(db, name: str = "Project") -> str:
    project_id = str(uuid.uuid4())
    db.add(Model(id=project_id, name=name))
    db.commit()
    return project_id


def _store_version(db, project_id: str, graph: dict, *, version: int = 1) -> ModelVersion:
    normalized, slim, graph_hash = _normalized_slim(graph)
    row = ModelVersion(
        id=str(uuid.uuid4()),
        model_id=project_id,
        version=version,
        graph_hash=graph_hash,
        hybrid_graph_json=slim,
    )
    db.add(row)
    db.commit()
    db.refresh(row)
    return row


def _publish(client: TestClient, project_id: str, version_id: str, *, set_active: bool = True):
    return client.post(
        f"/api/projects/{project_id}/versions/{version_id}/publish-pts",
        json={"set_active": set_active},
    )


def _artifact_rows(db, pts_uuid: str) -> list[PtsExternalArtifact]:
    return (
        db.query(PtsExternalArtifact)
        .filter(PtsExternalArtifact.pts_uuid == pts_uuid)
        .order_by(PtsExternalArtifact.published_version)
        .all()
    )


def _vps_by_flow_and_node(artifact: dict) -> dict[tuple[str, str], dict]:
    return {
        (str(vp.get("reference_product_flow_uuid") or ""), str(vp.get("source_node_id") or "")): vp
        for vp in (artifact.get("virtual_processes") or [])
        if isinstance(vp, dict)
    }


# ── pure builder ────────────────────────────────────────────────────────────

def test_builder_is_pure_stable_and_version_isolated():
    graph = _source_graph()
    snapshot = copy.deepcopy(graph)

    first = build_project_version_pts_graph(project_id="project-a", model_version_id="version-1", graph=graph)
    second = build_project_version_pts_graph(project_id="project-a", model_version_id="version-1", graph=graph)
    other_version = build_project_version_pts_graph(project_id="project-a", model_version_id="version-2", graph=graph)
    other_project = build_project_version_pts_graph(project_id="project-b", model_version_id="version-1", graph=graph)

    assert graph == snapshot, "builder must not mutate the input graph"
    assert first["pts_uuid"] == second["pts_uuid"]
    assert first["pts_node_id"] == second["pts_node_id"]
    assert first["graph"] == second["graph"]
    assert first["source"] == second["source"]
    assert first["pts_uuid"] != other_version["pts_uuid"]
    assert first["pts_uuid"] != other_project["pts_uuid"]

    expected_sha = hashlib.sha256(
        json.dumps(graph, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    assert first["source"]["project_id"] == "project-a"
    assert first["source"]["model_version_id"] == "version-1"
    assert first["source"]["graph_sha256"] == expected_sha


def test_builder_keeps_same_flow_uuid_products_distinct_and_preserves_internal_canvas():
    graph = _source_graph()
    built = build_project_version_pts_graph(
        project_id="project-a",
        model_version_id="version-1",
        graph=graph,
    )
    built_graph = built["graph"]
    shell = built_graph["nodes"][0]
    assert shell["node_kind"] == "pts_module"
    assert shell["pts_uuid"] == built["pts_uuid"]

    electricity_outputs = [port for port in shell["outputs"] if port["flowUuid"] == ELECTRICITY]
    assert len(electricity_outputs) == 2, "same Flow UUID on different products must not merge"
    assert {port["sourceNodeId"] for port in electricity_outputs} == {
        "node-electricity",
        "node-electricity-2",
    }
    assert {port["sourcePortId"] for port in electricity_outputs} == {
        "out-electricity",
        "out-electricity-2",
    }
    assert {port["unit"] for port in electricity_outputs} == {"kWh"}
    assert all(port["isProduct"] and port["internalExposed"] for port in electricity_outputs)
    assert all(port["sourceProcessUuid"] for port in electricity_outputs)

    parsed = HybridGraph.model_validate(built_graph)
    parsed_products = [port for port in parsed.nodes[0].outputs if port.isProduct]
    assert {port.source_node_id for port in parsed_products} == {
        "node-diesel",
        "node-electricity",
        "node-electricity-2",
    }
    assert {port.source_port_id for port in parsed_products} == {
        "out-diesel",
        "out-electricity",
        "out-electricity-2",
    }

    canvases = [c for c in built_graph["metadata"]["canvases"] if c.get("kind") == "pts_internal"]
    assert len(canvases) == 1
    assert canvases[0]["parentPtsNodeId"] == built["pts_node_id"]
    assert canvases[0]["nodes"] == graph["nodes"]
    assert canvases[0]["edges"] == graph["exchanges"]


def test_builder_rejects_empty_no_product_and_invalid_graphs():
    with pytest.raises(ProjectPtsGraphError) as empty:
        build_project_version_pts_graph(project_id="p", model_version_id="v", graph={"nodes": [], "exchanges": []})
    assert "PROJECT_PTS_GRAPH_EMPTY" in str(empty.value)

    with pytest.raises(ProjectPtsGraphError) as no_products:
        build_project_version_pts_graph(project_id="p", model_version_id="v", graph=_no_product_graph())
    assert "PROJECT_PTS_NO_PRODUCTS" in str(no_products.value)

    with pytest.raises(ProjectPtsGraphError) as invalid:
        build_project_version_pts_graph(
            project_id="p",
            model_version_id="v",
            graph={"nodes": ["not-an-object"], "exchanges": []},
        )
    assert "PROJECT_PTS_GRAPH_INVALID" in str(invalid.value)


# ── real SQLite publish / repeat / readback ─────────────────────────────────

def test_publish_persists_real_artifact_and_repeat_returns_same_publication(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        project_id = _create_project(db, "Project A")
        version = _store_version(db, project_id, _source_graph())

        first = _publish(client, project_id, version.id)
        assert first.status_code == 200, first.text
        payload = first.json()
        assert payload["project_id"] == project_id
        assert payload["source"]["project_id"] == project_id
        assert payload["source"]["model_version_id"] == version.id
        assert payload["source"]["graph_sha256"]
        assert payload["set_active"] is True

        artifact = db.query(PtsExternalArtifact).filter(PtsExternalArtifact.id == payload["published_artifact_id"]).one()
        assert artifact.published_version == 1
        assert artifact.artifact_json["source"]["graph_sha256"] == payload["source"]["graph_sha256"]
        assert "pts_graph" not in artifact.artifact_json
        assert "nodes" not in artifact.artifact_json
        assert "exchanges" not in artifact.artifact_json

        resource = db.query(PtsResource).filter(PtsResource.pts_uuid == payload["pts_uuid"]).one()
        assert resource.project_id == project_id
        assert resource.active_published_version == 1
        assert resource.pts_graph_json["nodes"], "internal resource keeps the original graph"
        assert all(node.get("node_kind") != "pts_module" for node in resource.pts_graph_json["nodes"])

        repeat = _publish(client, project_id, version.id)
        assert repeat.status_code == 200, repeat.text
        repeated = repeat.json()
        assert repeated["published_artifact_id"] == payload["published_artifact_id"]
        assert repeated["published_version"] == payload["published_version"]
        assert repeated["source"] == payload["source"]

        assert len(_artifact_rows(db, payload["pts_uuid"])) == 1
        assert (
            db.query(PtsCompileArtifact)
            .filter(PtsCompileArtifact.pts_uuid == payload["pts_uuid"])
            .count()
            == 1
        )
    finally:
        db.close()


def test_publish_product_manifest_and_real_solver_inventories(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        project_id = _create_project(db, "Project A")
        version = _store_version(db, project_id, _source_graph())

        response = _publish(client, project_id, version.id)
        assert response.status_code == 200, response.text
        payload = response.json()
        artifact = db.query(PtsExternalArtifact).filter(PtsExternalArtifact.id == payload["published_artifact_id"]).one()
        artifact_json = artifact.artifact_json

        outputs = artifact_json["external_boundary"]["outputs"]
        assert len(outputs) == 3, "every internal product must be published, including same-Flow-UUID ones"
        electricity_rows = [row for row in outputs if row["flowUuid"] == ELECTRICITY]
        assert len(electricity_rows) == 2
        assert {row["sourceNodeId"] for row in electricity_rows} == {"node-electricity", "node-electricity-2"}

        vps = _vps_by_flow_and_node(artifact_json)

        diesel_vp = vps[(DIESEL, "node-diesel")]
        assert diesel_vp["elementary_flows"][0]["flowUuid"] == CO2_FOSSIL
        assert diesel_vp["elementary_flows"][0]["amount"] == pytest.approx(0.5, rel=1e-12)

        electricity_vp = vps[(ELECTRICITY, "node-electricity")]
        assert electricity_vp["elementary_flows"][0]["amount"] == pytest.approx(0.2, rel=1e-12)
        assert electricity_vp["technosphere_inputs"][0]["flowUuid"] == NATURAL_GAS
        assert electricity_vp["technosphere_inputs"][0]["amount"] == pytest.approx(0.1, rel=1e-12)

        electricity_2_vp = vps[(ELECTRICITY, "node-electricity-2")]
        assert electricity_2_vp["elementary_flows"][0]["amount"] == pytest.approx(0.3, rel=1e-12)
    finally:
        db.close()


@pytest.mark.parametrize("electricity_demand", [0.5, 2.0])
def test_connected_project_inventory_matches_independent_boundary_oracle(client, electricity_demand):
    """One kg diesel needs q kWh: CO2=.5+.2q, external gas=.1q.

    This checks actual upstream propagation, not isolated product emissions.
    The alternate electricity producer must not enter the selected supply path.
    """
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        graph = _source_graph()
        graph["nodes"][0]["inputs"] = [
            _input_port("in-electricity", ELECTRICITY, "electricity", "kWh", "Units of energy", electricity_demand)
        ]
        graph["exchanges"] = [dict(
            id="electricity-to-diesel", fromNode="node-electricity", toNode="node-diesel",
            sourceHandle="out:out-electricity", targetHandle="in:in-electricity",
            flowUuid=ELECTRICITY, flowName="electricity", quantityMode="single",
            amount=electricity_demand, unit="kWh", type="technosphere",
        )]
        project_id = _create_project(db, "Connected production")
        version = _store_version(db, project_id, graph)
        response = _publish(client, project_id, version.id)
        assert response.status_code == 200, response.text
        artifact = db.query(PtsExternalArtifact).filter(
            PtsExternalArtifact.id == response.json()["published_artifact_id"]
        ).one().artifact_json
        diesel = _vps_by_flow_and_node(artifact)[(DIESEL, "node-diesel")]
        co2 = sum(row["amount"] for row in diesel["elementary_flows"] if row["flowUuid"] == CO2_FOSSIL)
        gas = sum(row["amount"] for row in diesel["technosphere_inputs"] if row["flowUuid"] == NATURAL_GAS)
        assert co2 == pytest.approx(0.5 + 0.2 * electricity_demand, rel=1e-12)
        assert gas == pytest.approx(0.1 * electricity_demand, rel=1e-12)
        assert not any(row["flowUuid"] == ELECTRICITY for row in diesel["technosphere_inputs"])
    finally:
        db.close()


def test_publication_storage_failure_leaves_no_partial_records(client, monkeypatch):
    import app.api.pts as routes
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        project_id = _create_project(db, "Atomic publication")
        version = _store_version(db, project_id, _source_graph())
        def fail_resource(**kwargs):
            raise RuntimeError("injected resource persistence failure")
        monkeypatch.setattr(routes, "_upsert_pts_resource_from_definition", fail_resource)
        with pytest.raises(RuntimeError, match="injected resource persistence failure"):
            _publish(client, project_id, version.id)
        db.expire_all()
        for model in (PtsDefinition, PtsCompileArtifact, PtsExternalArtifact, PtsResource):
            assert db.query(model).count() == 0, f"partial {model.__name__} survived failed publication"
    finally:
        db.close()


def test_publish_set_active_false_does_not_activate(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        project_id = _create_project(db, "Project A")
        version = _store_version(db, project_id, _source_graph())

        response = _publish(client, project_id, version.id, set_active=False)
        assert response.status_code == 200, response.text
        payload = response.json()
        resource = db.query(PtsResource).filter(PtsResource.pts_uuid == payload["pts_uuid"]).one()
        assert resource.active_published_version is None
        assert resource.latest_published_version == 1

        activated = _publish(client, project_id, version.id, set_active=True)
        assert activated.status_code == 200, activated.text
        db.refresh(resource)
        assert resource.active_published_version == 1
        assert activated.json()["published_artifact_id"] == payload["published_artifact_id"]
    finally:
        db.close()


# ── error semantics ─────────────────────────────────────────────────────────

def test_publish_missing_version_404_and_cross_project_409(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        project_a = _create_project(db, "Project A")
        project_b = _create_project(db, "Project B")
        version_b = _store_version(db, project_b, _source_graph())

        missing = _publish(client, project_a, str(uuid.uuid4()))
        assert missing.status_code == 404
        assert missing.json()["detail"]["code"] == "MODEL_VERSION_NOT_FOUND"

        wrong_project = _publish(client, project_a, version_b.id)
        assert wrong_project.status_code == 409
        assert wrong_project.json()["detail"]["code"] == "MODEL_VERSION_PROJECT_MISMATCH"
    finally:
        db.close()


def test_publish_no_products_and_compile_failure_leave_no_records(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        project_id = _create_project(db, "Project A")

        no_products_version = _store_version(db, project_id, _no_product_graph(), version=1)
        no_products = _publish(client, project_id, no_products_version.id)
        assert no_products.status_code == 422
        assert no_products.json()["detail"]["code"] == "PROJECT_PTS_NO_PRODUCTS"

        failing_version = _store_version(db, project_id, _zero_amount_product_graph(), version=2)
        failing = _publish(client, project_id, failing_version.id)
        assert failing.status_code == 422
        assert failing.json()["detail"]["code"] == "PROJECT_PTS_COMPILE_FAILED"

        assert db.query(PtsExternalArtifact).count() == 0
        assert db.query(PtsDefinition).count() == 0
        assert db.query(PtsCompileArtifact).count() == 0
        assert db.query(PtsResource).count() == 0
    finally:
        db.close()


def test_exact_publication_binding_rejects_missing_or_conflicting_artifact(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        project_id = _create_project(db, "Project A")
        version = _store_version(db, project_id, _source_graph())
        response = _publish(client, project_id, version.id)
        assert response.status_code == 200, response.text
        published = response.json()
        lookup = dict(db=db, project_id=project_id, pts_uuid=published["pts_uuid"])
        assert _pr._load_pts_active_external_artifact(
            **lookup, artifact_id="missing-artifact", published_version=published["published_version"]
        ) is None
        assert _pr._load_pts_active_external_artifact(
            **lookup, artifact_id=published["published_artifact_id"],
            published_version=published["published_version"] + 1,
        ) is None
    finally:
        db.close()


def test_tampered_source_version_is_rejected_and_old_publication_is_kept(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        project_id = _create_project(db, "Project A")
        version = _store_version(db, project_id, _source_graph())

        published = _publish(client, project_id, version.id)
        assert published.status_code == 200, published.text
        payload = published.json()

        tampered_graph = _source_graph(diesel_emission=0.9)
        tampered_normalized, tampered_slim, tampered_hash = _normalized_slim(tampered_graph)

        # Tamper the stored JSON but leave the recorded graph hash behind.
        version.hybrid_graph_json = tampered_slim
        db.commit()

        rejected = _publish(client, project_id, version.id)
        assert rejected.status_code == 409
        assert rejected.json()["detail"]["code"] == "PROJECT_PTS_SOURCE_VERSION_TAMPERED"

        # Tamper both content and recorded hash: the existing publication source check still wins.
        version.graph_hash = tampered_hash
        db.commit()
        rejected_consistent = _publish(client, project_id, version.id)
        assert rejected_consistent.status_code == 409
        assert rejected_consistent.json()["detail"]["code"] == "PROJECT_PTS_SOURCE_VERSION_TAMPERED"

        rows = _artifact_rows(db, payload["pts_uuid"])
        assert len(rows) == 1
        assert str(rows[0].id) == payload["published_artifact_id"]
        assert int(rows[0].published_version) == payload["published_version"]
        assert rows[0].artifact_json["source"] == payload["source"]

        # HybridGraph normalizes emissions into directional biosphere ports.
        tampered_emission = next(
            port for port in tampered_normalized["nodes"][0]["outputs"]
            if port["flowUuid"] == CO2_FOSSIL and port["type"] == "biosphere"
        )
        assert tampered_emission["amount"] == pytest.approx(0.9)
    finally:
        db.close()


def test_new_source_version_does_not_change_old_publication(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        project_id = _create_project(db, "Project A")
        version_1 = _store_version(db, project_id, _source_graph(diesel_emission=0.5), version=1)
        version_2 = _store_version(db, project_id, _source_graph(diesel_emission=0.7), version=2)

        published_1 = _publish(client, project_id, version_1.id)
        assert published_1.status_code == 200, published_1.text
        first = published_1.json()
        first_artifact = db.query(PtsExternalArtifact).filter(PtsExternalArtifact.id == first["published_artifact_id"]).one()
        first_source = copy.deepcopy(first_artifact.artifact_json["source"])

        published_2 = _publish(client, project_id, version_2.id)
        assert published_2.status_code == 200, published_2.text
        second = published_2.json()
        assert second["pts_uuid"] != first["pts_uuid"]
        assert second["published_artifact_id"] != first["published_artifact_id"]

        db.refresh(first_artifact)
        assert first_artifact.artifact_json["source"] == first_source
        assert len(_artifact_rows(db, first["pts_uuid"])) == 1
        resource_1 = db.query(PtsResource).filter(PtsResource.pts_uuid == first["pts_uuid"]).one()
        resource_2 = db.query(PtsResource).filter(PtsResource.pts_uuid == second["pts_uuid"]).one()
        assert resource_1.active_published_version == 1
        assert resource_2.active_published_version == 1
    finally:
        db.close()


# ── cross-project exact consumption ─────────────────────────────────────────

def _consumer_shell_port(index: int, port: dict) -> dict:
    """A published manifest row is not a full FlowPort; normalise it for the shell."""

    row = dict(port)
    row.setdefault("id", str(row.get("port_key") or row.get("product_key") or f"out_{index}"))
    row.setdefault("type", "technosphere")
    row.setdefault("direction", "output")
    row.setdefault("isProduct", True)
    row["amount"] = float(row.get("amount") or 1.0)
    return row


def _consumer_graph_with_exact_binding(
    *,
    pts_uuid: str,
    artifact_id: str,
    published_version: int,
    outputs: list[dict],
) -> HybridGraph:
    return HybridGraph.model_validate(
        {
            "functionalUnit": "1 kg diesel",
            "nodes": [
                {
                    "id": "consumer-pts-node",
                    "node_kind": "pts_module",
                    "mode": "normalized",
                    "pts_uuid": pts_uuid,
                    "pts_published_artifact_id": artifact_id,
                    "pts_published_version": published_version,
                    "process_uuid": pts_uuid,
                    "name": "Imported published PTS",
                    "location": "GLO",
                    "reference_product": "diesel",
                    "inputs": [],
                    "outputs": [
                        _consumer_shell_port(index, port)
                        for index, port in enumerate(outputs, start=1)
                    ],
                    "emissions": [],
                }
            ],
            "exchanges": [],
            "metadata": {},
        }
    )


def test_project_b_consumes_project_a_exact_published_artifact(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        project_a = _create_project(db, "Project A")
        project_b = _create_project(db, "Project B")
        version_1 = _store_version(db, project_a, _source_graph(diesel_emission=0.5), version=1)

        published_1 = _publish(client, project_a, version_1.id)
        assert published_1.status_code == 200, published_1.text
        first = published_1.json()
        artifact_1 = db.query(PtsExternalArtifact).filter(PtsExternalArtifact.id == first["published_artifact_id"]).one()
        exact_outputs = [
            dict(port)
            for port in artifact_1.artifact_json["external_boundary"]["outputs"]
        ]

        consumer_graph = _consumer_graph_with_exact_binding(
            pts_uuid=first["pts_uuid"],
            artifact_id=first["published_artifact_id"],
            published_version=first["published_version"],
            outputs=exact_outputs,
        )

        rows = _pr._load_published_compile_rows_for_graph(
            db=db,
            project_id=project_b,
            graph=consumer_graph,
        )
        assert len(rows) == 1
        assert rows[0].artifact_json["source"]["graph_sha256"] == first["source"]["graph_sha256"]

        _po._bind_pts_published_versions_for_graph(db=db, project_id=project_b, graph=consumer_graph)
        consumer_node = consumer_graph.nodes[0]
        assert consumer_node.pts_published_artifact_id == first["published_artifact_id"]
        assert consumer_node.pts_published_version == first["published_version"]

        # Publish a newer source version in A and make it active; B must not drift.
        version_2 = _store_version(db, project_a, _source_graph(diesel_emission=0.9), version=2)
        published_2 = _publish(client, project_a, version_2.id, set_active=True)
        assert published_2.status_code == 200, published_2.text
        second = published_2.json()
        assert second["pts_uuid"] != first["pts_uuid"]

        rows_after = _pr._load_published_compile_rows_for_graph(
            db=db,
            project_id=project_b,
            graph=consumer_graph,
        )
        assert len(rows_after) == 1
        assert rows_after[0].artifact_json["source"]["graph_sha256"] == first["source"]["graph_sha256"]

        flattened = _pr.build_flattened_graph_for_run_pts(graph=consumer_graph, compile_rows=rows_after)
        assert all(node.node_kind != "pts_module" for node in flattened.nodes)
        assert len(flattened.nodes) == 3, "three product virtual processes should be materialized in project B"

        source_resource = db.query(PtsResource).filter(PtsResource.pts_uuid == first["pts_uuid"]).one()
        assert source_resource.project_id == project_a, "consumer project must never re-home the source resource"

        # A consumer graph that happens to carry an internal canvas (for example
        # after inspecting/unpacking the shell) must still never overwrite the
        # source project's resource row.
        guarded_graph = consumer_graph.model_copy(deep=True)
        guarded_graph.metadata = {
            "canvases": [
                {
                    "id": f"pts-internal-{first['pts_uuid']}",
                    "kind": "pts_internal",
                    "parentPtsNodeId": "consumer-pts-node",
                    "nodes": [],
                    "edges": [],
                }
            ]
        }
        unchanged_graph = copy.deepcopy(source_resource.pts_graph_json)
        guarded_resource = _pr._upsert_pts_resource_from_graph(
            db=db,
            project_id=project_b,
            graph=guarded_graph,
            pts_node=guarded_graph.nodes[0],
        )
        assert guarded_resource is not None
        assert guarded_resource.project_id == project_a
        db.refresh(source_resource)
        assert source_resource.pts_graph_json == unchanged_graph
    finally:
        db.close()


# ── nested PTS expansion via frozen publications ────────────────────────────

def test_nested_pts_source_uses_frozen_publications_and_real_solver(client):
    db = _db_module.SessionLocal()
    try:
        case = load_case(COUPLED_CASE)
        seed_catalog(db, case["seed_catalog"])
        db.commit()

        project_id = _create_project(db, "Nested Source Project")
        case_graph = copy.deepcopy(case["case"]["graph"])
        for node in case_graph["nodes"]:
            if node["id"] == "node-diesel-pts":
                node["pts_published_artifact_id"] = "ext-artifact-diesel-coupled"
                node["pts_published_version"] = 1
            elif node["id"] == "node-electricity-pts":
                node["pts_published_artifact_id"] = "ext-artifact-electricity-coupled"
                node["pts_published_version"] = 1

        seed_pts_tables(db, copy.deepcopy(case["pts_seed"]["pts_seed"]), project_id)
        version = _store_version(db, project_id, case_graph)

        response = _publish(client, project_id, version.id)
        assert response.status_code == 200, response.text
        payload = response.json()
        assert payload["source"]["nested_pts_expanded"] is True

        artifact = db.query(PtsExternalArtifact).filter(PtsExternalArtifact.id == payload["published_artifact_id"]).one()
        artifact_json = artifact.artifact_json
        outputs = artifact_json["external_boundary"]["outputs"]
        assert sorted(row["flowUuid"] for row in outputs) == [DIESEL, ELECTRICITY]
        assert all(row["sourceNodeId"] for row in outputs)

        vps = list(artifact_json["virtual_processes"])
        assert len(vps) == 2
        by_flow = {vp["reference_product_flow_uuid"]: vp for vp in vps}
        # Same coupled totals as the existing real two-module PTS fixture.
        assert by_flow[DIESEL]["elementary_flows"][0]["amount"] == pytest.approx(
            0.9616985845129058, rel=1e-9
        )
        assert by_flow[ELECTRICITY]["elementary_flows"][0]["amount"] == pytest.approx(
            0.9983347210657786, rel=1e-9
        )

        resource = db.query(PtsResource).filter(PtsResource.pts_uuid == payload["pts_uuid"]).one()
        persisted_nodes = resource.pts_graph_json["nodes"]
        assert all(node.get("node_kind") != "pts_module" for node in persisted_nodes)
        assert len(persisted_nodes) == 2, "nested PTS shells must be fully expanded, not dropped"
    finally:
        db.close()
