"""Tests for Graph Storage Slim v1 (canvas + node_positions slim).

Verifies:
- Slim storage drops only pure display fields (flow_name_en, display_name_en).
- Root canvas: drops full nodes/edges snapshot, keeps only shell (id/name/kind).
- PTS internal canvas: preserves internal nodes/edges (with port slimming).
- Node positions: drops metadata.node_positions when all nodes have inline position.
- Saving the same graph with identical structure does NOT create a new version.
- Hydrate restores display fields for API responses.
- PTS nodes are saved with shell only.
- Canvas metadata preserved through slim save.
- storage_schema_version marker written.

All tests run against a temporary SQLite database (never lca_demo.db).
"""

import uuid

import pytest

from app.main import app
from app.services.graph_storage import (
    slim_graph_for_storage,
    hydrate_graph_for_api,
    repair_impossible_flow_units,
    repair_tidas_product_flags,
)
from app.database import Base, engine, SessionLocal
from app.models import FlowRecord, FlowVersionRecord, Model, ModelVersion, ReferenceProcess, UnitDefinition, UnitGroup
from app.schemas import HybridGraph
from tests.conftest import _TEST_DB

from sqlalchemy import create_engine as _ce
from sqlalchemy.orm import sessionmaker as _sm

engine._meta = None
del engine
import app.database as _db_module
_db_module.engine = _ce(f"sqlite:///{_TEST_DB}", future=True)
_db_module.SessionLocal = _sm(bind=_db_module.engine, autoflush=False, autocommit=False, future=True)

import app.main as _main_module
_main_module.engine = _db_module.engine
_main_module.SessionLocal = _db_module.SessionLocal

from fastapi.testclient import TestClient


@pytest.fixture(autouse=True)
def setup_db():
    Base.metadata.create_all(bind=_db_module.engine)
    yield
    db = _db_module.SessionLocal()
    try:
        for tbl in ("debug_diagnostics", "run_jobs", "model_versions", "models"):
            if tbl in Base.metadata.tables:
                db.execute(Base.metadata.tables[tbl].delete())
        db.commit()
    finally:
        db.close()


@pytest.fixture()
def client():
    return TestClient(app)


@pytest.fixture()
def project(client):
    resp = client.post("/api/projects", json={"name": f"Test Project {uuid.uuid4().hex[:8]}"})
    assert resp.status_code in (200, 201)
    return resp.json()["project_id"]


# ── helpers ────────────────────────────────────────────────────────────────


def _make_simple_graph_node(process_uuid, name, position=None):
    """No ports → bypasses flow_catalog validation."""
    node = {
        "id": f"node-{process_uuid}",
        "node_kind": "unit_process",
        "mode": "normalized",
        "process_uuid": process_uuid,
        "name": name,
        "location": "CN",
        "reference_product": name,
        "inputs": [],
        "outputs": [],
    }
    if position is not None:
        node["position"] = position
    return node


@pytest.mark.parametrize("mode", ["locked", "editable_clone"])
def test_imported_process_keeps_source_and_edit_mode(client, project, mode):
    source = str(uuid.uuid4())
    instance = str(uuid.uuid4())
    node = _make_simple_graph_node(instance, "Imported process")
    node.update(source_process_uuid=source, import_mode=mode)
    graph = {"functionalUnit": "1 item", "nodes": [node], "exchanges": [], "metadata": {}}
    response = client.post(f"/api/projects/{project}/versions", json={"graph": graph})
    assert response.status_code == 200, response.text
    loaded = client.get(f"/api/projects/{project}/latest").json()["graph"]["nodes"][0]
    assert loaded["process_uuid"] == instance
    assert loaded["source_process_uuid"] == source
    assert loaded["import_mode"] == mode


def _make_graph(process_uuid, name, extra_nodes=None, metadata=None):
    return HybridGraph(
        functionalUnit=name,
        nodes=[_make_simple_graph_node(process_uuid, name)] + (extra_nodes or []),
        exchanges=[],
        metadata=metadata or {
            "canvases": [{"id": "c1", "nodes": [], "exchanges": []}],
            "viewport": {"x": 0, "y": 0, "zoom": 1},
        },
    )


def _make_full_graph_node(process_uuid, name):
    """Graph with flow ports for slim/hydrate unit testing."""
    return {
        "id": f"node-{process_uuid}",
        "node_kind": "unit_process",
        "mode": "normalized",
        "process_uuid": process_uuid,
        "name": name,
        "location": "CN",
        "reference_product": name,
        "inputs": [
            {
                "id": "port-in-1",
                "flowUuid": "flow-carbon-dioxide",
                "name": "二氧化碳",
                "flow_name_en": "Carbon dioxide",
                "display_name_en": "CO2 (air)",
                "unit": "kg",
                "unitGroup": "mass",
                "amount": 1.0,
                "type": "technosphere",
                "direction": "input",
                "dbMapping": "EF31-matched",
                "source_process_name": "Source Proc",
                "source_node_id": "src-node-1",
                "internalExposed": True,
                "reference_product_flow_uuid": "ref-flow-1",
                "legacy_port_id": "legacy-1",
            }
        ],
        "outputs": [
            {
                "id": "port-out-1",
                "flowUuid": "flow-product",
                "name": name,
                "flow_name_en": name,
                "display_name_en": None,
                "unit": "kg",
                "unitGroup": "mass",
                "amount": 1.0,
                "type": "technosphere",
                "direction": "output",
                "isProduct": True,
            }
        ],
    }


def _make_pts_node(pts_uuid, name):
    return {
        "id": f"node-pts-{pts_uuid}",
        "node_kind": "pts_module",
        "mode": "normalized",
        "pts_uuid": pts_uuid,
        "process_uuid": f"pts-proc-{pts_uuid}",
        "name": name,
        "location": "",
        "reference_product": "",
        "inputs": [],
        "outputs": [],
        "metadata": {"compiled_artifact": "should-not-be-saved", "big_data": [1] * 1000},
    }


def test_unpublished_pts_is_editable_but_not_ready_to_run(client, project):
    pts_uuid = str(uuid.uuid4())
    shell = _make_pts_node(pts_uuid, "Draft")
    draft = {"functionalUnit": "1 item", "nodes": [], "exchanges": [], "metadata": {}}
    created = client.put(f"/api/pts/{pts_uuid}", json={
        "project_id": project, "pts_node_id": shell["id"], "name": shell["name"],
        "pts_graph": draft, "shell_node": shell,
    })
    assert created.status_code == 200, created.text
    response = client.post(f"/api/projects/{project}/versions", json={"graph": {**draft, "nodes": [shell]}})
    assert response.status_code == 200, response.text
    loaded = client.get(f"/api/projects/{project}/latest").json()
    assert loaded["project_integrity"]["ok"] is True
    assert loaded["pts_validation"]["ok"] is False
    assert loaded["pts_validation"]["items"][0]["reason"] == "pts_resource_unpublished"
    assert client.post(f"/api/projects/{project}/versions", json={"graph": loaded["graph"]}).status_code == 200


def _make_pts_internal_canvas():
    """Create a PTS internal canvas with real internal nodes."""
    return {
        "id": "canvas-pts-123",
        "name": "PTS Module Internal",
        "kind": "pts_internal",
        "parentPtsNodeId": "node-pts-module-123",
        "nodes": [
            {
                "id": "internal-node-1",
                "node_kind": "unit_process",
                "name": "Internal Step",
                "inputs": [
                    {
                        "id": "ip-1",
                        "flowUuid": "flow-internal-1",
                        "name": "Internal Flow",
                        "flow_name_en": "Internal Flow EN",
                        "display_name_en": "Internal Display",
                        "unit": "kg",
                        "unitGroup": "mass",
                        "amount": 1.0,
                    }
                ],
                "outputs": [],
            }
        ],
        "edges": [
            {"id": "edge-1", "fromNode": "internal-node-1", "toNode": "internal-node-1"}
        ],
    }


# ── unit tests ─────────────────────────────────────────────────────────────


class TestSlimUnit:

    def test_tidas_reference_label_tracks_selected_product_without_losing_aliases(self):
        for label, expected in [("A", "B"), ("", "B"), ("B", "B"), ("自定义名称", "自定义名称")]:
            node = {
                "reference_product_flow_uuid": "flow-b", "reference_product": label,
                "outputs": [
                    {"flowUuid": "flow-a", "name": "A", "allocationFactor": 0.25},
                    {"flowUuid": "flow-b", "name": "B", "allocationFactor": 0.75},
                ],
            }
            graph = {"nodes": [node]}
            repair_tidas_product_flags(graph)
            assert node["reference_product"] == expected
            assert repair_tidas_product_flags(graph) == []

    def test_tidas_product_flags_follow_quantitative_reference_and_explicit_allocation(self):
        graph = {
            "nodes": [{
                "id": "process-1",
                "reference_product_flow_uuid": "ethylene",
                "outputs": [
                    {"flowUuid": "ethylene", "name": "ethylene", "isProduct": True, "allocationFactor": None},
                    {"flowUuid": "propylene", "name": "propylene", "isProduct": True, "allocationFactor": None},
                    {"flowUuid": "butylene", "name": "butylene", "isProduct": True, "allocationFactor": None, "allocationBasis": {"method": "quantity"}},
                    {"flowUuid": "fuel-gas", "name": "fuel gas", "isProduct": False, "allocationFactor": 0.2},
                ],
            }],
        }

        repairs = repair_tidas_product_flags(graph)

        assert repairs == [{"node_id": "process-1", "reference_product_flow_uuid": "ethylene"}]
        assert [port["isProduct"] for port in graph["nodes"][0]["outputs"]] == [True, False, True, True]
        assert graph["nodes"][0]["reference_product_flow_uuid"] == "ethylene"
        assert graph["nodes"][0]["reference_product_direction"] == "output"

    def test_unit_repair_restores_legacy_tidas_allocation_factors(self):
        process_uuid = "legacy-tidas-allocation-process"
        db = _db_module.SessionLocal()
        try:
            db.add(ReferenceProcess(
                process_uuid=process_uuid,
                process_name="Legacy TIDAS allocation",
                process_json={
                    "exchanges": [
                        {
                            "direction": "output",
                            "flow_uuid": "mass-product",
                            "tidasAllocationPresent": True,
                            "tidasAllocatedFraction": 1.0,
                        },
                        {
                            "direction": "output",
                            "flow_uuid": "energy-product",
                            "tidasAllocationPresent": True,
                            "tidasAllocatedFraction": 3.0,
                        },
                    ],
                },
            ))
            db.commit()
            graph = {
                "nodes": [{
                    "id": "legacy-node",
                    "process_uuid": process_uuid,
                    "inputs": [],
                    "outputs": [
                        {
                            "id": "mass-output",
                            "flowUuid": "mass-product",
                            "type": "technosphere",
                            "unit": "kg",
                            "unitGroup": "Units of mass",
                            "isProduct": True,
                            "allocationFactor": None,
                            "allocationBasis": {"method": "quantity", "source": "tidas_import_policy"},
                        },
                        {
                            "id": "energy-output",
                            "flowUuid": "energy-product",
                            "type": "technosphere",
                            "unit": "MJ",
                            "unitGroup": "Units of energy",
                            "isProduct": True,
                            "allocationFactor": None,
                            "allocationBasis": {"method": "quantity", "source": "tidas_import_policy"},
                        },
                    ],
                }],
            }

            repairs = repair_impossible_flow_units(graph, db)

            assert repairs == [{
                "node_id": "legacy-node",
                "process_uuid": process_uuid,
                "repair": "tidas_allocation_factors",
            }]
            assert [port["allocationFactor"] for port in graph["nodes"][0]["outputs"]] == [0.25, 0.75]
            assert all(
                port["allocationBasis"]["source"] == "tidas_allocated_fraction"
                for port in graph["nodes"][0]["outputs"]
            )
        finally:
            db.close()

    def test_unit_repair_keeps_legacy_project_unit_when_catalog_changed(self):
        flow_uuid = "diesel-reference-unit-regression"
        process_uuid = "diesel-provider-regression"
        db = _db_module.SessionLocal()
        try:
            if not db.query(UnitDefinition).filter_by(unit_group="Units of mass", unit_name="kg").first():
                db.add(UnitDefinition(
                    unit_group="Units of mass",
                    unit_name="kg",
                    factor_to_reference=1.0,
                    is_reference=True,
                ))
            db.add(FlowRecord(
                flow_uuid=flow_uuid,
                flow_name="Diesel",
                flow_type="Product flow",
                default_unit="MJ",
                unit_group="Units of energy",
                source="tiangong",
                tidas_unit_group="Units of energy",
            ))
            db.add(ReferenceProcess(
                process_uuid=process_uuid,
                process_name="Diesel provider",
                process_json={
                    "exchanges": [{
                        "flow_uuid": flow_uuid,
                        "direction": "output",
                        "unit": "kg",
                        "unit_group": "Units of mass",
                    }],
                },
            ))
            db.commit()
            graph = {
                "nodes": [{
                    "id": "diesel-node",
                    "process_uuid": process_uuid,
                    "inputs": [],
                    "outputs": [{
                        "id": "diesel-output",
                        "flowUuid": flow_uuid,
                        "unit": "kg",
                        "unitGroup": "Units of mass",
                        "type": "technosphere",
                        "isProduct": True,
                    }],
                }],
            }

            repairs = repair_impossible_flow_units(graph, db, apply_catalog_updates=True)

            assert repairs == []
            assert graph["nodes"][0]["outputs"][0]["unit"] == "kg"
            assert graph["nodes"][0]["outputs"][0]["unitGroup"] == "Units of mass"
            flow = db.get(FlowRecord, flow_uuid)
            assert flow.default_unit == "MJ"
            assert flow.unit_group == "Units of energy"
            assert flow.tidas_unit_group == "Units of energy"
        finally:
            db.rollback()
            db.query(ReferenceProcess).filter(ReferenceProcess.process_uuid == process_uuid).delete()
            db.query(FlowRecord).filter(FlowRecord.flow_uuid == flow_uuid).delete()
            db.commit()
            db.close()
    """Unit tests for slim/hydrate logic."""

    def test_slim_drops_display_fields_only(self):
        """Slim should keep modeling fields but drop flow_name_en/display_name_en."""
        graph = HybridGraph(
            functionalUnit="test",
            nodes=[_make_full_graph_node("proc-1", "Test Process")],
            exchanges=[],
            metadata={},
        )
        slim = slim_graph_for_storage(graph.model_dump(mode="python"))

        # Metadata marker
        assert slim["metadata"]["storage_schema_version"] == "graph_slim_v1"

        # Port: display fields dropped
        port = slim["nodes"][0]["inputs"][0]
        assert "flow_name_en" not in port
        assert "display_name_en" not in port

        # Port: modeling fields preserved
        assert port["flowUuid"] == "flow-carbon-dioxide"
        assert port["name"] == "二氧化碳"
        assert port["unit"] == "kg"
        assert port["unitGroup"] == "mass"
        assert port["amount"] == 1.0
        assert port["dbMapping"] == "EF31-matched"
        assert port["source_process_name"] == "Source Proc"
        assert port["source_node_id"] == "src-node-1"
        assert port["internalExposed"] is True
        assert port["reference_product_flow_uuid"] == "ref-flow-1"

    def test_slim_preserves_pts_shell_only(self):
        """PTS nodes should only save shell fields."""
        pts_node = _make_pts_node("pts-123", "PTS Module")
        graph = HybridGraph(
            functionalUnit="test",
            nodes=[pts_node],
            exchanges=[],
            metadata={},
        )
        slim = slim_graph_for_storage(graph.model_dump(mode="python"))
        slim_node = slim["nodes"][0]

        # Shell fields preserved
        assert slim_node["pts_uuid"] == "pts-123"
        assert slim_node["name"] == "PTS Module"
        # Artifact data NOT saved
        assert "compiled_artifact" not in slim_node
        assert "big_data" not in slim_node

    def test_slim_preserves_source_system_through_hybrid_validation(self):
        """source_system must survive HybridNode validation and slim storage."""
        node_dict = _make_simple_graph_node("proc-src", "Provider Node")
        node_dict["source_system"] = "ecoinvent 4.5"
        node_dict["node_kind"] = "lci_dataset"
        node_dict["lci_role"] = "provider"
        node_dict["hidden"] = True

        graph = HybridGraph(
            functionalUnit="test",
            nodes=[node_dict],
            exchanges=[],
            metadata={},
        )

        # HybridNode validation preserves source_system
        validated = graph.model_dump(mode="python")
        assert validated["nodes"][0]["source_system"] == "ecoinvent 4.5"

        # Slim storage preserves source_system
        slim = slim_graph_for_storage(validated)
        assert slim["nodes"][0]["source_system"] == "ecoinvent 4.5"

        # Hydrate restores source_system
        hydrated = hydrate_graph_for_api(slim, db=None)
        assert hydrated["nodes"][0]["source_system"] == "ecoinvent 4.5"

    def test_slim_hash_deterministic(self):
        """Same graph → same slim → same hash."""
        graph = _make_graph("proc-1", "Test Process")
        slim1 = slim_graph_for_storage(graph.model_dump(mode="python"))
        slim2 = slim_graph_for_storage(graph.model_dump(mode="python"))
        assert slim1 == slim2

    def test_slim_root_canvas_shell_only(self):
        """Root canvas should keep only id/name/kind, no nodes/edges snapshot.

        Uses raw dict to bypass HybridGraph validation (canvases are not part
        of the HybridGraph model schema).
        """
        graph_dict = {
            "functionalUnit": "test",
            "nodes": [
                _make_simple_graph_node("proc-1", "Node A"),
                _make_simple_graph_node("proc-2", "Node B"),
            ],
            "exchanges": [{"id": "top-e", "fromNode": "proc-1", "toNode": "proc-2"}],
            "metadata": {
                "canvases": [
                    {
                        "id": "root",
                        "name": "Product System",
                        "kind": "root",
                        "nodes": [
                            {"id": "x", "name": "x"},
                            {"id": "y", "name": "y"},
                        ],
                        "edges": [
                            {"id": "e-x", "fromNode": "x", "toNode": "y"},
                        ],
                    }
                ],
            },
        }
        slim = slim_graph_for_storage(graph_dict)
        canvas = slim["metadata"]["canvases"][0]

        # Shell fields preserved
        assert canvas["id"] == "root"
        assert canvas["name"] == "Product System"
        assert canvas["kind"] == "root"
        # Full nodes/edges snapshot DROPPED
        assert "nodes" not in canvas or canvas["nodes"] == []
        assert "edges" not in canvas or canvas["edges"] == []

    def test_slim_root_canvas_preserved_when_top_level_edges_missing(self):
        """Legacy graphs may keep root edges only in metadata.canvases."""
        graph_dict = {
            "functionalUnit": "test",
            "nodes": [
                _make_simple_graph_node("proc-1", "Node A"),
                _make_simple_graph_node("proc-2", "Node B"),
            ],
            "exchanges": [],
            "metadata": {
                "canvases": [
                    {
                        "id": "root",
                        "name": "Product System",
                        "kind": "root",
                        "nodes": [
                            _make_simple_graph_node("proc-1", "Node A"),
                            _make_simple_graph_node("proc-2", "Node B"),
                        ],
                        "edges": [
                            {"id": "e-x", "fromNode": "proc-1", "toNode": "proc-2"},
                        ],
                    }
                ],
            },
        }
        slim = slim_graph_for_storage(graph_dict)
        canvas = slim["metadata"]["canvases"][0]

        assert len(canvas.get("nodes") or []) == 2
        assert len(canvas.get("edges") or []) == 1

    def test_slim_pts_internal_canvas_preserved(self):
        """PTS internal canvas should keep nodes/edges but slim port fields."""
        pts_canvas = _make_pts_internal_canvas()
        graph_dict = {
            "functionalUnit": "test",
            "nodes": [_make_simple_graph_node("proc-1", "Main Node")],
            "exchanges": [],
            "metadata": {
                "canvases": [
                    {
                        "id": "root",
                        "name": "Product System",
                        "kind": "root",
                        "nodes": [],
                        "edges": [],
                    },
                    pts_canvas,
                ],
            },
        }
        slim = slim_graph_for_storage(graph_dict)
        canvases = slim["metadata"]["canvases"]

        # Root canvas is shell-only
        root_canvas = [c for c in canvases if c.get("kind") == "root"]
        assert len(root_canvas) == 1
        assert "nodes" not in root_canvas[0] or root_canvas[0].get("nodes") == []

        # PTS internal canvas has nodes
        pts_canvases = [c for c in canvases if c.get("kind") == "pts_internal"]
        assert len(pts_canvases) == 1
        assert "nodes" in pts_canvases[0]
        assert len(pts_canvases[0]["nodes"]) == 1
        # Port display fields slimmed
        port = pts_canvases[0]["nodes"][0]["inputs"][0]
        assert "flow_name_en" not in port
        assert "display_name_en" not in port
        # Core port fields preserved
        assert port["flowUuid"] == "flow-internal-1"
        assert port["name"] == "Internal Flow"
        assert port["unitGroup"] == "mass"
        # Edges preserved
        assert len(pts_canvases[0]["edges"]) == 1

    def test_slim_node_positions_dropped_when_all_have_inline_position(self):
        """If every node has inline position, node_positions should be set to None.

        Uses raw dict because HybridGraph schema drops the position field,
        so only direct dict testing can verify this behavior.
        """
        graph_dict = {
            "functionalUnit": "test",
            "nodes": [
                _make_simple_graph_node("proc-1", "A", position={"x": 100, "y": 200}),
                _make_simple_graph_node("proc-2", "B", position={"x": 300, "y": 400}),
            ],
            "exchanges": [],
            "metadata": {
                "node_positions": {"node-proc-1": {"x": 100, "y": 200}},
                "canvases": [],
            },
        }
        slim = slim_graph_for_storage(graph_dict)
        assert slim["metadata"]["node_positions"] is None

    def test_hydrate_restores_switched_current_unit_group_from_switch(self):
        graph_dict = {
            "functionalUnit": "test",
            "nodes": [
                {
                    **_make_simple_graph_node("proc-1", "A"),
                    "outputs": [
                        {
                            "id": "out-1",
                            "flowUuid": "flow-gas",
                            "name": "gas",
                            "unit": "GJ",
                            "amount": 0.8,
                            "type": "technosphere",
                            "direction": "output",
                            "isProduct": True,
                            "unitGroupSwitch": {
                                "sourceUnitGroup": "Units of mass",
                                "sourceUnit": "kg",
                                "targetUnitGroup": "Units of energy",
                                "targetUnit": "MJ",
                                "factor": 600,
                            },
                        }
                    ],
                }
            ],
            "exchanges": [],
            "metadata": {"storage_schema_version": "graph_slim_v1"},
        }

        hydrated = hydrate_graph_for_api(graph_dict, db=None)

        assert hydrated["nodes"][0]["outputs"][0]["unitGroup"] == "Units of energy"

    def test_repair_only_impossible_legacy_flow_unit_pair(self):
        db = _db_module.SessionLocal()
        flow_uuid = f"legacy-energy-{uuid.uuid4()}"
        try:
            if db.get(UnitGroup, "Units of energy") is None:
                db.add(UnitGroup(name="Units of energy", reference_unit="MJ"))
                db.flush()
            for unit, factor, is_reference in (("MJ", 1.0, True), ("kWh", 3.6, False)):
                exists = (
                    db.query(UnitDefinition)
                    .filter(UnitDefinition.unit_group == "Units of energy", UnitDefinition.unit_name == unit)
                    .first()
                )
                if exists is None:
                    db.add(UnitDefinition(
                        unit_group="Units of energy",
                        unit_name=unit,
                        factor_to_reference=factor,
                        is_reference=is_reference,
                    ))
            db.add(FlowRecord(
                flow_uuid=flow_uuid,
                flow_name="electricity",
                flow_name_en="electricity",
                flow_type="Product flow",
                default_unit="MJ",
                unit_group="Units of energy",
            ))
            db.add(FlowVersionRecord(
                source_namespace="tiangong_open_data",
                flow_uuid=flow_uuid,
                source_version="01.01.000",
                version_label="TIDAS 01.01.000",
                flow_name="electricity",
                flow_type="Product flow",
                default_unit="MJ",
                unit_group="Units of energy",
            ))
            db.commit()

            graph_dict = {
                "functionalUnit": "test",
                "nodes": [{
                    **_make_simple_graph_node("legacy-process", "Legacy process"),
                    "inputs": [
                        {
                            "id": "legacy-invalid",
                            "flowUuid": flow_uuid,
                            "name": "electricity",
                            "unit": "kg",
                            "unitGroup": "Units of energy",
                            "amount": 1,
                            "type": "technosphere",
                            "direction": "input",
                            "flowSourceNamespace": "tiangong_open_data",
                            "flowVersion": "01.01.000",
                        },
                        {
                            "id": "valid-same-group",
                            "flowUuid": flow_uuid,
                            "name": "electricity",
                            "unit": "kWh",
                            "unitGroup": "Units of energy",
                            "amount": 1,
                            "type": "technosphere",
                            "direction": "input",
                            "flowSourceNamespace": "tiangong_open_data",
                            "flowVersion": "01.01.000",
                        },
                        {
                            "id": "legacy-wrong-group",
                            "flowUuid": flow_uuid,
                            "name": "electricity",
                            "unit": "kg",
                            "unitGroup": "Units of mass",
                            "amount": 1,
                            "type": "technosphere",
                            "direction": "input",
                            "flowSourceNamespace": "tiangong_open_data",
                            "flowVersion": "01.01.000",
                        },
                    ],
                }],
                "exchanges": [],
                "metadata": {"storage_schema_version": "graph_slim_v1"},
            }

            repair_impossible_flow_units(graph_dict, db=db)

            assert graph_dict["nodes"][0]["inputs"][0]["unit"] == "MJ"
            assert graph_dict["nodes"][0]["inputs"][0]["unitGroup"] == "Units of energy"
            assert graph_dict["nodes"][0]["inputs"][1]["unit"] == "kWh"
            assert graph_dict["nodes"][0]["inputs"][2]["unit"] == "MJ"
            assert graph_dict["nodes"][0]["inputs"][2]["unitGroup"] == "Units of energy"
        finally:
            db.query(FlowVersionRecord).filter(FlowVersionRecord.flow_uuid == flow_uuid).delete()
            db.query(FlowRecord).filter(FlowRecord.flow_uuid == flow_uuid).delete()
            db.commit()
            db.close()

    def test_slim_node_positions_preserved_when_some_missing_position(self):
        """If any node lacks inline position, node_positions is kept as-is."""
        graph_dict = {
            "functionalUnit": "test",
            "nodes": [
                _make_simple_graph_node("proc-1", "A", position={"x": 100, "y": 200}),
                _make_simple_graph_node("proc-2", "B"),  # no position
            ],
            "exchanges": [],
            "metadata": {
                "node_positions": {"node-proc-1": {"x": 100, "y": 200}},
                "canvases": [],
            },
        }
        slim = slim_graph_for_storage(graph_dict)
        # node_positions should remain unchanged
        assert "node_positions" in slim["metadata"]
        assert slim["metadata"]["node_positions"]["node-proc-1"]["x"] == 100

    def test_slim_node_positions_preserved_when_no_inline_position(self):
        """If nodes have no inline position, node_positions is kept (not safe to slim).

        This tests the actual API scenario where HybridGraph.model_dump drops
        the position field, so slim receives nodes without position.
        """
        # Simulates payload.graph.model_dump() — no position in nodes
        graph_dict = {
            "functionalUnit": "test",
            "nodes": [
                _make_simple_graph_node("proc-1", "A"),  # no position
                _make_simple_graph_node("proc-2", "B"),  # no position
            ],
            "exchanges": [],
            "metadata": {
                "node_positions": {"node-proc-1": {"x": 100, "y": 200}},
                "canvases": [],
            },
        }
        slim = slim_graph_for_storage(graph_dict)
        # node_positions kept because nodes lack inline position
        assert "node_positions" in slim["metadata"]
        assert slim["metadata"]["node_positions"]["node-proc-1"]["x"] == 100


class TestSlimIntegration:
    """Integration tests via API endpoints (no ports → bypass flow validation)."""

    def test_canvases_preserved(self, client, project):
        """Canvas metadata should be preserved through slim save."""
        graph = _make_graph("proc-1", "Canvas Test")
        resp = client.post(f"/api/projects/{project}/versions", json={"graph": graph.model_dump()})
        assert resp.status_code == 200, resp.text

        db = _db_module.SessionLocal()
        try:
            version_record = (
                db.query(ModelVersion)
                .filter(ModelVersion.model_id == project, ModelVersion.version == 1)
                .first()
            )
            stored = version_record.hybrid_graph_json
            # canvases preserved
            assert "canvases" in stored["metadata"]
            assert "viewport" in stored["metadata"]
        finally:
            db.close()

    def test_display_only_changes_no_new_version(self, client, project):
        """Saving same graph structure should not create a new version."""
        graph1 = _make_graph("proc-1", "Display Test")
        resp1 = client.post(f"/api/projects/{project}/versions", json={"graph": graph1.model_dump()})
        assert resp1.status_code == 200
        data1 = resp1.json()
        assert data1["created_new_version"] is True
        version1 = data1["version"]

        graph2 = _make_graph("proc-1", "Display Test")
        resp2 = client.post(f"/api/projects/{project}/versions", json={"graph": graph2.model_dump()})
        assert resp2.status_code == 200
        data2 = resp2.json()
        assert data2["created_new_version"] is False
        assert data2["version"] == version1

    def test_root_canvas_preserved_in_db_when_top_level_edges_missing(self, client, project):
        """Root canvas edges are preserved when top-level exchanges are empty."""
        # Use a canvas node that passes HybridGraph validation.
        # The _normalize_graph_canvases_for_storage validates canvas nodes via
        # HybridGraph.model_validate, so canvas nodes must have required fields.
        graph = HybridGraph(
            functionalUnit="Root Canvas Test",
            nodes=[
                _make_simple_graph_node("proc-root-1", "Root Node 1"),
            ],
            exchanges=[],
            metadata={
                "canvases": [
                    {
                        "id": "root",
                        "name": "Product System",
                        "kind": "root",
                        "nodes": [
                            {
                                "id": "canvas-node-1",
                                "name": "canvas-node-1",
                                "node_kind": "unit_process",
                                "mode": "normalized",
                                "process_uuid": "canvas-proc-1",
                                "location": "US",
                                "reference_product": "canvas-node-1",
                                "inputs": [],
                                "outputs": [],
                            },
                        ],
                        "edges": [
                            {"id": "e-1", "fromNode": "canvas-node-1", "toNode": "canvas-node-1"},
                        ],
                    },
                ],
                "viewport": {"x": 0, "y": 0, "zoom": 1},
            },
        )
        resp = client.post(f"/api/projects/{project}/versions", json={"graph": graph.model_dump()})
        assert resp.status_code == 200, resp.text

        db = _db_module.SessionLocal()
        try:
            version_record = (
                db.query(ModelVersion)
                .filter(ModelVersion.model_id == project, ModelVersion.version == 1)
                .first()
            )
            stored = version_record.hybrid_graph_json

            # Root canvas: preserved because this legacy-shaped graph has no
            # top-level exchanges to rebuild from.
            canvases = stored["metadata"]["canvases"]
            root_canvas = [c for c in canvases if c.get("id") == "root"]
            assert len(root_canvas) == 1
            rc = root_canvas[0]
            assert rc["id"] == "root"
            assert rc["kind"] == "root"
            assert rc["name"] == "Product System"
            assert len(rc.get("nodes") or []) == 1
            assert len(rc.get("edges") or []) == 1

            # schema version marker
            assert stored["metadata"]["storage_schema_version"] == "graph_slim_v1"
        finally:
            db.close()

    def test_hydrate_preserves_slim_canvas(self, client, project):
        """Saved graph with root canvas slimmed should still have metadata.canvases.

        The slimmed root canvas has only shell (no nodes/edges). The frontend
        rebuilds root canvas from top-level graph.nodes/graph.exchanges on load.
        """
        graph = HybridGraph(
            functionalUnit="Canvas Slim Test",
            nodes=[_make_simple_graph_node("proc-bc-1", "BC Node")],
            exchanges=[],
            metadata={
                "canvases": [
                    {
                        "id": "root",
                        "name": "Product System",
                        "kind": "root",
                        "nodes": [
                            {
                                "id": "x",
                                "name": "x",
                                "node_kind": "unit_process",
                                "mode": "normalized",
                                "process_uuid": "proc-x",
                                "location": "CN",
                                "reference_product": "x",
                                "inputs": [],
                                "outputs": [],
                            },
                        ],
                        "edges": [
                            {"id": "e-x", "fromNode": "x", "toNode": "x"},
                        ],
                    }
                ],
            },
        )
        resp = client.post(f"/api/projects/{project}/versions", json={"graph": graph.model_dump()})
        assert resp.status_code == 200, resp.text

        db = _db_module.SessionLocal()
        try:
            version_record = (
                db.query(ModelVersion)
                .filter(ModelVersion.model_id == project, ModelVersion.version == 1)
                .first()
            )
            stored = version_record.hybrid_graph_json
            # New format: storage_schema_version marker
            assert stored["metadata"]["storage_schema_version"] == "graph_slim_v1"
            # Root canvas preserved because there are no top-level exchanges.
            canvases = stored["metadata"]["canvases"]
            root_canvas = [c for c in canvases if c.get("id") == "root"]
            assert len(root_canvas) == 1
            assert len(root_canvas[0].get("nodes") or []) == 1
            assert len(root_canvas[0].get("edges") or []) == 1
        finally:
            db.close()
