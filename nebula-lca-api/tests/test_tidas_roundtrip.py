"""Regression tests for TIDAS export and source-space blocking.

Covers:
1. Single-process TIDAS export preview and ZIP structure.
2. PTS / ecoinvent source-space export blocking.
3. Recalculation of the project created by the TIDAS import endpoint.
"""

from __future__ import annotations

import hashlib
import json
import os
import zipfile
import io
import subprocess
import tempfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import app.database as _db
from app.database import Base
from app.main import app
from app.models import (
    FlowRecord, Model, ModelVersion, ReferenceProcess, RunJob, UnitDefinition, UnitGroup,
    DebugDiagnostic,
)
from app.services.catalog_cache import invalidate_management_caches
from app.tidas_export import _build_lifecycle_process_connections
from project_case_runner import _indicator_index_by_category, solver_server


@pytest.fixture(autouse=True)
def setup_db():
    Base.metadata.drop_all(bind=_db.engine)
    Base.metadata.create_all(bind=_db.engine)
    invalidate_management_caches(projects=True, flows=True, reference_processes=True, stats=True)
    yield
    db = _db.SessionLocal()
    try:
        for model in (RunJob, ModelVersion, Model, ReferenceProcess, FlowRecord, UnitDefinition,
                       UnitGroup, DebugDiagnostic):
            db.query(model).delete()
        db.commit()
    finally:
        db.close()
    invalidate_management_caches(projects=True, flows=True, reference_processes=True, stats=True)
    _db.engine.dispose()


@pytest.fixture()
def client():
    return TestClient(app)


# ── Helpers ──────────────────────────────────────────────────────────────

CO2_FOSSIL_UUID = "08a91e70-3ddc-11dd-923d-0050c2490048"
CHEMICAL_A_UUID = "11111111-2222-4333-8444-555555555555"
CUSTOM_FLOW_UUID = "22222222-3333-4444-8555-666666666666"
TIANGONG_PROCESS_UUID = "33333333-4444-4555-8666-777777777777"


def _seed_basic_catalog(db) -> None:
    """Seed minimal unit groups, definitions, and flows for single-process case."""
    db.add(UnitGroup(name="Units of mass", reference_unit="kg"))
    db.add(UnitGroup(name="Units of energy", reference_unit="MJ"))
    db.add(UnitDefinition(unit_group="Units of mass", unit_name="kg", factor_to_reference=1.0, is_reference=True))
    db.add(UnitDefinition(unit_group="Units of energy", unit_name="MJ", factor_to_reference=1.0, is_reference=True))
    db.add(UnitDefinition(unit_group="Units of energy", unit_name="kWh", factor_to_reference=3.6, is_reference=False))

    db.merge(FlowRecord(
        flow_uuid=CO2_FOSSIL_UUID,
        flow_name="carbon dioxide (fossil) (Mass, kg, Emissions to air, unspecified)",
        flow_type="Elementary flow",
        default_unit="kg",
        unit_group="Units of mass",
        compartment="air",
        source="tiangong",
    ))
    db.merge(FlowRecord(
        flow_uuid="flow-chemical-a",
        flow_name="chemical A",
        flow_type="Product flow",
        default_unit="kg",
        unit_group="Units of mass",
        source="test",
    ))
    db.commit()
    invalidate_management_caches(projects=True, flows=True, reference_processes=True, stats=True)


def test_product_category_is_not_an_environmental_compartment():
    from app.tidas_export import ExportReport, _build_flow_data

    with _db.SessionLocal() as db:
        _seed_basic_catalog(db)
        db.get(FlowRecord, "flow-chemical-a").compartment = "product"
        db.flush()
        report = ExportReport()
        product = _build_flow_data(db, "flow-chemical-a", report)["flowDataSet"]["flowInformation"]
        emission = _build_flow_data(db, CO2_FOSSIL_UUID, report)["flowDataSet"]["flowInformation"]
        assert product["flowType"] == "Product flow"
        assert "compartment" not in product
        assert emission["compartment"] == "air"


def _create_project_with_graph(client, db, graph: dict, name: str = "Test Project") -> str:
    """Helper: create a project and a version, return project_id."""
    resp = client.post("/api/projects", json={
        "name": name,
        "reference_product": "chemical A",
        "functional_unit": "1 kg chemical A",
    })
    assert resp.status_code == 200, resp.text
    project_id = resp.json()["project_id"]

    resp = client.post(f"/api/projects/{project_id}/versions", json={"graph": graph})
    assert resp.status_code == 200, resp.text
    return project_id


def _run_calculation(client, db, project_id: str, graph: dict | None = None) -> dict:
    """Helper: trigger calculation and return the RunJob result."""
    model_version = (
        db.query(ModelVersion)
        .filter(ModelVersion.model_id == project_id)
        .order_by(ModelVersion.version.desc())
        .first()
    )
    assert model_version is not None
    # Get the graph from the stored model version if not provided
    if graph is None:
        hv = model_version.hybrid_graph_json or {}
        graph = hv.get("hybrid_graph_json") or hv

    resp = client.post("/api/model/run", json={
        "project_id": project_id,
        "model_version_id": model_version.id,
        "lcia_methods": ["EF v3.1"],
        "graph": graph,
    })
    assert resp.status_code == 200, resp.text
    run_job = db.get(RunJob, resp.json()["run_id"])
    assert run_job is not None
    assert run_job.status == "completed"
    return resp.json()


def _build_fake_tidas_zip(
    flows: list[dict],
    processes: list[dict],
    models: list[dict] | None = None,
) -> bytes:
    """Build a minimal fake TIDAS ZIP bundle for import testing."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("manifest.json", json.dumps({
            "tidas_version": "1.0",
            "export_date": "2026-01-01T00:00:00Z",
        }))
        for flow in flows:
            uuid = flow.pop("flow_uuid", "")
            zf.writestr(f"flows/{uuid}.xml", json.dumps(flow))
        for proc in processes:
            uuid = proc.pop("process_uuid", "")
            zf.writestr(f"processes/{uuid}.xml", json.dumps(proc))
        if models:
            for model in models:
                uuid = model.pop("model_uuid", "")
                zf.writestr(f"models/{uuid}.xml", json.dumps(model))
        zf.writestr("export_report.json", json.dumps({
            "multi_product_process_count": 0,
            "warnings": [],
            "errors": [],
        }))
    buf.seek(0)
    return buf.getvalue()


# ── TIDAS Export Tests ──────────────────────────────────────────────────

class TestTidasExport:
    """Test TIDAS export endpoints with a minimal single-process project."""

    def test_preview_single_process(self, client):
        """Single-process project can be previewed for TIDAS export."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            graph = {
                "functionalUnit": "1 kg chemical A",
                "nodes": [
                    {
                        "id": "np-1",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-chem-a",
                        "name": "Chemical A Production",
                        "location": "GLO",
                        "reference_product": "chemical A",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-product",
                                "flowUuid": "flow-chemical-a",
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            }
                        ],
                        "emissions": [
                            {
                                "id": "em-co2",
                                "flowUuid": CO2_FOSSIL_UUID,
                                "name": "carbon dioxide (fossil)",
                                "unit": "kg",
                                "amount": 0.5,
                                "type": "biosphere",
                                "direction": "output",
                            }
                        ],
                    }
                ],
                "exchanges": [],
            }
            project_id = _create_project_with_graph(client, db, graph)

            resp = client.post(f"/api/export/tidas/bundle/preview", json={
                "project_id": project_id,
                "bundle_mode": "self_contained",
            })
            assert resp.status_code == 200, resp.text
            data = resp.json()
            assert data["can_export"] is True
            assert data["flow_count"] >= 2  # at least chemical A + CO2
            assert data["process_count"] >= 1
        finally:
            db.close()

    def test_process_geography_inherits_project_geography(self, client):
        """Process export should inherit project geography instead of falling back to GLO."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            graph = {
                "functionalUnit": "1 kg chemical A",
                "nodes": [
                    {
                        "id": "np-1",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-chem-a",
                        "name": "Chemical A Production",
                        "location": "",
                        "reference_product": "chemical A",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-product",
                                "flowUuid": "flow-chemical-a",
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            }
                        ],
                        "emissions": [],
                    }
                ],
                "exchanges": [],
            }
            project_id = _create_project_with_graph(client, db, graph)
            model = db.get(Model, project_id)
            assert model is not None
            model.geography = "CN"
            db.commit()

            resp = client.post("/api/export/tidas/bundle/preview", json={"project_id": project_id})
            assert resp.status_code == 200, resp.text
            warning_messages = [w["message"] for w in resp.json()["warnings"]]
            assert all("Process proc-chem-a missing geography" not in msg for msg in warning_messages)
        finally:
            db.close()

    def test_process_metadata_overrides_project_defaults(self, client):
        """Process metadata is exported from node fields, including reference product selection."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            db.merge(FlowRecord(
                flow_uuid="flow-oil",
                flow_name="oil",
                flow_type="Product flow",
                default_unit="kg",
                unit_group="Units of mass",
                source="test",
            ))
            db.commit()
            graph = {
                "functionalUnit": "1 kg chemical A",
                "nodes": [
                    {
                        "id": "np-1",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-chem-a",
                        "name": "Chemical A Production",
                        "location": "CN-SH",
                        "reference_product": "oil",
                        "reference_product_flow_uuid": "flow-oil",
                        "reference_product_direction": "output",
                        "reference_year": 2024,
                        "time_representativeness": "2024 operating data",
                        "technology_description": "Batch process",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-product",
                                "flowUuid": "flow-chemical-a",
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                                "allocationFactor": 0.4,
                            },
                            {
                                "id": "out-oil",
                                "flowUuid": "flow-oil",
                                "name": "oil",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                                "allocationFactor": 0.6,
                            },
                        ],
                        "emissions": [],
                    }
                ],
                "exchanges": [],
            }
            project_id = _create_project_with_graph(client, db, graph)
            model = db.get(Model, project_id)
            assert model is not None
            model.geography = "CN"
            db.commit()

            resp = client.post("/api/export/tidas/bundle", json={
                "project_id": project_id,
                "bundle_mode": "self_contained",
            })
            assert resp.status_code == 200, resp.text
            with zipfile.ZipFile(io.BytesIO(resp.content), "r") as zf:
                process_name = next(name for name in zf.namelist() if name.startswith("processes/"))
                process_data = json.loads(zf.read(process_name))

            info = process_data["processDataSet"]["processInformation"]
            assert info["geography"]["locationOfOperationSupplyOrProduction"]["@location"] == "CN-SH"
            assert process_data["json_tg"]["location"] == "CN-SH"
            assert info["time"]["common:referenceYear"] == 2024
            assert info["time"]["common:timeRepresentativenessDescription"][0]["#text"] == "2024 operating data"
            assert info["technology"]["technologyDescriptionAndIncludedProcesses"][0]["#text"] == "Batch process"
            assert info["quantitativeReference"]["referenceToReferenceFlow"] == "1"
            assert process_data["processDataSet"]["exchanges"]["exchange"][1]["json_tg"]["originalInternalId"] == "out-oil"
        finally:
            db.close()

    def test_export_single_process(self, client):
        """Export TIDAS bundle for single-process project produces valid ZIP."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            graph = {
                "functionalUnit": "1 kg chemical A",
                "nodes": [
                    {
                        "id": "np-1",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-chem-a",
                        "name": "Chemical A Production",
                        "location": "GLO",
                        "reference_product": "chemical A",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-product",
                                "flowUuid": "flow-chemical-a",
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            }
                        ],
                        "emissions": [],
                    }
                ],
                "exchanges": [],
            }
            project_id = _create_project_with_graph(client, db, graph)

            resp = client.post(f"/api/export/tidas/bundle", json={
                "project_id": project_id,
                "bundle_mode": "self_contained",
            })
            assert resp.status_code == 200
            assert "application/zip" in resp.headers.get("content-type", "")
            zip_bytes = resp.content
            with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
                namelist = zf.namelist()
                assert any(f.startswith("manifest.json") for f in namelist)
                assert any(f.startswith("processes/") for f in namelist)
                assert any(f.startswith("flows/") for f in namelist)
                assert any(f.startswith("flowproperties/") for f in namelist)
                assert any(f.startswith("unitgroups/") for f in namelist)
                assert any(f.startswith("sources/") for f in namelist)
                assert any(f.startswith("contacts/") for f in namelist)
                manifest = json.loads(zf.read("manifest.json"))
                tables = {entry["table"] for entry in manifest["entries"]}
                assert {"flowproperties", "unitgroups", "sources", "contacts"} <= tables
                for entry in manifest["entries"]:
                    if entry["table"] in {"flowproperties", "unitgroups"}:
                        document = json.loads(zf.read(entry["file_path"]))
                        dataset = next(iter(document.values()))
                        publication = dataset["administrativeInformation"]["publicationAndOwnership"]
                        assert entry["version"] == publication["common:dataSetVersion"]
                        assert entry["file_path"] == f'{entry["table"]}/{entry["id"]}_{entry["version"]}.json'
                    elif entry["table"] in {"sources", "contacts"}:
                        assert entry["file_path"].endswith("_01.01.000.json")
        finally:
            db.close()

    def test_export_platform_light_default_excludes_reference_datasets(self, client):
        """Default hybrid ZIP carries local processes and references platform flows."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            db.merge(FlowRecord(
                flow_uuid=CHEMICAL_A_UUID,
                flow_name="chemical A",
                flow_type="Product flow",
                default_unit="kg",
                unit_group="Units of mass",
                source="tiangong",
            ))
            db.commit()
            graph = {
                "functionalUnit": "1 kg chemical A",
                "nodes": [
                    {
                        "id": "np-1",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-chem-a",
                        "name": "Chemical A Production",
                        "location": "GLO",
                        "reference_product": "chemical A",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-product",
                                "flowUuid": CHEMICAL_A_UUID,
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            }
                        ],
                        "emissions": [],
                    }
                ],
                "exchanges": [],
            }
            project_id = _create_project_with_graph(client, db, graph)

            resp = client.post("/api/export/tidas/bundle", json={"project_id": project_id})
            assert resp.status_code == 200, resp.text
            with zipfile.ZipFile(io.BytesIO(resp.content), "r") as zf:
                namelist = set(zf.namelist())
                assert "manifest.json" in namelist
                assert "export_report.json" in namelist
                assert any(name.startswith("processes/") for name in namelist)
                assert any(name.startswith("lifecyclemodels/") for name in namelist)
                assert not any(name.startswith("flows/") for name in namelist)
                assert not any(name.startswith("flowproperties/") for name in namelist)
                assert not any(name.startswith("unitgroups/") for name in namelist)
                assert not any(name.startswith("sources/") for name in namelist)
                assert not any(name.startswith("contacts/") for name in namelist)
                manifest = json.loads(zf.read("manifest.json"))
                assert manifest["counts"]["flows"] == 0
                assert manifest["counts"]["processes"] == 1
                report = json.loads(zf.read("export_report.json"))
                assert report["bundle_mode"] == "tiangong_reference_hybrid"
                assert report["referenced_flow_count"] == 1
                assert report["included_process_count"] == 1
        finally:
            db.close()

    def test_hybrid_references_tidas_process_and_flow(self, client):
        """TIDAS-origin process and flow are only referenced by the lifecycle model."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            db.merge(FlowRecord(
                flow_uuid=CHEMICAL_A_UUID,
                flow_name="chemical A",
                flow_type="Product flow",
                default_unit="kg",
                unit_group="Units of mass",
                source="tiangong",
            ))
            db.merge(ReferenceProcess(
                process_uuid=TIANGONG_PROCESS_UUID,
                process_name="Tiangong chemical A production",
                process_type="unit_process",
                reference_flow_uuid=CHEMICAL_A_UUID,
                source_file="tiangong official package",
            ))
            db.commit()
            graph = {
                "functionalUnit": "1 kg chemical A",
                "nodes": [
                    {
                        "id": "np-platform",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": TIANGONG_PROCESS_UUID,
                        "name": "Tiangong chemical A production",
                        "location": "GLO",
                        "reference_product": "chemical A",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-product",
                                "flowUuid": CHEMICAL_A_UUID,
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            }
                        ],
                    }
                ],
                "exchanges": [],
            }
            project_id = _create_project_with_graph(client, db, graph)

            resp = client.post("/api/export/tidas/bundle", json={"project_id": project_id})
            assert resp.status_code == 200, resp.text
            with zipfile.ZipFile(io.BytesIO(resp.content), "r") as zf:
                namelist = set(zf.namelist())
                assert not any(name.startswith("processes/") for name in namelist)
                assert not any(name.startswith("flows/") for name in namelist)
                assert any(name.startswith("lifecyclemodels/") for name in namelist)
                report = json.loads(zf.read("export_report.json"))
                assert report["referenced_process_count"] == 1
                assert report["included_process_count"] == 0
                assert report["referenced_flow_count"] == 1
                assert report["included_flow_count"] == 0
        finally:
            db.close()

    def test_hybrid_includes_custom_tidas_compatible_flow(self, client):
        """Self-built TIDAS-compatible flows are carried with local processes."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            db.merge(FlowRecord(
                flow_uuid=CUSTOM_FLOW_UUID,
                flow_name="custom product",
                flow_type="Product flow",
                default_unit="kg",
                unit_group="Units of mass",
                source="user_custom",
                is_custom=True,
                tidas_compatible=True,
                tidas_unit_group="Units of mass",
            ))
            db.commit()
            graph = {
                "functionalUnit": "1 kg custom product",
                "nodes": [
                    {
                        "id": "np-custom",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-custom",
                        "name": "Custom process",
                        "location": "GLO",
                        "reference_product": "custom product",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-custom",
                                "flowUuid": CUSTOM_FLOW_UUID,
                                "name": "custom product",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            }
                        ],
                    }
                ],
                "exchanges": [],
            }
            project_id = _create_project_with_graph(client, db, graph)

            resp = client.post("/api/export/tidas/bundle", json={"project_id": project_id})
            assert resp.status_code == 200, resp.text
            with zipfile.ZipFile(io.BytesIO(resp.content), "r") as zf:
                namelist = set(zf.namelist())
                assert any(name.startswith("processes/") for name in namelist)
                assert any(name.startswith(f"flows/{CUSTOM_FLOW_UUID}_") for name in namelist)
                assert not any(name.startswith("flowproperties/") for name in namelist)
                assert not any(name.startswith("unitgroups/") for name in namelist)
                manifest = json.loads(zf.read("manifest.json"))
                assert manifest["counts"]["flows"] == 1
                assert manifest["counts"]["processes"] == 1
                report = json.loads(zf.read("export_report.json"))
                assert report["included_flow_count"] == 1
                assert report["included_process_count"] == 1
        finally:
            db.close()

    def test_hybrid_blocks_custom_flow_without_tidas_compatibility(self, client):
        """Custom flows must be explicitly marked TIDAS-compatible before hybrid export."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            db.merge(FlowRecord(
                flow_uuid=CUSTOM_FLOW_UUID,
                flow_name="custom product",
                flow_type="Product flow",
                default_unit="kg",
                unit_group="Units of mass",
                source="user_custom",
                is_custom=True,
                tidas_compatible=False,
            ))
            db.commit()
            graph = {
                "functionalUnit": "1 kg custom product",
                "nodes": [
                    {
                        "id": "np-custom",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-custom",
                        "name": "Custom process",
                        "location": "GLO",
                        "reference_product": "custom product",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-custom",
                                "flowUuid": CUSTOM_FLOW_UUID,
                                "name": "custom product",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            }
                        ],
                    }
                ],
                "exchanges": [],
            }
            project_id = _create_project_with_graph(client, db, graph)

            resp = client.post("/api/export/tidas/bundle/preview", json={"project_id": project_id})
            assert resp.status_code == 200, resp.text
            payload = resp.json()
            assert payload["can_export"] is False
            assert any("TIDAS-compatible" in error for error in payload["errors"])
        finally:
            db.close()

    def test_lifecycle_model_exports_process_connections(self, client):
        """Graph edges are represented in lifeCycleModel processInstance connections."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            db.merge(FlowRecord(
                flow_uuid=CHEMICAL_A_UUID,
                flow_name="chemical A",
                flow_type="Product flow",
                default_unit="kg",
                unit_group="Units of mass",
                source="tiangong",
            ))
            db.commit()
            graph = {
                "functionalUnit": "1 kg chemical A",
                "nodes": [
                    {
                        "id": "np-a",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-a",
                        "name": "Supplier",
                        "location": "GLO",
                        "reference_product": "chemical A",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-product",
                                "flowUuid": CHEMICAL_A_UUID,
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            }
                        ],
                        "emissions": [],
                    },
                    {
                        "id": "np-b",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-b",
                        "name": "Consumer",
                        "location": "GLO",
                        "reference_product": "chemical A",
                        "inputs": [
                            {
                                "id": "in-product",
                                "flowUuid": CHEMICAL_A_UUID,
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "input",
                            }
                        ],
                        "outputs": [],
                        "emissions": [],
                    },
                ],
                "exchanges": [
                    {
                        "id": "edge-1",
                        "fromNode": "np-a",
                        "toNode": "np-b",
                        "sourcePortId": "out-product",
                        "targetPortId": "in-product",
                        "flowUuid": CHEMICAL_A_UUID,
                        "flowName": "chemical A",
                        "quantityMode": "single",
                        "amount": 1.0,
                        "unit": "kg",
                        "type": "technosphere",
                    }
                ],
            }
            project_id = _create_project_with_graph(client, db, graph)

            resp = client.post("/api/export/tidas/bundle", json={"project_id": project_id})
            assert resp.status_code == 200, resp.text
            with zipfile.ZipFile(io.BytesIO(resp.content), "r") as zf:
                model_name = next(name for name in zf.namelist() if name.startswith("lifecyclemodels/"))
                model_data = json.loads(zf.read(model_name))
            instances = (
                model_data["lifeCycleModelDataSet"]
                ["lifeCycleModelInformation"]["technology"]["processes"]["processInstance"]
            )
            connected = [item for item in instances if item.get("connections")]
            assert len(connected) == 1
            output_exchange = connected[0]["connections"]["outputExchange"]
            assert output_exchange["@flowUUID"] == CHEMICAL_A_UUID
            assert output_exchange["@version"] == "01.01.000"
            assert output_exchange["@id"] == "0"
            assert output_exchange["downstreamProcess"] == {
                "@id": "1",
                "@flowUUID": CHEMICAL_A_UUID,
                "@exchangeID": "0",
                "@version": "01.01.000",
            }
            assert "connections" not in instances[1]
            canvas = model_data["json_tg"]["xflow"]
            edge, = canvas["edges"]
            assert edge["source"] == {"cell": "0", "port": "out-product"}
            assert edge["target"] == {"cell": "1", "port": "in-product"}
            assert edge["data"]["connection"]["outputExchange"]["downstreamProcess"]["@id"] == "1"
            assert [item["node_id"] for item in model_data["process_instances"]] == ["np-a", "np-b"]
            assert [(item["instanceId"], item["id"]) for item in model_data["json_tg"]["submodels"]] == [
                (item["@dataSetInternalID"], item["referenceToProcess"]["@refObjectId"]) for item in instances
            ]
            assert edge["data"]["connection"]["outputExchange"]["@flowUUID"] == CHEMICAL_A_UUID
            supplier, consumer = canvas["nodes"]
            for cell, instance in zip((supplier, consumer), instances):
                assert cell["data"]["id"] == instance["referenceToProcess"]["@refObjectId"]
                assert cell["data"]["version"] == instance["referenceToProcess"]["@version"]
            output, = supplier["ports"]["items"]
            assert output["data"]["exchangeInternalId"] == "0"
            assert output["data"]["quantitativeReference"] is True
        finally:
            db.close()

    def test_lifecycle_model_groups_multiple_downstream_processes_by_output_flow(self, client):
        """One upstream output flow can connect to multiple downstream process instances."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            db.merge(FlowRecord(
                flow_uuid="flow-chemical-b",
                flow_name="chemical B",
                flow_type="Product flow",
                default_unit="kg",
                unit_group="Units of mass",
                source="tiangong",
            ))
            db.merge(FlowRecord(
                flow_uuid=CHEMICAL_A_UUID,
                flow_name="chemical A",
                flow_type="Product flow",
                default_unit="kg",
                unit_group="Units of mass",
                source="tiangong",
            ))
            db.commit()
            base_node = {
                "node_kind": "unit_process",
                "mode": "normalized",
                "location": "GLO",
                "reference_product": "chemical A",
                "emissions": [],
            }
            graph = {
                "functionalUnit": "1 kg chemical A",
                "nodes": [
                    {
                        **base_node,
                        "id": "np-a",
                        "process_uuid": "proc-a",
                        "name": "Supplier",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-product",
                                "flowUuid": CHEMICAL_A_UUID,
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            },
                            {
                                "id": "out-chemical-b",
                                "flowUuid": "flow-chemical-b",
                                "name": "chemical B",
                                "unit": "kg",
                                "amount": 2.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            },
                        ],
                    },
                    {
                        **base_node,
                        "id": "np-b",
                        "process_uuid": "proc-b",
                        "name": "Consumer B",
                        "inputs": [
                            {
                                "id": "in-product-b",
                                "flowUuid": CHEMICAL_A_UUID,
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "input",
                            }
                        ],
                        "outputs": [],
                    },
                    {
                        **base_node,
                        "id": "np-c",
                        "process_uuid": "proc-c",
                        "name": "Consumer C",
                        "inputs": [
                            {
                                "id": "in-product-c",
                                "flowUuid": CHEMICAL_A_UUID,
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "input",
                            },
                            {
                                "id": "in-chemical-b",
                                "flowUuid": "flow-chemical-b",
                                "name": "chemical B",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "input",
                            },
                        ],
                        "outputs": [],
                    },
                ],
                "exchanges": [
                    {
                        "id": "edge-product-b",
                        "fromNode": "np-a",
                        "toNode": "np-b",
                        "flowUuid": CHEMICAL_A_UUID,
                        "flowName": "chemical A",
                        "quantityMode": "single",
                        "amount": 1.0,
                        "unit": "kg",
                        "type": "technosphere",
                    },
                    {
                        "id": "edge-product-c",
                        "fromNode": "np-a",
                        "toNode": "np-c",
                        "flowUuid": CHEMICAL_A_UUID,
                        "flowName": "chemical A",
                        "quantityMode": "single",
                        "amount": 1.0,
                        "unit": "kg",
                        "type": "technosphere",
                    },
                    {
                        "id": "edge-chemical-b-c",
                        "fromNode": "np-a",
                        "toNode": "np-c",
                        "flowUuid": "flow-chemical-b",
                        "flowName": "chemical B",
                        "quantityMode": "single",
                        "amount": 1.0,
                        "unit": "kg",
                        "type": "technosphere",
                    },
                ],
            }
            project_id = _create_project_with_graph(client, db, graph)

            resp = client.post("/api/export/tidas/bundle", json={"project_id": project_id})
            assert resp.status_code == 200, resp.text
            with zipfile.ZipFile(io.BytesIO(resp.content), "r") as zf:
                model_name = next(name for name in zf.namelist() if name.startswith("lifecyclemodels/"))
                model_data = json.loads(zf.read(model_name))
            instances = (
                model_data["lifeCycleModelDataSet"]
                ["lifeCycleModelInformation"]["technology"]["processes"]["processInstance"]
            )
            output_exchanges = instances[0]["connections"]["outputExchange"]
            by_flow = {item["@flowUUID"]: item for item in output_exchanges}
            assert set(by_flow) == {CHEMICAL_A_UUID, "flow-chemical-b"}
            assert by_flow[CHEMICAL_A_UUID]["@id"] == "0"
            assert by_flow["flow-chemical-b"]["@id"] == "1"
            assert all(item["@version"] == "01.01.000" for item in output_exchanges)
            assert by_flow[CHEMICAL_A_UUID]["downstreamProcess"] == [
                {"@id": "1", "@flowUUID": CHEMICAL_A_UUID, "@exchangeID": "0", "@version": "01.01.000"},
                {"@id": "2", "@flowUUID": CHEMICAL_A_UUID, "@exchangeID": "0", "@version": "01.01.000"},
            ]
            assert by_flow["flow-chemical-b"]["downstreamProcess"] == {
                "@id": "2",
                "@flowUUID": "flow-chemical-b",
                "@exchangeID": "1",
                "@version": "01.01.000",
            }
            assert "connections" not in instances[1]
            assert "connections" not in instances[2]
        finally:
            db.close()

    def test_platform_light_lifecycle_model_passes_tidas_validator_smoke(self, client):
        """If configured, validate the exported lifecycle model with isolated tidas-tools."""
        validator_python = os.environ.get("TIDAS_VALIDATE_PYTHON")
        if not validator_python:
            pytest.skip("TIDAS_VALIDATE_PYTHON is not configured")
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            db.merge(FlowRecord(
                flow_uuid=CHEMICAL_A_UUID,
                flow_name="chemical A",
                flow_type="Product flow",
                default_unit="kg",
                unit_group="Units of mass",
                source="tiangong",
            ))
            db.commit()
            graph = {
                "functionalUnit": "1 kg chemical A",
                "nodes": [
                    {
                        "id": "np-a",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-a",
                        "name": "Supplier",
                        "location": "GLO",
                        "reference_product": "chemical A",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-product",
                                "flowUuid": CHEMICAL_A_UUID,
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            }
                        ],
                        "emissions": [],
                    },
                    {
                        "id": "np-b",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-b",
                        "name": "Consumer",
                        "location": "GLO",
                        "reference_product": "chemical A",
                        "inputs": [
                            {
                                "id": "in-product",
                                "flowUuid": CHEMICAL_A_UUID,
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "input",
                            }
                        ],
                        "outputs": [],
                        "emissions": [],
                    },
                ],
                "exchanges": [
                    {
                        "id": "edge-1",
                        "fromNode": "np-a",
                        "toNode": "np-b",
                        "flowUuid": CHEMICAL_A_UUID,
                        "flowName": "chemical A",
                        "quantityMode": "single",
                        "amount": 1.0,
                        "unit": "kg",
                        "type": "technosphere",
                    }
                ],
            }
            project_id = _create_project_with_graph(client, db, graph)

            resp = client.post("/api/export/tidas/bundle", json={"project_id": project_id})
            assert resp.status_code == 200, resp.text
            with tempfile.TemporaryDirectory() as tmpdir:
                with zipfile.ZipFile(io.BytesIO(resp.content), "r") as zf:
                    zf.extractall(tmpdir)
                result = subprocess.run(
                    [
                        validator_python,
                        "-m",
                        "tidas_tools.validate",
                        "--input-dir",
                        tmpdir,
                        "--report-format",
                        "json",
                    ],
                    check=False,
                    capture_output=True,
                    encoding="utf-8",
                    errors="replace",
                    env={**os.environ, "PYTHONUTF8": "1"},
                )
                if result.returncode != 0 and not result.stdout.strip():
                    pytest.skip(f"tidas_tools validator could not run: {result.stderr.strip()}")
                report = json.loads(result.stdout)
            lifecycle_errors = [
                issue for issue in report["issues"]
                if issue["category"] == "lifecyclemodels" and issue["severity"] == "error"
            ]
            if lifecycle_errors and all(issue.get("issue_code") == "validation_error" for issue in lifecycle_errors):
                pytest.skip(f"tidas_tools validator infrastructure failed: {lifecycle_errors[0].get('message')}")
            assert lifecycle_errors == [], json.dumps(lifecycle_errors, ensure_ascii=False, indent=2)
        finally:
            db.close()


class TestTidasExportBlocking:
    """TIDAS export should be blocked for PTS and ecoinvent elementary flows."""

    def test_blocked_for_pts_nodes(self, client):
        """PTS nodes block TIDAS export."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            # Also seed the flow used by the PTS node
            db.merge(FlowRecord(
                flow_uuid="flow-test",
                flow_name="test product",
                flow_type="Product flow",
                default_unit="kg",
                unit_group="Units of mass",
                source="test",
            ))
            db.commit()
            # Create a project with a PTS node
            resp = client.post("/api/projects", json={
                "name": "PTS Project",
                "reference_product": "test",
                "functional_unit": "1 kg test",
            })
            project_id = resp.json()["project_id"]

            resp = client.post(f"/api/projects/{project_id}/versions", json={
                "graph": {
                    "functionalUnit": "1 kg test",
                    "nodes": [
                        {
                            "id": "np-pts",
                            "node_kind": "pts_module",
                            "mode": "normalized",
                            "pts_uuid": "pts-123",
                            "process_uuid": "pts-123",
                            "name": "Test PTS",
                            "location": "GLO",
                            "reference_product": "test",
                            "inputs": [],
                            "outputs": [
                                {
                                    "id": "out-1",
                                    "flowUuid": "flow-test",
                                    "name": "test",
                                    "unit": "kg",
                                    "amount": 1.0,
                                    "type": "technosphere",
                                    "direction": "output",
                                    "isProduct": True,
                                }
                            ],
                            "emissions": [],
                        }
                    ],
                    "exchanges": [],
                }
            })
            assert resp.status_code == 200, resp.text

            resp = client.post(f"/api/export/tidas/bundle/preview", json={
                "project_id": project_id,
            })
            assert resp.status_code == 200, resp.text
            data = resp.json()
            assert data["can_export"] is False
        finally:
            db.close()

    def test_blocked_for_ecoinvent_elementary_flows(self, client):
        """ECoinvent elementary flows block TIDAS export."""
        db = _db.SessionLocal()
        try:
            _seed_basic_catalog(db)
            # Add an ecoinvent-sourced elementary flow
            db.merge(FlowRecord(
                flow_uuid="ecoelem-1",
                flow_name="substance (Mass, kg, Emissions to air, unspecified)",
                flow_type="Elementary flow",
                default_unit="kg",
                unit_group="Units of mass",
                compartment="air",
                source="ecoinvent",  # ecoinvent elementary flow
            ))
            db.commit()

            graph = {
                "functionalUnit": "1 kg chemical A",
                "nodes": [
                    {
                        "id": "np-1",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-1",
                        "name": "Test",
                        "location": "GLO",
                        "reference_product": "chemical A",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-1",
                                "flowUuid": "flow-chemical-a",
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            }
                        ],
                        "emissions": [
                            {
                                "id": "em-1",
                                "flowUuid": "ecoelem-1",
                                "name": "substance",
                                "unit": "kg",
                                "amount": 0.1,
                                "type": "biosphere",
                                "direction": "output",
                            }
                        ],
                    }
                ],
                "exchanges": [],
            }
            project_id = _create_project_with_graph(client, db, graph)

            resp = client.post(f"/api/export/tidas/bundle/preview", json={
                "project_id": project_id,
            })
            assert resp.status_code == 200, resp.text
            data = resp.json()
            assert data["can_export"] is False
        finally:
            db.close()


# ── TIDAS Import Round-trip Tests ──────────────────────────────────────

@pytest.mark.parametrize("bound_ports", [False, True], ids=["edge-identity", "port-identity"])
def test_lifecycle_connection_exports_mapped_flow_at_both_ends(bound_ports):
    instances = [
        {"node_id": "provider", "process_uuid": "upstream", "internal_id": "0"},
        {"node_id": "consumer", "process_uuid": "downstream", "internal_id": "1"},
    ]
    graph = {
        "nodes": [
            {"id": "provider", "outputs": [{"id": "supply", "flowUuid": "supplier-electricity"}]},
            {"id": "consumer", "inputs": [{"id": "demand", "flowUuid": "purchased-electricity"}]},
        ],
        "exchanges": [{
            "fromNode": "provider", "toNode": "consumer",
            "sourceHandle": "out:supply", "targetHandle": "in:demand",
            "flowUuid": "supplier-electricity",
        }],
    }
    if not bound_ports:
        graph["nodes"] = []
        graph["exchanges"][0]["consumer_flow_uuid"] = "purchased-electricity"
    result = _build_lifecycle_process_connections(graph, instances)
    assert result["0"]["outputExchange"] == {
        "@flowUUID": "supplier-electricity",
        "@version": "01.01.000",
        "downstreamProcess": {"@id": "1", "@flowUUID": "purchased-electricity", "@version": "01.01.000"},
    }


@pytest.mark.parametrize("mode", ["empty", "existing", "tampered"])
def test_native_bundle_energy_units(mode):
    from app.services.tidas_import_core import _parse_tidas_bundle_zip, _restore_bundle_unit_groups
    from app.tidas_reference import build_tidas_unit_group_dataset, load_tidas_reference_seed

    group = next(g for g in load_tidas_reference_seed()["unit_groups"] if g["name"] == "Units of energy")
    dataset = build_tidas_unit_group_dataset(group)
    if mode == "tampered":
        units = dataset["unitGroupDataSet"]["unitGroupInformation"]["units"]["unit"]
        next(u for u in units if u["name"] == "kWh")["meanValue"] = "99"
    path = f"unitgroups/{group['uuid']}_01.01.000.json"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        archive.writestr("bundle/manifest.json", json.dumps({
            "format": "tiangong-tidas-package", "version": 2,
            "entries": [{"table": "unitgroups", "id": group["uuid"], "version": "01.01.000", "file_path": path}],
        }))
        archive.writestr("bundle/" + path, json.dumps(dataset))
        for subdir in ("flows", "processes"):
            archive.writestr(f"bundle/{subdir}/rows.json", "[]")
    verified = []
    *_, errors = _parse_tidas_bundle_zip(source_name="energy.zip", raw_bytes=buf.getvalue(),
                                         require_model_file=False, verified_unit_groups=verified)
    assert not errors
    with _db.SessionLocal() as db:
        if mode == "existing":
            db.add(UnitGroup(name=group["name"], reference_unit="kWh"))
            db.flush()
            db.add(UnitDefinition(unit_group=group["name"], unit_name="MJ", factor_to_reference=1 / 3.6))
            db.commit()
        _restore_bundle_unit_groups(db, verified)
        if mode == "tampered":
            assert db.get(UnitGroup, group["name"]) is None
            return
        factors = {row.unit_name: row.factor_to_reference for row in db.query(UnitDefinition).all()}
        if mode == "existing":
            assert factors == {"MJ": 1 / 3.6}
            assert db.get(UnitGroup, group["name"]).reference_unit == "kWh"
        else:
            assert factors["kWh"] / factors["MJ"] == pytest.approx(3.6)
            db.rollback()
            assert db.get(UnitGroup, group["name"]) is None


@pytest.mark.parametrize("route", ["bundle", "models"])
@pytest.mark.parametrize("strict", [True, False])
@pytest.mark.parametrize("missing_instance", [False, True])
def test_preview_and_import_reject_broken_canvas_connection(client, route, strict, missing_instance):
    model = {
        "lifeCycleModelDataSet": {"lifeCycleModelInformation": {
            "dataSetInformation": {"common:UUID": "bad-link", "name": "Unresolved supplier"},
        }},
        "json_tg": {"xflow": {
            "nodes": [{"id": "consumer", "data": {"id": "plant"}}],
            "edges": [{"id": "broken", "source": {"cell": "missing"}, "target": {"cell": "consumer"}}],
        }},
    }
    if missing_instance:
        # Even an unconnected node must not disappear or create an empty project.
        model["json_tg"]["xflow"] = {
            "nodes": [{"id": "new-node", "data": {"id": "missing-process"}}], "edges": [],
        }
    upload = ("model.json", json.dumps(model).encode(), "application/json")
    if route == "bundle":
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as archive:
            path = "lifecyclemodels/bad.json"
            archive.writestr("manifest.json", json.dumps({
                "format": "tiangong-tidas-package", "version": 2,
                "entries": [{"table": "lifecyclemodels", "file_path": path}],
            }))
            archive.writestr(path, upload[1])
            archive.writestr("flows/product.json", json.dumps({"uuid": "product", "name": "Product"}))
            archive.writestr("processes/plant.json", json.dumps({"process_uuid": "plant", "exchanges": []}))
        upload = ("test.zip", buf.getvalue(), "application/zip")
    for preview in (True, False):
        response = client.post(
            f"/api/import/tidas/{route}", files={"file": upload},
            data={"dry_run": str(preview).lower(), "strict_mode": str(strict).lower()},
        )
        assert response.status_code == (400 if strict else 200), response.text
        report = response.json()["detail"] if strict else response.json()
        assert report["failed"] == 1
        expected = "missing_process_reference: new-node" if missing_instance else "invalid_process_connection: broken"
        assert expected in report["errors"][0]
        with _db.SessionLocal() as db:
            assert db.query(Model).count() == db.query(ModelVersion).count() == 0
            if preview or strict:
                assert db.query(FlowRecord).count() == db.query(ReferenceProcess).count() == 0


def _build_nebula_project_zip(entries, graph, fields, *, corruption=None):
    manifest = entries["manifest.json"]
    manifest.update(
        schema_version="nebula-tidas-project-extension.v1",
        extensions=[{"schema": "nebula-tidas-project.v1", "path": "nebula/manifest.json"}],
    )
    reference = {
        "node_id": "node-b", "port_id": "out-final", "flow_id": "flow-final",
        "name": fields["reference_product"], "target_amount_lexical": "2.5", "unit": "kg",
    }
    entries.update({
        "nebula/manifest.json": {"package": {"schema": "nebula-tidas-project.v1"}},
        "nebula/model.json": {"name": "Frozen editable project", "functional_unit": fields["functional_unit"]},
        "nebula/project.json": {"description": fields["description"]},
        "nebula/product-definition.json": {"project_reference_product": reference},
        "nebula/graph.json": graph,
        "nebula/model-version.json": {},
        "nebula/profile.json": {},
        "nebula/background-associations.json": {},
        "nebula/catalog/references.json": {},
        "nebula/catalog/requirements.json": {},
        "nebula/id-map-hints.json": {},
    })
    if corruption == "missing graph":
        del entries["nebula/graph.json"]
    if corruption == "different native graph":
        entries["nebula/catalog/source-closures.json"] = {"schema_version": "nebula-tidas-source-closures.v1"}
        model_entry = manifest["entries"][0]["file_path"]
        entries[model_entry]["lifeCycleModelDataSet"]["nebula:model"] = {"graph": {"nodes": []}}
    if corruption == "external background":
        entries["nebula/background-associations.json"]["items"] = [{
            "node_id": "node-b", "port_id": "in-intermediate",
            "kind": "ecoinvent_background", "background_process_id": "unavailable-provider",
        }]
    bodies = {key: json.dumps(value).encode() for key, value in entries.items()}
    if corruption != "missing checksums":
        bodies["checksums.sha256"] = "".join(
            f"{hashlib.sha256(body).hexdigest()}  {path}\n" for path, body in sorted(bodies.items())
        ).encode()
    if corruption == "changed bytes":
        bodies["nebula/graph.json"] = b'{"nodes":[]}'
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as archive:
        for path, body in bodies.items():
            archive.writestr(path, body)
    return buf.getvalue()


@pytest.mark.parametrize("layer", ["root", "dataset", "extension", "external background"])
def test_import_tidas_embedded_graph_preserves_editable_model(client, layer, tmp_path):
    case_dir = Path(__file__).parent / "fixtures/project_cases/chain_two_processes"
    graph = json.loads((case_dir / "case.json").read_text(encoding="utf-8"))["graph"]
    graph["nodes"][0]["position"] = {"x": 410, "y": 95}
    for node in graph["nodes"]:
        node["lci_role"] = ""
        node["outputs"][0]["is_reference_product"] = True
        for port in node["inputs"] + node["outputs"] + node["emissions"]:
            port["type"] = "elementary_flow" if port["type"] == "biosphere" else "intermediate_flow"
            port["showOnNode"] = None

    model_path = "lifecyclemodels/imported-model.json"
    dataset = {"lifeCycleModelInformation": {
        "dataSetInformation": {"common:UUID": "imported-model", "name": "Synthetic TIDAS project"},
    }}
    model = {"lifeCycleModelDataSet": dataset}
    project_fields = {
        "functional_unit": graph["functionalUnit"],
        "reference_product": "final product",
        "system_boundary": "合成生产至出厂",
        "time_representativeness": "2026",
        "geography": "CN",
        "description": "仅使用合成流",
    }
    if layer == "dataset":
        dataset["lifeCycleModelInformation"]["dataSetInformation"]["json_tg"] = {"project_metadata": project_fields}
    else:
        model.update(project_fields)
    entries = {
        "manifest.json": {
            "format": "tiangong-tidas-package", "version": 2,
            "entries": [{"table": "lifecyclemodels", "file_path": model_path}],
        },
        model_path: model,
    }
    for node in graph["nodes"]:
        path = f"processes/{node['process_uuid']}.json"
        entries[path] = {"process_uuid": node["process_uuid"], "name": node["name"], "exchanges": []}
        entries["manifest.json"]["entries"].append({"table": "processes", "file_path": path})
    catalog = json.loads((case_dir / "seed_catalog.json").read_text(encoding="utf-8"))
    for flow in catalog["flows"]:
        path = f"flows/{flow['flow_uuid']}.json"
        entries[path] = {**flow, "uuid": flow["flow_uuid"], "name": flow["flow_name"]}
        entries["manifest.json"]["entries"].append({"table": "flows", "file_path": path})
    package = tmp_path / f"synthetic-tidas-project-{layer}.zip"
    if layer in {"extension", "external background"}:
        model.pop("description")
        model.pop("reference_product")
        model.pop("functional_unit")
        package.write_bytes(_build_nebula_project_zip(entries, graph, project_fields, corruption=layer))
    else:
        (dataset if layer == "dataset" else model)["nebula:model"] = {"graph": graph}
        with zipfile.ZipFile(package, "w", zipfile.ZIP_DEFLATED) as archive:
            for path, payload in entries.items():
                archive.writestr(path, json.dumps(payload))
    response = client.post(
        "/api/import/tidas/bundle",
        files={"file": (package.name, package.read_bytes(), "application/zip")},
        data={"strict_mode": "true"},
    )
    if layer == "external background":
        assert response.status_code == 400, response.text
        assert "node-b/in-intermediate (unavailable-provider)" in response.json()["detail"]["errors"][0]
        with _db.SessionLocal() as db:
            assert db.query(Model).count() == db.query(ReferenceProcess).count() == db.query(FlowRecord).count() == 0
        return
    assert response.status_code == 200, response.text
    report = response.json()
    assert not report["errors"], report
    (project,) = report["created_projects"]
    project_info = client.get(f"/api/projects/{project['project_id']}").json()
    assert {key: project_info[key] for key in project_fields} == project_fields
    reopened = client.get(f"/api/projects/{project['project_id']}/versions/1")
    assert reopened.status_code == 200, reopened.text
    saved = reopened.json()["graph"]
    if layer == "extension":
        assert project_info["name"] == "Frozen editable project"
        assert saved["metadata"]["project_preferences"]["target_product"] == {
            "flow_uuid": "flow-final", "process_uuid": "proc-b", "quantity": 2.5,
            "quantity_mode": "custom", "lock_to_functional_unit": False,
        }
    assert saved["functionalUnit"] == graph["functionalUnit"]
    assert saved["metadata"]["node_positions"]["node-a"] == {"x": 410, "y": 95}
    assert saved["nodes"][0]["reference_product_flow_uuid"] == "flow-intermediate"
    assert saved["nodes"][1]["inputs"][0]["amount"] == 2.0
    assert any(port["type"] == "biosphere" for port in saved["nodes"][1]["outputs"])
    (edge,) = saved["exchanges"]
    assert (edge["fromNode"], edge["toNode"], edge["flowUuid"], edge["amount"]) == (
        "node-a", "node-b", "flow-intermediate", 2.0,
    )

    project_id = project["project_id"]
    with solver_server(tmp_path), _db.SessionLocal() as db:
        initial = _run_calculation(client, db, project_id, saved)["lci_result"]
        climate = _indicator_index_by_category(initial["indicator_index"], "climate change")
        product = initial["process_index"].index("proc-b")
        assert initial["values"][climate][product] == pytest.approx(11.0)

        saved["nodes"][1]["inputs"][0]["amount"] = 1.0
        edge.update(amount=1.0, providerAmount=1.0, consumerAmount=1.0)
        version = client.post(f"/api/projects/{project_id}/versions", json={"graph": saved})
        assert version.status_code == 200, version.text
        reloaded = client.get(f"/api/projects/{project_id}/versions/2")
        assert reloaded.status_code == 200, reloaded.text
        updated = _run_calculation(client, db, project_id, reloaded.json()["graph"])["lci_result"]
        climate = _indicator_index_by_category(updated["indicator_index"], "climate change")
        product = updated["process_index"].index("proc-b")
        assert updated["values"][climate][product] == pytest.approx(8.0)


@pytest.mark.parametrize(("corruption", "error"), [
    ("missing graph", "missing nebula/graph.json"),
    ("missing checksums", "missing checksums.sha256"),
    ("changed bytes", "checksum mismatch: nebula/graph.json"),
    ("different native graph", "TIDAS lifecycle graph differs from frozen Nebula graph"),
    ("undeclared process", "dataset is not declared: processes/process.json"),
])
def test_nebula_project_zip_rejects_unverified_frozen_graph(client, corruption, error):
    path = "lifecyclemodels/model.json"
    process_path = "processes/process.json"
    entries = [{"table": "lifecyclemodels", "file_path": path}]
    if corruption != "undeclared process":
        entries.append({"table": "processes", "file_path": process_path})
    contents = _build_nebula_project_zip({
        "manifest.json": {"format": "tiangong-tidas-package", "version": 2, "entries": entries},
        path: {"lifeCycleModelDataSet": {}},
        process_path: {"process_uuid": "process", "name": "Process", "exchanges": []},
    }, {}, {"reference_product": "Test product", "functional_unit": "1 kg", "description": "Synthetic"},
        corruption=corruption)
    response = client.post("/api/import/tidas/bundle", files={"file": ("project.zip", contents, "application/zip")})
    assert response.status_code == 400, response.text
    assert any(error in message for message in response.json()["detail"]["errors"])
    with _db.SessionLocal() as db:
        assert db.query(Model).count() == db.query(ReferenceProcess).count() == 0


@pytest.mark.parametrize("endpoint", ["bundle", "processes"])
def test_import_native_tiangong_dataset_archive_without_manifest(client, endpoint):
    model_id = "44444444-4444-4555-8666-777777777777"
    version = "01.01.000"
    process = {
        "processDataSet": {
            "processInformation": {
                "dataSetInformation": {"common:UUID": TIANGONG_PROCESS_UUID, "name": {"baseName": "Native process"}},
                "quantitativeReference": {"referenceToReferenceFlow": 0},
            },
            "exchanges": {"exchange": [{
                "@dataSetInternalID": 0, "exchangeDirection": "Output", "meanAmount": 2, "unit": "kg",
                "referenceToFlowDataSet": {"@refObjectId": CHEMICAL_A_UUID, "@version": version},
            }]},
        },
    }
    flow = {
        "flowDataSet": {
            "flowInformation": {
                "dataSetInformation": {"common:UUID": CHEMICAL_A_UUID, "name": {"baseName": "Native product"}},
            },
            "modellingAndValidation": {"LCIMethod": {"typeOfDataSet": "Product flow"}},
        },
    }
    model = {
        "lifeCycleModelDataSet": {
            "lifeCycleModelInformation": {
                "dataSetInformation": {"common:UUID": model_id, "name": {"baseName": "Native model"}},
                "quantitativeReference": {"referenceToReferenceProcess": 0},
                "technology": {"processes": {"processInstance": {
                    "@dataSetInternalID": 0, "referenceToProcess": {"@refObjectId": TIANGONG_PROCESS_UUID},
                }}},
            },
        },
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(f"flows/{CHEMICAL_A_UUID}_{version}.json", json.dumps(flow))
        archive.writestr(f"processes/{TIANGONG_PROCESS_UUID}_{version}.json", json.dumps(process))
        if endpoint == "bundle":
            archive.writestr(f"lifecyclemodels/{model_id}_{version}.json", json.dumps(model))
    response = client.post(f"/api/import/tidas/{endpoint}", data={"strict_mode": "true"},
                           files={"file": ("native.zip", buf.getvalue(), "application/zip")})
    assert response.status_code == 200, response.text
    report = response.json()
    assert not report["errors"]
    if endpoint == "processes":
        with _db.SessionLocal() as db:
            assert db.get(ReferenceProcess, TIANGONG_PROCESS_UUID).process_name == "Native process"
        return
    (project,) = report["created_projects"]
    graph = client.get(f"/api/projects/{project['project_id']}/versions/1").json()["graph"]
    assert graph["functionalUnit"] == "2 kg Native product"
    assert graph["nodes"][0]["reference_product_flow_uuid"] == CHEMICAL_A_UUID


class TestTidasRoundtrip:
    def test_single_process_roundtrip(self, client, tmp_path, licensed_ghg_package_path):
        """Reopen the imported model and compare both saved calculations."""
        with solver_server(tmp_path), _db.SessionLocal() as db:
            _seed_basic_catalog(db)
            graph = {
                "functionalUnit": "1 kg chemical A",
                "nodes": [
                    {
                        "id": "np-1",
                        "node_kind": "unit_process",
                        "mode": "normalized",
                        "process_uuid": "proc-chem-a",
                        "name": "Chemical A Production",
                        "location": "GLO",
                        "reference_product": "chemical A",
                        "inputs": [],
                        "outputs": [
                            {
                                "id": "out-product",
                                "flowUuid": "flow-chemical-a",
                                "name": "chemical A",
                                "unit": "kg",
                                "amount": 1.0,
                                "type": "technosphere",
                                "direction": "output",
                                "isProduct": True,
                            }
                        ],
                        "emissions": [
                            {
                                "id": "em-co2",
                                "flowUuid": CO2_FOSSIL_UUID,
                                "name": "carbon dioxide (fossil)",
                                "unit": "kg",
                                "amount": 0.5,
                                "type": "biosphere",
                                "direction": "output",
                            }
                        ],
                    }
                ],
                "exchanges": [],
            }
            project_id = _create_project_with_graph(client, db, graph, name="RoundTrip Source")
            original = client.get(f"/api/projects/{project_id}/latest").json()["graph"]
            baseline = _run_calculation(client, db, project_id, original)
            exported = client.post("/api/export/tidas/bundle", json={
                "project_id": project_id, "bundle_mode": "self_contained",
            })
            assert exported.status_code == 200, exported.text
            imported = client.post(
                "/api/import/tidas/bundle",
                files={"file": ("tidas_bundle.zip", exported.content, "application/zip")},
                data={"strict_mode": "true", "upsert_mode": "skip"},
            )
            assert imported.status_code == 200, imported.text
            report = imported.json()
            assert not report["errors"]
            project, = report["created_projects"]
            imported_id = project["project_id"]
            assert imported_id != project_id
            reopened = client.get(f"/api/projects/{imported_id}/latest")
            assert reopened.status_code == 200, reopened.text
            saved = reopened.json()["graph"]
            assert saved["functionalUnit"] == original["functionalUnit"]
            recalculated = _run_calculation(client, db, imported_id, saved)
            assert recalculated["run_id"] != baseline["run_id"]
            for result in (baseline, recalculated):
                lci = result["lci_result"]
                climate = _indicator_index_by_category(lci["indicator_index"], "climate change")
                row, = lci["product_result_index"]
                assert row["product_flow_uuid"] == "flow-chemical-a"
                assert lci["product_values"][climate] == pytest.approx([0.5])
