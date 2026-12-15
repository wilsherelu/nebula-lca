import io
import json
from types import SimpleNamespace
import zipfile
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.database import Base, get_db
from app.main import app
from app.models import FlowRecord, UnitDefinition, UnitGroup
from app.services import elementary_flow_conversion_service
from app.services.tidas_import_core import _adapt_embedded_nebula_graph, _normalize_exchange


@pytest.fixture()
def workspaces(tmp_path, monkeypatch):
    engines = []
    # This draft contains only product and waste flows. An empty registry makes
    # the project package test independent of a licensed elementary catalog.
    monkeypatch.setattr(elementary_flow_conversion_service, "get_elementary_flow_mapping_registry", lambda: SimpleNamespace(
        package_id="synthetic-no-elementary-flows", package_version="1", package_hash="test-fixture",
    ))

    def switch(name):
        engine = create_engine(f"sqlite:///{(tmp_path / (name + '.db')).as_posix()}")
        engines.append(engine)
        Base.metadata.create_all(bind=engine)
        sessions = sessionmaker(bind=engine)

        def test_db():
            with sessions() as db:
                yield db

        monkeypatch.setitem(app.dependency_overrides, get_db, test_db)
        return sessions

    yield switch
    for engine in engines:
        engine.dispose()


def _draft_graph(product_flow, waste_flow):
    def output(port_id, flow_uuid, name, amount, **fields):
        return {
            "id": port_id, "flowUuid": flow_uuid, "name": name, "amount": amount,
            "direction": "output", "type": "technosphere", "unit": "kg", "unitGroup": "Units of mass", **fields,
        }

    return {
        "functionalUnit": "1 kg Product", "exchanges": [], "nodes": [{
            "id": "factory", "node_kind": "unit_process", "mode": "balanced", "name": "Factory",
            "process_uuid": str(uuid4()), "location": "CN", "reference_product": "Product",
            "reference_product_flow_uuid": product_flow, "reference_product_direction": "output", "inputs": [],
            "outputs": [
                output("product", product_flow, "Product", 1, isProduct=True),
                output("missing-waste", waste_flow, "Waste", 0,
                       metadata={"flow_subtype": "waste_flow", "amount_missing": True}),
                output("explicit-zero", waste_flow, "Waste", 0, metadata={"flow_subtype": "waste_flow"}),
            ],
        }],
    }


def _export_draft(client, sessions):
    product_flow, waste_flow = str(uuid4()), str(uuid4())
    with sessions() as db:
        db.add(UnitGroup(name="Units of mass", reference_unit="kg"))
        db.add(UnitDefinition(unit_group="Units of mass", unit_name="kg", factor_to_reference=1.0, is_reference=True))
        for flow, name, kind in ((product_flow, "Product", "Product flow"), (waste_flow, "Waste", "Waste flow")):
            db.add(FlowRecord(flow_uuid=flow, flow_name=name, flow_type=kind,
                              default_unit="kg", unit_group="Units of mass"))
        db.commit()
    project = client.post("/api/projects", json={"name": "Draft waste routes", "reference_product": "Product"})
    assert project.status_code == 200, project.text
    project_id = project.json()["project_id"]
    saved = client.post(f"/api/projects/{project_id}/versions", json={"graph": _draft_graph(product_flow, waste_flow)})
    assert saved.status_code == 200, saved.text
    exported = client.post("/api/export/tidas/bundle", json={"project_id": project_id, "bundle_mode": "self_contained"})
    assert exported.status_code == 200, exported.text
    return exported.content, waste_flow


def _bundle_variant(raw, layer):
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        contents = {name: archive.read(name) for name in archive.namelist()}
    model_path = next(name for name in contents if name.startswith("lifecyclemodels/"))
    process_path = next(name for name in contents if name.startswith("processes/"))
    model = json.loads(contents[model_path])
    process = json.loads(contents[process_path])
    exchanges = {row["json_tg"]["originalInternalId"]: row
                 for row in process["processDataSet"]["exchanges"]["exchange"]}
    assert exchanges["missing-waste"]["meanAmount"] is None
    assert "resultingAmount" not in exchanges["missing-waste"]
    assert exchanges["explicit-zero"]["meanAmount"] == exchanges["explicit-zero"]["resultingAmount"] == "0"
    extension = model["json_tg"]
    data_info = model["lifeCycleModelDataSet"]["lifeCycleModelInformation"]["dataSetInformation"]
    xflow = {row["id"]: row["data"] for row in extension["xflow"]["nodes"][0]["ports"]["items"]}
    assert xflow["missing-waste"]["amount"] is None
    assert xflow["missing-waste"]["amount_missing"] is True
    assert xflow["explicit-zero"]["amount"] == 0
    assert "amount_missing" not in xflow["explicit-zero"]
    embedded = extension["graph"]
    assert embedded["nodes"][0]["outputs"][1]["metadata"]["amount_missing"] is True

    if layer.startswith("workspace"):
        xflow["missing-waste"]["amount"] = 0
        if layer == "workspace-explicit-zero":
            xflow["missing-waste"].pop("amount_missing")
    elif layer in {"scientific", "xflow", "nebula-extension"}:
        extension.pop("graph")
        data_info["json_tg"].pop("graph")
        if layer == "scientific":
            extension.pop("xflow")
            model.pop("xflow_nodes")
            model.pop("xflow_edges")
        elif layer == "nebula-extension":
            pending = embedded["nodes"][0]["outputs"][1]
            pending["metadata"].pop("amount_missing")
            pending.update(amount=None, amount_missing=True)
            model["nebula:model"] = {"graph": embedded}
    contents[model_path] = json.dumps(model).encode("utf-8")
    result = io.BytesIO()
    with zipfile.ZipFile(result, "w", zipfile.ZIP_DEFLATED) as archive:
        for path, payload in contents.items():
            archive.writestr(path, payload)
    return result.getvalue()


@pytest.mark.parametrize("layer", ["embedded", "scientific", "xflow", "nebula-extension", "workspace-pending", "workspace-explicit-zero"])
def test_missing_waste_amount_round_trips_in_real_tidas_bundle(workspaces, layer):
    client = TestClient(app)
    bundle, waste_flow = _export_draft(client, workspaces("source"))
    package = _bundle_variant(bundle, layer)
    workspaces("receiver")
    imported = client.post(
        "/api/import/tidas/bundle", data={"strict_mode": "true"},
        files={"file": ("draft.zip", package, "application/zip")},
    )
    assert imported.status_code == 200, imported.text
    report = imported.json()
    assert not report["errors"], report
    project, = report["created_projects"]
    reopened = client.get(f"/api/projects/{project['project_id']}/latest")
    assert reopened.status_code == 200, reopened.text
    graph = reopened.json()["graph"]
    node, = graph["nodes"]
    waste = [port for port in node["outputs"] if port["flowUuid"] == waste_flow]
    assert [port["amount"] for port in waste] == [0, 0]
    assert [((port.get("metadata") or {}).get("amount_missing") is True) for port in waste] == [
        layer != "workspace-explicit-zero", False,
    ]


def test_unrelated_incomplete_field_in_embedded_graph_is_still_rejected():
    graph = _draft_graph("product", "waste")
    graph["nodes"][0]["outputs"][1]["fields_incomplete"] = True
    with pytest.raises(ValueError, match="incomplete port"):
        _adapt_embedded_nebula_graph(graph)


@pytest.mark.parametrize("row", [{"amount": 0}, {"meanAmount": "0"}, {"meanAmount": None, "resultingAmount": "0"}])
def test_legacy_scientific_zero_remains_an_explicit_value(row):
    exchange = _normalize_exchange(row)
    assert exchange["amount"] == 0
    assert "amount_missing" not in exchange
