from copy import deepcopy
from importlib import import_module
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.database import Base, get_db
from app.main import app
from app.models import FlowRecord
from app.schemas import FlowPort


def output_port(flow_uuid: str, *, amount: float | None, **fields: object) -> dict:
    return {
        "id": "waste-split", "flowUuid": flow_uuid, "name": "Synthetic waste", "direction": "output",
        "amount": amount, "unit": "kg", "unitGroup": "Units of mass", "type": "technosphere", **fields,
    }


@pytest.mark.parametrize("input_fields", [
    {"amount": None, "amount_missing": True},
    {"amount": 0, "amount_missing": True},
    {"amount": None, "metadata": {"amount_missing": True}},
    {"amount": 0, "metadata": {"amount_missing": True}},
])
def test_missing_exchange_amount_has_one_canonical_storage_representation(input_fields):
    port = FlowPort.model_validate(output_port("synthetic-waste", **input_fields))
    assert port.amount == 0
    assert port.metadata == {"amount_missing": True}
    reopened = FlowPort.model_validate(port.model_dump())
    assert reopened.amount_missing


@pytest.mark.parametrize("input_fields", [
    {"amount": None},
    {"amount": None, "amount_missing": False},
    {"amount": 4, "amount_missing": True},
])
def test_missing_exchange_amount_rejects_unmarked_null_or_contradictory_quantity(input_fields):
    with pytest.raises(ValidationError):
        FlowPort.model_validate(output_port("synthetic-waste", **input_fields))


@pytest.fixture()
def missing_amount_workspace(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{(tmp_path / 'amount.db').as_posix()}")
    Base.metadata.create_all(bind=engine)
    sessions = sessionmaker(bind=engine)

    def test_db():
        with sessions() as db:
            yield db

    monkeypatch.setitem(app.dependency_overrides, get_db, test_db)
    yield sessions
    engine.dispose()


def test_project_reopens_missing_exchange_and_run_requires_explicit_amount(monkeypatch, missing_amount_workspace):
    flow_uuid = str(uuid4())
    with missing_amount_workspace() as db:
        db.add(FlowRecord(
            flow_uuid=flow_uuid, flow_name="Synthetic waste", flow_type="Waste flow",
            default_unit="kg", unit_group="Units of mass",
        ))
        db.commit()

    solver_graphs = []

    def capture_solver_input(*, payload, db):
        solver_graphs.append(payload.graph)
        return "completed", "synthetic-run", {"summary": {}, "lci_result": {}}, {}

    monkeypatch.setattr(import_module("app.main"), "run_solver_and_persist", capture_solver_input)
    graph = {
        "functionalUnit": "1 kg synthetic product",
        "nodes": [{
            "id": "factory", "node_kind": "unit_process", "mode": "balanced", "process_uuid": str(uuid4()),
            "name": "Factory", "location": "GLO", "reference_product": "", "inputs": [],
            "outputs": [output_port(flow_uuid, amount=None, amount_missing=True,
                                    metadata={"waste_split_from_port_id": "original"})],
        }],
        "exchanges": [],
    }
    client = TestClient(app)
    project = client.post("/api/projects", json={"name": f"Missing amount {flow_uuid}"})
    assert project.status_code == 200, project.text
    project_id = project.json()["project_id"]
    versions = f"/api/projects/{project_id}/versions"
    saved = client.post(versions, json={"graph": graph})
    assert saved.status_code == 200, saved.text
    version = saved.json()["version"]
    response = client.get(f"{versions}/{version}")
    assert response.status_code == 200, response.text
    reopened = response.json()["graph"]
    port = reopened["nodes"][0]["outputs"][0]
    assert port["amount"] == 0
    assert port["metadata"] == {"amount_missing": True, "waste_split_from_port_id": "original"}

    run_request = {"graph": reopened, "model_version_id": f"{project_id}:{version}"}
    blocked = client.post("/api/model/run", json=run_request)
    assert blocked.status_code == 400, blocked.text
    assert blocked.json()["detail"]["code"] == "EXCHANGE_AMOUNT_REQUIRED"
    assert blocked.json()["detail"]["evidence"] == [{
        "node_id": "factory", "node_name": "Factory", "port_id": "waste-split",
        "port_name": "Synthetic waste", "bucket": "outputs",
    }]
    assert not solver_graphs

    explicit_zero = deepcopy(reopened)
    explicit_zero["nodes"][0]["outputs"][0]["metadata"].pop("amount_missing")
    stale = client.post("/api/model/run", json={**run_request, "graph": explicit_zero})
    assert stale.status_code == 409, stale.text
    assert stale.json()["detail"]["code"] == "MODEL_VERSION_EXCHANGE_MISMATCH"
    assert not solver_graphs

    saved_zero = client.post(versions, json={"graph": explicit_zero})
    assert saved_zero.status_code == 200, saved_zero.text
    zero_version = saved_zero.json()["version"]
    assert zero_version != version
    zero = client.get(f"{versions}/{zero_version}").json()["graph"]
    run = client.post("/api/model/run", json={"graph": zero, "model_version_id": f"{project_id}:{zero_version}"})
    assert run.status_code == 200, run.text
    assert len(solver_graphs) == 1
    assert solver_graphs[0].nodes[0].outputs[0].amount == 0
    assert not solver_graphs[0].nodes[0].outputs[0].amount_missing
