"""Read-only cross-project catalog for published PTS artifacts."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import app.database as _db_module
from app.api.pts import _pts_api_router, _pts_base_router
from app.database import Base
from app.models import Model, ModelVersion, PtsExternalArtifact, PtsResource


PROJECT_A = "project-alpha"
PROJECT_B = "project-beta"
VERSION_A1 = "version-alpha-1"
VERSION_A2 = "version-alpha-2"
VERSION_B1 = "version-beta-1"
ARTIFACT_A1 = "artifact-alpha-1"
ARTIFACT_A2 = "artifact-alpha-2"
ARTIFACT_B1 = "artifact-beta-1"
PTS_A = "pts-alpha"
PTS_B = "pts-beta"


@pytest.fixture(autouse=True)
def setup_db():
    Base.metadata.drop_all(bind=_db_module.engine)
    Base.metadata.create_all(bind=_db_module.engine)
    yield
    db = _db_module.SessionLocal()
    try:
        for model in (PtsExternalArtifact, PtsResource, ModelVersion, Model):
            db.query(model).delete()
        db.commit()
    finally:
        db.close()


@pytest.fixture()
def client():
    application = FastAPI()
    application.include_router(_pts_base_router)
    application.include_router(_pts_api_router)
    return TestClient(application)


def _seed_projects(db) -> None:
    db.add_all(
        [
            Model(id=PROJECT_A, name="Project Alpha"),
            Model(id=PROJECT_B, name="Project Beta"),
            ModelVersion(
                id=VERSION_A1,
                model_id=PROJECT_A,
                version=1,
                graph_hash="graph-a1",
                hybrid_graph_json={},
            ),
            ModelVersion(
                id=VERSION_A2,
                model_id=PROJECT_A,
                version=2,
                graph_hash="graph-a2",
                hybrid_graph_json={},
            ),
            ModelVersion(
                id=VERSION_B1,
                model_id=PROJECT_B,
                version=1,
                graph_hash="graph-b1",
                hybrid_graph_json={},
            ),
        ]
    )
    db.commit()


def _product_rows(prefix: str, *, flow_uuid: str = "flow-steel") -> list[dict]:
    return [
        {
            "product_key": f"steel-{prefix}",
            "product_name": f"Steel plate {prefix.upper()}",
            "flowUuid": flow_uuid,
            "unit": "kg",
            "unitGroup": "Units of mass",
            "sourceProcessUuid": f"process-{prefix}",
            "sourceProcessName": f"Steel process {prefix.upper()}",
            "sourceNodeId": f"node-{prefix}",
            "sourcePortId": f"port-{prefix}",
        },
        {
            "product_key": f"scrap-{prefix}",
            "product_name": f"Steel scrap {prefix.upper()}",
            "flowUuid": flow_uuid,
            "unit": "kg",
            "unitGroup": "Units of mass",
            "sourceProcessUuid": f"process-{prefix}",
            "sourceProcessName": f"Steel process {prefix.upper()}",
            "sourceNodeId": f"node-{prefix}-2",
            "sourcePortId": f"port-{prefix}-2",
        },
    ]


def _artifact_json(
    *,
    prefix: str,
    source: dict,
    ok: bool = True,
    virtual_processes: list[dict] | None = None,
    flow_uuid: str = "flow-steel",
) -> dict:
    outputs = _product_rows(prefix, flow_uuid=flow_uuid)
    return {
        "ok": ok,
        "virtual_processes": (
            virtual_processes
            if virtual_processes is not None
            else [
                {
                    "reference_product_flow_uuid": flow_uuid,
                    "source_node_id": f"node-{prefix}",
                }
            ]
        ),
        "frontend_ports": {"inputs": [], "outputs": outputs},
        "external_boundary": {"outputs": outputs},
        "source": dict(source),
    }


def _add_artifact(
    db,
    *,
    artifact_id: str,
    project_id: str,
    pts_uuid: str,
    pts_node_id: str,
    graph_hash: str,
    published_version: int,
    payload: dict,
    created_at: datetime,
) -> PtsExternalArtifact:
    row = PtsExternalArtifact(
        id=artifact_id,
        project_id=project_id,
        pts_uuid=pts_uuid,
        pts_node_id=pts_node_id,
        graph_hash=graph_hash,
        published_version=published_version,
        artifact_json=payload,
        created_at=created_at,
        updated_at=created_at,
    )
    db.add(row)
    db.commit()
    db.refresh(row)
    return row


def _seed_catalog(db) -> None:
    _seed_projects(db)
    base = datetime(2026, 1, 1, 10, 0, 0)
    _add_artifact(
        db,
        artifact_id=ARTIFACT_A1,
        project_id=PROJECT_A,
        pts_uuid=PTS_A,
        pts_node_id="node-alpha-1",
        graph_hash="artifact-graph-a1",
        published_version=1,
        created_at=base,
        payload=_artifact_json(
            prefix="a1",
            source={
                "project_id": PROJECT_A,
                "model_version_id": VERSION_A1,
                "graph_sha256": "sha-a1",
            },
        ),
    )
    _add_artifact(
        db,
        artifact_id=ARTIFACT_A2,
        project_id=PROJECT_A,
        pts_uuid=PTS_A,
        pts_node_id="node-alpha-2",
        graph_hash="artifact-graph-a2",
        published_version=2,
        created_at=base + timedelta(days=1),
        payload=_artifact_json(
            prefix="a2",
            source={
                "project_id": PROJECT_A,
                "model_version_id": VERSION_A2,
                "graph_sha256": "sha-a2",
            },
        ),
    )
    _add_artifact(
        db,
        artifact_id=ARTIFACT_B1,
        project_id=PROJECT_B,
        pts_uuid=PTS_B,
        pts_node_id="node-beta-1",
        graph_hash="artifact-graph-b1",
        published_version=1,
        created_at=base + timedelta(days=2),
        payload=_artifact_json(
            prefix="b1",
            source={
                "project_id": PROJECT_B,
                "model_version_id": VERSION_B1,
                "graph_sha256": "sha-b1",
            },
            flow_uuid="flow-billet",
        ),
    )
    db.add(
        PtsResource(
            project_id=PROJECT_A,
            pts_uuid=PTS_A,
            name="Steel module Alpha",
            pts_node_id="node-alpha-2",
            shell_node_json={
                "name": "Steel module Alpha",
                "location": "GLO",
                "reference_product": "Steel plate A2",
            },
        )
    )
    # A raw/internal-looking name must not leak as catalogue copy.
    db.add(
        PtsResource(
            project_id=PROJECT_B,
            pts_uuid=PTS_B,
            name="project-beta::internal-shell",
            pts_node_id="node-beta-1",
            shell_node_json={"name": "project-beta::internal-shell"},
        )
    )
    db.commit()


def _get(client: TestClient, path: str) -> dict:
    response = client.get(path)
    assert response.status_code == 200, response.text
    return response.json()


def test_catalog_paginates_across_two_source_projects(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        first = _get(client, "/api/published-pts?page=1&page_size=2")
        assert first["total"] == 3
        assert first["page"] == 1
        assert first["page_size"] == 2
        assert [item["artifact_id"] for item in first["items"]] == [ARTIFACT_B1, ARTIFACT_A2]

        second = _get(client, "/api/published-pts?page=2&page_size=2")
        assert second["total"] == 3
        assert [item["artifact_id"] for item in second["items"]] == [ARTIFACT_A1]

        item = first["items"][1]
        assert item["pts_uuid"] == PTS_A
        assert item["published_version"] == 2
        assert item["source_project_id"] == PROJECT_A
        assert item["source_project_name"] == "Project Alpha"
        assert item["source_model_version_id"] == VERSION_A2
        assert item["source_version"] == 2
        assert item["product_count"] == 2
        assert [row["name"] for row in item["products"]] == ["Steel plate A2", "Steel scrap A2"]
        assert all(row["flow_uuid"] == "flow-steel" for row in item["products"])
        assert {row["source_node_id"] for row in item["products"]} == {"node-a2", "node-a2-2"}

        beta_item = first["items"][0]
        assert beta_item["source_project_name"] == "Project Beta"
        assert beta_item["name"] == "Steel plate B1", "internal-looking resource names must not become UI copy"

        for forbidden in ("artifact_json", "virtual_processes", "pts_graph", "definition"):
            assert forbidden not in item
            assert forbidden not in beta_item
    finally:
        db.close()


def test_catalog_search_matches_project_and_product_business_names(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        by_project = _get(client, "/api/published-pts?search=BETA")
        assert [item["artifact_id"] for item in by_project["items"]] == [ARTIFACT_B1]

        by_product = _get(client, "/api/published-pts?search=steel%20scrap%20a1")
        assert [item["artifact_id"] for item in by_product["items"]] == [ARTIFACT_A1]

        no_match = _get(client, "/api/published-pts?search=does-not-exist")
        assert no_match["items"] == []
        assert no_match["total"] == 0
    finally:
        db.close()


def test_catalog_excludes_drafts_and_empty_manifests(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        now = datetime(2026, 2, 1, 10, 0, 0)
        _add_artifact(
            db,
            artifact_id="artifact-draft",
            project_id=PROJECT_A,
            pts_uuid="pts-draft",
            pts_node_id="node-draft",
            graph_hash="artifact-graph-draft",
            published_version=9,
            created_at=now,
            payload=_artifact_json(
                prefix="draft",
                source={"project_id": PROJECT_A, "model_version_id": VERSION_A1},
                ok=False,
            ),
        )
        _add_artifact(
            db,
            artifact_id="artifact-empty",
            project_id=PROJECT_A,
            pts_uuid="pts-empty",
            pts_node_id="node-empty",
            graph_hash="artifact-graph-empty",
            published_version=9,
            created_at=now + timedelta(minutes=1),
            payload=_artifact_json(
                prefix="empty",
                source={"project_id": PROJECT_A, "model_version_id": VERSION_A1},
                virtual_processes=[],
            ),
        )

        listing = _get(client, "/api/published-pts?page=1&page_size=50")
        artifact_ids = [item["artifact_id"] for item in listing["items"]]
        assert "artifact-draft" not in artifact_ids
        assert "artifact-empty" not in artifact_ids
        assert listing["total"] == 3

        for path in (
            "/api/published-pts/artifact-draft/shell",
            "/api/published-pts/artifact-empty/shell",
        ):
            response = client.get(path)
            assert response.status_code == 409
            assert response.json()["detail"]["code"] == "PUBLISHED_PTS_ARTIFACT_NOT_AVAILABLE"
    finally:
        db.close()


def test_catalog_uses_project_fallback_for_legacy_publications_without_source(client):
    db = _db_module.SessionLocal()
    try:
        _seed_projects(db)
        legacy_payload = _artifact_json(prefix="legacy", source={})
        _add_artifact(
            db,
            artifact_id="artifact-legacy",
            project_id=PROJECT_A,
            pts_uuid="pts-legacy",
            pts_node_id="node-legacy",
            graph_hash="artifact-graph-legacy",
            published_version=4,
            created_at=datetime(2026, 1, 5, 10, 0, 0),
            payload=legacy_payload,
        )

        listing = _get(client, "/api/published-pts?page=1&page_size=50")
        item = listing["items"][0]
        assert item["source_project_id"] == PROJECT_A
        assert item["source_project_name"] == "Project Alpha"
        assert item["source_model_version_id"] is None
        assert item["source_version"] is None, "legacy publications must not invent a saved version"
    finally:
        db.close()


def test_shell_returns_exact_published_identity_and_keeps_same_flow_products(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        response = client.get(f"/api/published-pts/{ARTIFACT_A2}/shell")
        assert response.status_code == 200, response.text
        body = response.json()

        assert set(body) == {"artifact_id", "pts_uuid", "published_version", "source", "shell_node"}
        assert body["artifact_id"] == ARTIFACT_A2
        assert body["pts_uuid"] == PTS_A
        assert body["published_version"] == 2
        assert body["source"] == {
            "project_id": PROJECT_A,
            "project_name": "Project Alpha",
            "model_version_id": VERSION_A2,
            "source_version": 2,
        }

        shell = body["shell_node"]
        assert shell["pts_published_artifact_id"] == ARTIFACT_A2
        assert shell["pts_published_version"] == 2
        outputs = shell["outputs"]
        assert len(outputs) == 2
        assert all(row["flowUuid"] == "flow-steel" for row in outputs)
        assert {row["sourceNodeId"] for row in outputs} == {"node-a2", "node-a2-2"}
        assert {row["product_key"] for row in outputs} == {"steel-a2", "scrap-a2"}

        for forbidden in ("artifact_json", "pts_graph", "definition", "nodes", "exchanges"):
            assert forbidden not in body
            assert forbidden not in shell
    finally:
        db.close()


def test_shell_missing_artifact_is_404_and_latest_is_not_substituted(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        for artifact_id in ("missing-artifact", "latest", "active"):
            response = client.get(f"/api/published-pts/{artifact_id}/shell")
            assert response.status_code == 404
            assert response.json()["detail"]["code"] == "PUBLISHED_PTS_ARTIFACT_NOT_FOUND"
    finally:
        db.close()


def test_shell_read_is_read_only_and_never_rehomes_the_source_resource(client):
    db = _db_module.SessionLocal()
    try:
        _seed_catalog(db)
        before = db.query(PtsResource).filter(PtsResource.pts_uuid == PTS_B).one()
        snapshot = {
            "project_id": before.project_id,
            "name": before.name,
            "shell_node_json": dict(before.shell_node_json),
            "updated_at": before.updated_at,
        }
        resource_count = db.query(PtsResource).count()

        response = client.get(f"/api/published-pts/{ARTIFACT_B1}/shell")
        assert response.status_code == 200, response.text

        db.expire_all()
        after = db.query(PtsResource).filter(PtsResource.pts_uuid == PTS_B).one()
        assert after.project_id == snapshot["project_id"]
        assert after.name == snapshot["name"]
        assert dict(after.shell_node_json) == snapshot["shell_node_json"]
        assert after.updated_at == snapshot["updated_at"]
        assert db.query(PtsResource).count() == resource_count
    finally:
        db.close()


def test_shell_projects_a_missing_resource_without_persisting_one(client):
    db = _db_module.SessionLocal()
    try:
        _seed_projects(db)
        _add_artifact(
            db,
            artifact_id="artifact-no-resource",
            project_id=PROJECT_B,
            pts_uuid="pts-no-resource",
            pts_node_id="node-no-resource",
            graph_hash="artifact-graph-no-resource",
            published_version=3,
            created_at=datetime(2026, 1, 8, 10, 0, 0),
            payload=_artifact_json(
                prefix="nr",
                source={"project_id": PROJECT_B, "model_version_id": VERSION_B1},
                flow_uuid="flow-no-resource",
            ),
        )
        before = db.query(PtsResource).count()

        response = client.get("/api/published-pts/artifact-no-resource/shell")
        assert response.status_code == 200, response.text
        assert len(response.json()["shell_node"]["outputs"]) == 2
        db.expire_all()
        assert db.query(PtsResource).count() == before
    finally:
        db.close()
