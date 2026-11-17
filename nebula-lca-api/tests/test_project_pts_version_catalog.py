"""Version catalog contract for publishing an exact project ModelVersion.

The publish API is addressed by database ``ModelVersion.id``.  The version
catalog must therefore expose that exact id without replacing the readable
numeric ``version`` field.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import app.database as _db_module
from app.api.projects import _api_router, _base_router
from app.database import Base
from app.models import Model, ModelVersion
from app.services.catalog_cache import invalidate_management_caches


@pytest.fixture(autouse=True)
def setup_db():
    Base.metadata.drop_all(bind=_db_module.engine)
    Base.metadata.create_all(bind=_db_module.engine)
    invalidate_management_caches(projects=True, stats=True)
    yield
    db = _db_module.SessionLocal()
    try:
        db.query(ModelVersion).delete()
        db.query(Model).delete()
        db.commit()
    finally:
        db.close()
    invalidate_management_caches(projects=True, stats=True)


@pytest.fixture()
def client():
    application = FastAPI()
    application.include_router(_base_router)
    application.include_router(_api_router)
    return TestClient(application)


def _seed_project_with_two_versions(db) -> tuple[str, ModelVersion, ModelVersion]:
    project_id = str(uuid.uuid4())
    db.add(Model(id=project_id, name="Version catalog project"))
    db.flush()

    now = datetime(2026, 1, 1, 12, 0, 0)
    v1 = ModelVersion(
        id=str(uuid.uuid4()),
        model_id=project_id,
        version=1,
        graph_hash="hash-v1",
        hybrid_graph_json={"nodes": [], "exchanges": []},
        created_at=now,
    )
    v2 = ModelVersion(
        id=str(uuid.uuid4()),
        model_id=project_id,
        version=2,
        graph_hash="hash-v2",
        hybrid_graph_json={"nodes": [], "exchanges": []},
        created_at=now + timedelta(minutes=5),
    )
    db.add_all([v1, v2])
    db.commit()
    db.refresh(v1)
    db.refresh(v2)
    return project_id, v1, v2


@pytest.mark.parametrize("prefix", ["/projects", "/api/projects"])
def test_version_catalog_returns_exact_database_ids_and_keeps_old_fields(client, prefix):
    db = _db_module.SessionLocal()
    try:
        project_id, v1, v2 = _seed_project_with_two_versions(db)

        response = client.get(f"{prefix}/{project_id}/versions")
        assert response.status_code == 200, response.text
        rows = response.json()

        assert [row["version"] for row in rows] == [2, 1], "newest saved version must stay first"
        assert [row["model_version_id"] for row in rows] == [v2.id, v1.id]
        assert rows[0]["model_version_id"] != rows[0]["version"]
        assert rows[0]["model_version_id"] != str(rows[0]["version"])
        assert rows[0]["project_id"] == project_id
        assert rows[0]["graph_hash"] == "hash-v2"
        assert rows[0]["created_at"]
        assert rows[0]["created_new_version"] is True
        assert rows[0]["pts_compile_count"] == 0
    finally:
        db.close()


@pytest.mark.parametrize("prefix", ["/projects", "/api/projects"])
def test_version_catalog_missing_project_still_404(client, prefix):
    response = client.get(f"{prefix}/{uuid.uuid4()}/versions")
    assert response.status_code == 404
    assert response.json()["detail"] == "Project not found"
