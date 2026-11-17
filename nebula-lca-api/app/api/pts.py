"""PTS API routes.

Extracted from ``app.main`` for Stage 6C.
"""

from __future__ import annotations

import copy
import json
import re

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session

from ..database import get_db
from ..models import Model, ModelVersion, PtsCompileArtifact, PtsDefinition, PtsExternalArtifact, PtsResource
from ..schemas import (
    HybridGraph,
    PtsCompileHistoryResponse,
    PtsCompileRequest,
    PtsCompileResponse,
    PtsArtifactDiagnosticsResponse,
    PtsCompiledExternalResponse,
    PtsCompiledGetResponse,
    PtsPublishRequest,
    PtsPublishResponse,
    PtsResourceOut,
    PtsResourceUpdateRequest,
    PtsUnpackPortBinding,
    PtsPackFinalizeRequest,
    PtsPackFinalizeResponse,
    PtsUnpackRequest,
    PtsUnpackResponse,
    PtsValidateRequest,
    PtsValidateResponse,
    PtsPublishedHistoryResponse,
    PtsVersionItem,
    ProjectPtsPublishRequest,
    ProjectPtsPublishResponse,
    normalize_same_flow_uuid_opposite_direction_ports,
)
from ..services import pts_compile_service as _pcs
from ..services import pts_resources as _pr
from ..services.graph_contract import (
    _normalize_graph_json_for_storage,
    is_graph_non_empty,
    normalize_graph_product_flags,
    validate_graph_contract,
)
from ..services.graph_storage import (
    compute_graph_hash_from_slim_graph,
    slim_graph_for_storage,
)
from ..services.project_pts_publication import (
    ProjectPtsGraphError,
    _graph_sha256 as _publication_graph_sha256,
    build_project_version_pts_graph,
)
from ..pts_compile import compile_pts, compute_pts_graph_hash
from ..pts_validate import validate_pts_compile

_apply_pts_resource_policy_override = _pr._apply_pts_resource_policy_override
_build_compile_graph_from_pts_resource = _pr._build_compile_graph_from_pts_resource
_build_pts_resource_out = _pr._build_pts_resource_out
_build_pts_port_id_map = _pr._build_pts_port_id_map
_build_pts_publish_warnings = _pr._build_pts_publish_warnings
_build_pts_shell_snapshot_from_external = _pr._build_pts_shell_snapshot_from_external
_build_pts_unpack_port_bindings = _pr._build_pts_unpack_port_bindings
_apply_default_visible_port_ids_to_external_payload = _pr._apply_default_visible_port_ids_to_external_payload
_apply_default_visible_port_ids_to_shell_node = _pr._apply_default_visible_port_ids_to_shell_node
_enrich_frontend_ports_flow_name_en = _pr._enrich_frontend_ports_flow_name_en
_enrich_pts_external_payload_flow_name_en = _pr._enrich_pts_external_payload_flow_name_en
_resolve_default_visible_port_ids = _pr._resolve_default_visible_port_ids
_get_or_materialize_pts_resource_row = _pr._get_or_materialize_pts_resource_row
_get_pts_resource_ports_policy = _pr._get_pts_resource_ports_policy
_load_pts_external_artifact = _pr._load_pts_external_artifact
_normalize_pts_ports_policy_from_graph = _pr._normalize_pts_ports_policy_from_graph
_raise_if_pack_finalize_obviously_reentered = _pr._raise_if_pack_finalize_obviously_reentered
_resolve_compile_row_for_publish = _pr._resolve_compile_row_for_publish
_resolve_pts_shell_snapshot_for_resource = _pr._resolve_pts_shell_snapshot_for_resource
_upsert_pts_resource_from_definition = _pr._upsert_pts_resource_from_definition
_raise_if_pts_market_has_no_internal_share = _pr._raise_if_pts_market_has_no_internal_share
_validate_pts_market_supplier_coverage = _pr._validate_pts_market_supplier_coverage
_build_frontend_ports_from_external_payload = _pr._build_frontend_ports_from_external_payload
build_pts_external_payload = _pr.build_pts_external_payload
extract_pts_definition = _pr.extract_pts_definition
upsert_pts_compile_artifact = _pr.upsert_pts_compile_artifact
upsert_pts_definition = _pr.upsert_pts_definition
upsert_pts_external_artifact = _pr.upsert_pts_external_artifact
_raise_pts_compile_value_error_http = _pcs._raise_pts_compile_value_error_http


def _slim_pts_artifact_exchange(row: object) -> dict:
    if not isinstance(row, dict):
        return {}
    return {
        "flow_uuid": row.get("flow_uuid") or row.get("flowUuid"),
        "name": row.get("name") or row.get("flow_name") or row.get("flowName"),
        "amount": row.get("amount"),
        "unit": row.get("unit"),
        "unit_group": row.get("unit_group") or row.get("unitGroup"),
        "source_process_uuid": row.get("source_process_uuid") or row.get("sourceProcessUuid"),
        "source_node_id": row.get("source_node_id") or row.get("sourceNodeId"),
        "source_port_id": row.get("source_port_id") or row.get("sourcePortId"),
        "product_key": row.get("product_key") or row.get("productKey"),
    }


def _slim_pts_virtual_process(row: object) -> dict:
    if not isinstance(row, dict):
        return {}
    reference_product = row.get("reference_product") if isinstance(row.get("reference_product"), dict) else {}
    technosphere = row.get("technosphere_inputs") if isinstance(row.get("technosphere_inputs"), list) else []
    elementary = row.get("elementary_flows") if isinstance(row.get("elementary_flows"), list) else []
    return {
        "process_uuid": row.get("process_uuid"),
        "process_name": row.get("process_name"),
        "product_key": row.get("product_key"),
        "source_process_uuid": row.get("source_process_uuid"),
        "source_node_id": row.get("source_node_id"),
        "source_port_id": row.get("source_port_id"),
        "allocation_fraction": row.get("allocation_fraction"),
        "normalization_reference_amount": row.get("normalization_reference_amount"),
        "reference_unit": row.get("reference_unit") or reference_product.get("unit"),
        "reference_unit_group": row.get("reference_unit_group") or reference_product.get("unit_group") or reference_product.get("unitGroup"),
        "reference_product": _slim_pts_artifact_exchange(reference_product),
        "technosphere_inputs": [_slim_pts_artifact_exchange(item) for item in technosphere],
        "elementary_flows": [_slim_pts_artifact_exchange(item) for item in elementary],
    }


def _pts_artifact_summary(artifact: dict) -> tuple[dict, list[dict]]:
    virtual_processes_raw = artifact.get("virtual_processes") if isinstance(artifact.get("virtual_processes"), list) else []
    virtual_processes = [_slim_pts_virtual_process(item) for item in virtual_processes_raw]
    return (
        {
            "virtual_process_count": len(virtual_processes),
            "technosphere_input_count": sum(len(row.get("technosphere_inputs") or []) for row in virtual_processes),
            "elementary_flow_count": sum(len(row.get("elementary_flows") or []) for row in virtual_processes),
            "external_boundary": artifact.get("external_boundary") if isinstance(artifact.get("external_boundary"), dict) else {},
            "frontend_ports": artifact.get("frontend_ports") if isinstance(artifact.get("frontend_ports"), dict) else {},
            "output_virtual_process_bindings": artifact.get("output_virtual_process_bindings") if isinstance(artifact.get("output_virtual_process_bindings"), list) else [],
        },
        virtual_processes,
    )

# -- Project version publication helpers ------------------------------------


def _project_pts_error_detail(raw: str, *, default_code: str, default_message: str) -> dict:
    code = default_code
    message = default_message or raw
    evidence: object = {}
    if "|" in raw:
        parts = raw.split("|", 2)
        code = parts[0] or code
        message = parts[1] or message
        if len(parts) == 3:
            try:
                parsed = json.loads(parts[2])
            except Exception:
                parsed = None
            if isinstance(parsed, dict) and "evidence" in parsed:
                evidence = parsed.get("evidence")
    return {"code": code, "message": message, "evidence": evidence}


def _raise_project_pts_graph_http(exc: Exception, *, default_code: str) -> None:
    raw = str(exc)
    raise HTTPException(
        status_code=422,
        detail=_project_pts_error_detail(
            raw,
            default_code=default_code,
            default_message=raw,
        ),
    ) from exc


def _raise_project_pts_compile_http(exc: ValueError, pts_node_id: str) -> None:
    raw = str(exc)
    detail = _project_pts_error_detail(
        raw,
        default_code="PROJECT_PTS_COMPILE_FAILED",
        default_message=raw,
    )
    evidence = detail.get("evidence")
    if not isinstance(evidence, list):
        evidence = []
    evidence = [*evidence, {"pts_node_id": pts_node_id}]
    detail["evidence"] = evidence
    raise HTTPException(status_code=422, detail=detail) from exc


def _force_project_pts_publication_policy(definition: dict) -> None:
    """Expose every boundary port so the publication never silently drops one.

    Product outputs and unresolved technosphere inputs are the G/B boundary of
    a whole frozen project version; the consumer decides which to wire.
    """

    policy = definition.get("ports_policy")
    if not isinstance(policy, dict):
        policy = {}
        definition["ports_policy"] = policy
    for key in ("inputs", "outputs"):
        rows = policy.get(key)
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            if not str(row.get("flow_uuid") or row.get("flowUuid") or "").strip():
                continue
            row["internal_exposed"] = True
            row["external_visible"] = True
            row["show_on_node"] = True


def _expand_nested_pts_for_project_publication(
    *,
    db: Session,
    project_id: str,
    graph: HybridGraph,
) -> tuple[HybridGraph, bool]:
    """Replace nested published PTS shells with their frozen virtual processes.

    The exact ``pts_published_artifact_id`` / ``pts_published_version`` binding
    stored in the frozen version is honored, so expansion cannot drift to the
    nested publication's current active version.
    """

    if not any(_pr.is_pts_runtime_shell_node(node) for node in graph.nodes):
        return graph, False

    try:
        compile_rows = _pr._load_published_compile_rows_for_graph(
            db=db,
            project_id=project_id,
            graph=graph,
            graph_hash=None,
        )
    except HTTPException as exc:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "PROJECT_PTS_NESTED_PTS_EXPANSION_FAILED",
                "message": "Source version contains PTS nodes whose frozen publication could not be resolved",
                "evidence": [exc.detail],
            },
        ) from exc

    failed_rows = [row for row in compile_rows if not row.ok]
    if failed_rows:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "PROJECT_PTS_NESTED_PTS_EXPANSION_FAILED",
                "message": "Source version contains PTS nodes with invalid frozen publications",
                "evidence": [
                    {"pts_node_id": str(row.pts_node_id), "errors": list(row.errors_json or [])}
                    for row in failed_rows
                ],
            },
        )

    flattened = _pr.build_flattened_graph_for_run_pts(graph=graph, compile_rows=compile_rows)
    remaining = [node for node in flattened.nodes if _pr.is_pts_runtime_shell_node(node)]
    if remaining:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "PROJECT_PTS_NESTED_PTS_EXPANSION_FAILED",
                "message": "Nested PTS nodes could not be fully expanded",
                "evidence": [
                    {"node_id": str(node.id), "pts_uuid": str(node.pts_uuid or "")}
                    for node in remaining
                ],
            },
        )
    return flattened, True


def _assert_published_product_coverage(*, built_graph: HybridGraph, external_payload: dict) -> None:
    """Every exact internal product must survive into the published manifest."""

    expected = {
        (
            str(port.source_node_id or ""),
            str(port.source_port_id or ""),
            str(port.flowUuid or ""),
        )
        for node in built_graph.nodes
        if node.node_kind == "pts_module"
        for port in node.outputs
        if bool(port.isProduct)
    }
    boundary = external_payload.get("external_boundary")
    outputs = boundary.get("outputs") if isinstance(boundary, dict) else None
    actual = {
        (
            str(row.get("sourceNodeId") or row.get("source_node_id") or ""),
            str(row.get("sourcePortId") or row.get("source_port_id") or ""),
            str(row.get("flowUuid") or ""),
        )
        for row in (outputs if isinstance(outputs, list) else [])
        if isinstance(row, dict)
    }
    missing = sorted(expected - actual)
    if missing:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "PROJECT_PTS_PRODUCT_MANIFEST_INCOMPLETE",
                "message": "One or more internal products were not present in the compiled publication boundary",
                "evidence": [
                    {"source_node_id": node_id, "source_port_id": port_id, "flow_uuid": flow_uuid}
                    for node_id, port_id, flow_uuid in missing
                ],
            },
        )


def _project_pts_publish_response(
    *,
    project_id: str,
    pts_uuid: str,
    pts_node_id: str,
    published_row: PtsExternalArtifact,
    graph_hash: str,
    set_active: bool,
    source: dict,
) -> ProjectPtsPublishResponse:
    return ProjectPtsPublishResponse(
        project_id=project_id,
        pts_uuid=pts_uuid,
        pts_node_id=pts_node_id,
        published_artifact_id=str(published_row.id),
        published_version=int(published_row.published_version or 0),
        graph_hash=graph_hash,
        set_active=set_active,
        published_at=published_row.updated_at or published_row.created_at,
        source=dict(source),
    )


# -- Routers ----------------------------------------------------------------

_pts_base_router = APIRouter(tags=["pts"])
_pts_api_router = APIRouter(tags=["api-pts"])


# -- Published PTS catalog --------------------------------------------------

def _published_pts_payload(artifact: PtsExternalArtifact) -> dict:
    return dict(artifact.artifact_json or {}) if isinstance(artifact.artifact_json, dict) else {}


def _published_pts_is_listable(artifact: PtsExternalArtifact) -> bool:
    payload = _published_pts_payload(artifact)
    virtual_processes = payload.get("virtual_processes")
    published_version = artifact.published_version
    return bool(
        payload.get("ok") is True
        and isinstance(virtual_processes, list)
        and len(virtual_processes) > 0
        and published_version is not None
        and int(published_version) >= 1
    )


def _published_pts_product_rows(payload: dict) -> list[dict]:
    frontend_ports = payload.get("frontend_ports")
    if not isinstance(frontend_ports, dict):
        try:
            frontend_ports = _build_frontend_ports_from_external_payload(payload)
        except Exception:
            boundary = payload.get("external_boundary")
            external_outputs = boundary.get("outputs") if isinstance(boundary, dict) else []
            return [dict(row) for row in (external_outputs or []) if isinstance(row, dict)]
    rows = frontend_ports.get("outputs")
    return [dict(row) for row in (rows if isinstance(rows, list) else []) if isinstance(row, dict)]


_PUBLISHED_PTS_IDENTIFIER_PATTERN = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)


def _published_pts_business_label(row: dict, *, index: int) -> tuple[str, str | None]:
    flow_uuid = str(row.get("flowUuid") or row.get("flow_uuid") or "").strip()
    candidates = (
        row.get("product_name"),
        row.get("display_name"),
        row.get("name"),
        row.get("flow_name_en"),
    )
    for candidate in candidates:
        label = str(candidate or "").strip()
        if not label or "::" in label:
            continue
        if label == flow_uuid or (flow_uuid and flow_uuid in label):
            continue
        if _PUBLISHED_PTS_IDENTIFIER_PATTERN.fullmatch(label):
            continue
        return label, None
    name_en = str(row.get("product_name_en") or row.get("flow_name_en") or "").strip() or None
    return f"Product {index}", name_en


def _published_pts_products(payload: dict) -> list[dict]:
    products: list[dict] = []
    for index, row in enumerate(_published_pts_product_rows(payload), start=1):
        flow_uuid = str(row.get("flowUuid") or row.get("flow_uuid") or "").strip()
        name, name_en = _published_pts_business_label(row, index=index)
        products.append(
            {
                "name": name,
                "name_en": name_en or str(row.get("flow_name_en") or "").strip() or None,
                "flow_uuid": flow_uuid,
                "unit": str(row.get("unit") or ""),
                "unit_group": str(row.get("unitGroup") or row.get("unit_group") or ""),
                "source_process_uuid": str(
                    row.get("sourceProcessUuid") or row.get("source_process_uuid") or ""
                ),
                "source_process_name": str(
                    row.get("sourceProcessName") or row.get("source_process_name") or ""
                ),
                "source_node_id": str(row.get("sourceNodeId") or row.get("source_node_id") or ""),
                "source_port_id": str(row.get("sourcePortId") or row.get("source_port_id") or ""),
                "product_key": str(row.get("product_key") or ""),
            }
        )
    return products


def _published_pts_source(
    *,
    artifact: PtsExternalArtifact,
    payload: dict,
    project_names: dict[str, str],
    version_numbers: dict[str, int],
) -> dict:
    raw_source = payload.get("source") if isinstance(payload.get("source"), dict) else {}
    source_project_id = str(raw_source.get("project_id") or artifact.project_id or "").strip()
    source_model_version_id = str(raw_source.get("model_version_id") or "").strip() or None
    source_version_raw = raw_source.get("model_version_number")
    try:
        source_version = int(source_version_raw) if source_version_raw is not None else None
    except (TypeError, ValueError):
        source_version = None
    if source_version is None and source_model_version_id:
        source_version = version_numbers.get(source_model_version_id)
    # Legacy in-project publications have no source record.  Keep their actual
    # project identity but never invent a saved-version number.
    return {
        "project_id": source_project_id,
        "project_name": project_names.get(source_project_id, ""),
        "model_version_id": source_model_version_id,
        "source_version": source_version,
    }


def _published_pts_catalog_item(
    *,
    artifact: PtsExternalArtifact,
    resource_names: dict[str, str],
    project_names: dict[str, str],
    version_numbers: dict[str, int],
) -> dict:
    payload = _published_pts_payload(artifact)
    products = _published_pts_products(payload)
    source = _published_pts_source(
        artifact=artifact,
        payload=payload,
        project_names=project_names,
        version_numbers=version_numbers,
    )
    business_name = str(resource_names.get(str(artifact.pts_uuid)) or "").strip()
    if not business_name or "::" in business_name:
        business_name = products[0]["name"] if products else source["project_name"] or "PTS"
    return {
        "artifact_id": str(artifact.id),
        "pts_uuid": str(artifact.pts_uuid),
        "name": business_name,
        "published_version": int(artifact.published_version or 0),
        "source_project_id": source["project_id"],
        "source_project_name": source["project_name"],
        "source_model_version_id": source["model_version_id"],
        "source_version": source["source_version"],
        "product_count": len(products),
        "products": products,
    }


def _published_pts_search_text(item: dict) -> str:
    parts = [
        str(item.get("name") or ""),
        str(item.get("source_project_id") or ""),
        str(item.get("source_project_name") or ""),
        f"v{item.get('published_version')}",
    ]
    for product in item.get("products") or []:
        if not isinstance(product, dict):
            continue
        parts.extend(
            [
                str(product.get("name") or ""),
                str(product.get("name_en") or ""),
                str(product.get("flow_uuid") or ""),
                str(product.get("source_process_name") or ""),
            ]
        )
    return " ".join(parts).casefold()


def _published_pts_project_names(db: Session, project_ids: set[str]) -> dict[str, str]:
    if not project_ids:
        return {}
    rows = db.query(Model).filter(Model.id.in_(sorted(project_ids))).all()
    return {str(row.id): str(row.name or "") for row in rows}


def _published_pts_version_numbers(db: Session, version_ids: set[str]) -> dict[str, int]:
    if not version_ids:
        return {}
    rows = db.query(ModelVersion).filter(ModelVersion.id.in_(sorted(version_ids))).all()
    return {str(row.id): int(row.version) for row in rows if row.version is not None}


@_pts_api_router.get("/api/published-pts")
def list_published_pts(
    search: str | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=12, ge=1, le=50),
    db: Session = Depends(get_db),
) -> dict:
    """Read-only catalog of exact published PTS artifacts.

    Only successful publications with a non-empty external product manifest are
    listed.  The response never contains an internal graph or definition.
    """

    artifacts = (
        db.query(PtsExternalArtifact)
        .order_by(
            PtsExternalArtifact.updated_at.desc(),
            PtsExternalArtifact.created_at.desc(),
            PtsExternalArtifact.id.desc(),
        )
        .all()
    )
    listable = [row for row in artifacts if _published_pts_is_listable(row)]

    payloads = {str(row.id): _published_pts_payload(row) for row in listable}
    project_ids = {str(row.project_id or "") for row in listable if str(row.project_id or "").strip()}
    for payload in payloads.values():
        raw_source = payload.get("source") if isinstance(payload.get("source"), dict) else {}
        source_project_id = str(raw_source.get("project_id") or "").strip()
        if source_project_id:
            project_ids.add(source_project_id)
    version_ids = {
        str((payload.get("source") or {}).get("model_version_id") or "").strip()
        for payload in payloads.values()
        if isinstance(payload.get("source"), dict)
        and str((payload.get("source") or {}).get("model_version_id") or "").strip()
    }
    project_names = _published_pts_project_names(db, project_ids)
    version_numbers = _published_pts_version_numbers(db, version_ids)

    pts_uuids = {str(row.pts_uuid) for row in listable}
    resource_rows = (
        db.query(PtsResource).filter(PtsResource.pts_uuid.in_(sorted(pts_uuids))).all()
        if pts_uuids
        else []
    )
    resource_names = {str(row.pts_uuid): str(row.name or "") for row in resource_rows}

    items = [
        _published_pts_catalog_item(
            artifact=row,
            resource_names=resource_names,
            project_names=project_names,
            version_numbers=version_numbers,
        )
        for row in listable
    ]
    normalized_search = str(search or "").strip().casefold()
    if normalized_search:
        items = [item for item in items if normalized_search in _published_pts_search_text(item)]

    total = len(items)
    start = (page - 1) * page_size
    return {
        "items": items[start : start + page_size],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


@_pts_api_router.get("/api/published-pts/{artifact_id}/shell")
def get_published_pts_shell(artifact_id: str, db: Session = Depends(get_db)) -> dict:
    """Return the boundary projection for one exact published artifact.

    ``artifact_id`` is the only accepted identity.  ``latest`` / ``active`` are
    never substituted.  This endpoint is read-only and never re-homes the
    source resource into the consumer project.
    """

    resolved_artifact_id = str(artifact_id or "").strip()
    artifact = (
        db.query(PtsExternalArtifact).filter(PtsExternalArtifact.id == resolved_artifact_id).first()
        if resolved_artifact_id
        else None
    )
    if artifact is None:
        raise HTTPException(
            status_code=404,
            detail={
                "code": "PUBLISHED_PTS_ARTIFACT_NOT_FOUND",
                "message": f"Published PTS artifact {resolved_artifact_id or artifact_id} was not found",
            },
        )
    payload = _published_pts_payload(artifact)
    if not _published_pts_is_listable(artifact):
        raise HTTPException(
            status_code=409,
            detail={
                "code": "PUBLISHED_PTS_ARTIFACT_NOT_AVAILABLE",
                "message": "Published PTS artifact has no successful product manifest",
            },
        )

    resource = db.query(PtsResource).filter(PtsResource.pts_uuid == artifact.pts_uuid).first()
    if resource is None:
        # A transient projection needs name/shell defaults only; it is never
        # added to the session or persisted.
        resource = PtsResource(
            project_id=str(artifact.project_id),
            pts_uuid=str(artifact.pts_uuid),
            pts_node_id=str(artifact.pts_node_id),
            shell_node_json={},
        )
    shell_node = _build_pts_shell_snapshot_from_external(row=resource, external=artifact)

    project_names = _published_pts_project_names(
        db, {str(artifact.project_id or ""), str((payload.get("source") or {}).get("project_id") or "")}
    )
    raw_source = payload.get("source") if isinstance(payload.get("source"), dict) else {}
    version_ids = {str(raw_source.get("model_version_id") or "").strip()}
    version_numbers = _published_pts_version_numbers(db, {item for item in version_ids if item})
    source = _published_pts_source(
        artifact=artifact,
        payload=payload,
        project_names=project_names,
        version_numbers=version_numbers,
    )
    return {
        "artifact_id": str(artifact.id),
        "pts_uuid": str(artifact.pts_uuid),
        "published_version": int(artifact.published_version or 0),
        "source": source,
        "shell_node": shell_node,
    }


# -- PTS routes -------------------------------------------------------------

@_pts_base_router.post("/pts/validate", response_model=PtsValidateResponse)
def validate_pts(payload: PtsValidateRequest) -> PtsValidateResponse:
    validate_graph_contract(payload.graph, require_non_empty=False, allow_pts_nodes=True)
    result = validate_pts_compile(
        graph=payload.graph,
        internal_node_ids=payload.internal_node_ids,
        product_node_ids=payload.product_node_ids,
    )
    return PtsValidateResponse(
        ok=result.ok,
        errors=result.errors,
        warnings=result.warnings,
        matrix_size=result.matrix_size,
        invertible=result.invertible,
    )


@_pts_api_router.post("/api/pts/compile", response_model=PtsCompileResponse)
@_pts_base_router.post("/pts/compile", response_model=PtsCompileResponse)
def compile_pts_endpoint(payload: PtsCompileRequest, db: Session = Depends(get_db)) -> PtsCompileResponse:
    validate_graph_contract(payload.graph, require_non_empty=False, allow_pts_nodes=True)
    pts_uuid = str(payload.pts_uuid or "").strip()
    compile_graph = payload.graph
    matched_pts_nodes = [
        node
        for node in compile_graph.nodes
        if node.node_kind == "pts_module" and str(node.pts_uuid or node.process_uuid or "").strip() == pts_uuid
    ]
    if not matched_pts_nodes:
        resource = (
            db.query(PtsResource)
            .filter(PtsResource.project_id == payload.project_id, PtsResource.pts_uuid == pts_uuid)
            .first()
        )
        compile_graph = _build_compile_graph_from_pts_resource(resource) if resource is not None else None
        matched_pts_nodes = [
            node
            for node in (compile_graph.nodes if compile_graph is not None else [])
            if node.node_kind == "pts_module" and str(node.pts_uuid or node.process_uuid or "").strip() == pts_uuid
        ]
        if not matched_pts_nodes:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "PTS_NODE_NOT_FOUND_BY_UUID",
                    "message": f"No PTS node found in graph for pts_uuid={pts_uuid}",
                    "evidence": [{"pts_uuid": pts_uuid}],
                },
            )
    if len(matched_pts_nodes) > 1:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "PTS_UUID_NOT_UNIQUE_IN_GRAPH",
                "message": f"Multiple PTS nodes found in graph for pts_uuid={pts_uuid}",
                "evidence": [{"pts_uuid": pts_uuid, "matched_node_ids": [node.id for node in matched_pts_nodes]}],
            },
        )
    normalize_graph_product_flags(compile_graph)
    normalize_same_flow_uuid_opposite_direction_ports(compile_graph)
    resolved_pts_node_id = matched_pts_nodes[0].id
    ports_policy = _get_pts_resource_ports_policy(db=db, project_id=payload.project_id, pts_uuid=pts_uuid) if pts_uuid else None
    try:
        compile_result = compile_pts(compile_graph, resolved_pts_node_id, ports_policy=ports_policy, db=db)
    except ValueError as exc:
        _raise_pts_compile_value_error_http(exc, resolved_pts_node_id)
    definition = extract_pts_definition(
        graph=compile_graph,
        pts_node_id=resolved_pts_node_id,
        graph_hash=compile_result["graph_hash"],
    )
    definition = _apply_pts_resource_policy_override(
        db=db,
        project_id=payload.project_id,
        definition=definition,
    )
    definition_row = upsert_pts_definition(
        db=db,
        project_id=payload.project_id,
        definition=definition,
    )
    row, cached = upsert_pts_compile_artifact(
        db=db,
        project_id=payload.project_id,
        pts_node_id=resolved_pts_node_id,
        force_recompile=payload.force_recompile,
        compile_result=compile_result,
    )
    try:
        external_payload = build_pts_external_payload(
            project_id=payload.project_id,
            pts_uuid=definition_row.pts_uuid,
            definition=definition_row.definition_json or definition,
            compile_row=row,
        )
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail={
                "code": "PTS_EXTERNAL_PAYLOAD_BUILD_ERROR",
                "message": str(exc),
                "evidence": [{"pts_node_id": resolved_pts_node_id, "compile_id": row.id}],
            },
        ) from exc
    return PtsCompileResponse(
        compile_id=row.id,
        project_id=row.project_id,
        pts_node_id=row.pts_node_id,
        pts_uuid=row.pts_uuid,
        graph_hash=row.graph_hash,
        compile_version=row.compile_version,
        cached=cached,
        ok=row.ok,
        errors=list(row.errors_json or []),
        warnings=list(row.warnings_json or []),
        matrix_size=row.matrix_size,
        invertible=row.invertible,
        artifact=row.artifact_json or {},
        external_preview=external_payload,
    )


@_pts_api_router.get("/api/pts/{pts_uuid}/compiled", response_model=PtsCompiledGetResponse)
@_pts_base_router.get("/pts/{pts_uuid}/compiled", response_model=PtsCompiledGetResponse)
def get_pts_compiled(pts_uuid: str, project_id: str, db: Session = Depends(get_db)) -> PtsCompiledGetResponse:
    definition = (
        db.query(PtsDefinition)
        .filter(PtsDefinition.project_id == project_id, PtsDefinition.pts_uuid == pts_uuid)
        .first()
    )
    if definition is None:
        raise HTTPException(status_code=404, detail="PTS definition not found")

    compiled = (
        db.query(PtsCompileArtifact)
        .filter(
            PtsCompileArtifact.project_id == project_id,
            PtsCompileArtifact.pts_node_id == definition.pts_node_id,
        )
        .order_by(PtsCompileArtifact.updated_at.desc(), PtsCompileArtifact.created_at.desc())
        .first()
    )
    if compiled is None:
        raise HTTPException(status_code=404, detail="PTS compiled artifact not found")

    return PtsCompiledGetResponse(
        project_id=project_id,
        pts_uuid=pts_uuid,
        pts_node_id=compiled.pts_node_id,
        graph_hash=compiled.graph_hash,
        compile_version=compiled.compile_version,
        ok=compiled.ok,
        errors=list(compiled.errors_json or []),
        warnings=list(compiled.warnings_json or []),
        matrix_size=compiled.matrix_size,
        invertible=compiled.invertible,
        definition=definition.definition_json or {},
        artifact=compiled.artifact_json or {},
    )


@_pts_api_router.get("/api/pts/{pts_uuid}/compiled-external", response_model=PtsCompiledExternalResponse)
@_pts_base_router.get("/pts/{pts_uuid}/compiled-external", response_model=PtsCompiledExternalResponse)
def get_pts_compiled_external(
    pts_uuid: str,
    project_id: str,
    published_version: int | None = Query(default=None),
    db: Session = Depends(get_db),
) -> PtsCompiledExternalResponse:
    effective_published_version = published_version
    if effective_published_version is None:
        resource = db.query(PtsResource).filter(PtsResource.pts_uuid == pts_uuid).first()
        if resource is not None and resource.active_published_version is not None:
            effective_published_version = int(resource.active_published_version)
    row = _load_pts_external_artifact(
        db=db,
        project_id=project_id,
        pts_uuid=pts_uuid,
        published_version=effective_published_version,
    )
    if row is None:
        raise HTTPException(status_code=404, detail="PTS external artifact not found")
    payload = row.artifact_json if isinstance(row.artifact_json, dict) else {}
    if not payload.get("pts_uuid"):
        payload = dict(payload)
        payload["pts_uuid"] = str(payload.get("pts_id") or pts_uuid)
    payload = dict(payload)
    payload["published_version"] = int(row.published_version or 0) if row.published_version is not None else None
    payload["source_compile_id"] = str(row.source_compile_id or "") or None
    payload["source_compile_version"] = int(row.source_compile_version or 0) if row.source_compile_version is not None else None
    return PtsCompiledExternalResponse.model_validate(payload)


@_pts_api_router.get("/api/pts/{pts_uuid}", response_model=PtsResourceOut)
@_pts_base_router.get("/pts/{pts_uuid}", response_model=PtsResourceOut)
def get_pts_resource(pts_uuid: str, db: Session = Depends(get_db)) -> PtsResourceOut:
    row = _get_or_materialize_pts_resource_row(db=db, pts_uuid=pts_uuid)
    return _build_pts_resource_out(row=row, db=db)


@_pts_api_router.post("/api/pts/{pts_uuid}/unpack", response_model=PtsUnpackResponse)
@_pts_base_router.post("/pts/{pts_uuid}/unpack", response_model=PtsUnpackResponse)
def unpack_pts_resource(
    pts_uuid: str,
    payload: PtsUnpackRequest | None = None,
    db: Session = Depends(get_db),
) -> PtsUnpackResponse:
    row = _get_or_materialize_pts_resource_row(db=db, pts_uuid=pts_uuid)
    resource = _build_pts_resource_out(row=row, db=db)
    project_id = str((payload.project_id if payload else None) or resource.project_id or row.project_id or "").strip()
    pts_graph = dict(resource.pts_graph or {})
    if not is_graph_non_empty(pts_graph):
        raise HTTPException(
            status_code=409,
            detail={
                "code": "PTS_UNPACK_GRAPH_EMPTY",
                "message": f"PTS pts_uuid={pts_uuid} has no internal graph to unpack.",
                "evidence": {
                    "pts_uuid": pts_uuid,
                    "project_id": project_id or None,
                },
            },
        )
    shell_node = _resolve_pts_shell_snapshot_for_resource(db=db, row=row)
    port_bindings = _build_pts_unpack_port_bindings(
        pts_graph=pts_graph,
        ports_policy=dict(resource.ports_policy or {}),
        shell_node=shell_node,
    )
    resolved_pts_node_id = str((payload.pts_node_id if payload else None) or resource.pts_node_id or row.pts_node_id or shell_node.get("id") or "").strip() or None
    return PtsUnpackResponse(
        project_id=project_id,
        pts_uuid=pts_uuid,
        pts_node_id=resolved_pts_node_id,
        shell_node=shell_node,
        pts_graph=pts_graph,
        port_bindings=port_bindings,
        resource=resource,
    )


@_pts_api_router.post("/api/pts/{pts_uuid}/pack-finalize", response_model=PtsPackFinalizeResponse)
@_pts_base_router.post("/pts/{pts_uuid}/pack-finalize", response_model=PtsPackFinalizeResponse)
def pack_finalize_pts_resource(
    pts_uuid: str,
    payload: PtsPackFinalizeRequest,
    db: Session = Depends(get_db),
) -> PtsPackFinalizeResponse:
    _validate_pts_market_supplier_coverage(
        pts_uuid=pts_uuid,
        pts_node_id=payload.pts_node_id,
        pts_graph=dict(payload.pts_graph or {}),
    )
    derived_ports_policy = _normalize_pts_ports_policy_from_graph(
        pts_graph=dict(payload.pts_graph or {}),
        fallback_policy=None,
    )
    existing_row = db.query(PtsResource).filter(PtsResource.pts_uuid == pts_uuid).first()
    _raise_if_pack_finalize_obviously_reentered(
        pts_uuid=pts_uuid,
        payload=payload,
        derived_ports_policy=derived_ports_policy,
        existing_row=existing_row,
    )
    save_payload = PtsResourceUpdateRequest(
        project_id=payload.project_id,
        name=payload.name,
        pts_node_id=payload.pts_node_id,
        latest_graph_hash=payload.latest_graph_hash,
        pts_graph=dict(payload.pts_graph or {}),
        ports_policy=derived_ports_policy,
        shell_node=dict(payload.shell_node or {}),
    )
    put_pts_resource(pts_uuid=pts_uuid, payload=save_payload, db=db)

    compile_request = PtsCompileRequest(
        graph=HybridGraph.model_validate(
            {
                "functionalUnit": "PTS",
                "nodes": [],
                "exchanges": [],
                "metadata": {},
            }
        ),
        pts_uuid=pts_uuid,
        project_id=payload.project_id,
        force_recompile=payload.force_recompile,
    )
    compile_response = compile_pts_endpoint(payload=compile_request, db=db)

    publish_request = PtsPublishRequest(
        project_id=payload.project_id,
        compile_id=compile_response.compile_id,
        set_active=payload.set_active,
    )
    publish_response = publish_pts_artifact(pts_uuid=pts_uuid, payload=publish_request, db=db)

    row = db.query(PtsResource).filter(PtsResource.pts_uuid == pts_uuid).first()
    external = db.query(PtsExternalArtifact).filter(PtsExternalArtifact.id == publish_response.published_artifact_id).first()
    if row is None or external is None:
        raise HTTPException(status_code=500, detail="PTS pack/finalize completed but resource refresh failed")

    shell_snapshot = _build_pts_shell_snapshot_from_external(row=row, external=external)
    port_id_map = _build_pts_port_id_map(shell_node=shell_snapshot)
    default_visible_port_ids = _resolve_default_visible_port_ids(
        shell_node=shell_snapshot,
        hints=list(payload.default_visible_port_hints or []),
    )
    if default_visible_port_ids:
        shell_snapshot = _apply_default_visible_port_ids_to_shell_node(
            shell_node=shell_snapshot,
            default_visible_port_ids=default_visible_port_ids,
        )
        external_payload = _apply_default_visible_port_ids_to_external_payload(
            payload=dict(external.artifact_json or {}),
            shell_node=shell_snapshot,
            default_visible_port_ids=default_visible_port_ids,
        )
        external.artifact_json = external_payload
    row.shell_node_json = dict(shell_snapshot)
    db.commit()
    db.refresh(row)
    if default_visible_port_ids:
        db.refresh(external)

    return PtsPackFinalizeResponse(
        project_id=payload.project_id,
        pts_uuid=pts_uuid,
        pts_node_id=str(row.pts_node_id or "") or None,
        compile_id=str(compile_response.compile_id),
        compile_version=(int(compile_response.compile_version) if compile_response.compile_version is not None else None),
        published_artifact_id=str(publish_response.published_artifact_id),
        published_version=int(publish_response.published_version),
        active_published_version=(int(publish_response.active_published_version) if publish_response.active_published_version is not None else None),
        graph_hash=str(publish_response.graph_hash),
        shell_node=shell_snapshot,
        port_id_map=port_id_map,
        default_visible_port_ids=default_visible_port_ids,
        warnings=list(publish_response.warnings or []),
    )


@_pts_api_router.put("/api/pts/{pts_uuid}", response_model=PtsResourceOut)
@_pts_base_router.put("/pts/{pts_uuid}", response_model=PtsResourceOut)
def put_pts_resource(pts_uuid: str, payload: PtsResourceUpdateRequest, db: Session = Depends(get_db)) -> PtsResourceOut:
    row = _pr.upsert_pts_resource_from_update(db=db, pts_uuid=pts_uuid, payload=payload)
    return _build_pts_resource_out(row=row, db=db)


@_pts_api_router.post("/api/pts/{pts_uuid}/publish", response_model=PtsPublishResponse)
@_pts_base_router.post("/pts/{pts_uuid}/publish", response_model=PtsPublishResponse)
def publish_pts_artifact(pts_uuid: str, payload: PtsPublishRequest, db: Session = Depends(get_db)) -> PtsPublishResponse:
    definition_row = (
        db.query(PtsDefinition)
        .filter(PtsDefinition.project_id == payload.project_id, PtsDefinition.pts_uuid == pts_uuid)
        .first()
    )
    if definition_row is None:
        raise HTTPException(status_code=404, detail="PTS definition not found")

    compile_row = _resolve_compile_row_for_publish(db=db, pts_uuid=pts_uuid, payload=payload)
    definition = dict(definition_row.definition_json or {})
    definition = _apply_pts_resource_policy_override(
        db=db,
        project_id=payload.project_id,
        definition=definition,
    )
    resource_for_validation = (
        db.query(PtsResource)
        .filter(PtsResource.project_id == payload.project_id, PtsResource.pts_uuid == pts_uuid)
        .first()
    )
    validation_graph = dict(definition.get("pts_graph") or {})
    if not is_graph_non_empty(validation_graph) and resource_for_validation is not None:
        validation_graph = dict(resource_for_validation.pts_graph_json or {})
    market_warnings = _validate_pts_market_supplier_coverage(
        pts_uuid=pts_uuid,
        pts_node_id=compile_row.pts_node_id,
        pts_graph=validation_graph,
    )
    _raise_if_pts_market_has_no_internal_share(
        pts_uuid=pts_uuid,
        pts_node_id=compile_row.pts_node_id,
        pts_graph=validation_graph,
    )
    external_payload = build_pts_external_payload(
        project_id=payload.project_id,
        pts_uuid=pts_uuid,
        definition=definition,
        compile_row=compile_row,
    )
    _enrich_pts_external_payload_flow_name_en(external_payload, db=db)
    published_row = upsert_pts_external_artifact(
        db=db,
        project_id=payload.project_id,
        pts_uuid=pts_uuid,
        pts_node_id=compile_row.pts_node_id,
        graph_hash=compile_row.graph_hash,
        payload=external_payload,
        source_compile_id=str(compile_row.id),
        source_compile_version=(int(compile_row.compile_version) if compile_row.compile_version is not None else None),
        set_active=payload.set_active,
    )
    resource = _upsert_pts_resource_from_definition(
        db=db,
        definition_row=definition_row,
        compile_row=compile_row,
        external_row=published_row,
    )
    resource.shell_node_json = _build_pts_shell_snapshot_from_external(row=resource, external=published_row)
    if payload.set_active:
        resource.active_published_version = int(published_row.published_version or 0) or resource.active_published_version
    db.commit()
    db.refresh(resource)
    active_version = int(resource.active_published_version) if resource and resource.active_published_version is not None else None
    publish_warnings = _build_pts_publish_warnings(
        project_id=payload.project_id,
        pts_uuid=pts_uuid,
        pts_node_id=compile_row.pts_node_id,
        pts_graph=dict(resource.pts_graph_json or {}) if resource is not None else {},
        external_payload=external_payload,
    )
    publish_warnings = [*market_warnings, *publish_warnings]
    return PtsPublishResponse(
        project_id=payload.project_id,
        pts_uuid=pts_uuid,
        pts_node_id=compile_row.pts_node_id,
        published_artifact_id=str(published_row.id),
        published_version=int(published_row.published_version or 0),
        source_compile_id=str(compile_row.id),
        source_compile_version=(int(compile_row.compile_version) if compile_row.compile_version is not None else None),
        graph_hash=compile_row.graph_hash,
        active_published_version=active_version,
        published_at=published_row.updated_at or published_row.created_at,
        external_preview=external_payload,
        warnings=publish_warnings,
    )


@_pts_api_router.post(
    "/api/projects/{project_id}/versions/{model_version_id}/publish-pts",
    response_model=ProjectPtsPublishResponse,
)
def publish_project_version_as_pts(
    project_id: str,
    model_version_id: str,
    payload: ProjectPtsPublishRequest | None = None,
    db: Session = Depends(get_db),
) -> ProjectPtsPublishResponse:
    """Publish one exact frozen ``ModelVersion`` as a reusable PTS.

    The source graph always comes from the version row; the client can only
    choose whether the resulting publication becomes active.
    """

    set_active = True if payload is None else bool(payload.set_active)
    resolved_project_id = str(project_id or "").strip()
    resolved_version_id = str(model_version_id or "").strip()
    if not resolved_project_id or not resolved_version_id:
        raise HTTPException(
            status_code=404,
            detail={"code": "MODEL_VERSION_NOT_FOUND", "message": "Model version was not found"},
        )

    version = db.query(ModelVersion).filter(ModelVersion.id == resolved_version_id).first()
    if version is None:
        raise HTTPException(
            status_code=404,
            detail={
                "code": "MODEL_VERSION_NOT_FOUND",
                "message": f"Model version {resolved_version_id} was not found",
            },
        )
    if str(version.model_id or "") != resolved_project_id:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "MODEL_VERSION_PROJECT_MISMATCH",
                "message": "Model version does not belong to the requested project",
                "evidence": [
                    {
                        "project_id": resolved_project_id,
                        "model_version_id": resolved_version_id,
                        "model_version_project_id": str(version.model_id or ""),
                    }
                ],
            },
        )

    stored_graph = version.hybrid_graph_json if isinstance(version.hybrid_graph_json, dict) else {}
    if not stored_graph or not is_graph_non_empty(stored_graph):
        raise HTTPException(
            status_code=422,
            detail={
                "code": "PROJECT_PTS_GRAPH_EMPTY",
                "message": "Model version contains no graph to publish",
            },
        )

    try:
        normalized_graph = _normalize_graph_json_for_storage(copy.deepcopy(stored_graph))
        current_graph_hash = compute_graph_hash_from_slim_graph(slim_graph_for_storage(normalized_graph))
        source_graph_model = HybridGraph.model_validate(normalized_graph)
    except Exception as exc:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "PROJECT_PTS_GRAPH_INVALID",
                "message": f"Model version graph is invalid: {exc}",
            },
        ) from exc

    stored_graph_hash = str(version.graph_hash or "").strip()
    if stored_graph_hash and current_graph_hash != stored_graph_hash:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "PROJECT_PTS_SOURCE_VERSION_TAMPERED",
                "message": "Frozen model version graph no longer matches its recorded graph hash",
                "evidence": [
                    {
                        "project_id": resolved_project_id,
                        "model_version_id": resolved_version_id,
                        "recorded_graph_hash": stored_graph_hash,
                        "current_graph_hash": current_graph_hash,
                    }
                ],
            },
        )

    shell_graph, nested_pts_expanded = _expand_nested_pts_for_project_publication(
        db=db,
        project_id=resolved_project_id,
        graph=source_graph_model,
    )
    build_input = (
        shell_graph.model_dump(mode="python") if nested_pts_expanded else normalized_graph
    )
    version_graph_sha256 = _publication_graph_sha256(normalized_graph)

    try:
        built = build_project_version_pts_graph(
            project_id=resolved_project_id,
            model_version_id=resolved_version_id,
            graph=build_input,
        )
    except ProjectPtsGraphError as exc:
        _raise_project_pts_graph_http(exc, default_code="PROJECT_PTS_GRAPH_INVALID")

    pts_uuid = str(built["pts_uuid"])
    pts_node_id = str(built["pts_node_id"])
    source = dict(built["source"])
    source["version_graph_sha256"] = version_graph_sha256
    source["nested_pts_expanded"] = bool(nested_pts_expanded)
    source["model_version_number"] = int(version.version or 0)

    try:
        built_graph_model = HybridGraph.model_validate(built["graph"])
        pts_graph_hash = compute_pts_graph_hash(built_graph_model, pts_node_id)
    except ValueError as exc:
        _raise_project_pts_graph_http(exc, default_code="PROJECT_PTS_GRAPH_INVALID")

    existing = (
        db.query(PtsExternalArtifact)
        .filter(
            PtsExternalArtifact.project_id == resolved_project_id,
            PtsExternalArtifact.pts_uuid == pts_uuid,
        )
        .order_by(PtsExternalArtifact.published_version.desc())
        .first()
    )
    if existing is not None:
        existing_artifact = existing.artifact_json if isinstance(existing.artifact_json, dict) else {}
        existing_source = (
            existing_artifact.get("source") if isinstance(existing_artifact.get("source"), dict) else {}
        )
        same_source = (
            str(existing_source.get("project_id") or "") == resolved_project_id
            and str(existing_source.get("model_version_id") or "") == resolved_version_id
            and str(existing_source.get("graph_sha256") or "") == str(source.get("graph_sha256") or "")
            and str(existing_source.get("version_graph_sha256") or "") == version_graph_sha256
        )
        if not same_source:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "PROJECT_PTS_SOURCE_VERSION_TAMPERED",
                    "message": (
                        "This model version already has an immutable PTS publication whose source "
                        "no longer matches the frozen version graph"
                    ),
                    "evidence": [
                        {
                            "project_id": resolved_project_id,
                            "model_version_id": resolved_version_id,
                            "pts_uuid": pts_uuid,
                            "published_artifact_id": str(existing.id),
                            "published_version": int(existing.published_version or 0),
                            "published_source": existing_source,
                            "current_source": source,
                        }
                    ],
                },
            )
        resource = db.query(PtsResource).filter(PtsResource.pts_uuid == pts_uuid).first()
        if resource is not None and set_active:
            resource.active_published_version = (
                int(existing.published_version)
                if existing.published_version is not None
                else resource.active_published_version
            )
            db.commit()
        return _project_pts_publish_response(
            project_id=resolved_project_id,
            pts_uuid=pts_uuid,
            pts_node_id=pts_node_id,
            published_row=existing,
            graph_hash=str(existing.graph_hash or pts_graph_hash),
            set_active=set_active,
            source=existing_source,
        )

    definition = extract_pts_definition(
        graph=built_graph_model,
        pts_node_id=pts_node_id,
        graph_hash=pts_graph_hash,
    )
    _force_project_pts_publication_policy(definition)
    ports_policy = definition.get("ports_policy") if isinstance(definition.get("ports_policy"), dict) else None

    try:
        compile_result = compile_pts(
            built_graph_model,
            pts_node_id,
            ports_policy=ports_policy,
            db=db,
        )
    except ValueError as exc:
        _raise_project_pts_compile_http(exc, pts_node_id)

    validation = compile_result.get("validation")
    artifact = compile_result.get("artifact") if isinstance(compile_result.get("artifact"), dict) else {}
    virtual_processes = artifact.get("virtual_processes") if isinstance(artifact.get("virtual_processes"), list) else []
    if validation is None or not bool(getattr(validation, "ok", False)) or not virtual_processes:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "PROJECT_PTS_COMPILE_FAILED",
                "message": "PTS compile did not produce a valid publishable artifact",
                "evidence": [
                    {
                        "pts_node_id": pts_node_id,
                        "errors": list(getattr(validation, "errors", []) or []),
                        "virtual_process_count": len(virtual_processes),
                    }
                ],
            },
        )

    transient_compile_row = PtsCompileArtifact(
        project_id=resolved_project_id,
        pts_node_id=pts_node_id,
        pts_uuid=pts_uuid,
        graph_hash=str(compile_result["graph_hash"]),
        compile_version=None,
        ok=bool(getattr(validation, "ok", False)),
        matrix_size=int(getattr(validation, "matrix_size", 0) or 0),
        invertible=bool(getattr(validation, "invertible", False)),
        errors_json=list(getattr(validation, "errors", []) or []),
        warnings_json=list(getattr(validation, "warnings", []) or []),
        artifact_json=artifact,
    )
    external_payload = build_pts_external_payload(
        project_id=resolved_project_id,
        pts_uuid=pts_uuid,
        definition=definition,
        compile_row=transient_compile_row,
    )
    external_payload["source"] = dict(source)
    _assert_published_product_coverage(built_graph=built_graph_model, external_payload=external_payload)

    definition_row = upsert_pts_definition(
        commit=False,
        db=db,
        project_id=resolved_project_id,
        definition=definition,
    )
    compile_row, _ = upsert_pts_compile_artifact(
        commit=False,
        db=db,
        project_id=resolved_project_id,
        pts_node_id=pts_node_id,
        force_recompile=False,
        compile_result=compile_result,
    )
    published_row = upsert_pts_external_artifact(
        commit=False,
        db=db,
        project_id=resolved_project_id,
        pts_uuid=pts_uuid,
        pts_node_id=pts_node_id,
        graph_hash=str(compile_row.graph_hash),
        payload=external_payload,
        source_compile_id=str(compile_row.id),
        source_compile_version=(
            int(compile_row.compile_version) if compile_row.compile_version is not None else None
        ),
        set_active=set_active,
    )
    resource = _upsert_pts_resource_from_definition(
        db=db,
        definition_row=definition_row,
        compile_row=compile_row,
    )
    resource.latest_published_version = (
        int(published_row.published_version or 0) or resource.latest_published_version
    )
    resource.published_at = published_row.updated_at or published_row.created_at
    resource.compiled_graph_hash = str(published_row.graph_hash or "") or resource.compiled_graph_hash
    if set_active:
        resource.active_published_version = int(published_row.published_version or 0)
    resource.shell_node_json = _build_pts_shell_snapshot_from_external(
        row=resource,
        external=published_row,
    )
    db.commit()
    db.refresh(published_row)

    return _project_pts_publish_response(
        project_id=resolved_project_id,
        pts_uuid=pts_uuid,
        pts_node_id=pts_node_id,
        published_row=published_row,
        graph_hash=str(published_row.graph_hash or pts_graph_hash),
        set_active=set_active,
        source=source,
    )


@_pts_api_router.get("/api/pts/{pts_uuid}/compile-history", response_model=PtsCompileHistoryResponse)
@_pts_base_router.get("/pts/{pts_uuid}/compile-history", response_model=PtsCompileHistoryResponse)
def get_pts_compile_history(pts_uuid: str, project_id: str, db: Session = Depends(get_db)) -> PtsCompileHistoryResponse:
    rows = (
        db.query(PtsCompileArtifact)
        .filter(PtsCompileArtifact.project_id == project_id, PtsCompileArtifact.pts_uuid == pts_uuid)
        .order_by(PtsCompileArtifact.compile_version.desc(), PtsCompileArtifact.updated_at.desc(), PtsCompileArtifact.created_at.desc())
        .all()
    )
    return PtsCompileHistoryResponse(
        project_id=project_id,
        pts_uuid=pts_uuid,
        items=[
            PtsVersionItem(
                id=str(row.id),
                graph_hash=str(row.graph_hash),
                version=(int(row.compile_version) if row.compile_version is not None else None),
                created_at=row.created_at,
                updated_at=row.updated_at,
                ok=bool(row.ok),
                matrix_size=int(row.matrix_size),
                invertible=bool(row.invertible),
            )
            for row in rows
        ],
    )


@_pts_api_router.get("/api/pts/{pts_uuid}/published-history", response_model=PtsPublishedHistoryResponse)
@_pts_base_router.get("/pts/{pts_uuid}/published-history", response_model=PtsPublishedHistoryResponse)
def get_pts_published_history(pts_uuid: str, project_id: str, db: Session = Depends(get_db)) -> PtsPublishedHistoryResponse:
    resource = db.query(PtsResource).filter(PtsResource.pts_uuid == pts_uuid).first()
    rows = (
        db.query(PtsExternalArtifact)
        .filter(PtsExternalArtifact.project_id == project_id, PtsExternalArtifact.pts_uuid == pts_uuid)
        .order_by(PtsExternalArtifact.published_version.desc(), PtsExternalArtifact.updated_at.desc(), PtsExternalArtifact.created_at.desc())
        .all()
    )
    return PtsPublishedHistoryResponse(
        project_id=project_id,
        pts_uuid=pts_uuid,
        active_published_version=(int(resource.active_published_version) if resource and resource.active_published_version is not None else None),
        items=[
            PtsVersionItem(
                id=str(row.id),
                graph_hash=str(row.graph_hash),
                version=(int(row.published_version) if row.published_version is not None else None),
                created_at=row.created_at,
                updated_at=row.updated_at,
                source_compile_id=(str(row.source_compile_id) if row.source_compile_id else None),
                source_compile_version=(int(row.source_compile_version) if row.source_compile_version is not None else None),
            )
            for row in rows
        ],
    )


@_pts_api_router.get("/api/pts/{pts_uuid}/artifact-diagnostics", response_model=PtsArtifactDiagnosticsResponse)
@_pts_base_router.get("/pts/{pts_uuid}/artifact-diagnostics", response_model=PtsArtifactDiagnosticsResponse)
def get_pts_artifact_diagnostics(
    pts_uuid: str,
    project_id: str,
    kind: str = Query("published", pattern="^(compile|published)$"),
    artifact_id: str | None = Query(default=None),
    version: int | None = Query(default=None),
    db: Session = Depends(get_db),
) -> PtsArtifactDiagnosticsResponse:
    artifact_id = artifact_id if isinstance(artifact_id, str) and artifact_id.strip() else None
    version = version if isinstance(version, int) else None
    resource = (
        db.query(PtsResource)
        .filter(PtsResource.project_id == project_id, PtsResource.pts_uuid == pts_uuid)
        .first()
    )
    active_published_version = (
        int(resource.active_published_version)
        if resource is not None and resource.active_published_version is not None
        else None
    )

    if kind == "compile":
        compile_query = db.query(PtsCompileArtifact).filter(
            PtsCompileArtifact.project_id == project_id,
            PtsCompileArtifact.pts_uuid == pts_uuid,
        )
        if artifact_id:
            row = compile_query.filter(PtsCompileArtifact.id == artifact_id).first()
        elif version is not None:
            row = compile_query.filter(PtsCompileArtifact.compile_version == version).first()
        else:
            row = compile_query.order_by(
                PtsCompileArtifact.compile_version.desc(),
                PtsCompileArtifact.updated_at.desc(),
                PtsCompileArtifact.created_at.desc(),
            ).first()
        if row is None:
            raise HTTPException(status_code=404, detail="PTS compile artifact not found")
        artifact = row.artifact_json if isinstance(row.artifact_json, dict) else {}
        summary, virtual_processes = _pts_artifact_summary(artifact)
        resource_hash = str(resource.latest_graph_hash or "") if resource is not None and resource.latest_graph_hash else None
        return PtsArtifactDiagnosticsResponse(
            project_id=project_id,
            pts_uuid=pts_uuid,
            artifact_kind="compile",
            artifact_id=str(row.id),
            version=(int(row.compile_version) if row.compile_version is not None else None),
            graph_hash=str(row.graph_hash),
            resource_latest_graph_hash=resource_hash,
            active_published_version=active_published_version,
            stale_against_resource=bool(resource_hash and resource_hash != str(row.graph_hash)),
            ok=bool(row.ok),
            matrix_size=int(row.matrix_size),
            invertible=bool(row.invertible),
            errors=list(row.errors_json or []),
            warnings=list(row.warnings_json or []),
            summary=summary,
            virtual_processes=virtual_processes,
            artifact=artifact,
        )

    published_query = db.query(PtsExternalArtifact).filter(
        PtsExternalArtifact.project_id == project_id,
        PtsExternalArtifact.pts_uuid == pts_uuid,
    )
    if artifact_id:
        published_row = published_query.filter(PtsExternalArtifact.id == artifact_id).first()
    elif version is not None:
        published_row = published_query.filter(PtsExternalArtifact.published_version == version).first()
    elif active_published_version is not None:
        published_row = published_query.filter(PtsExternalArtifact.published_version == active_published_version).first()
    else:
        published_row = published_query.order_by(
            PtsExternalArtifact.published_version.desc(),
            PtsExternalArtifact.updated_at.desc(),
            PtsExternalArtifact.created_at.desc(),
        ).first()
    if published_row is None:
        raise HTTPException(status_code=404, detail="PTS published artifact not found")
    artifact = published_row.artifact_json if isinstance(published_row.artifact_json, dict) else {}
    summary, virtual_processes = _pts_artifact_summary(artifact)
    resource_hash = str(resource.latest_graph_hash or "") if resource is not None and resource.latest_graph_hash else None
    return PtsArtifactDiagnosticsResponse(
        project_id=project_id,
        pts_uuid=pts_uuid,
        artifact_kind="published",
        artifact_id=str(published_row.id),
        version=(int(published_row.published_version) if published_row.published_version is not None else None),
        graph_hash=str(published_row.graph_hash),
        resource_latest_graph_hash=resource_hash,
        active_published_version=active_published_version,
        source_compile_id=(str(published_row.source_compile_id) if published_row.source_compile_id else None),
        source_compile_version=(int(published_row.source_compile_version) if published_row.source_compile_version is not None else None),
        stale_against_resource=bool(resource_hash and resource_hash != str(published_row.graph_hash)),
        summary=summary,
        virtual_processes=virtual_processes,
        artifact=artifact,
    )


@_pts_api_router.get("/api/pts/{pts_uuid}/ports")
@_pts_base_router.get("/pts/{pts_uuid}/ports")
def get_pts_ports(
    pts_uuid: str,
    project_id: str,
    published_version: int | None = Query(default=None),
    db: Session = Depends(get_db),
) -> dict:
    # Open-source contract: main-graph and PTS shell reads must always consume the
    # current active/latest published artifact. Historical published-version binding
    # is reserved for future SaaS/commercial version management and is intentionally
    # ignored here to prevent stale frontend callers from pulling old shell ports.
    resource = db.query(PtsResource).filter(PtsResource.pts_uuid == pts_uuid).first()
    effective_published_version = None
    if resource is not None and resource.active_published_version is not None:
        effective_published_version = int(resource.active_published_version)
    row = _load_pts_external_artifact(
        db=db,
        project_id=project_id,
        pts_uuid=pts_uuid,
        published_version=effective_published_version,
    )
    if row is None:
        raise HTTPException(status_code=404, detail="PTS external artifact not found")
    payload = dict(row.artifact_json or {}) if isinstance(row.artifact_json, dict) else {}
    _enrich_pts_external_payload_flow_name_en(payload, db=db)
    frontend_ports = _build_frontend_ports_from_external_payload(payload)
    _enrich_frontend_ports_flow_name_en(frontend_ports, db=db)
    return {
        "project_id": project_id,
        "pts_uuid": pts_uuid,
        "pts_node_id": payload.get("pts_node_id"),
        "graph_hash": payload.get("graph_hash"),
        "published_version": (int(row.published_version) if row.published_version is not None else None),
        "source_compile_version": (int(row.source_compile_version) if row.source_compile_version is not None else None),
        "ports": frontend_ports,
        "output_virtual_process_bindings": payload.get("output_virtual_process_bindings", []),
        "virtual_processes": payload.get("virtual_processes", []),
    }
