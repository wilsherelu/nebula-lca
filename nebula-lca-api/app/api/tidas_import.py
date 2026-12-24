"""TIDAS Import API routes (flows/processes/models/bundle + report).

Extracted from ``app.main`` for Stage 5C. Uses ``APIRouter`` pattern;
the router is included in main.py via ``app.include_router(_base_router)``.

URL paths preserved to match the original ``@app.xxx`` registrations.

Complex parsing/graph helpers are imported lazily from the shared TIDAS
import core so upload routes and remote platform sync use the same semantics.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import StreamingResponse
from sqlalchemy.orm import Session

from ..database import get_db
from ..models import DebugDiagnostic, Model, ReferenceProcess
from ..schemas import (
    FilteredExchangeEvidence,
    ProcessImportReportResponse,
    ProcessImportWarning,
    TidasImportReportResponse,
    TidasImportRequest,
    TidasModelImportRequest,
)

_TIDAS_IMPORT_DIAGNOSTIC_TYPE = "tidas.import.report.v1"

# ── Lazy helpers from main.py (circular avoidance) ────────────────────────

_tidas_helpers = None


def _ensure_tidas_helpers():
    """Lazily import shared helpers from service code to break circular deps."""
    global _tidas_helpers
    if _tidas_helpers is not None:
        return
    # fmt: off
    from ..services.tidas_import_core import (
        TIDAS_FLOW_IMPORT_SOURCE,
        TIDAS_BUNDLE_FLOW_IMPORT_SOURCE,
        _safe_str,
        _coerce_form_bool,
        _is_protected_builtin_flow,
        _label_imported_elementary_flow_source,
        _extract_tidas_flow_record,
        _extract_tidas_process_record,
        _hydrate_exchange_flow_semantics,
        _reference_flow_uuid_from_quantitative_reference,
        _extract_tidas_model_record,
        _parse_tidas_uploaded_json,
        _parse_tidas_json_payload,
        _parse_tidas_bundle_zip,
        _read_uploaded_bytes,
        _build_tidas_graph_from_model_record,
        _misclassified_elementary_port_uuids,
        _build_tidas_base_report as _btbr,
        _finalize_tidas_report as _ftr,
        _persist_tidas_import_report as _ptir,
        _filter_exchanges_with_evidence,
        TidasAllocationImportError,
        _flow_uuid_set_cached,
        _refresh_flow_runtime_caches_for_current_request,
        _top_missing_flow_uuids,
        _create_project_version_from_graph_json,
        _invalidate_management_caches,
        _upsert_flow_record,
    )
    from ..services.flow_versions import (
        TG_LEGACY_NAMESPACE,
        TG_LEGACY_VERSION,
        TIDAS_NAMESPACE,
    )
    # fmt: on
    _tidas_helpers = {
        "TIDAS_FLOW_IMPORT_SOURCE": TIDAS_FLOW_IMPORT_SOURCE,
        "TIDAS_BUNDLE_FLOW_IMPORT_SOURCE": TIDAS_BUNDLE_FLOW_IMPORT_SOURCE,
        "_safe_str": _safe_str,
        "_coerce_form_bool": _coerce_form_bool,
        "_is_protected_builtin_flow": _is_protected_builtin_flow,
        "_label_imported_elementary_flow_source": _label_imported_elementary_flow_source,
        "_extract_tidas_flow_record": _extract_tidas_flow_record,
        "_extract_tidas_process_record": _extract_tidas_process_record,
        "_hydrate_exchange_flow_semantics": _hydrate_exchange_flow_semantics,
        "_reference_flow_uuid_from_quantitative_reference": _reference_flow_uuid_from_quantitative_reference,
        "_extract_tidas_model_record": _extract_tidas_model_record,
        "_parse_tidas_uploaded_json": _parse_tidas_uploaded_json,
        "_parse_tidas_json_payload": _parse_tidas_json_payload,
        "_parse_tidas_bundle_zip": _parse_tidas_bundle_zip,
        "_read_uploaded_bytes": _read_uploaded_bytes,
        "_build_tidas_graph_from_model_record": _build_tidas_graph_from_model_record,
        "_misclassified_elementary_port_uuids": _misclassified_elementary_port_uuids,
        "_build_tidas_base_report": _btbr,
        "_finalize_tidas_report": _ftr,
        "_persist_tidas_import_report": _ptir,
        "_filter_exchanges_with_evidence": _filter_exchanges_with_evidence,
        "TidasAllocationImportError": TidasAllocationImportError,
        "_flow_uuid_set_cached": _flow_uuid_set_cached,
        "_refresh_flow_runtime_caches_for_current_request": _refresh_flow_runtime_caches_for_current_request,
        "_top_missing_flow_uuids": _top_missing_flow_uuids,
        "_create_project_version_from_graph_json": _create_project_version_from_graph_json,
        "_invalidate_management_caches": _invalidate_management_caches,
        "_upsert_flow_record": _upsert_flow_record,
        "TG_LEGACY_NAMESPACE": TG_LEGACY_NAMESPACE,
        "TG_LEGACY_VERSION": TG_LEGACY_VERSION,
        "TIDAS_NAMESPACE": TIDAS_NAMESPACE,
    }


def _h(name: str):
    """Get a helper from the lazy-imported dict."""
    _ensure_tidas_helpers()
    return _tidas_helpers[name]


# ── Routers ────────────────────────────────────────────────────────────────
_base_router = APIRouter(prefix="/import")
_api_router = APIRouter(prefix="/api/import")


# ── Helpers ────────────────────────────────────────────────────────────────

def _build_tidas_base_report(*, import_type: str, payload: object) -> dict:
    upsert_mode_value = _h("_safe_str")(getattr(payload, "upsert_mode", None)) or "update"
    return {
        "job_id": str(uuid.uuid4()),
        "import_type": import_type,
        "source_path": "",
        "dry_run": bool(getattr(payload, "dry_run", False)),
        "upsert_mode": upsert_mode_value,
        "strict_mode": bool(getattr(payload, "strict_mode", False)),
        "total_files": 0,
        "total_records": 0,
        "inserted": 0,
        "updated": 0,
        "skipped": 0,
        "failed": 0,
        "warnings": [],
        "errors": [],
        "imported_process_count": 0,
        "imported_exchange_count": 0,
        "filtered_exchange_count": 0,
        "filtered_exchanges": [],
        "top_missing_flow_uuids": [],
        "imported_count": 0,
        "filtered_count": 0,
        "warning_count": 0,
        "failed_count": 0,
        "unresolved_count": 0,
        "summary": {},
        "unresolved": [],
        "unresolved_items": [],
        "model_topology_empty_count": 0,
        "created_projects": [],
        "created_at": datetime.utcnow(),
    }


def _finalize_tidas_report(report: dict) -> dict:
    imported_count = int(report.get("imported_process_count") or 0)
    if imported_count <= 0:
        imported_count = int(report.get("inserted") or 0) + int(report.get("updated") or 0)
    filtered_count = int(report.get("filtered_exchange_count") or 0)
    warning_count = len(list(report.get("warnings") or []))
    failed_count = int(report.get("failed") or 0)
    unresolved_items = list(report.get("unresolved_items") or [])
    unresolved_count = int(report.get("unresolved_count") or len(unresolved_items))
    report["imported_count"] = imported_count
    report["filtered_count"] = filtered_count
    report["warning_count"] = warning_count
    report["failed_count"] = failed_count
    report["unresolved_count"] = unresolved_count
    report["unresolved"] = unresolved_items
    report["summary"] = {
        "job_id": report.get("job_id"),
        "import_type": report.get("import_type"),
        "source_path": report.get("source_path"),
        "dry_run": bool(report.get("dry_run")),
        "upsert_mode": report.get("upsert_mode"),
        "strict_mode": bool(report.get("strict_mode")),
        "total_files": int(report.get("total_files") or 0),
        "total_records": int(report.get("total_records") or 0),
        "imported_count": imported_count,
        "filtered_count": filtered_count,
        "warning_count": warning_count,
        "failed_count": failed_count,
        "unresolved_count": unresolved_count,
        "created_projects": list(report.get("created_projects") or []),
    }
    return report


def _persist_tidas_import_report(db: Session, report_payload: dict) -> TidasImportReportResponse:
    report_payload = _finalize_tidas_report(report_payload)
    report_model = TidasImportReportResponse.model_validate(report_payload)
    report_json = report_model.model_dump(mode="json")
    row = db.get(DebugDiagnostic, report_model.job_id)
    if row is None:
        row = DebugDiagnostic(
            id=report_model.job_id,
            diagnostic_type=_TIDAS_IMPORT_DIAGNOSTIC_TYPE,
            payload_json={
                "import_type": report_model.import_type,
                "source_path": report_model.source_path,
                "dry_run": report_model.dry_run,
                "upsert_mode": report_model.upsert_mode,
                "strict_mode": report_model.strict_mode,
            },
            result_json=report_json,
            created_at=datetime.utcnow(),
        )
        db.add(row)
    else:
        row.diagnostic_type = _TIDAS_IMPORT_DIAGNOSTIC_TYPE
        row.result_json = report_json
    db.commit()
    return report_model


# ── Import flows route ────────────────────────────────────────────────────

@_api_router.post("/tidas/flows", response_model=TidasImportReportResponse)
@_base_router.post("/tidas/flows", response_model=TidasImportReportResponse)
async def import_tidas_flows(
    file: UploadFile = File(...),
    dry_run: bool | str | None = Form(default=None),
    upsert_mode: str | None = Form(default=None),
    strict_mode: bool | str | None = Form(default=None),
    db: Session = Depends(get_db),
) -> TidasImportReportResponse:
    _coerce = _h("_coerce_form_bool")
    _build_base = _h("_build_tidas_base_report")
    _parse = _h("_parse_tidas_uploaded_json")
    _extract = _h("_extract_tidas_flow_record")
    _label = _h("_label_imported_elementary_flow_source")
    _persist = _h("_persist_tidas_import_report")
    _upsert_flow = _h("_upsert_flow_record")
    _invalidate = _h("_invalidate_management_caches")
    TIDAS_SRC = _h("TIDAS_FLOW_IMPORT_SOURCE")
    TG_NAMESPACE = _h("TG_LEGACY_NAMESPACE")
    TG_VERSION = _h("TG_LEGACY_VERSION")
    REMOTE_NAMESPACE = _h("TIDAS_NAMESPACE")

    payload = TidasImportRequest(
        dry_run=_coerce(dry_run, default=False),
        upsert_mode=str(upsert_mode or "update").strip() or "update",
        strict_mode=_coerce(strict_mode, default=False),
    )
    report = _build_base(import_type="flows", payload=payload)
    source_name, rows, parse_errors = await _parse(file)
    source_items: list[tuple[str, list[dict], list[str]]] = [(source_name, rows, parse_errors)]
    report["source_path"] = f"upload://{source_name}"
    report["total_files"] = 1
    for source_name, rows, parse_errors in source_items:
        report["errors"].extend(parse_errors)
        report["failed"] += len(parse_errors)
        for row in rows:
            report["total_records"] += 1
            flow_record, err = _extract(row)
            if err:
                report["failed"] += 1
                report["errors"].append(f"{source_name}: {err}")
                continue
            _label(flow_record, TIDAS_SRC)
            incoming_version = str(flow_record.get("source_version") or "").strip()
            source_namespace = REMOTE_NAMESPACE if incoming_version else TG_NAMESPACE
            source_version = incoming_version or TG_VERSION
            try:
                _upsert_flow(
                    db,
                    flow_record,
                    report,
                    dry_run=payload.dry_run,
                    upsert_mode=payload.upsert_mode,
                    source_namespace=source_namespace,
                    source_version=source_version,
                )
            except ValueError as exc:
                report["failed"] += 1
                report["errors"].append(f"{source_name}: {exc}")

    if payload.strict_mode and report["failed"] > 0:
        db.rollback()
        report["warnings"].append("strict_mode rollback: import aborted due to structural errors")
        persisted = _persist(db, report)
        raise HTTPException(
            status_code=400,
            detail={
                "code": "TIDAS_IMPORT_STRICT_FAILED",
                "job_id": persisted.job_id,
                "message": "TIDAS flow import failed in strict_mode",
                "failed": report["failed"],
                "errors": report["errors"][:50],
            },
        )

    if payload.dry_run:
        db.rollback()
    else:
        db.commit()
        _invalidate(flows=True, stats=True, reference_processes=True)
    return _persist(db, report)


# ── Import processes route ────────────────────────────────────────────────

@_api_router.post("/tidas/processes", response_model=TidasImportReportResponse)
@_base_router.post("/tidas/processes", response_model=TidasImportReportResponse)
async def import_tidas_processes(
    file: UploadFile = File(...),
    dry_run: bool | str | None = Form(default=None),
    upsert_mode: str | None = Form(default=None),
    strict_mode: bool | str | None = Form(default=None),
    db: Session = Depends(get_db),
) -> TidasImportReportResponse:
    _coerce = _h("_coerce_form_bool")
    _safe = _h("_safe_str")
    _build_base = _h("_build_tidas_base_report")
    _read = _h("_read_uploaded_bytes")
    _bundle = _h("_parse_tidas_bundle_zip")
    _extract_flow = _h("_extract_tidas_flow_record")
    _extract_proc = _h("_extract_tidas_process_record")
    _hydrate_semantics = _h("_hydrate_exchange_flow_semantics")
    _label = _h("_label_imported_elementary_flow_source")
    _upsert_flow = _h("_upsert_flow_record")
    _flow_uuid = _h("_flow_uuid_set_cached")
    _refresh = _h("_refresh_flow_runtime_caches_for_current_request")
    _persist = _h("_persist_tidas_import_report")
    _filter = _h("_filter_exchanges_with_evidence")
    _reference_flow = _h("_reference_flow_uuid_from_quantitative_reference")
    _top_miss = _h("_top_missing_flow_uuids")
    _invalidate = _h("_invalidate_management_caches")
    TIDAS_BUNDLE_SRC = _h("TIDAS_BUNDLE_FLOW_IMPORT_SOURCE")
    TG_NAMESPACE = _h("TG_LEGACY_NAMESPACE")
    TG_VERSION = _h("TG_LEGACY_VERSION")
    REMOTE_NAMESPACE = _h("TIDAS_NAMESPACE")

    payload = TidasImportRequest(
        dry_run=_coerce(dry_run, default=False),
        upsert_mode=str(upsert_mode or "update").strip() or "update",
        strict_mode=_coerce(strict_mode, default=False),
    )
    report = _build_base(import_type="processes", payload=payload)
    source_name, raw_bytes = await _read(file)
    report["source_path"] = f"upload://{source_name}"
    is_zip_upload = source_name.lower().endswith(".zip") or raw_bytes[:4] == b"PK\x03\x04"

    if is_zip_upload:
        manifest, flow_items, process_items, _model_items, bundle_errors = _bundle(
            source_name=source_name,
            raw_bytes=raw_bytes,
            require_model_file=False,
        )
        report["total_files"] = len(flow_items) + len(process_items)
        report["errors"].extend(bundle_errors)
        report["failed"] += len(bundle_errors)
        report["warnings"].extend([f"bundle missing process: {item}" for item in list(manifest.get("missing_processes") or [])])
        report["warnings"].extend([f"bundle missing flow: {item}" for item in list(manifest.get("missing_flows") or [])])

        if bundle_errors and payload.strict_mode:
            db.rollback()
            report["warnings"].append("strict_mode rollback: bundle manifest/structure invalid")
            persisted = _persist(db, report)
            raise HTTPException(
                status_code=400,
                detail={
                    "code": "TIDAS_BUNDLE_INVALID",
                    "job_id": persisted.job_id,
                    "message": "TIDAS process bundle invalid in strict_mode",
                    "errors": report["errors"][:50],
                },
            )

        bundle_flow_uuids: set[str] = set()
        staged_flow_records: dict[str, dict] = {}
        seen_flow_uuids_in_batch: set[str] = set()
        for source_entry, rows, parse_errors in flow_items:
            report["errors"].extend(parse_errors)
            report["failed"] += len(parse_errors)
            for row in rows:
                report["total_records"] += 1
                flow_record, err = _extract_flow(row)
                if err:
                    report["failed"] += 1
                    report["errors"].append(f"{source_entry}: {err}")
                    continue
                _label(flow_record, TIDAS_BUNDLE_SRC)
                flow_uuid = str(flow_record["flow_uuid"])
                if flow_uuid in seen_flow_uuids_in_batch:
                    report["skipped"] += 1
                    continue
                seen_flow_uuids_in_batch.add(flow_uuid)
                bundle_flow_uuids.add(flow_uuid)
                staged_flow_records[flow_uuid] = flow_record
                try:
                    _upsert_flow(
                        db,
                        flow_record,
                        report,
                        dry_run=payload.dry_run,
                        upsert_mode=payload.upsert_mode,
                        source_namespace=TG_NAMESPACE,
                        source_version=TG_VERSION,
                    )
                except ValueError as exc:
                    report["failed"] += 1
                    report["errors"].append(f"{source_entry}: {exc}")

        valid_flow_uuids = _flow_uuid(db).union(bundle_flow_uuids)
        if not payload.dry_run:
            db.flush()
            _refresh()

        source_items: list[tuple[str, list[dict], list[str], str]] = [
            (entry_name, rows, parse_errors, f"zip://{source_name}/{entry_name}")
            for entry_name, rows, parse_errors in process_items
        ]
    else:
        staged_flow_records = {}
        try:
            raw_text = raw_bytes.decode("utf-8-sig")
        except UnicodeDecodeError as exc:
            source_items = [(source_name, [], [f"{source_name}: invalid UTF-8 ({exc})"], f"upload://{source_name}")]
        else:
            rows, parse_errors = _h("_parse_tidas_json_payload")(source_name=source_name, raw_text=raw_text)
            source_items = [(source_name, rows, parse_errors, f"upload://{source_name}")]
        report["total_files"] = 1
        valid_flow_uuids = _flow_uuid(db)

    for source_name, rows, parse_errors, source_file in source_items:
        report["errors"].extend(parse_errors)
        report["failed"] += len(parse_errors)
        for row in rows:
            report["total_records"] += 1
            process_record, err = _extract_proc(row)
            if err:
                report["failed"] += 1
                report["errors"].append(f"{source_name}: {err}")
                continue
            process_uuid = str(process_record["process_uuid"])
            existing = db.get(ReferenceProcess, process_uuid)
            if existing is not None and payload.upsert_mode == "skip":
                report["skipped"] += 1
                continue

            kept_exchanges, filtered = _filter(
                process_uuid=process_uuid,
                exchanges=list(process_record.get("exchanges") or []),
                valid_flow_uuids=valid_flow_uuids,
            )
            for exchange in kept_exchanges:
                exchange_version = str(exchange.get("flow_version") or "").strip()
                if is_zip_upload:
                    exchange["flow_source_namespace"] = TG_NAMESPACE
                    exchange["flow_version"] = TG_VERSION
                elif exchange_version:
                    exchange["flow_source_namespace"] = REMOTE_NAMESPACE
                else:
                    exchange["flow_source_namespace"] = TG_NAMESPACE
                    exchange["flow_version"] = TG_VERSION
            _hydrate_semantics(db, kept_exchanges, staged_flow_records)
            reference_flow_uuid, product_warnings = _reference_flow(process_record, kept_exchanges)
            report["warnings"].extend([f"{process_uuid}: {msg}" for msg in product_warnings])
            report["filtered_exchanges"].extend([item.model_dump(mode="python") for item in filtered])
            report["filtered_exchange_count"] = len(report["filtered_exchanges"])
            report["imported_exchange_count"] += len(kept_exchanges)

            normalized_json = {
                "process_uuid": process_uuid,
                "process_name": process_record.get("process_name"),
                "process_name_zh": process_record.get("process_name_zh"),
                "process_name_en": process_record.get("process_name_en"),
                "tidas_process_name": process_record.get("tidas_process_name"),
                "location": process_record.get("location"),
                "process_type": "unit_process",
                "reference_flow_internal_id": process_record.get("reference_flow_internal_id"),
                "reference_flow_source_uuid": process_record.get("reference_flow_source_uuid"),
                "reference_flow_source_name": process_record.get("reference_flow_source_name"),
                "exchanges": kept_exchanges,
                "source": "tidas_ref_process_import" if not is_zip_upload else "tidas_bundle_process_import",
            }
            process_report = ProcessImportReportResponse(
                process_uuid=process_uuid,
                source_process_uuid=None,
                import_mode="locked",
                imported_process_count=1,
                filtered_exchange_count=len(filtered),
                filtered_exchanges=filtered,
                warnings=(
                    [ProcessImportWarning(process_uuid=process_uuid, reasons=product_warnings)]
                    if product_warnings
                    else []
                ),
                updated_at=datetime.utcnow(),
            )
            if existing is None:
                report["inserted"] += 1
                report["imported_process_count"] += 1
                if payload.dry_run:
                    continue
                db.add(
                    ReferenceProcess(
                        process_uuid=process_uuid,
                        process_name=str(process_record.get("process_name") or process_uuid),
                        process_name_zh=_safe(process_record.get("process_name_zh")),
                        process_name_en=_safe(process_record.get("process_name_en")),
                        process_type="unit_process",
                        reference_flow_uuid=reference_flow_uuid,
                        reference_flow_internal_id=_safe(process_record.get("reference_flow_internal_id")),
                        process_json=normalized_json,
                        source_file=source_file,
                        source_process_uuid=None,
                        import_mode="locked",
                        import_report_json=process_report.model_dump(mode="json"),
                    )
                )
                continue

            report["updated"] += 1
            report["imported_process_count"] += 1
            if payload.dry_run:
                continue
            existing.process_name = str(process_record.get("process_name") or existing.process_name)
            existing.process_name_zh = _safe(process_record.get("process_name_zh"))
            existing.process_name_en = _safe(process_record.get("process_name_en"))
            existing.process_type = "unit_process"
            existing.reference_flow_uuid = reference_flow_uuid
            existing.reference_flow_internal_id = _safe(process_record.get("reference_flow_internal_id"))
            existing.process_json = normalized_json
            existing.source_file = source_file
            existing.source_process_uuid = None
            existing.import_mode = "locked"
            existing.import_report_json = process_report.model_dump(mode="json")

    filtered_models = [FilteredExchangeEvidence.model_validate(item) for item in report["filtered_exchanges"]]
    report["top_missing_flow_uuids"] = _top_miss(filtered_models, top_n=10)

    if payload.strict_mode and report["failed"] > 0:
        db.rollback()
        report["warnings"].append("strict_mode rollback: import aborted due to structural errors")
        persisted = _persist(db, report)
        raise HTTPException(
            status_code=400,
            detail={
                "code": "TIDAS_IMPORT_STRICT_FAILED",
                "job_id": persisted.job_id,
                "message": "TIDAS process import failed in strict_mode",
                "failed": report["failed"],
                "errors": report["errors"][:50],
            },
        )

    if payload.dry_run:
        db.rollback()
    else:
        db.commit()
        _invalidate(flows=is_zip_upload, stats=True, reference_processes=True)
    return _persist(db, report)


# ── Import models route ───────────────────────────────────────────────────


def _has_broken_connections(report: dict, model_uuid: str, unresolved: list[dict]) -> bool:
    """Never count a graph missing explicit instances or supplier links as valid."""
    report["unresolved_items"].extend(unresolved)
    report["unresolved_count"] = len(report["unresolved_items"])
    broken = [item["edge_id"] for item in unresolved if item.get("type") == "invalid_process_connection"]
    missing = [item["node_id"] for item in unresolved
               if item.get("type") == "missing_process_reference" and item.get("node_id")]
    if not broken and not missing:
        return False
    report["failed"] += 1
    if broken:
        report["errors"].append(f"{model_uuid}: invalid_process_connection: {', '.join(broken)}")
    if missing:
        report["errors"].append(f"{model_uuid}: missing_process_reference: {', '.join(missing)}")
    return True


@_api_router.post("/tidas/models", response_model=TidasImportReportResponse)
@_base_router.post("/tidas/models", response_model=TidasImportReportResponse)
async def import_tidas_models(
    file: UploadFile = File(...),
    dry_run: bool | str | None = Form(default=None),
    strict_mode: bool | str | None = Form(default=None),
    display_lang: str | None = Form(default=None),
    allocation_policy: str | None = Form(default=None),
    db: Session = Depends(get_db),
) -> TidasImportReportResponse:
    _coerce = _h("_coerce_form_bool")
    _safe = _h("_safe_str")
    _build_base = _h("_build_tidas_base_report")
    _parse = _h("_parse_tidas_uploaded_json")
    _extract = _h("_extract_tidas_model_record")
    _persist = _h("_persist_tidas_import_report")
    _build_graph = _h("_build_tidas_graph_from_model_record")
    AllocationError = _h("TidasAllocationImportError")
    _create_version = _h("_create_project_version_from_graph_json")
    _invalidate = _h("_invalidate_management_caches")

    payload = TidasModelImportRequest(
        dry_run=_coerce(dry_run, default=False),
        strict_mode=_coerce(strict_mode, default=False),
    )
    normalized_allocation_policy = str(allocation_policy or "quantity").strip().lower()
    if normalized_allocation_policy not in {"quantity", "tidas"}:
        raise HTTPException(status_code=422, detail={"code": "TIDAS_ALLOCATION_POLICY_INVALID"})
    report = _build_base(import_type="models", payload=payload)
    source_name, rows, parse_errors = await _parse(file)
    source_items: list[tuple[str, list[dict], list[str]]] = [(source_name, rows, parse_errors)]
    report["source_path"] = f"upload://{source_name}"
    report["total_files"] = 1

    for source_name, rows, parse_errors in source_items:
        report["errors"].extend(parse_errors)
        report["failed"] += len(parse_errors)
        for row in rows:
            report["total_records"] += 1
            model_record, err = _extract(row)
            if err:
                report["failed"] += 1
                report["errors"].append(f"{source_name}: {err}")
                continue

            model_uuid = str(model_record["model_uuid"])

            if bool(model_record.get("topology_empty")):
                report["model_topology_empty_count"] += 1
                report["warnings"].append(f"{model_uuid}: MODEL_TOPOLOGY_EMPTY")

            unresolved_items = []
            for process_uuid in list(model_record.get("process_refs") or []):
                if db.get(ReferenceProcess, process_uuid) is None:
                    unresolved_items.append(
                        {
                            "model_uuid": model_uuid,
                            "type": "missing_process_reference",
                            "process_uuid": process_uuid,
                            "reason": "referenced process not found in reference_processes",
                        }
                    )
            if unresolved_items:
                report["unresolved_items"].extend(unresolved_items)
                report["unresolved_count"] = len(report["unresolved_items"])

            try:
                graph_json, graph_unresolved = _build_graph(
                    db=db,
                    model_record=model_record,
                    display_lang=(_safe(display_lang) or "").lower() or "zh",
                    allocation_policy=normalized_allocation_policy,
                )
            except AllocationError as exc:
                db.rollback()
                raise HTTPException(
                    status_code=400,
                    detail={
                        "code": "TIDAS_ALLOCATION_IMPORT_BLOCKED",
                        "message": str(exc),
                        "message_zh": exc.message_zh,
                        "process_uuid": exc.process_uuid,
                        "details": exc.details,
                    },
                ) from exc
            if _has_broken_connections(report, model_uuid, graph_unresolved):
                continue
            report["inserted"] += 1
            if payload.dry_run:
                continue
            now = datetime.utcnow()
            model_row = Model(
                name=str(model_record.get("model_name") or model_uuid),
                reference_product=model_record.get("reference_product"),
                functional_unit=model_record.get("functional_unit"),
                description=f"Imported from TIDAS lifecycle model JSON (source_model_uuid={model_uuid})",
                updated_at=now,
            )
            db.add(model_row)
            db.flush()
            report["created_projects"].append({"project_id": str(model_row.id), "name": str(model_row.name)})
            if graph_json is not None:
                _create_version(
                    db=db,
                    project_id=model_row.id,
                    graph_json=graph_json,
                )

    if payload.strict_mode and report["failed"] > 0:
        db.rollback()
        report["warnings"].append("strict_mode rollback: import aborted due to structural errors")
        persisted = _persist(db, report)
        raise HTTPException(
            status_code=400,
            detail={
                "code": "TIDAS_IMPORT_STRICT_FAILED",
                "job_id": persisted.job_id,
                "message": "TIDAS model import failed in strict_mode",
                "failed": report["failed"],
                "errors": report["errors"][:50],
            },
        )

    if payload.dry_run:
        db.rollback()
    else:
        db.commit()
        _invalidate(projects=True, stats=True)
    return _persist(db, report)


# ── Import bundle route ───────────────────────────────────────────────────

@_api_router.post("/tidas/bundle", response_model=TidasImportReportResponse)
@_base_router.post("/tidas/bundle", response_model=TidasImportReportResponse)
async def import_tidas_bundle(
    file: UploadFile = File(...),
    dry_run: bool | str | None = Form(default=None),
    upsert_mode: str | None = Form(default=None),
    strict_mode: bool | str | None = Form(default=None),
    display_lang: str | None = Form(default=None),
    allocation_policy: str | None = Form(default=None),
    db: Session = Depends(get_db),
) -> TidasImportReportResponse:
    _coerce = _h("_coerce_form_bool")
    _safe = _h("_safe_str")
    _build_base = _h("_build_tidas_base_report")
    _read = _h("_read_uploaded_bytes")
    _bundle = _h("_parse_tidas_bundle_zip")
    _extract_flow = _h("_extract_tidas_flow_record")
    _extract_proc = _h("_extract_tidas_process_record")
    _hydrate_semantics = _h("_hydrate_exchange_flow_semantics")
    _extract_model = _h("_extract_tidas_model_record")
    _label = _h("_label_imported_elementary_flow_source")
    _upsert_flow = _h("_upsert_flow_record")
    _flow_uuid = _h("_flow_uuid_set_cached")
    _refresh = _h("_refresh_flow_runtime_caches_for_current_request")
    _persist = _h("_persist_tidas_import_report")
    _filter = _h("_filter_exchanges_with_evidence")
    _reference_flow = _h("_reference_flow_uuid_from_quantitative_reference")
    AllocationError = _h("TidasAllocationImportError")
    _top_miss = _h("_top_missing_flow_uuids")
    _build_graph = _h("_build_tidas_graph_from_model_record")
    _misclassified_elementary = _h("_misclassified_elementary_port_uuids")
    _create_version = _h("_create_project_version_from_graph_json")
    _invalidate = _h("_invalidate_management_caches")
    TIDAS_BUNDLE_SRC = _h("TIDAS_BUNDLE_FLOW_IMPORT_SOURCE")
    TG_NAMESPACE = _h("TG_LEGACY_NAMESPACE")
    TG_VERSION = _h("TG_LEGACY_VERSION")

    payload = TidasImportRequest(
        dry_run=_coerce(dry_run, default=False),
        upsert_mode=str(upsert_mode or "update").strip() or "update",
        strict_mode=_coerce(strict_mode, default=False),
    )
    normalized_allocation_policy = str(allocation_policy or "quantity").strip().lower()
    if normalized_allocation_policy not in {"quantity", "tidas"}:
        raise HTTPException(status_code=422, detail={"code": "TIDAS_ALLOCATION_POLICY_INVALID"})
    report = _build_base(import_type="bundle", payload=payload)
    source_name, raw_bytes = await _read(file)
    report["source_path"] = f"upload://{source_name}"
    verified_unit_groups: list[dict] = []
    project_extension: dict = {}
    manifest, flow_items, process_items, model_items, bundle_errors = _bundle(
        source_name=source_name,
        raw_bytes=raw_bytes,
        verified_unit_groups=verified_unit_groups,
        project_extension=project_extension,
    )
    nebula_project = bool(project_extension.get("detected"))
    report["errors"].extend(bundle_errors)
    report["failed"] += len(bundle_errors)
    report["total_files"] = len(flow_items) + len(process_items) + len(model_items)
    report["warnings"].extend([f"bundle missing process: {item}" for item in list(manifest.get("missing_processes") or [])])
    report["warnings"].extend([f"bundle missing flow: {item}" for item in list(manifest.get("missing_flows") or [])])

    if bundle_errors and (payload.strict_mode or nebula_project):
        db.rollback()
        report["warnings"].append("bundle manifest/structure invalid")
        persisted = _persist(db, report)
        raise HTTPException(
            status_code=400,
            detail={
                "code": "TIDAS_BUNDLE_INVALID",
                "job_id": persisted.job_id,
                "message": "TIDAS bundle invalid",
                "errors": report["errors"][:50],
            },
        )

    # Do not cache any flow IDs that might disappear when the preview rolls back.
    existing_flow_uuids = _flow_uuid(db)
    # Graph reconstruction queries the session catalog. Stage its dependencies
    # in the same transaction for previews, then roll back before persisting the report.
    if not bundle_errors:
        from ..services.tidas_import_core import _restore_bundle_unit_groups

        _restore_bundle_unit_groups(db, verified_unit_groups)

    from ..services.flow_versions import restore_bundle_flow_snapshots

    bundle_flow_uuids: set[str] = set()
    staged_flow_records: dict[str, dict] = {}
    native_versions = {}
    bundle_elementary_flow_uuids: set[str] = set()
    seen_flow_uuids_in_batch: set[str] = set()
    for source_entry, rows, parse_errors in flow_items:
        report["errors"].extend(parse_errors)
        report["failed"] += len(parse_errors)
        for row in rows:
            report["total_records"] += 1
            flow_record, err = _extract_flow(row)
            if err:
                report["failed"] += 1
                report["errors"].append(f"{source_entry}: {err}")
                continue
            _label(flow_record, TIDAS_BUNDLE_SRC)
            flow_uuid = str(flow_record["flow_uuid"])
            if flow_uuid in seen_flow_uuids_in_batch:
                report["skipped"] += 1
                continue
            seen_flow_uuids_in_batch.add(flow_uuid)
            bundle_flow_uuids.add(flow_uuid)
            staged_flow_records[flow_uuid] = flow_record
            native_versions[flow_uuid] = str(row.get("source_version") or row.get("version") or "").strip()
            if str(flow_record.get("flow_type") or "") == "Elementary flow":
                bundle_elementary_flow_uuids.add(flow_uuid)
            try:
                _upsert_flow(
                    db,
                    flow_record,
                    report,
                    dry_run=False,
                    upsert_mode=payload.upsert_mode,
                    source_namespace=TG_NAMESPACE,
                    source_version=TG_VERSION,
                )
                restore_bundle_flow_snapshots(db, flow_uuid, row.get("json_tg_flow_versions"))
                for version_row in row.get("json_tg_flow_versions") or []:
                    if version_row.get("source_namespace") == "interoperability_tidas":
                        native_versions[(flow_uuid, version_row["source_version"])] = version_row
            except ValueError as exc:
                report["failed"] += 1
                report["errors"].append(f"{source_entry}: {exc}")

    valid_flow_uuids = existing_flow_uuids.union(bundle_flow_uuids)
    if not payload.dry_run:
        db.flush()
        _refresh()

    bundle_process_uuids: set[str] = set()
    bundle_process_json_by_uuid: dict[str, dict] = {}
    for source_entry, rows, parse_errors in process_items:
        report["errors"].extend(parse_errors)
        report["failed"] += len(parse_errors)
        for row in rows:
            report["total_records"] += 1
            process_record, err = _extract_proc(row)
            if err:
                report["failed"] += 1
                report["errors"].append(f"{source_entry}: {err}")
                continue
            process_uuid = str(process_record["process_uuid"])
            bundle_process_uuids.add(process_uuid)
            existing = db.get(ReferenceProcess, process_uuid)

            kept_exchanges, filtered = _filter(
                process_uuid=process_uuid,
                exchanges=list(process_record.get("exchanges") or []),
                valid_flow_uuids=valid_flow_uuids,
            )
            for exchange in kept_exchanges:
                exchange["flow_source_namespace"] = TG_NAMESPACE
                exchange["flow_version"] = TG_VERSION
            _hydrate_semantics(db, kept_exchanges, staged_flow_records)
            reference_flow_uuid, product_warnings = _reference_flow(process_record, kept_exchanges)
            report["warnings"].extend([f"{process_uuid}: {msg}" for msg in product_warnings])
            report["filtered_exchanges"].extend([item.model_dump(mode="python") for item in filtered])
            report["filtered_exchange_count"] = len(report["filtered_exchanges"])
            report["imported_exchange_count"] += len(kept_exchanges)

            normalized_json = {
                "process_uuid": process_uuid,
                "process_name": process_record.get("process_name"),
                "process_name_zh": process_record.get("process_name_zh"),
                "process_name_en": process_record.get("process_name_en"),
                "tidas_process_name": process_record.get("tidas_process_name"),
                "location": process_record.get("location"),
                "process_type": "unit_process",
                "reference_flow_internal_id": process_record.get("reference_flow_internal_id"),
                "reference_flow_source_uuid": process_record.get("reference_flow_source_uuid"),
                "reference_flow_source_name": process_record.get("reference_flow_source_name"),
                "exchanges": kept_exchanges,
                "source": "tidas_bundle_process_import",
            }
            bundle_process_json_by_uuid[process_uuid] = normalized_json
            dataset_uuid = process_record.get("dataset_uuid")
            if dataset_uuid:
                bundle_process_uuids.add(dataset_uuid)
                bundle_process_json_by_uuid[dataset_uuid] = normalized_json
            if existing is not None and payload.upsert_mode == "skip":
                report["skipped"] += 1
                continue
            process_report = ProcessImportReportResponse(
                process_uuid=process_uuid,
                source_process_uuid=None,
                import_mode="locked",
                imported_process_count=1,
                filtered_exchange_count=len(filtered),
                filtered_exchanges=filtered,
                warnings=([ProcessImportWarning(process_uuid=process_uuid, reasons=product_warnings)] if product_warnings else []),
                updated_at=datetime.utcnow(),
            )
            if existing is None:
                report["imported_process_count"] += 1
                report["inserted"] += 1
                if not payload.dry_run:
                    db.add(
                        ReferenceProcess(
                            process_uuid=process_uuid,
                            process_name=str(process_record.get("process_name") or process_uuid),
                            process_name_zh=_safe(process_record.get("process_name_zh")),
                            process_name_en=_safe(process_record.get("process_name_en")),
                            process_type="unit_process",
                            reference_flow_uuid=reference_flow_uuid,
                            reference_flow_internal_id=_safe(process_record.get("reference_flow_internal_id")),
                            process_json=normalized_json,
                            source_file=f"zip://{source_name}/{source_entry}",
                            source_process_uuid=None,
                            import_mode="locked",
                            import_report_json=process_report.model_dump(mode="json"),
                        )
                    )
                continue

            report["imported_process_count"] += 1
            report["updated"] += 1
            if payload.dry_run:
                continue
            existing.process_name = str(process_record.get("process_name") or existing.process_name)
            existing.process_name_zh = _safe(process_record.get("process_name_zh"))
            existing.process_name_en = _safe(process_record.get("process_name_en"))
            existing.process_type = "unit_process"
            existing.reference_flow_uuid = reference_flow_uuid
            existing.reference_flow_internal_id = _safe(process_record.get("reference_flow_internal_id"))
            existing.process_json = normalized_json
            existing.source_file = f"zip://{source_name}/{source_entry}"
            existing.source_process_uuid = None
            existing.import_mode = "locked"
            existing.import_report_json = process_report.model_dump(mode="json")

    filtered_models = [FilteredExchangeEvidence.model_validate(item) for item in report["filtered_exchanges"]]
    report["top_missing_flow_uuids"] = _top_miss(filtered_models, top_n=10)

    for source_entry, rows, parse_errors in model_items:
        report["errors"].extend(parse_errors)
        report["failed"] += len(parse_errors)
        for row in rows:
            report["total_records"] += 1
            model_record, err = _extract_model(row, project_extension=project_extension if nebula_project else None)
            if err:
                report["failed"] += 1
                report["errors"].append(f"{source_entry}: {err}")
                continue

            model_uuid = str(model_record["model_uuid"])
            if bool(model_record.get("topology_empty")):
                report["model_topology_empty_count"] += 1
                report["warnings"].append(f"{model_uuid}: MODEL_TOPOLOGY_EMPTY")

            unresolved_items = []
            for process_uuid in list(model_record.get("process_refs") or []):
                if process_uuid in bundle_process_uuids:
                    continue
                if db.get(ReferenceProcess, process_uuid) is None:
                    unresolved_items.append(
                        {
                            "model_uuid": model_uuid,
                            "type": "missing_process_reference",
                            "process_uuid": process_uuid,
                            "reason": "referenced process not found in reference_processes",
                        }
                    )
            if unresolved_items:
                report["unresolved_items"].extend(unresolved_items)
                report["unresolved_count"] = len(report["unresolved_items"])

            try:
                graph_json, graph_unresolved = _build_graph(
                    db=db,
                    model_record=model_record,
                    process_json_by_uuid=bundle_process_json_by_uuid,
                    display_lang=(_safe(display_lang) or "").lower() or "zh",
                    allocation_policy=normalized_allocation_policy,
                )
            except AllocationError as exc:
                db.rollback()
                raise HTTPException(
                    status_code=400,
                    detail={
                        "code": "TIDAS_ALLOCATION_IMPORT_BLOCKED",
                        "message": str(exc),
                        "message_zh": exc.message_zh,
                        "process_uuid": exc.process_uuid,
                        "details": exc.details,
                    },
                ) from exc
            if _has_broken_connections(report, model_uuid, graph_unresolved):
                continue
            if graph_json is not None:
                mismatched_elementary = _misclassified_elementary(graph_json, bundle_elementary_flow_uuids)
                if mismatched_elementary:
                    report["failed"] += 1
                    report["errors"].append(
                        f"{model_uuid}: imported elementary flows were not emitted as biosphere ports: "
                        + ", ".join(mismatched_elementary[:10])
                    )
                    continue
            report["inserted"] += 1
            if payload.dry_run:
                continue
            now = datetime.utcnow()
            model_row = Model(
                name=str(model_record.get("model_name") or model_uuid),
                reference_product=model_record.get("reference_product"),
                functional_unit=model_record.get("functional_unit"),
                system_boundary=model_record.get("system_boundary"),
                time_representativeness=model_record.get("time_representativeness"),
                geography=model_record.get("geography"),
                description=model_record.get("description") or f"Imported from TIDAS bundle ZIP (source_model_uuid={model_uuid})",
                updated_at=now,
            )
            db.add(model_row)
            db.flush()
            report["created_projects"].append({"project_id": str(model_row.id), "name": str(model_row.name)})
            if graph_json is not None:
                try:
                    _store_native_flow_versions(db, graph_json, staged_flow_records, native_versions)
                except ValueError as exc:
                    db.rollback()
                    raise HTTPException(
                        status_code=422,
                        detail={"code": "NATIVE_FLOW_SNAPSHOT_CONFLICT", "message": str(exc)},
                    ) from exc
                _create_version(
                    db=db,
                    project_id=model_row.id,
                    graph_json=graph_json,
                )

    if (payload.strict_mode or nebula_project) and report["failed"] > 0:
        db.rollback()
        report["warnings"].append("bundle import rolled back due to structural errors")
        persisted = _persist(db, report)
        raise HTTPException(
            status_code=400,
            detail={
                "code": "TIDAS_IMPORT_STRICT_FAILED",
                "job_id": persisted.job_id,
                "message": "TIDAS bundle import failed",
                "failed": report["failed"],
                "errors": report["errors"][:50],
            },
        )

    if payload.dry_run:
        db.rollback()
    else:
        db.commit()
        _invalidate(projects=True, flows=True, stats=True, reference_processes=True)
    return _persist(db, report)


# ── Report route ──────────────────────────────────────────────────────────

@_api_router.get("/reports/{job_id}", response_model=TidasImportReportResponse)
@_base_router.get("/reports/{job_id}", response_model=TidasImportReportResponse)
def get_tidas_import_report(job_id: str, db: Session = Depends(get_db)) -> TidasImportReportResponse:
    row = db.get(DebugDiagnostic, job_id)
    if row is None or row.diagnostic_type != _TIDAS_IMPORT_DIAGNOSTIC_TYPE:
        raise HTTPException(status_code=404, detail={"code": "IMPORT_REPORT_NOT_FOUND", "message": f"report not found: {job_id}"})
    result_json = row.result_json if isinstance(row.result_json, dict) else {}
    return TidasImportReportResponse.model_validate(result_json)


def _store_native_flow_versions(db, graph, records, versions):
    from ..services.flow_versions import create_flow_version_snapshot
    mapping = {
        "flowPropertyUuid": "tidas_flow_property_uuid",
        "flowPropertyVersion": "tidas_flow_property_version",
        "unitGroupUuid": "tidas_unit_group_uuid",
        "unitGroupVersion": "tidas_unit_group_version",
    }
    seen = {}
    for node in graph.get("nodes") or []:
        for kind in ("inputs", "outputs", "emissions"):
            for port in node.get(kind) or []:
                meta = port.get("metadata") or {}
                if meta.get("conversion_action") != "native_identity_preserved":
                    continue
                namespace = port.get("flowSourceNamespace")
                if namespace != "interoperability_tidas":
                    continue
                uuid = port.get("flowUuid")
                if uuid not in records:
                    raise ValueError(f"flowUuid {uuid!r} not in records")

                version = port.get("flowVersion")
                bundled = versions.get((uuid, version))
                if bundled is not None:
                    for src, dst in mapping.items():
                        port_value = port.get(src)
                        bundled_value = bundled.get(dst.removeprefix("tidas_"))
                        if not port_value or not bundled_value or port_value != bundled_value:
                            raise ValueError("Bundled identity mismatch")
                    continue
                if not version or version != versions.get(uuid):
                    raise ValueError(
                        f"invalid flowVersion {version!r} for flowUuid {uuid!r}, expected {versions.get(uuid)!r}"
                    )

                record = dict(records[uuid])
                pairs = {}
                for port_key, record_key in mapping.items():
                    value = port.get(port_key)
                    if value is None or value == "":
                        raise ValueError(f"port missing {port_key!r} for flowUuid {uuid!r}")
                    existing = record.get(record_key)
                    if existing not in (None, "") and existing != value:
                        raise ValueError(
                            f"conflict on {record_key!r} for flowUuid {uuid!r}: "
                            f"record has {existing!r}, port has {value!r}"
                        )
                    pairs[record_key] = value
                if uuid in seen:
                    if seen[uuid] != pairs:
                        raise ValueError("Conflicting flow properties")
                    continue
                seen[uuid] = pairs
                record.update(pairs)

                create_flow_version_snapshot(
                    db,
                    flow_record=record,
                    source_namespace=namespace,
                    source_version=version,
                )
