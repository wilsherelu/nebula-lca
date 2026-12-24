"""Shared TIDAS import core for upload routes and remote platform sync."""

from __future__ import annotations

import hashlib
import io
import json
import math
import copy
import re
import uuid
import zipfile
from collections import Counter
from datetime import datetime
from decimal import Decimal
from typing import Any

from fastapi import HTTPException, UploadFile
from pydantic import ValidationError
from sqlalchemy.orm import Session

from ..models import DebugDiagnostic, FlowRecord, FlowVersionRecord, Model, ReferenceProcess, UnitDefinition, UnitGroup
from ..tidas_export import _tidas_uuid
from ..tidas_reference import build_tidas_unit_group_dataset, get_tidas_flow_property_reference, load_tidas_reference_seed
from ..schemas import (
    FilteredExchangeEvidence,
    HybridGraph,
    ProcessImportReportResponse,
    ProcessImportWarning,
    TidasImportReportResponse,
    flow_semantic_to_exchange_type,
    is_elementary_flow_semantic,
    is_waste_flow_semantic,
    normalize_flow_semantic,
)
from .catalog_cache import invalidate_management_caches
from .graph_contract import validate_edge_binding_and_uniqueness
from .project_versions import _create_project_version_from_graph_json
from .graph_storage import repair_tidas_product_flags
from .tidas_canvas import apply_canvas_quantities, canvas_port_items, merge_canvas_edits, retain_canvas_instances
from .tidas_layout import _apply_tidas_node_positions
from .flow_versions import (
    TG_LEGACY_NAMESPACE,
    TG_LEGACY_VERSION,
    TIDAS_NAMESPACE,
    create_flow_version_snapshot,
    normalized_flow_identity,
)
from .reference_catalog import (
    elementary_source_ids,
    TidasAllocationImportError,
    _filter_exchanges_with_evidence,
    _flow_uuid_set_cached,
    _materialize_process_exchanges_for_graph,
)

TIDAS_FLOW_IMPORT_SOURCE = "tidas_import"
TIDAS_BUNDLE_FLOW_IMPORT_SOURCE = "tidas_bundle_import"
TIDAS_IMPORT_DIAGNOSTIC_TYPE = "tidas.import.report.v1"
PROTECTED_BUILTIN_FLOW_SOURCES = {"ef3.1", "tiangong"}


def _safe_str(value: object) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _tidas_identifier(row: dict, *keys: str) -> str:
    return next((value for key in keys if (value := _safe_str(row.get(key)))), "")


def _coerce_form_bool(value: object, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "on"}:
        return True
    if text in {"0", "false", "no", "off"}:
        return False
    return default


def _as_list(value: object) -> list:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    return [value]


def _pick_localized_text(value: object, *, preferred_langs: tuple[str, ...] = ("zh", "en")) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return _safe_str(value) or None
    rows = _as_list(value)
    fallback: str | None = None
    by_lang: dict[str, str] = {}
    for row in rows:
        if isinstance(row, dict):
            text = _safe_str(row.get("#text") or row.get("text") or row.get("value"))
            lang = _safe_str(row.get("@xml:lang") or row.get("xml:lang") or row.get("lang")).lower()
        else:
            text = _safe_str(row)
            lang = ""
        if not text:
            continue
        fallback = fallback or text
        if lang:
            by_lang[lang] = text
    for lang in preferred_langs:
        if lang in by_lang:
            return by_lang[lang]
    return fallback


def _payload_from_row(row: dict) -> dict:
    if not isinstance(row, dict):
        return {}
    for key in ("json_tg", "json_ordered", "json"):
        value = row.get(key)
        if isinstance(value, dict):
            return value
    return row


def _extract_dataset(row: dict, dataset_key: str) -> dict:
    payload = _payload_from_row(row)
    dataset = payload.get(dataset_key) if isinstance(payload, dict) else None
    if isinstance(dataset, dict):
        return dataset
    if dataset_key in row and isinstance(row.get(dataset_key), dict):
        return row[dataset_key]
    return payload if isinstance(payload, dict) else {}


def _extract_ilcd_name(name_obj: object) -> tuple[str | None, str | None]:
    if not isinstance(name_obj, dict):
        text = _safe_str(name_obj)
        return (text or None), (text or None)
    zh = _pick_localized_text(name_obj.get("baseName"), preferred_langs=("zh", "en"))
    en = _pick_localized_text(name_obj.get("baseName"), preferred_langs=("en", "zh"))
    if not zh:
        zh = _pick_localized_text(name_obj.get("common:name"), preferred_langs=("zh", "en"))
    if not en:
        en = _pick_localized_text(name_obj.get("common:name"), preferred_langs=("en", "zh"))
    return zh, en


def _extract_ilcd_process_name(name_obj: object) -> tuple[str | None, str | None]:
    if not isinstance(name_obj, dict):
        text = _safe_str(name_obj)
        return (text or None), (text or None)

    def _compose(preferred_langs: tuple[str, ...]) -> str | None:
        parts: list[str] = []
        for key in ("baseName", "treatmentStandardsRoutes", "mixAndLocationTypes", "functionalUnitFlowProperties"):
            text_value = _pick_localized_text(name_obj.get(key), preferred_langs=preferred_langs)
            if text_value:
                parts.append(text_value)
        return "; ".join(parts) if parts else _pick_localized_text(name_obj.get("common:name"), preferred_langs=preferred_langs)

    return _compose(("zh", "en")), _compose(("en", "zh"))


def _extract_ilcd_flow_compartment(classification_obj: object) -> str | None:
    if not isinstance(classification_obj, dict):
        return None
    groups = classification_obj.get("common:elementaryFlowCategorization") or classification_obj.get("elementaryFlowCategorization")
    for elementary in _as_list(groups):
        if not isinstance(elementary, dict):
            continue
        rows = _as_list(elementary.get("common:category") or elementary.get("category"))
        if all(isinstance(row, dict) and _safe_str(row.get("@level")).isdecimal() for row in rows):
            rows = sorted(rows, key=lambda row: int(row["@level"]))
        parts = [_safe_str(row.get("#text") if isinstance(row, dict) else row) for row in rows]
        parts = [part for part in parts if part]
        if parts:
            return ";".join(parts)
    legacy = classification_obj.get("common:classification")
    classes = _as_list(legacy.get("common:class")) if isinstance(legacy, dict) else []
    parts = [_safe_str(row.get("#text") if isinstance(row, dict) else row) for row in classes]
    parts = [part for part in parts if part]
    return ";".join(parts) if parts else None


def _extract_ilcd_flow_type(flow_dataset: dict) -> str:
    modelling = flow_dataset.get("modellingAndValidation")
    lci_method = modelling.get("LCIMethod") if isinstance(modelling, dict) else None
    raw_type = lci_method.get("typeOfDataSet") if isinstance(lci_method, dict) else None
    canonical_by_semantic = {
        "elementary_flow": "Elementary flow",
        "product_flow": "Product flow",
        "waste_flow": "Waste flow",
    }
    return canonical_by_semantic.get(normalize_flow_semantic(raw_type), "")


def _misclassified_elementary_port_uuids(graph_json: dict, elementary_flow_uuids: set[str]) -> list[str]:
    mismatched: set[str] = set()
    for node in list(graph_json.get("nodes") or []):
        if not isinstance(node, dict):
            continue
        for port in [*list(node.get("inputs") or []), *list(node.get("outputs") or [])]:
            if not isinstance(port, dict):
                continue
            flow_uuid = _safe_str(port.get("flowUuid") or port.get("flow_uuid"))
            if flow_uuid in elementary_flow_uuids and _safe_str(port.get("type")) != "biosphere":
                mismatched.add(flow_uuid)
    return sorted(mismatched)


def _reference_flow_property(flow_dataset: dict) -> dict | None:
    flow_info = flow_dataset.get("flowInformation") if isinstance(flow_dataset.get("flowInformation"), dict) else {}
    quantitative_reference = (
        flow_info.get("quantitativeReference")
        if isinstance(flow_info.get("quantitativeReference"), dict)
        else {}
    )
    reference_id = _safe_str(quantitative_reference.get("referenceToReferenceFlowProperty"))
    props = flow_dataset.get("flowProperties") if isinstance(flow_dataset.get("flowProperties"), dict) else {}
    rows = [row for row in _as_list(props.get("flowProperty")) if isinstance(row, dict)]
    if reference_id:
        for row in rows:
            internal_id = _safe_str(row.get("@dataSetInternalID") or row.get("dataSetInternalID"))
            if internal_id == reference_id:
                return row
    return rows[0] if rows else None


def _infer_unit_defaults_from_flow_dataset(flow_dataset: dict) -> tuple[str, str]:
    flow_info = flow_dataset.get("flowInformation") if isinstance(flow_dataset.get("flowInformation"), dict) else {}
    ref_unit = _safe_str(flow_info.get("referenceUnit"))
    unit_group = _safe_str(flow_info.get("unitGroup"))
    if ref_unit and unit_group:
        return ref_unit, unit_group
    reference_property = _reference_flow_property(flow_dataset)
    ref = reference_property.get("referenceToFlowPropertyDataSet") if isinstance(reference_property, dict) else None
    short_desc = ref.get("common:shortDescription") if isinstance(ref, dict) else None
    hint_blob = (_pick_localized_text(short_desc, preferred_langs=("en", "zh")) or "").lower()
    if "energy" in hint_blob or "calorific" in hint_blob:
        return "MJ", "Units of energy"
    if "volume" in hint_blob:
        return "m3", "Units of volume"
    if "item" in hint_blob or "count" in hint_blob:
        return "item", "dimensionless"
    return "kg", "Units of mass"


def _numeric_value(value: object, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _exchange_unit_text(row: dict) -> str:
    for key in ("unit", "referenceToUnit"):
        value = row.get(key)
        if isinstance(value, dict):
            text = _pick_localized_text(
                value.get("common:shortDescription")
                or value.get("shortDescription")
                or value.get("name")
                or value.get("common:name"),
                preferred_langs=("en", "zh"),
            )
            if text:
                return text
            ref = _safe_str(value.get("@refObjectId") or value.get("refObjectId") or value.get("@dataSetInternalID") or value.get("dataSetInternalID"))
            if ref and not ref.isdigit():
                return ref
        else:
            text = _safe_str(value)
            if text and not text.isdigit():
                return text
    return ""


def _exchange_is_allocated_product(row: dict) -> bool:
    return row.get("allocationFactor") is not None or row.get("allocation_factor") is not None


def _tidas_allocated_fraction(row: dict) -> float | None:
    allocations = row.get("allocations")
    if not isinstance(allocations, dict):
        return None
    candidates = _as_list(allocations.get("allocation"))
    values: list[float] = []
    for candidate in candidates:
        if not isinstance(candidate, dict):
            continue
        raw = candidate.get("@allocatedFraction")
        if raw is None:
            raw = candidate.get("allocatedFraction")
        if raw is None:
            continue
        try:
            parsed = float(raw)
        except (TypeError, ValueError):
            continue
        if parsed >= 0:
            values.append(parsed)
    if not values:
        return None
    return sum(values)


def _has_tidas_allocation(row: dict) -> bool:
    allocations = row.get("allocations")
    return isinstance(allocations, dict) and allocations.get("allocation") is not None


def _is_protected_builtin_flow(row: FlowRecord) -> bool:
    return not bool(row.is_custom) and _safe_str(row.source) in PROTECTED_BUILTIN_FLOW_SOURCES


def _label_imported_elementary_flow_source(flow_record: dict, source: str) -> None:
    flow_record["source"] = source
    flow_record.setdefault("is_custom", False)
    flow_record["tidas_compatible"] = True
    flow_record.setdefault("tidas_reference_source", source)


def _extract_tidas_flow_record(row: dict) -> tuple[dict | None, str | None]:
    flow_dataset = _extract_dataset(row, "flowDataSet")
    info = flow_dataset.get("flowInformation") if isinstance(flow_dataset.get("flowInformation"), dict) else {}
    data_info = info.get("dataSetInformation") if isinstance(info.get("dataSetInformation"), dict) else {}
    flow_uuid = _safe_str(data_info.get("UUID") or data_info.get("common:UUID") or row.get("uuid") or row.get("id") or row.get("flow_uuid"))
    if not flow_uuid:
        return None, "flow missing UUID/id"
    name_zh, name_en = _extract_ilcd_name(data_info.get("name") or data_info.get("common:name"))
    flow_name = _safe_str(name_zh or name_en or row.get("name") or row.get("flow_name") or flow_uuid)
    flow_name_en = _safe_str(name_en or row.get("name_en") or row.get("flow_name_en"))
    classification = info.get("classificationInformation") if isinstance(info.get("classificationInformation"), dict) else {}
    # The native package stores scientific categories inside dataSetInformation.
    # Generic product classifications (including old export placeholders) are not compartments.
    scientific = {}
    for candidate in (data_info.get("classificationInformation"), classification):
        if isinstance(candidate, dict) and (
            candidate.get("common:elementaryFlowCategorization") or candidate.get("elementaryFlowCategorization")
        ):
            scientific = candidate
            break
    compartment = (_extract_ilcd_flow_compartment(scientific)
                   or _safe_str(info.get("compartment") or row.get("compartment"))
                   or _extract_ilcd_flow_compartment(classification))
    # The standard ILCD type is authoritative. Product classifications also
    # use common:classification, so a non-empty classification path alone must
    # not turn a product flow into an elementary flow.
    flow_type = _extract_ilcd_flow_type(flow_dataset)
    if not flow_type:
        flow_type = _safe_str(row.get("flow_type"))
    if not flow_type:
        flow_type = "Elementary flow" if scientific else "Product flow"
    default_unit = _safe_str(row.get("default_unit") or row.get("json_tg_reference_unit"))
    unit_group = _safe_str(row.get("unit_group") or info.get("unitGroup"))
    inferred_unit, inferred_group = _infer_unit_defaults_from_flow_dataset(flow_dataset)
    if not default_unit or not unit_group:
        default_unit = default_unit or inferred_unit
        unit_group = unit_group or inferred_group
    elif default_unit == inferred_unit and unit_group != inferred_group:
        # TianGong may localize a dimension label while the ILCD payload still
        # provides enough evidence for the runtime's canonical unit group.
        unit_group = inferred_group
    elif (
        default_unit == "kg"
        and unit_group == "Units of mass"
        and (inferred_unit, inferred_group) != ("kg", "Units of mass")
    ):
        default_unit, unit_group = inferred_unit, inferred_group
    flow_property_uuid = ""
    flow_property_version = ""
    reference_property = _reference_flow_property(flow_dataset)
    ref = reference_property.get("referenceToFlowPropertyDataSet") if isinstance(reference_property, dict) else None
    if row.get("flow_uuid") and not info:
        # Use the same canonical representation as the self-contained exporter
        # before creating the immutable snapshot of a flat flow.
        if flow_type == "Intermediate product":
            flow_type = "Product flow"
        if ref is None and row.get("flow_property_uuid"):
            ref = {"@refObjectId": row["flow_property_uuid"]}
        elif (
            ref is None and not row.get("flow_property_version")
            and row.get("default_unit") == "kg"
            and row.get("unit_group") in ("Mass units", "Units of mass")
        ):
            ref = get_tidas_flow_property_reference(unit_group)
    if isinstance(ref, dict):
        flow_property_uuid = _safe_str(ref.get("@refObjectId") or ref.get("refObjectId"))
        flow_property_version = _safe_str(ref.get("@version") or ref.get("version"))
    return {
        "flow_uuid": flow_uuid,
        "flow_name": flow_name,
        "flow_name_en": flow_name_en or None,
        "flow_type": flow_type,
        "default_unit": default_unit or "kg",
        "unit_group": unit_group or "Units of mass",
        "compartment": compartment,
        "subcompartment": _safe_str(info.get("subcompartment") or row.get("subcompartment")) or None,
        "source_updated_at": _safe_str(row.get("modified_at") or row.get("updated_at")),
        "source": _safe_str(row.get("source")) or TIDAS_FLOW_IMPORT_SOURCE,
        "is_custom": False,
        "tidas_compatible": True,
        "tidas_unit_group": unit_group or "Units of mass",
        "tidas_flow_property_uuid": flow_property_uuid or None,
        "tidas_flow_property_version": _safe_str(row.get("flow_property_version")) or flow_property_version or None,
        "tidas_unit_group_uuid": _safe_str(row.get("unit_group_uuid")) or None,
        "tidas_unit_group_version": _safe_str(row.get("unit_group_version")) or None,
        "source_version": _safe_str(row.get("version") or row.get("source_version")) or None,
        "tidas_reference_source": _safe_str(row.get("source")) or TIDAS_FLOW_IMPORT_SOURCE,
        "source_payload": row,
    }, None


def _normalize_exchange(row: dict) -> dict:
    ref = row.get("referenceToFlowDataSet") if isinstance(row.get("referenceToFlowDataSet"), dict) else {}
    flow_uuid = _safe_str(row.get("flow_uuid") or row.get("flowUuid") or ref.get("@refObjectId") or ref.get("refObjectId"))

    # Resolve flow_name: support localized dict/list structures (e.g. common:shortDescription with #text/@xml:lang)
    raw_name = row.get("flow_name") or row.get("flowName") or row.get("name")
    if not raw_name and isinstance(ref, dict):
        raw_name = ref.get("common:shortDescription")
    flow_name = _pick_localized_text(raw_name, preferred_langs=("zh", "en")) or flow_uuid

    direction = _safe_str(row.get("direction") or row.get("exchangeDirection")).lower() or "input"
    if direction in {"outputs", "output"}:
        direction = "output"
    else:
        direction = "input"

    amount_keys = ("amount", "meanAmount", "resultingAmount", "meanValue")
    raw_amount = next((row[key] for key in amount_keys
                       if row.get(key) is not None and str(row[key]).strip()), None)
    metadata = row.get("metadata")
    explicit_missing = row.get("amount_missing") is True or (
        isinstance(metadata, dict) and metadata.get("amount_missing") is True
    )
    amount_missing = explicit_missing or (raw_amount is None and any(key in row for key in amount_keys))
    if explicit_missing and raw_amount is not None and _numeric_value(raw_amount, default=math.nan) != 0:
        raise ValueError("TIDAS exchange marked missing must have a blank or zero quantity")
    amount = 0.0 if amount_missing else _numeric_value(raw_amount)
    allocation_factor = row.get("allocationFactor")
    if allocation_factor is None:
        allocation_factor = row.get("allocation_factor")
    tidas_allocated_fraction = _tidas_allocated_fraction(row)
    extension = row.get("json_tg")
    source_exchange_id = _tidas_identifier(row, "source_exchange_id", "sourceExchangeID", "internal_id")
    if not source_exchange_id and isinstance(extension, dict):
        source_exchange_id = _tidas_identifier(extension, "originalInternalId")

    return {
        "exchange_internal_id": _tidas_identifier(row, "exchange_internal_id", "@dataSetInternalID", "dataSetInternalID"),
        **({"source_exchange_id": source_exchange_id} if source_exchange_id else {}),
        "flow_uuid": flow_uuid,
        "flow_version": _safe_str(row.get("flow_version") or row.get("flowVersion") or ref.get("@version") or ref.get("version")) or None,
        "flow_source_namespace": _safe_str(row.get("flow_source_namespace") or row.get("flowSourceNamespace")) or None,
        "flow_property_uuid": _safe_str(row.get("flow_property_uuid") or row.get("flowPropertyUuid")) or None,
        "flow_property_version": _safe_str(row.get("flow_property_version") or row.get("flowPropertyVersion")) or None,
        "unit_group_uuid": _safe_str(row.get("unit_group_uuid") or row.get("unitGroupUuid")) or None,
        "unit_group_version": _safe_str(row.get("unit_group_version") or row.get("unitGroupVersion")) or None,
        "flow_name": flow_name,
        "direction": direction,
        "amount": amount,
        **({"amount_missing": True} if amount_missing else {}),
        "unit": _exchange_unit_text(row),
        "is_allocated_product": _exchange_is_allocated_product(row),
        "is_reference_flow": bool(row.get("is_reference_flow")),
        "isProduct": bool(row.get("is_reference_flow") or allocation_factor is not None),
        "allocationFactor": (_numeric_value(allocation_factor) if allocation_factor is not None else None),
        "tidasAllocationPresent": _has_tidas_allocation(row),
        "tidasAllocatedFraction": tidas_allocated_fraction,
    }


def _hydrate_exchange_flow_semantics(
    db: Session,
    exchanges: list[dict],
    staged_flow_records: dict[str, dict] | None = None,
) -> None:
    staged = staged_flow_records or {}
    flow_uuids = {
        _safe_str(exchange.get("flow_uuid"))
        for exchange in exchanges
        if isinstance(exchange, dict) and _safe_str(exchange.get("flow_uuid"))
    }
    stored = {
        str(row.flow_uuid): row
        for row in db.query(FlowRecord).filter(FlowRecord.flow_uuid.in_(flow_uuids)).all()
    } if flow_uuids else {}
    requested_versions = {
        (
            _safe_str(exchange.get("flow_source_namespace")) or TIDAS_NAMESPACE,
            _safe_str(exchange.get("flow_uuid")),
            _safe_str(exchange.get("flow_version")),
        )
        for exchange in exchanges
        if isinstance(exchange, dict)
        and _safe_str(exchange.get("flow_uuid"))
        and _safe_str(exchange.get("flow_version"))
    }
    version_rows = (
        db.query(FlowVersionRecord).filter(
            FlowVersionRecord.flow_uuid.in_({item[1] for item in requested_versions}),
        ).all()
        if requested_versions
        else []
    )
    versioned = {
        (row.source_namespace, row.flow_uuid, row.source_version): row
        for row in version_rows
    }
    for exchange in exchanges:
        if not isinstance(exchange, dict):
            continue
        flow_uuid = _safe_str(exchange.get("flow_uuid"))
        staged_row = staged.get(flow_uuid) or {}
        stored_row = stored.get(flow_uuid)
        source_namespace = _safe_str(exchange.get("flow_source_namespace")) or TIDAS_NAMESPACE
        source_version = _safe_str(exchange.get("flow_version"))
        snapshot = versioned.get((source_namespace, flow_uuid, source_version)) if source_version else None
        flow_type = getattr(snapshot, "flow_type", None) or staged_row.get("flow_type") or getattr(stored_row, "flow_type", None)
        unit_group = getattr(snapshot, "unit_group", None) or staged_row.get("unit_group") or getattr(stored_row, "unit_group", None)
        default_unit = getattr(snapshot, "default_unit", None) or staged_row.get("default_unit") or getattr(stored_row, "default_unit", None)
        if flow_type:
            exchange["flow_type"] = str(flow_type)
        if unit_group:
            exchange["unit_group"] = str(unit_group)
        if not _safe_str(exchange.get("unit")) and default_unit:
            exchange["unit"] = str(default_unit)


def _reference_flow_uuid_from_quantitative_reference(
    process_json: dict,
    exchanges: list[dict],
) -> tuple[str | None, list[str]]:
    warnings: list[str] = []
    reference_internal_id = _safe_str(process_json.get("reference_flow_internal_id"))
    if not reference_internal_id:
        return _safe_str(process_json.get("reference_flow_source_uuid")) or None, warnings
    for exchange in exchanges:
        if not isinstance(exchange, dict):
            continue
        if _safe_str(exchange.get("exchange_internal_id")) != reference_internal_id:
            continue
        if is_elementary_flow_semantic(exchange.get("flow_type")):
            warnings.append("reference_flow_internal_id matched elementary flow")
            return None, warnings
        direction = _safe_str(exchange.get("direction")).lower()
        if direction != "output" and not (direction == "input" and is_waste_flow_semantic(exchange.get("flow_type"))):
            warnings.append("reference_flow_internal_id matched non-output exchange")
            return None, warnings
        return _safe_str(exchange.get("flow_uuid")) or None, warnings
    warnings.append("reference output exchange not found after flow filtering")
    return None, warnings


def _process_location(row: dict, info: dict, payload: dict) -> str:
    def _text(value):
        if isinstance(value, str):
            text = value.strip()
            return text or None
        if isinstance(value, dict):
            for key in ("@location", "location", "#text"):
                text = _text(value.get(key))
                if text:
                    return text
        return None

    def _from_section(section):
        if not isinstance(section, dict):
            return None
        geography = section.get("geography")
        if not isinstance(geography, dict):
            return None
        text = _text(geography.get("locationOfOperationSupplyOrProduction"))
        if text:
            return text
        return _text(geography.get("location")) or _text(geography.get("@location"))

    if isinstance(row, dict):
        dataset = row.get("processDataSet")
        if isinstance(dataset, dict):
            text = _from_section(dataset.get("processInformation"))
            if text:
                return text

    text = _from_section(info)
    if text:
        return text

    if isinstance(payload, dict):
        text = _text(payload.get("location"))
        if text:
            return text

    if isinstance(row, dict):
        text = _text(row.get("location"))
        if text:
            return text

    return ""


def _extract_tidas_process_record(row: dict) -> tuple[dict | None, str | None]:
    payload = _payload_from_row(row)
    process_dataset = _extract_dataset(row, "processDataSet")
    info = process_dataset.get("processInformation") if isinstance(process_dataset.get("processInformation"), dict) else {}
    data_info = info.get("dataSetInformation") if isinstance(info.get("dataSetInformation"), dict) else {}
    dataset_uuid = _tidas_identifier(data_info, "common:UUID", "UUID")
    structured_name = data_info.get("name")
    if not isinstance(structured_name, dict) or not structured_name.get("baseName"):
        structured_name = None
    simplified = "process_uuid" in payload or "exchanges" in payload
    exchanges_root = process_dataset.get("exchanges") if isinstance(process_dataset.get("exchanges"), dict) else {}
    raw_exchanges = payload.get("exchanges") if simplified else exchanges_root.get("exchange")
    try:
        exchanges = [_normalize_exchange(ex) for ex in _as_list(raw_exchanges) if isinstance(ex, dict)]
    except ValueError as exc:
        return None, str(exc)
    if simplified:
        process_uuid = _safe_str(payload.get("process_uuid") or payload.get("id") or row.get("id"))
        original = _safe_str(payload.get("originalProcessId"))
        if original and _tidas_uuid(original) == dataset_uuid == process_uuid:
            process_uuid = original
        if not process_uuid:
            return None, "process missing UUID/id"
        return {
            "process_uuid": process_uuid,
            "dataset_uuid": dataset_uuid,
            "tidas_process_name": structured_name,
            "process_name": _safe_str(payload.get("process_name") or payload.get("name") or row.get("name") or process_uuid),
            "process_name_zh": _safe_str(payload.get("process_name_zh") or payload.get("process_name") or row.get("name")),
            "process_name_en": _safe_str(payload.get("process_name_en") or payload.get("process_name") or row.get("name")),
            "location": _process_location(row, info, payload),
            "reference_flow_internal_id": _safe_str(payload.get("reference_flow_internal_id")),
            "reference_flow_source_uuid": _safe_str(payload.get("reference_flow_uuid") or payload.get("reference_flow_source_uuid")),
            "reference_flow_source_name": _safe_str(payload.get("reference_flow_source_name")),
            "exchanges": exchanges,
        }, None
    process_uuid = _safe_str(data_info.get("UUID") or data_info.get("common:UUID") or row.get("uuid") or row.get("id"))
    if not process_uuid:
        return None, "process missing UUID/id"
    name_zh, name_en = _extract_ilcd_process_name(data_info.get("name") or data_info.get("common:name"))
    location = _process_location(row, info, payload)
    quant = info.get("quantitativeReference") if isinstance(info.get("quantitativeReference"), dict) else {}
    ref_id = _tidas_identifier(quant, "referenceToReferenceFlow", "reference_flow_internal_id")
    return {
        "process_uuid": process_uuid,
        "process_name": _safe_str(name_zh or name_en or row.get("name") or process_uuid),
        "tidas_process_name": structured_name,
        "process_name_zh": _safe_str(name_zh or row.get("name")),
        "process_name_en": _safe_str(name_en or row.get("name")),
        "location": location,
        "reference_flow_internal_id": ref_id,
        "reference_flow_source_uuid": _safe_str(row.get("reference_flow_uuid")),
        "reference_flow_source_name": _safe_str(row.get("reference_flow_name")),
        "exchanges": exchanges,
    }, None


def _graph_from_payload(payload: dict) -> dict | None:
    candidates: list[Any] = [payload, payload.get("graph"), payload.get("hybrid_graph")]
    for key in ("json_tg", "json_ordered", "json"):
        nested = payload.get(key)
        if isinstance(nested, dict):
            candidates.extend([nested, nested.get("graph"), nested.get("hybrid_graph")])
            if key == "json_tg":
                # Our exporter embeds a complete HybridGraph in xflow. Older
                # canvas-only xflow documents still go through reconstruction.
                candidates.append(nested.get("xflow"))
    for candidate in candidates:
        if isinstance(candidate, dict) and {"functionalUnit", "nodes", "exchanges"}.issubset(candidate.keys()):
            return dict(candidate)
    return None


def _adapt_embedded_nebula_graph(value: object, *, validate_bindings: bool = False) -> dict:
    if not isinstance(value, dict) or not isinstance(value.get("nodes"), list) or not value["nodes"]:
        raise ValueError("embedded Nebula graph has no nodes")
    graph = copy.deepcopy(value)
    if any(graph.get(key) for key in ("unresolved_references", "substitutionCredits", "scoped_downstream_uses")):
        raise ValueError("embedded Nebula graph uses unsupported references or substitution credits")

    if graph.get("metadata") is None:
        graph["metadata"] = {}
    metadata = graph["metadata"]
    if not isinstance(metadata, dict):
        raise ValueError("embedded Nebula graph metadata must be an object")
    existing_positions = metadata.get("node_positions")
    positions = dict(existing_positions) if isinstance(existing_positions, dict) else {}
    port_types = {"intermediate_flow": "technosphere", "elementary_flow": "biosphere"}
    for node in graph["nodes"]:
        if not isinstance(node, dict):
            raise ValueError("embedded Nebula node must be an object")
        if node.get("unresolved_ports") or node.get("published_model_reference"):
            raise ValueError("embedded Nebula graph uses unresolved ports or a published model reference")
        if node.get("node_kind") == "unit_process" and node.get("import_mode") == "editable_tidas_copy":
            node["import_mode"] = "editable_clone"
        if node.get("lci_role") == "":
            node.pop("lci_role")
        if node.get("node_kind") == "unit_process" and node.get("mode") == "foreground":
            node["mode"] = "normalized"
        if node.get("node_kind") == "unit_process" and node.get("lci_role") in ("unit_process", "foreground"):
            node.pop("lci_role")
        if isinstance(node.get("position"), dict) and isinstance(node.get("id"), str):
            positions[node["id"]] = node["position"]
        reference_ports = []
        for bucket in ("inputs", "outputs", "emissions"):
            if node.get(bucket) is None:
                node[bucket] = []
            if not isinstance(node[bucket], list):
                raise ValueError(f"embedded Nebula node {bucket} must be an array")
            for port in node[bucket]:
                if not isinstance(port, dict):
                    raise ValueError("embedded Nebula port must be an object")
                if port.get("fields_incomplete"):
                    raise ValueError("embedded Nebula graph has an incomplete port")
                port_type = _safe_str(port.get("type"))
                port["type"] = port_types.get(port_type, port_type)
                if port.get("unit") == "kg" and port.get("unitGroup") == "Mass units":
                    port["unitGroup"] = "Units of mass"
                if port.get("showOnNode") is None:
                    port.pop("showOnNode", None)
                for source, target in (
                    ("external_sale_amount", "externalSaleAmount"),
                    ("allocation_factor", "allocationFactor"),
                    ("allocation_basis", "allocationBasis"),
                    ("unit_group_switch", "unitGroupSwitch"),
                    ("internal_exposed", "internalExposed"),
                ):
                    if source in port:
                        port.setdefault(target, port[source])
                if port.get("is_reference_product"):
                    port["isProduct"] = True
                    reference_ports.append(port)
        if len(reference_ports) == 1:
            reference = reference_ports[0]
            node.setdefault("reference_product_flow_uuid", reference.get("flowUuid"))
            node.setdefault("reference_product_direction", reference.get("direction"))
            # An embedded project explicitly identifies co-products. Preserve
            # quantity allocation when the generic TIDAS repair runs on reopen.
            if validate_bindings and reference.get("direction") == "output":
                for port in node["outputs"]:
                    if (
                        port is not reference and port.get("type") == "technosphere"
                        and port.get("isProduct") is True
                        and port.get("allocationFactor") is None
                        and port.get("allocationBasis") is None
                    ):
                        port["allocationBasis"] = {"method": "quantity"}
    if positions:
        metadata["node_positions"] = positions
    for edge in _as_list(graph.get("exchanges")):
        if isinstance(edge, dict):
            edge_type = _safe_str(edge.get("type"))
            edge["type"] = port_types.get(edge_type, edge_type)
            if edge.get("quantityMode") == "linear":
                edge["quantityMode"] = "single"
            if edge.get("allocation") == "":
                edge.pop("allocation")
    validated = HybridGraph.model_validate(graph)
    if validate_bindings:
        try:
            validate_edge_binding_and_uniqueness(validated)
        except HTTPException as exc:
            detail = exc.detail if isinstance(exc.detail, dict) else {}
            raise ValueError(str(detail.get("message") or exc.detail)) from exc
    return graph


def _extract_tidas_model_record(row: dict, *, project_extension: dict | None = None) -> tuple[dict | None, str | None]:
    payload = next(
        (
            candidate
            for candidate in (row.get("json_ordered"), row.get("json"), row)
            if isinstance(candidate, dict) and isinstance(candidate.get("lifeCycleModelDataSet"), dict)
        ),
        _payload_from_row(row),
    )
    graph = _graph_from_payload(row) or _graph_from_payload(payload)
    model_dataset = payload.get("lifeCycleModelDataSet") if isinstance(payload.get("lifeCycleModelDataSet"), dict) else {}
    if isinstance(project_extension, dict):
        extension = {"graph": project_extension["graph"]}
    else:
        extension = payload.get("nebula:model", model_dataset.get("nebula:model"))
    if graph is None or project_extension is not None:
        if isinstance(extension, dict) and "graph" in extension:
            try:
                graph = _adapt_embedded_nebula_graph(extension["graph"], validate_bindings=project_extension is not None)
            except ValidationError as exc:
                location = ".".join(map(str, exc.errors()[0]["loc"]))
                return None, f"unsupported embedded Nebula graph at {location}"
            except ValueError as exc:
                return None, str(exc)
    model_info = model_dataset.get("lifeCycleModelInformation") if isinstance(model_dataset.get("lifeCycleModelInformation"), dict) else {}
    data_info = model_info.get("dataSetInformation") if isinstance(model_info.get("dataSetInformation"), dict) else {}
    dataset_extension = data_info.get("json_tg")
    project_metadata = dataset_extension.get("project_metadata") if isinstance(dataset_extension, dict) else None
    if not isinstance(project_metadata, dict):
        project_metadata = {}
    project_fields = {}
    for field in (
        "reference_product", "functional_unit", "system_boundary",
        "time_representativeness", "geography", "description",
    ):
        project_fields[field] = next((
            value.strip() for value in (payload.get(field), row.get(field), project_metadata.get(field))
            if isinstance(value, str) and value.strip()
        ), None)
    model_uuid = _safe_str(
        payload.get("model_uuid")
        or data_info.get("common:UUID")
        or model_dataset.get("UUID")
        or row.get("uuid")
        or row.get("id")
    )
    if not model_uuid:
        return None, "model missing UUID/id"
    name_zh, name_en = _extract_ilcd_name(data_info.get("name"))
    model_name = _safe_str(payload.get("model_name") or payload.get("name") or row.get("name") or name_zh or name_en or model_uuid)
    if isinstance(project_extension, dict) and graph is not None:
        try:
            model_name = _restore_nebula_project_metadata(project_extension, graph, project_fields) or model_name
        except ValueError as exc:
            return None, str(exc)
    process_refs: set[str] = set()
    if graph:
        for node in _as_list(graph.get("nodes")):
            if isinstance(node, dict):
                ref = _safe_str(node.get("process_uuid") or node.get("processUuid") or node.get("processId"))
                if ref:
                    process_refs.add(ref)
    for ref in _as_list(payload.get("process_refs")):
        text = _safe_str(ref)
        if text:
            process_refs.add(text)
    technology = model_info.get("technology") if isinstance(model_info.get("technology"), dict) else {}
    processes = technology.get("processes") if isinstance(technology.get("processes"), dict) else {}
    quantitative = model_info.get("quantitativeReference")
    reference_ids = _as_list(quantitative.get("referenceToReferenceProcess")) if isinstance(quantitative, dict) else []
    model_instances: list[dict] = []
    explicit_outputs: set[str] = set()
    for instance in _as_list(processes.get("processInstance")):
        if not isinstance(instance, dict):
            continue
        ref = instance.get("referenceToProcess") if isinstance(instance.get("referenceToProcess"), dict) else {}
        process_uuid = _safe_str(ref.get("@refObjectId") or ref.get("refObjectId"))
        if process_uuid:
            process_refs.add(process_uuid)
        output_connections: list[dict] = []
        connections = instance.get("connections") if isinstance(instance.get("connections"), dict) else {}
        if connections.get("outputExchange") == []:
            explicit_outputs.add(_tidas_identifier(instance, "@dataSetInternalID", "dataSetInternalID"))
        for output in _as_list(connections.get("outputExchange")):
            if not isinstance(output, dict):
                continue
            flow_uuid = _safe_str(output.get("@flowUUID") or output.get("flowUUID"))
            source_exchange_id = _tidas_identifier(output, "@dataSetInternalID", "dataSetInternalID", "@id", "id")
            for downstream in _as_list(output.get("downstreamProcess")):
                if not isinstance(downstream, dict):
                    continue
                downstream_id = _tidas_identifier(downstream, "@id", "id")
                if flow_uuid and downstream_id:
                    target_exchange_id = _tidas_identifier(downstream, "@exchangeID", "exchangeID")
                    output_connections.append({
                        "flow_uuid": flow_uuid,
                        "downstream_instance_id": downstream_id,
                        "downstream_flow_uuid": _safe_str(downstream.get("@flowUUID") or downstream.get("flowUUID")) or flow_uuid,
                        **({"source_exchange_id": source_exchange_id} if source_exchange_id else {}),
                        **({"target_exchange_id": target_exchange_id} if target_exchange_id else {}),
                    })
        model_instances.append({
            "instance_id": _tidas_identifier(instance, "@dataSetInternalID", "dataSetInternalID"),
            "multiplication_factor": instance.get("@multiplicationFactor", instance.get("multiplicationFactor", 1)),
            "process_uuid": process_uuid,
            "process_version": _tidas_identifier(ref, "@version", "version"),
            "output_connections": output_connections,
            "position": (
                instance.get("position")
                if isinstance(instance.get("position"), dict)
                else {
                    "x": instance.get("@x") if instance.get("@x") is not None else instance.get("x"),
                    "y": instance.get("@y") if instance.get("@y") is not None else instance.get("y"),
                }
                if any(instance.get(key) is not None for key in ("@x", "x", "@y", "y"))
                else None
            ),
        })
        if output_connections:
            explicit_outputs.add(model_instances[-1]["instance_id"])
    json_tg = row.get("json_tg") if isinstance(row.get("json_tg"), dict) else {}
    xflow = json_tg.get("xflow") if isinstance(json_tg.get("xflow"), dict) else json_tg
    xflow_nodes = [item for item in _as_list(xflow.get("nodes")) if isinstance(item, dict)]
    xflow_edges = [item for item in _as_list(xflow.get("edges")) if isinstance(item, dict)]
    if xflow_nodes and not project_extension:
        error = _xflow_identity_error(model_instances, xflow_nodes, xflow_edges)
        if error:
            return None, error
        if json_tg.get("submodels") and row.get("process_instances"):
            xflow = _restore_xflow_node_ids(xflow, _as_list(row["process_instances"]))
            xflow_nodes = [item for item in _as_list(xflow.get("nodes")) if isinstance(item, dict)]
            xflow_edges = [item for item in _as_list(xflow.get("edges")) if isinstance(item, dict)]
            error = _xflow_identity_error(model_instances, xflow_nodes, xflow_edges)
            if error:
                return None, error
    target_edited = False
    added_cells = []
    if graph and xflow_nodes and graph == json_tg.get("graph") and not project_extension:
        try:
            complete = _confirmed_xflow_sources(model_instances, explicit_outputs, xflow_nodes, xflow)
            existing = {node["id"] for node in graph["nodes"]}
            active = {cell.get("id") for cell in xflow_nodes}
            if (existing != active and len(complete) == len(xflow_nodes) == len(model_instances)
                    and complete == active and all(active) and isinstance(xflow.get("nodes"), list)
                    and len(xflow_nodes) == len(xflow["nodes"])
                    and len(model_instances) == len(_as_list(processes.get("processInstance")))):
                # The editor rewrites both projections, but preserves graph and
                # process_refs verbatim. Never infer deletion from a partial view.
                graph = retain_canvas_instances(graph, active)
                added_cells = [cell for cell in xflow_nodes if cell["id"] not in existing]
                process_refs = {item["process_uuid"] for item in model_instances}
            if not added_cells:
                graph, target_edited = merge_canvas_edits(graph, xflow_nodes, xflow_edges, complete_sources=complete)
        except ValueError as exc:
            return None, str(exc)
        except (KeyError, TypeError, AttributeError):
            return None, "invalid embedded graph or XFlow node structure"
    return {
        "model_uuid": model_uuid,
        "model_name": model_name,
        **project_fields,
        "process_refs": sorted(process_refs),
        "topology_empty": not bool((graph and graph.get("nodes")) or xflow_nodes or model_instances),
        "graph_json": graph,
        "added_cells": added_cells,
        "xflow_target_edited": target_edited,
        "xflow_nodes": xflow_nodes,
        "xflow_edges": xflow_edges,
        "model_instances": model_instances,
        "reference_instance_ids": [_safe_str(value) for value in reference_ids],
        "raw": payload,
    }, None


def _restore_nebula_project_metadata(extension: dict, graph: dict, fields: dict) -> str:
    project, model, product = (extension[name] for name in ("project", "model", "product-definition"))
    associations = _as_list(extension["background-associations"].get("items"))
    unavailable = [
        f"{item.get('node_id')}/{item.get('port_id')} ({item.get('background_process_id') or item['kind']})"
        for item in associations
        if isinstance(item, dict) and item.get("kind") in {"ecoinvent_background", "tidas_background_lci"}
    ]
    if unavailable:
        raise ValueError("Nebula project requires external background bindings: " + ", ".join(unavailable[:10]))
    functional_unit = (
        _safe_str(model.get("functional_unit")) or _safe_str(product.get("functional_unit"))
        or _safe_str(graph.get("functionalUnit"))
    )
    fields["functional_unit"] = functional_unit
    fields["description"] = _safe_str(project.get("description")) or fields["description"]
    reference = product.get("project_reference_product") or project.get("reference_product")
    if not isinstance(reference, dict):
        return _safe_str(model.get("name") or project.get("name"))
    nodes = [node for node in graph["nodes"] if node["id"] == reference.get("node_id")]
    if len(nodes) != 1:
        raise ValueError("Nebula project reference product does not identify one frozen graph node")
    node = nodes[0]
    port_id = reference.get("port_id") or reference.get("reference_exchange_id")
    ports = [port for port in node["outputs"] + node["inputs"] if port["id"] == port_id and (
        not reference.get("flow_id") or port["flowUuid"] == reference["flow_id"]
    )]
    if len(ports) != 1:
        raise ValueError("Nebula project reference product does not identify one frozen graph port")
    port = ports[0]
    fields["reference_product"] = _safe_str(reference.get("name")) or port["name"]
    quantity = _numeric_value(reference.get("target_amount_lexical") or reference.get("target_amount"))
    if port["direction"] == "output" and quantity > 0 and math.isfinite(quantity):
        if reference.get("unit") and reference["unit"] != port["unit"]:
            raise ValueError("Nebula target product unit differs from its frozen graph port unit")
        preferences = graph["metadata"].get("project_preferences")
        if not isinstance(preferences, dict):
            preferences = graph["metadata"]["project_preferences"] = {}
        preferences["target_product"] = {
            "process_uuid": node["process_uuid"], "flow_uuid": port["flowUuid"],
            "quantity_mode": "custom", "lock_to_functional_unit": False, "quantity": quantity,
        }
    return _safe_str(model.get("name") or project.get("name"))


def _restore_standard_reference(record: dict, graph: dict, db: Session | None = None) -> None:
    """Recover a unique target quantity without scaling the per-unit process exchanges."""
    ids = record.get("reference_instance_ids") or []
    if len(ids) != 1 or not ids[0]:
        return
    instances = [i for i in record["model_instances"] if i["instance_id"] == ids[0]]
    nodes = [n for n in graph["nodes"] if n["id"] == f"node-tidas-instance-{ids[0]}"]
    if len(instances) != 1 or len(nodes) != 1:
        return
    _restore_target(record, graph, nodes[0], instances[0].get("multiplication_factor", 1), db=db)


def _restore_xflow_target(db: Session, record: dict, graph: dict) -> None:
    ids = {value for value in record.get("reference_instance_ids") or [] if value}
    targets = []
    for raw in record["xflow_nodes"]:
        data = raw.get("data")
        if isinstance(data, dict) and (
            _safe_str(data.get("quantitativeReference")) == "1" or _safe_str(data.get("index")) in ids
        ):
            targets.append((_safe_str(raw.get("id")), data))
    if len(targets) != 1:
        return
    node_id, data = targets[0]
    nodes = [n for n in graph["nodes"] if n["id"] == node_id]
    if len(nodes) == 1:
        _restore_target(record, graph, nodes[0], 1, data=data, db=db)


def _restore_target(record: dict, graph: dict, node: dict, multiplier: object, *,
                    data: dict | None = None, db: Session | None = None) -> None:
    ports = [p for p in node["outputs"] if p.get("flowUuid") == node.get("reference_product_flow_uuid")]
    if len(ports) != 1:
        return
    port = ports[0]
    name, unit = _safe_str(port.get("name")), _safe_str(port.get("unit"))
    if not name or not unit:
        return
    record["reference_product"] = record.get("reference_product") or name
    explicit = _safe_str(record.get("functional_unit"))
    try:
        output = float(port["amount"])
        factor = float(multiplier)
        declared = data.get("targetAmount") if data else None
        source_unit = _safe_str(data.get("targetUnit")) if data else ""
        if explicit and declared is None:
            # A functional unit may be expressed in another unit in the same group.
            parts = explicit.split()
            if len(parts) < 2:
                return
            declared, source_unit = parts[:2]
        if declared is not None:
            value = float(declared)
            if not math.isfinite(value) or value <= 0:
                return
            amount = Decimal(str(value))
            if source_unit and source_unit != unit:
                from ..flow_unit_semantics import _unit_factor, build_unit_reference_maps

                if db is None:
                    return
                maps = build_unit_reference_maps(db)
                group = _safe_str(port.get("unitGroup"))
                src = _unit_factor(*maps, group, source_unit)
                dst = _unit_factor(*maps, group, unit)
                if not src or not dst or src <= 0 or dst <= 0 or not math.isfinite(src) or not math.isfinite(dst):
                    return
                amount = amount * Decimal(str(src)) / Decimal(str(dst))
        else:
            if not math.isfinite(output) or not math.isfinite(factor):
                return
            amount = Decimal(str(output)) * Decimal(str(factor))
    except (KeyError, TypeError, ValueError, OverflowError):
        return
    if output > 0 and math.isfinite(output) and math.isfinite(float(amount)) and amount > 0:
        amount = amount.normalize()
        record["functional_unit"] = graph["functionalUnit"] = explicit or f"{amount:f} {unit} {name}"
        linked = not explicit or not data or data.get("targetAmount") is None
        # The results view selects by process and flow, not by the project label.
        if node.get("process_uuid") and port.get("flowUuid"):
            preferences = graph.setdefault("metadata", {}).setdefault("project_preferences", {})
            retain_unit = bool(explicit and source_unit and declared is not None and source_unit != unit)
            preferences.setdefault("target_product", {
                "process_uuid": node["process_uuid"],
                "flow_uuid": port["flowUuid"],
                "quantity_mode": "functional_unit" if linked else "custom",
                "lock_to_functional_unit": linked,
                "quantity": float(declared) if retain_unit else float(amount),
                **({"unit": source_unit} if retain_unit else {}),
            })


def _restore_native_port_identity(graph: dict) -> None:
    if not isinstance(graph, dict):
        return
    nodes = graph.get("nodes")
    if isinstance(nodes, dict):
        nodes = list(nodes.values())
    elif isinstance(nodes, tuple):
        nodes = list(nodes)
    if not isinstance(nodes, list):
        return

    def blank(value):
        return value is None or (isinstance(value, str) and not value.strip())

    def text(value):
        return isinstance(value, str) and bool(value.strip())

    fields = (
        ("conversion_source_namespace", "flowSourceNamespace", "flow_source_namespace"),
        ("conversion_source_flow_version", "flowVersion", "flow_version"),
        ("conversion_source_flow_property_uuid", "flowPropertyUuid", "flow_property_uuid"),
        ("conversion_source_flow_property_version", "flowPropertyVersion", "flow_property_version"),
        ("conversion_source_unit_group_uuid", "unitGroupUuid", "unit_group_uuid"),
        ("conversion_source_unit_group_version", "unitGroupVersion", "unit_group_version"),
    )

    for node in nodes:
        if not isinstance(node, dict):
            continue
        for section in ("inputs", "outputs", "emissions"):
            container = node.get(section)
            if isinstance(container, dict):
                if "type" in container or "metadata" in container:
                    ports = [container]
                else:
                    ports = [p for p in container.values() if isinstance(p, dict)]
            elif isinstance(container, (list, tuple)):
                ports = [p for p in container if isinstance(p, dict)]
            else:
                continue
            for port in ports:
                if port.get("type") not in ("technosphere", "biosphere"):
                    continue
                meta = port.get("metadata")
                if not isinstance(meta, dict):
                    continue
                if meta.get("conversion_action") != "native_identity_preserved":
                    continue
                if meta.get("conversion_source_namespace") != "interoperability_tidas":
                    continue
                source_uuid = meta.get("conversion_source_flow_uuid")
                if not text(source_uuid):
                    continue
                existing_uuids = [
                    port[a] for a in ("flowUuid", "flow_uuid")
                    if a in port and not blank(port[a])
                ]
                if not existing_uuids or any(v != source_uuid for v in existing_uuids):
                    continue

                values = {}
                ok = True
                for key, camel, snake in fields:
                    value = meta.get(key)
                    if not text(value):
                        ok = False
                        break
                    existing = [
                        port[a] for a in (camel, snake)
                        if a in port and not blank(port[a])
                    ]
                    if any(v != value for v in existing):
                        ok = False
                        break
                    values[camel] = value
                if not ok:
                    continue

                resolved = meta.get("conversion_source_resolved_unit_group_version")
                if not blank(resolved) and resolved != values["unitGroupVersion"]:
                    continue

                if blank(port.get("flowUuid")):
                    port["flowUuid"] = source_uuid
                if "flow_uuid" in port and blank(port["flow_uuid"]):
                    port["flow_uuid"] = source_uuid
                for _, camel, snake in fields:
                    value = values[camel]
                    if blank(port.get(camel)):
                        port[camel] = value
                    if snake in port and blank(port[snake]):
                        port[snake] = value


def _build_tidas_graph_from_model_record(
    *,
    db: Session,
    model_record: dict,
    process_json_by_uuid: dict[str, dict] | None = None,
    display_lang: str = "zh",
    allocation_policy: str = "quantity",
) -> tuple[dict | None, list[dict]]:
    graph_json = model_record.get("graph_json") if isinstance(model_record.get("graph_json"), dict) else None
    if graph_json is not None:
        edited = model_record.get("xflow_target_edited")
        if model_record.get("added_cells"):
            graph_json, edited, unresolved = _materialize_canvas_additions(
                db, model_record, process_json_by_uuid or {}, display_lang, allocation_policy,
            )
            if graph_json is None:
                return None, unresolved
        _restore_native_port_identity(graph_json)
        repair_tidas_product_flags(graph_json)
        if edited:
            _restore_xflow_target(db, model_record, graph_json)
        return graph_json, []
    xflow_nodes = [item for item in list(model_record.get("xflow_nodes") or []) if isinstance(item, dict)]
    if xflow_nodes:
        graph, unresolved = _build_tidas_graph_from_xflow_record(
            db=db,
            model_record=model_record,
            process_json_by_uuid=process_json_by_uuid or {},
            display_lang=display_lang,
            allocation_policy=allocation_policy,
        )
        if graph is not None:
            _restore_xflow_target(db, model_record, graph)
        return graph, unresolved
    model_instances = [item for item in list(model_record.get("model_instances") or []) if isinstance(item, dict)]
    if model_instances:
        node_id_by_instance = {
            _safe_str(item.get("instance_id")): f"node-tidas-instance-{_safe_str(item.get('instance_id'))}"
            for item in model_instances
            if _safe_str(item.get("instance_id"))
        }
        synthesized_nodes = [
            {
                "id": node_id_by_instance[instance_id],
                "data": {"id": _safe_str(item.get("process_uuid"))},
                **({"position": item["position"]} if isinstance(item.get("position"), dict) else {}),
            }
            for item in model_instances
            if (instance_id := _safe_str(item.get("instance_id"))) in node_id_by_instance
        ]
        synthesized_edges: list[dict] = []
        for item in model_instances:
            source_id = node_id_by_instance.get(_safe_str(item.get("instance_id")))
            if not source_id:
                continue
            for connection in list(item.get("output_connections") or []):
                if not isinstance(connection, dict):
                    continue
                target_id = node_id_by_instance.get(_safe_str(connection.get("downstream_instance_id")))
                source_flow_uuid = _safe_str(connection.get("flow_uuid"))
                target_flow_uuid = _safe_str(connection.get("downstream_flow_uuid")) or source_flow_uuid
                if not target_id or not source_flow_uuid:
                    continue
                synthesized_edges.append({
                    "id": f"edge-tidas-standard-{len(synthesized_edges) + 1}",
                    "source": {"cell": source_id},
                    "target": {"cell": target_id},
                    "standard_connection": {
                        "source_flow_uuid": source_flow_uuid,
                        "target_flow_uuid": target_flow_uuid,
                        "source_exchange_id": connection.get("source_exchange_id"),
                        "target_exchange_id": connection.get("target_exchange_id"),
                    },
                })
        synthesized_record = dict(model_record)
        synthesized_record["xflow_nodes"] = synthesized_nodes
        synthesized_record["xflow_edges"] = synthesized_edges
        graph, unresolved = _build_tidas_graph_from_xflow_record(
            db=db,
            model_record=synthesized_record,
            process_json_by_uuid=process_json_by_uuid or {},
            display_lang=display_lang,
            allocation_policy=allocation_policy,
        )
        if graph is not None:
            # Instance IDs are local to the source package. Re-export by stable
            # graph node ID so reordering nodes cannot swap supplier factors.
            factors = {}
            for item in model_instances:
                node_id = node_id_by_instance.get(_safe_str(item.get("instance_id")))
                try:
                    factor = float(item.get("multiplication_factor", 1))
                except (TypeError, ValueError, OverflowError):
                    continue
                if node_id and math.isfinite(factor) and factor != 1:
                    factors[node_id] = factor
            if factors:
                graph["metadata"]["tidas_instance_factors"] = factors
            _restore_standard_reference(model_record, graph, db)
        return graph, unresolved
    unresolved: list[dict] = []
    nodes: list[dict] = []
    process_json_by_uuid = process_json_by_uuid or {}
    for process_uuid in list(model_record.get("process_refs") or []):
        source = process_json_by_uuid.get(process_uuid)
        row = db.get(ReferenceProcess, process_uuid)
        process_json = source or (row.process_json if row is not None and isinstance(row.process_json, dict) else {})
        if not process_json:
            unresolved.append({"type": "missing_process_reference", "process_uuid": process_uuid, "reason": "referenced process not found"})
            continue
        name = process_json.get("process_name_zh") if display_lang == "zh" else process_json.get("process_name_en")
        nodes.append(
            {
                "id": f"node-{process_uuid}",
                "node_kind": "unit_process",
                "mode": "normalized",
                "process_uuid": process_uuid,
                "name": _safe_str(name or process_json.get("process_name") or process_uuid),
                "location": _safe_str(process_json.get("location")),
                "reference_product": "",
                "inputs": [],
                "outputs": [],
                "emissions": [],
            }
        )
    if not nodes:
        return None, unresolved
    return {"functionalUnit": "1 unit", "nodes": nodes, "exchanges": [], "metadata": {"source": "tidas_import"}}, unresolved


def _restore_xflow_node_ids(xflow: dict, instances: list[dict]) -> dict:
    """Map lifecycle instance IDs back to the editable graph without modifying the source."""
    aliases = {
        str(item["internal_id"]): item["node_id"]
        for item in instances
        if isinstance(item, dict) and "internal_id" in item
        and isinstance(item.get("node_id"), str) and item["node_id"]
    }
    restored = copy.deepcopy(xflow)
    for cell in _as_list(restored.get("nodes")):
        if isinstance(cell, dict) and isinstance(cell.get("id"), str):
            cell["id"] = aliases.get(cell["id"], cell["id"])
    for edge in _as_list(restored.get("edges")):
        if not isinstance(edge, dict):
            continue
        for key in ("source", "target"):
            end = edge.get(key)
            if isinstance(end, dict) and isinstance(end.get("cell"), str):
                end["cell"] = aliases.get(end["cell"], end["cell"])
    return restored


def _xflow_identity_error(instances: list[dict], nodes: list[dict], edges: list[dict]) -> str | None:
    """Reject contradictory explicit identifiers, but tolerate legacy omissions."""
    indexed = [item for item in instances if item["instance_id"]]
    by_id = {item["instance_id"]: item for item in indexed}
    if len(by_id) != len(indexed):
        return "duplicate process instance ID in XFlow model"
    cells = set()
    for node in nodes:
        cell = _safe_str(node.get("id"))
        if cell and cell in cells:
            return f"duplicate XFlow node ID {cell}"
        cells.add(cell)
        data = node.get("data")
        if not isinstance(data, dict):
            continue
        instance = by_id.get(_safe_str(data.get("index")))
        version = _safe_str(data.get("version"))
        if (instance and instance["process_uuid"] == _safe_str(data.get("id"))
                and version and instance.get("process_version") and instance["process_version"] != version):
            return f"XFlow process version differs for node {cell}"
    if len(indexed) == len(nodes) and len(_xflow_instance_cells(instances, nodes)) == len(nodes):
        for edge in edges:
            for end in ("source", "target"):
                endpoint = edge.get(end)
                if isinstance(endpoint, dict) and endpoint.get("cell") and _safe_str(endpoint["cell"]) not in cells:
                    return f"dangling XFlow {end} on edge {_safe_str(edge.get('id'))}"
    return None


def _xflow_instance_cells(instances: list[dict], nodes: list[dict]) -> dict[str, str]:
    counts = Counter(item["instance_id"] for item in instances)
    cells = {}
    for node in nodes:
        data = node.get("data")
        if not isinstance(data, dict):
            continue
        index = _safe_str(data.get("index"))
        if index and counts[index] == 1:
            cells.setdefault(index, []).append((_safe_str(node.get("id")), _safe_str(data.get("id"))))
    by_instance = {}
    for item in instances:
        index = item["instance_id"]
        matches = cells.get(index, [])
        if len(matches) != 1:
            continue
        cell_id, process_uuid = matches[0]
        if cell_id and process_uuid and process_uuid == item["process_uuid"]:
            by_instance[index] = cell_id
    return by_instance


def _confirmed_xflow_sources(instances, explicit_outputs, nodes, xflow) -> set[str]:
    """Require two matching projections before changing the embedded edge set.

    Older files omit canvas links or scientific connections. An explicitly
    empty output list, unlike an absent list, can confirm a last-edge deletion.
    """
    if not isinstance(xflow.get("edges"), list):
        return set()
    by_instance = _xflow_instance_cells(instances, nodes)
    if len(by_instance) != len(instances) or len(set(by_instance.values())) != len(instances):
        return set()
    flows = {(cell["id"], direction, port): data["flowId"]
             for cell in nodes for direction, port, data in canvas_port_items(cell)}
    canvas = {}
    for edge in xflow["edges"]:
        if not isinstance(edge, dict):
            return set()
        source, target = edge.get("source"), edge.get("target")
        if not isinstance(source, dict) or not isinstance(target, dict):
            return set()
        start, end = source.get("cell"), target.get("cell")
        outgoing = flows.get((start, "output", source.get("port")))
        incoming = flows.get((end, "input", target.get("port")))
        canvas.setdefault(start, Counter())[(end, outgoing, incoming)] += 1
    confirmed = set()
    for item in instances:
        index = item["instance_id"]
        if index not in explicit_outputs:
            continue
        scientific = Counter((by_instance.get(link["downstream_instance_id"]), link["flow_uuid"],
                              link["downstream_flow_uuid"]) for link in item["output_connections"])
        if scientific == canvas.get(by_instance[index], Counter()):
            confirmed.add(by_instance[index])
    return confirmed


def _xflow_scientific_connections(record: dict) -> dict[tuple[str, str, str, str], dict]:
    """Index unambiguous scientific links by canvas endpoints and both flow IDs."""
    instances = record.get("model_instances") or []
    by_instance = _xflow_instance_cells(instances, record.get("xflow_nodes") or [])
    links = {}
    for item in instances:
        source = by_instance.get(item["instance_id"])
        for conn in item.get("output_connections") or []:
            target = by_instance.get(conn["downstream_instance_id"])
            if source and target:
                key = (source, target, conn["flow_uuid"], conn["downstream_flow_uuid"])
                links.setdefault(key, []).append(conn)
    return {key: rows[0] for key, rows in links.items() if len(rows) == 1}


def _missing_scientific_edges(scientific_links, edges, standard_port_id):
    """Restore omitted canvas links only for an unoccupied, unambiguous input."""
    occupied = {(edge["toNode"], edge["targetPortId"]) for edge in edges}
    represented = {(edge["fromNode"], edge["toNode"], edge["flowUuid"]) for edge in edges}
    candidates = {}
    for (source, target, flow, incoming), link in scientific_links.items():
        if not flow or flow != incoming:
            continue
        port = standard_port_id(target, "input", incoming, _safe_str(link.get("target_exchange_id")))
        if not port or (target, port) in occupied:
            continue
        candidates.setdefault((target, port), []).append((source, flow, link))
    for (target, _), rows in candidates.items():
        if len(rows) != 1:
            continue
        source, flow, link = rows[0]
        if (source, target, flow) in represented:
            continue
        yield {
            "source": {"cell": source}, "target": {"cell": target},
            "standard_connection": {
                "source_flow_uuid": flow, "target_flow_uuid": flow,
                "source_exchange_id": link.get("source_exchange_id"),
                "target_exchange_id": link.get("target_exchange_id"),
            },
        }


def _materialize_canvas_additions(
    db: Session, record: dict, process_json_by_uuid: dict[str, dict], display_lang: str, allocation_policy: str,
) -> tuple[dict | None, bool, list[dict]]:
    """Load new instances from their process datasets, retaining old node-specific edits."""
    graph = record["graph_json"]
    additions, unresolved = _build_tidas_graph_from_xflow_record(
        db=db,
        model_record={"model_uuid": record["model_uuid"], "xflow_nodes": record["added_cells"]},
        process_json_by_uuid=process_json_by_uuid,
        display_lang=display_lang,
        allocation_policy=allocation_policy,
        existing_nodes=graph["nodes"],
    )
    if not additions or unresolved:
        return None, False, unresolved
    new_nodes = {node["id"]: node for node in additions["nodes"]}
    cells = []
    for cell in record["xflow_nodes"]:
        if cell["id"] in new_nodes:
            # A second instance may have been assigned a distinct local UUID.
            cell = {**cell, "data": {**cell["data"], "id": new_nodes[cell["id"]]["process_uuid"]}}
        cells.append(cell)
    combined = {**graph, "nodes": [*graph["nodes"], *new_nodes.values()]}
    try:
        result, edited = merge_canvas_edits(
            combined, cells, record["xflow_edges"], complete_sources={cell["id"] for cell in cells},
        )
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        return None, False, [{
            "model_uuid": record["model_uuid"], "type": "invalid_process_connection",
            "edge_id": "XFlow", "reason": str(exc),
        }]
    warnings = additions["metadata"]["product_allocation_warnings"]
    if warnings:
        result["metadata"].setdefault("product_allocation_warnings", []).extend(warnings)
    return result, edited, []


def _build_tidas_graph_from_xflow_record(
    *,
    db: Session,
    model_record: dict,
    process_json_by_uuid: dict[str, dict],
    display_lang: str,
    allocation_policy: str,
    existing_nodes: list[dict] | None = None,
) -> tuple[dict | None, list[dict]]:
    """Rebuild a Nebula graph from the TIDAS XFlow extension.

    Process JSON remains authoritative for exchanges and quantitative
    references. XFlow contributes node identity, layout, and topology only.
    """
    xflow_nodes = [item for item in list(model_record.get("xflow_nodes") or []) if isinstance(item, dict)]
    xflow_edges = [item for item in list(model_record.get("xflow_edges") or []) if isinstance(item, dict)]
    resolved_process_json_by_uuid = dict(process_json_by_uuid)
    for xnode in xflow_nodes:
        data = xnode.get("data") if isinstance(xnode.get("data"), dict) else {}
        process_uuid = _safe_str(data.get("id") or xnode.get("process_uuid"))
        if not process_uuid or process_uuid in resolved_process_json_by_uuid:
            continue
        row = db.get(ReferenceProcess, process_uuid)
        if row is not None and isinstance(row.process_json, dict):
            resolved_process_json_by_uuid[process_uuid] = row.process_json

    flow_uuids = {
        _safe_str(exchange.get("flow_uuid"))
        for process_json in resolved_process_json_by_uuid.values()
        for exchange in list(process_json.get("exchanges") or [])
        if isinstance(exchange, dict) and _safe_str(exchange.get("flow_uuid"))
    }
    flow_meta: dict[str, tuple[str, str, str, str | None]] = {}
    if flow_uuids:
        rows = db.query(
            FlowRecord.flow_uuid,
            FlowRecord.flow_name,
            FlowRecord.default_unit,
            FlowRecord.unit_group,
            FlowRecord.flow_type,
        ).filter(FlowRecord.flow_uuid.in_(flow_uuids)).all()
        flow_meta = {
            str(row.flow_uuid): (
                str(row.flow_name or row.flow_uuid),
                str(row.default_unit or "kg"),
                str(row.unit_group or "Units of mass"),
                row.flow_type,
            )
            for row in rows
        }

    nodes: list[dict] = []
    node_ids: set[str] = set()
    positions: dict[str, dict[str, float]] = {}
    unresolved: list[dict] = []
    materialization_warnings: list[str] = []
    ports_by_node_direction_and_flow: dict[tuple[str, str, str], list[tuple[str, set[str]]]] = {}
    seen_names = Counter(node.get("name") for node in existing_nodes or [])
    process_instance_counts = Counter(_tidas_uuid(node.get("process_uuid") or node["id"]) for node in existing_nodes or [])
    for index, xnode in enumerate(xflow_nodes):
        data = xnode.get("data") if isinstance(xnode.get("data"), dict) else {}
        node_id = _safe_str(xnode.get("id")) or f"node_tidas_xflow_{index}"
        source_process_uuid = _safe_str(data.get("id") or xnode.get("process_uuid"))
        source = resolved_process_json_by_uuid.get(source_process_uuid)
        if source is None:
            unresolved.append({
                "model_uuid": model_record.get("model_uuid"),
                "type": "missing_process_reference",
                "process_uuid": source_process_uuid,
                "node_id": node_id,
                "reason": "xflow node process not found",
            })
            continue

        process_key = _tidas_uuid(source_process_uuid)
        process_instance_counts[process_key] += 1
        instance_count = process_instance_counts[process_key]
        process_uuid = source_process_uuid
        if instance_count > 1:
            process_uuid = str(uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"nebula:tidas-model:{_safe_str(model_record.get('model_uuid'))}:node:{node_id}:process:{source_process_uuid}",
            ))
            instance_source = copy.deepcopy(source)
            instance_source["process_uuid"] = process_uuid
            instance_source["source_process_uuid"] = source_process_uuid
            resolved_process_json_by_uuid[process_uuid] = instance_source
            source = instance_source
            if db.get(ReferenceProcess, process_uuid) is None:
                source_row = db.get(ReferenceProcess, source_process_uuid)
                if source_row is not None:
                    import_report = copy.deepcopy(source_row.import_report_json or {})
                    import_report["process_uuid"] = process_uuid
                    import_report["source_process_uuid"] = source_process_uuid
                    db.add(ReferenceProcess(
                        process_uuid=process_uuid,
                        process_name=f"{source_row.process_name}({instance_count})",
                        process_name_zh=(f"{source_row.process_name_zh}({instance_count})" if source_row.process_name_zh else None),
                        process_name_en=(f"{source_row.process_name_en}({instance_count})" if source_row.process_name_en else None),
                        process_type=source_row.process_type,
                        reference_flow_uuid=source_row.reference_flow_uuid,
                        reference_flow_internal_id=source_row.reference_flow_internal_id,
                        process_json=instance_source,
                        source_file=source_row.source_file,
                        source_process_uuid=source_process_uuid,
                        import_mode=source_row.import_mode,
                        import_report_json=import_report,
                    ))

        source_exchanges = copy.deepcopy(
            [exchange for exchange in list(source.get("exchanges") or []) if isinstance(exchange, dict)]
        )
        for exchange in source_exchanges:
            meta = flow_meta.get(_safe_str(exchange.get("flow_uuid")))
            if meta is None:
                continue
            if not _safe_str(exchange.get("flow_type")):
                exchange["flow_type"] = meta[3]
            if not _safe_str(exchange.get("unit_group")):
                exchange["unit_group"] = meta[2]
            if not _safe_str(exchange.get("unit")):
                exchange["unit"] = meta[1]
        graph_exchanges, materialized_reference_flow_uuid, product_warnings = _materialize_process_exchanges_for_graph(
            process_uuid=process_uuid,
            process_json=source,
            exchanges=source_exchanges,
            allocation_policy=allocation_policy,
        )
        materialization_warnings.extend(f"{process_uuid}: {warning}" for warning in product_warnings)

        inputs: list[dict] = []
        outputs: list[dict] = []
        seen_port_ids: set[str] = set()
        reference_flow_uuid = materialized_reference_flow_uuid or ""
        reference_port = None
        for exchange in graph_exchanges:
            if not isinstance(exchange, dict):
                continue
            flow_uuid = _safe_str(exchange.get("flow_uuid"))
            meta = flow_meta.get(flow_uuid)
            if not flow_uuid or meta is None:
                continue
            direction = "output" if _safe_str(exchange.get("direction")).lower() == "output" else "input"
            prefix = "OUTPUT" if direction == "output" else "INPUT"
            base_port_id = f"{prefix}:{flow_uuid}"
            port_id = base_port_id
            if port_id in seen_port_ids:
                internal_id = _safe_str(exchange.get("exchange_internal_id")) or str(len(seen_port_ids) + 1)
                port_id = f"{base_port_id}:{internal_id}"
            seen_port_ids.add(port_id)
            is_product = bool(exchange.get("isProduct"))
            port_name = _safe_str(exchange.get("flow_name"))
            if not port_name or port_name == flow_uuid:
                port_name = meta[0]
            port_unit = _safe_str(exchange.get("unit")) or meta[1]
            port_unit_group = _safe_str(exchange.get("unit_group")) or meta[2]
            port_flow_type = _safe_str(exchange.get("flow_type")) or meta[3]
            port = {
                "id": port_id,
                "flowUuid": flow_uuid,
                "flowSourceNamespace": exchange.get("flow_source_namespace"),
                "flowVersion": exchange.get("flow_version"),
                "flowPropertyUuid": exchange.get("flow_property_uuid"),
                "flowPropertyVersion": exchange.get("flow_property_version"),
                "unitGroupUuid": exchange.get("unit_group_uuid"),
                "unitGroupVersion": exchange.get("unit_group_version"),
                "name": port_name,
                "unit": port_unit,
                "unitGroup": port_unit_group,
                "amount": float(exchange.get("amount") or 0.0),
                "type": flow_semantic_to_exchange_type(port_flow_type),
                "direction": direction,
                "showOnNode": not is_elementary_flow_semantic(port_flow_type),
                "internalExposed": not is_elementary_flow_semantic(port_flow_type),
                "isProduct": is_product,
                "allocationFactor": exchange.get("allocationFactor"),
                "allocationBasis": exchange.get("allocationBasis"),
            }
            if is_waste_flow_semantic(port_flow_type):
                port["metadata"] = {"flow_subtype": "waste_flow"}
            if port["type"] == "biosphere" and (ids := elementary_source_ids(exchange)):
                port["metadata"] = ids
            if exchange.get("amount_missing") is True:
                port.setdefault("metadata", {})["amount_missing"] = True
            if exchange.get("is_reference_flow"):
                reference_port = port
            (outputs if direction == "output" else inputs).append(port)
            identities = {
                str(value) for key in ("exchange_internal_id", "source_exchange_id")
                if (value := exchange.get(key)) not in (None, "")
            }
            ports_by_node_direction_and_flow.setdefault((node_id, direction, flow_uuid), []).append((port_id, identities))

        label = data.get("label") if isinstance(data.get("label"), dict) else {}
        preferred = ("en", "zh") if _safe_str(display_lang).lower() == "en" else ("zh", "en")
        name = (
            _pick_localized_text(label.get("baseName"), preferred_langs=preferred)
            or _safe_str(source.get("process_name_en") if preferred[0] == "en" else source.get("process_name_zh"))
            or _safe_str(source.get("process_name"))
            or process_uuid
        )
        name_count = seen_names.get(name, 0) + 1
        seen_names[name] = name_count
        if name_count > 1:
            name = f"{name}({name_count})"
        node = {
            "id": node_id,
            "node_kind": "unit_process",
            "mode": "normalized",
            "process_uuid": process_uuid,
            "name": name,
            "location": _safe_str(source.get("location")) or "GLO",
            "reference_product": _safe_str((reference_port or {}).get("name")),
            "reference_product_flow_uuid": reference_flow_uuid or None,
            "reference_product_direction": reference_port["direction"] if reference_port else None,
            "inputs": inputs,
            "outputs": outputs,
            "emissions": [],
        }
        nodes.append(node)
        node_ids.add(node_id)
        position = xnode.get("position") if isinstance(xnode.get("position"), dict) else {}
        if not position and (xnode.get("x") is not None or xnode.get("y") is not None):
            position = {"x": xnode.get("x"), "y": xnode.get("y")}
        if position:
            positions[node_id] = {
                "x": _numeric_value(position.get("x")),
                "y": _numeric_value(position.get("y")),
            }

    _apply_tidas_node_positions(nodes=nodes, xflow_edges=xflow_edges, positions=positions)

    output_ports_by_node = {
        str(node.get("id")): {str(port.get("id")): port for port in list(node.get("outputs") or [])}
        for node in nodes
    }
    input_ports_by_node = {
        str(node.get("id")): {str(port.get("id")): port for port in list(node.get("inputs") or [])}
        for node in nodes
    }

    def standard_port_id(node_id: str, direction: str, flow_uuid: str, exchange_id: str) -> str:
        candidates = ports_by_node_direction_and_flow.get((node_id, direction, flow_uuid), [])
        matches = [port_id for port_id, identities in candidates if not exchange_id or exchange_id in identities]
        return matches[0] if len(matches) == 1 else ""

    # Canvas IDs are local to the editor. Match them to scientific exchanges
    # by node, direction, flow and internal ID, including numeric ID zero.
    canvas_ports = {}
    for raw_node in xflow_nodes:
        node_id = _safe_str(raw_node.get("id"))
        for direction, port_id, data in canvas_port_items(raw_node):
            canvas_ports[node_id, direction, port_id] = standard_port_id(
                node_id, direction, _safe_str(data["flowId"]), _safe_str(data.get("exchangeInternalId")),
            )

    scientific_links = _xflow_scientific_connections(model_record)
    edges: list[dict] = []
    treatment_outputs: set[tuple[str, str]] = set()

    def iter_connections():
        yield from xflow_edges
        # Only after resolving canvas port IDs can we tell which inputs are occupied.
        yield from _missing_scientific_edges(scientific_links, edges, standard_port_id)

    for index, xedge in enumerate(iter_connections(), start=1):
        source = xedge.get("source") if isinstance(xedge.get("source"), dict) else {}
        target = xedge.get("target") if isinstance(xedge.get("target"), dict) else {}
        from_node = _safe_str(source.get("cell"))
        to_node = _safe_str(target.get("cell"))
        if from_node not in node_ids or to_node not in node_ids:
            unresolved.append({
                "model_uuid": model_record.get("model_uuid"), "type": "invalid_process_connection",
                "edge_id": _safe_str(xedge.get("id")) or f"edge_tidas_xflow_{index}",
                "reason": "connection refers to an unavailable process node",
            })
            continue
        source_port = _safe_str(source.get("port"))
        target_port = _safe_str(target.get("port"))
        standard_connection = xedge.get("standard_connection") if isinstance(xedge.get("standard_connection"), dict) else None
        data = xedge.get("data") if isinstance(xedge.get("data"), dict) else {}
        connection = data.get("connection") if isinstance(data.get("connection"), dict) else {}
        output_exchange = connection.get("outputExchange") if isinstance(connection.get("outputExchange"), dict) else {}
        connection_flow_uuid = _safe_str(output_exchange.get("@flowUUID") or output_exchange.get("flowUUID"))
        if standard_connection is not None:
            source_flow_uuid = _safe_str(standard_connection.get("source_flow_uuid"))
            target_flow_uuid = _safe_str(standard_connection.get("target_flow_uuid"))
            if source_flow_uuid and source_flow_uuid == target_flow_uuid:
                source_port = standard_port_id(
                    from_node, "output", source_flow_uuid, _safe_str(standard_connection.get("source_exchange_id")),
                )
                target_port = standard_port_id(
                    to_node, "input", target_flow_uuid, _safe_str(standard_connection.get("target_exchange_id")),
                )
        else:
            downstream = output_exchange.get("downstreamProcess")
            incoming_flow = _tidas_identifier(downstream, "@flowUUID", "flowUUID") if isinstance(downstream, dict) else ""
            incoming_flow = incoming_flow or connection_flow_uuid
            link = scientific_links.get((from_node, to_node, connection_flow_uuid, incoming_flow), {})
            source_id = _safe_str(link.get("source_exchange_id"))
            target_id = _safe_str(link.get("target_exchange_id"))
            source_port = (canvas_ports.get((from_node, "output", source_port), source_port) if source_port
                           else standard_port_id(from_node, "output", connection_flow_uuid, source_id))
            target_port = (canvas_ports.get((to_node, "input", target_port), target_port) if target_port
                           else standard_port_id(to_node, "input", incoming_flow, target_id))
        source_port_data = output_ports_by_node.get(from_node, {}).get(source_port)
        target_port_data = input_ports_by_node.get(to_node, {}).get(target_port)
        if source_port_data is None or target_port_data is None:
            unresolved.append({
                "model_uuid": model_record.get("model_uuid"),
                "type": "invalid_process_connection",
                "edge_id": _safe_str(xedge.get("id")) or f"edge_tidas_xflow_{index}",
                "reason": "connection does not resolve to a unique source output and target input",
            })
            continue
        flow_uuid = source_port_data["flowUuid"]
        meta = flow_meta.get(flow_uuid)
        if not flow_uuid or meta is None:
            continue
        if standard_connection is not None or connection.get("exchangeAmount") is None:
            amount = target_port_data["amount"]
        else:
            amount = _numeric_value(connection.get("exchangeAmount"), default=1.0)
            if amount <= 0:
                amount = 1.0
        # A treatment input describes the process batch, not the waste
        # generated upstream. Keep both quantities when reconstructing a link.
        treatment = (is_waste_flow_semantic(meta[3]) and target_port_data.get("isProduct")
                     and not source_port_data.get("isProduct"))
        if treatment:
            # A treatment consumes the entire port's waste quantity. A second
            # treatment must use a separate exchange, even for the same flow.
            route = from_node, source_port
            if route in treatment_outputs:
                unresolved.append({
                    "model_uuid": model_record.get("model_uuid"), "type": "invalid_process_connection",
                    "edge_id": _safe_str(xedge.get("id")) or f"edge_tidas_xflow_{index}",
                    "reason": "one waste output cannot supply multiple treatment routes",
                })
                return None, unresolved
            treatment_outputs.add(route)
            amount = target_port_data["amount"]
        edges.append({
            "id": _safe_str(xedge.get("id")) or f"edge_tidas_xflow_{index}",
            "fromNode": from_node,
            "toNode": to_node,
            "sourceHandle": f"out:{source_port}",
            "targetHandle": f"in:{target_port}",
            "sourcePortId": source_port,
            "targetPortId": target_port,
            "flowUuid": flow_uuid,
            "flowName": meta[0],
            "quantityMode": "dual",
            "amount": amount,
            "providerAmount": source_port_data["amount"] if treatment else amount,
            "consumerAmount": amount,
            "unit": meta[1],
            "type": "technosphere",
        })

    if not nodes:
        return None, unresolved
    graph = {
        "functionalUnit": _safe_str(model_record.get("functional_unit")) or "1 unit",
        "nodes": nodes,
        "exchanges": edges,
        "metadata": {
            "source": "tidas_model_import",
            "tidas_model_uuid": _safe_str(model_record.get("model_uuid")),
            "node_positions": positions,
            "product_allocation_warnings": materialization_warnings,
        },
    }
    try:
        apply_canvas_quantities(graph, xflow_nodes, canvas_ports)
        if existing_nodes is not None:
            # New nodes have no embedded ports yet. Adopt the editor's local IDs
            # only after binding each to a unique scientific exchange.
            aliases = {}
            for (node_id, direction, local_id), canonical in canvas_ports.items():
                key = node_id, direction, canonical
                if not canonical or key in aliases:
                    raise ValueError(f"ambiguous XFlow port {node_id}/{local_id}")
                aliases[key] = local_id
            for node in nodes:
                seen = set()
                for direction in ("input", "output"):
                    for port in node[direction + "s"]:
                        port["id"] = aliases.get((node["id"], direction, port["id"]), port["id"])
                        if port["id"] in seen:
                            raise ValueError(f"duplicate XFlow port on node {node['id']}")
                        seen.add(port["id"])
    except ValueError as exc:
        return None, [*unresolved, {
            "model_uuid": model_record.get("model_uuid"), "type": "invalid_process_connection",
            "edge_id": "XFlow", "reason": str(exc),
        }]
    repair_tidas_product_flags(graph)
    return graph, unresolved


def _parse_tidas_json_payload(*, source_name: str, raw_text: str) -> tuple[list[dict], list[str]]:
    try:
        payload = json.loads(raw_text)
    except Exception as exc:  # noqa: BLE001
        return [], [f"{source_name}: invalid JSON ({exc})"]
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)], []
    if isinstance(payload, dict):
        return [payload], []
    return [], [f"{source_name}: unsupported root type {type(payload).__name__}"]


async def _parse_tidas_uploaded_json(file: UploadFile) -> tuple[str, list[dict], list[str]]:
    source_name = str(file.filename or "upload.json")
    try:
        raw = await file.read()
    finally:
        await file.close()
    try:
        raw_text = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        return source_name, [], [f"{source_name}: invalid UTF-8 ({exc})"]
    rows, errors = _parse_tidas_json_payload(source_name=source_name, raw_text=raw_text)
    return source_name, rows, errors


async def _read_uploaded_bytes(file: UploadFile) -> tuple[str, bytes]:
    source_name = str(file.filename or "upload.bin")
    try:
        raw = await file.read()
    finally:
        await file.close()
    return source_name, raw


def _restore_bundle_unit_groups(db: Session, groups: list[dict]) -> None:
    """Install verified native groups in the import transaction, preserving local scales."""
    for group in groups:
        name = group["name"]
        if db.get(UnitGroup, name) is not None:
            continue
        reference = group["reference_unit"]
        db.add(UnitGroup(name=name, reference_unit=reference, source_uuid=group["uuid"],
                         source_version=group["version"], source_file="Tiangong/tidas_reference_seed.json"))
        db.flush()
        for unit in group["units"]:
            db.add(UnitDefinition(unit_group=name, unit_name=unit["name"],
                                  factor_to_reference=float(unit["meanValue"]),
                                  is_reference=unit["name"] == reference))
    if groups:
        db.flush()


_NEBULA_PROJECT_SCHEMA = "nebula-tidas-project.v1"
_NEBULA_EXTENSION_SCHEMA = "nebula-tidas-project-extension.v1"
_NEBULA_REQUIRED_DOCUMENTS = {
    "manifest", "project", "model", "model-version", "graph", "profile",
    "product-definition", "background-associations", "catalog/references",
    "catalog/requirements", "id-map-hints",
}
_TIDAS_DATASET_PATH = re.compile(
    r"(unitgroups|flowproperties|flows|processes|lifecyclemodels|contacts|sources)/"
    r"([a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12})_"
    r"([0-9]{2}\.[0-9]{2}\.[0-9]{3})\.json"
)


def _native_dataset_archive_manifest(names: list[str]) -> dict | None:
    entries = []
    for name in names:
        match = _TIDAS_DATASET_PATH.fullmatch(name)
        if match is None:
            return None
        table, dataset_id, version = match.groups()
        entries.append({"table": table, "id": dataset_id, "version": version, "file_path": name})
    if not entries or len(set(names)) != len(names):
        return None
    return {"format": "tiangong-tidas-package", "version": 2, "entries": entries}


def _read_nebula_project_extension(zf: zipfile.ZipFile, root: str, manifest: dict) -> dict:
    prefix = root + "/" if root else ""
    manifest_path = "nebula/manifest.json"
    extensions = _as_list(manifest.get("extensions"))
    if not any(isinstance(item, dict) and item.get("schema") == _NEBULA_PROJECT_SCHEMA
               and item.get("path") == manifest_path for item in extensions):
        raise ValueError("Nebula project extension declaration is missing or invalid")

    files = [info for info in zf.infolist() if not info.is_dir()]
    names = {info.filename for info in files}
    if len(files) != len(names) or len(files) > 4000:
        raise ValueError("Nebula project archive has duplicate or too many entries")
    if any(info.file_size > 64 * 1024 * 1024 for info in files) or sum(
        info.file_size for info in files
    ) > 256 * 1024 * 1024:
        raise ValueError("Nebula project archive exceeds the uncompressed size limit")
    checksums_path = prefix + "checksums.sha256"
    required = {prefix + f"nebula/{document}.json" for document in _NEBULA_REQUIRED_DOCUMENTS}
    for path in sorted(required | {checksums_path}):
        if path not in names:
            raise ValueError(f"Nebula project archive is missing {path}")

    expected = names - {checksums_path}
    checked: set[str] = set()
    with zf.open(checksums_path) as checksums:
        for raw_line in checksums:
            line = raw_line.decode("utf-8").strip()
            if not line:
                continue
            digest, _, relative = line.partition("  ")
            path = prefix + relative
            if path not in expected or path in checked:
                raise ValueError(f"Invalid Nebula project checksum entry: {relative}")
            sha256 = hashlib.sha256()
            with zf.open(path) as stream:
                for chunk in iter(lambda: stream.read(64 * 1024), b""):
                    sha256.update(chunk)
            if sha256.hexdigest() != digest:
                raise ValueError(f"Nebula project checksum mismatch: {relative}")
            checked.add(path)
    if checked != expected:
        raise ValueError(f"Nebula project checksum missing: {min(expected - checked)}")

    science = {"flows", "processes", "lifecyclemodels", "unitgroups", "flowproperties", "sources", "contacts"}
    declared = set()
    for entry in _as_list(manifest.get("entries")):
        if not isinstance(entry, dict):
            raise ValueError("Invalid Nebula project dataset entry")
        relative = _safe_str(entry.get("file_path"))
        table, separator, _ = relative.partition("/")
        path = prefix + relative
        if not separator or table not in science or table != entry.get("table") or path in declared:
            raise ValueError(f"Invalid Nebula project dataset path: {relative}")
        if path not in names:
            raise ValueError(f"Nebula project dataset is missing: {relative}")
        declared.add(path)
    for path in sorted(names - declared):
        if path.startswith(prefix) and path[len(prefix):].partition("/")[0] in science:
            raise ValueError(f"Nebula project dataset is not declared: {path}")

    extension = {}
    for document in ("manifest", "graph", "project", "model", "product-definition", "background-associations"):
        value = json.loads(zf.read(prefix + f"nebula/{document}.json").decode("utf-8"))
        if not isinstance(value, dict):
            raise ValueError(f"Nebula project {document} must be a JSON object")
        extension[document] = value
    package = extension["manifest"].get("package")
    if not isinstance(package, dict) or package.get("schema") != _NEBULA_PROJECT_SCHEMA:
        raise ValueError("Unsupported Nebula project manifest schema")
    extension["native"] = prefix + "nebula/catalog/source-closures.json" in names
    return extension


def _parse_tidas_bundle_zip(
    *,
    source_name: str,
    raw_bytes: bytes,
    require_model_file: bool = True,
    verified_unit_groups: list[dict] | None = None,
    project_extension: dict | None = None,
) -> tuple[dict, list[tuple[str, list[dict], list[str]]], list[tuple[str, list[dict], list[str]]], list[tuple[str, list[dict], list[str]]], list[str]]:
    errors: list[str] = []
    try:
        zf = zipfile.ZipFile(io.BytesIO(raw_bytes))
    except Exception as exc:  # noqa: BLE001
        return {}, [], [], [], [f"{source_name}: invalid zip ({exc})"]
    with zf:
        names = [name for name in zf.namelist() if not name.endswith("/")]
        manifest_name = next((name for name in names if name.lower() == "manifest.json"), None)
        if manifest_name is None:
            manifest_name = next(
                (name for name in names if name.lower().endswith("/manifest.json")
                 and not ("/" + name.lower()).endswith("/nebula/manifest.json")),
                None,
            )
        if manifest_name:
            try:
                manifest = json.loads(zf.read(manifest_name).decode("utf-8-sig"))
            except Exception as exc:  # noqa: BLE001
                return {}, [], [], [], [f"{source_name}: invalid manifest.json ({exc})"]
            bundle_root = manifest_name[: -len("manifest.json")].rstrip("/\\")
        else:
            manifest = _native_dataset_archive_manifest(names)
            bundle_root = ""
            if manifest is None:
                return {}, [], [], [], [f"{source_name}: missing manifest.json"]
        if not isinstance(manifest, dict):
            return {}, [], [], [], [f"{source_name}: manifest.json must contain an object"]
        bundle_version = _safe_str(manifest.get("bundle_schema_version"))
        manifest_format = _safe_str(manifest.get("format"))
        manifest_version = _safe_str(manifest.get("version"))
        is_legacy_bundle = bundle_version == "tidas-lca-bundle-v1"
        is_package_v2 = manifest_format == "tiangong-tidas-package" and manifest_version == "2"
        extension_path = f"{bundle_root}/nebula/manifest.json" if bundle_root else "nebula/manifest.json"
        has_project_extension = extension_path in names or manifest.get("schema_version") == _NEBULA_EXTENSION_SCHEMA or any(
            isinstance(item, dict) and item.get("schema") == _NEBULA_PROJECT_SCHEMA
            for item in _as_list(manifest.get("extensions"))
        )
        extension = None
        if has_project_extension:
            if project_extension is not None:
                project_extension["detected"] = True
            try:
                if not is_package_v2:
                    raise ValueError("Nebula project requires a TIDAS v2 archive")
                extension = _read_nebula_project_extension(zf, bundle_root, manifest)
            except (ValueError, OSError, RuntimeError, zipfile.BadZipFile) as exc:
                return manifest, [], [], [], [f"{source_name}: {exc}"]
        if not is_legacy_bundle and not is_package_v2:
            errors.append(f"{source_name}: unsupported bundle manifest (bundle_schema_version={bundle_version or '<empty>'}, format={manifest_format or '<empty>'}, version={manifest_version or '<empty>'})")
        model_file = _safe_str(manifest.get("model_file"))
        model_files = [model_file] if model_file else []
        process_dir = _safe_str(manifest.get("process_dir") or "process").strip("/\\")
        flow_dir = _safe_str(manifest.get("flow_dir") or "flow").strip("/\\")
        if is_package_v2:
            process_dir = "processes"
            flow_dir = "flows"
            if require_model_file:
                entry_model_files = [
                    _safe_str(row.get("file_path"))
                    for row in _as_list(manifest.get("entries"))
                    if isinstance(row, dict) and _safe_str(row.get("table")) == "lifecyclemodels" and _safe_str(row.get("file_path"))
                ]
                if entry_model_files:
                    model_files = entry_model_files
        if require_model_file and not model_files:
            errors.append(f"{source_name}: manifest missing model_file")

        def _resolve_bundle_path(path_value: str) -> str:
            norm = _safe_str(path_value).strip("/\\")
            if not norm:
                return ""
            if bundle_root and not norm.lower().startswith((bundle_root + "/").lower()):
                return f"{bundle_root}/{norm}"
            return norm

        def _collect_json_entries(prefix: str) -> list[str]:
            norm_prefix = _resolve_bundle_path(prefix)
            if not norm_prefix:
                return []
            return sorted([name for name in names if name.lower().startswith((norm_prefix + "/").lower()) and name.lower().endswith(".json")])

        def _read_rows(entry_name: str) -> tuple[str, list[dict], list[str]]:
            try:
                raw_text = zf.read(entry_name).decode("utf-8-sig")
            except Exception as exc:  # noqa: BLE001
                return entry_name, [], [f"{entry_name}: unable to read zip entry ({exc})"]
            rows, parse_errors = _parse_tidas_json_payload(source_name=entry_name, raw_text=raw_text)
            return entry_name, rows, parse_errors

        if is_package_v2 and verified_unit_groups is not None:
            # Only restore native definitions that match the local trusted seed.
            # A ZIP must never supply arbitrary global conversion factors.
            # The manifest version denotes the export, the dataset holds the seed revision.
            known = {g["uuid"]: g for g in load_tidas_reference_seed().get("unit_groups", [])}
            for entry in _as_list(manifest.get("entries")):
                if not isinstance(entry, dict) or entry.get("table") != "unitgroups":
                    continue
                group = known.get(_safe_str(entry.get("id")))
                path = _resolve_bundle_path(entry.get("file_path"))
                if not group or path not in names:
                    continue
                _, rows, issues = _read_rows(path)
                errors.extend(issues)
                if rows == [build_tidas_unit_group_dataset(group)]:
                    verified_unit_groups.append(group)

        model_items: list[tuple[str, list[dict], list[str]]] = []
        for raw_model_file in model_files:
            resolved = _resolve_bundle_path(raw_model_file)
            if resolved not in names:
                if require_model_file:
                    errors.append(f"{source_name}: manifest model_file not found in zip: {raw_model_file}")
            else:
                model_items.append(_read_rows(resolved))
        process_items = [_read_rows(name) for name in _collect_json_entries(process_dir)]
        flow_items = [_read_rows(name) for name in _collect_json_entries(flow_dir)]
        if extension is not None and require_model_file:
            if len(model_items) != 1 or len(model_items[0][1]) != 1:
                return manifest, [], [], [], [f"{source_name}: Nebula project must contain one lifecycle model"]
            if extension["native"]:
                row = model_items[0][1][0]
                dataset = row.get("lifeCycleModelDataSet")
                embedded = dataset.get("nebula:model") if isinstance(dataset, dict) else None
                if not isinstance(embedded, dict) or embedded.get("graph") != extension["graph"]:
                    return manifest, [], [], [], [f"{source_name}: TIDAS lifecycle graph differs from frozen Nebula graph"]
            if project_extension is not None:
                project_extension.update(extension)
        if not process_items and _resolve_bundle_path("processes/processDataSet.json") not in names:
            errors.append(f"{source_name}: no process json found under {process_dir}/")
        if not flow_items and _resolve_bundle_path("flows/flowDataSet.json") not in names:
            errors.append(f"{source_name}: no flow json found under {flow_dir}/")
        if require_model_file and not model_items:
            errors.append(f"{source_name}: no model json found")
        return manifest, flow_items, process_items, model_items, errors


def _build_tidas_base_report(*, import_type: str, payload: object, source_path: str = "") -> dict:
    upsert_mode_value = _safe_str(getattr(payload, "upsert_mode", None)) or "update"
    return {
        "job_id": str(uuid.uuid4()),
        "import_type": import_type,
        "source_path": source_path,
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


def _top_missing_flow_uuids(filtered: list[FilteredExchangeEvidence], top_n: int = 10) -> list[str]:
    counts = Counter(item.flow_uuid for item in filtered if item.flow_uuid)
    return [flow_uuid for flow_uuid, _count in counts.most_common(top_n)]


def _finalize_tidas_report(report: dict) -> dict:
    imported_count = int(report.get("imported_process_count") or 0)
    if imported_count <= 0:
        imported_count = int(report.get("inserted") or 0) + int(report.get("updated") or 0)
    filtered_count = int(report.get("filtered_exchange_count") or 0)
    unresolved_items = list(report.get("unresolved_items") or [])
    report["imported_count"] = imported_count
    report["filtered_count"] = filtered_count
    report["warning_count"] = len(list(report.get("warnings") or []))
    report["failed_count"] = int(report.get("failed") or 0)
    report["unresolved_count"] = int(report.get("unresolved_count") or len(unresolved_items))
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
        "warning_count": report["warning_count"],
        "failed_count": report["failed_count"],
        "unresolved_count": report["unresolved_count"],
        "created_projects": list(report.get("created_projects") or []),
    }
    return report


def _persist_tidas_import_report(
    db: Session,
    report_payload: dict,
    *,
    commit: bool = True,
) -> TidasImportReportResponse:
    report_payload = _finalize_tidas_report(report_payload)
    report_model = TidasImportReportResponse.model_validate(report_payload)
    report_json = report_model.model_dump(mode="json")
    row = db.get(DebugDiagnostic, report_model.job_id)
    if row is None:
        db.add(
            DebugDiagnostic(
                id=report_model.job_id,
                diagnostic_type=TIDAS_IMPORT_DIAGNOSTIC_TYPE,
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
        )
    else:
        row.diagnostic_type = TIDAS_IMPORT_DIAGNOSTIC_TYPE
        row.result_json = report_json
    if commit:
        db.commit()
    return report_model


def _refresh_flow_runtime_caches_for_current_request() -> None:
    invalidate_management_caches(flows=True, stats=True, reference_processes=True)


def _invalidate_management_caches(**kwargs: Any) -> None:
    invalidate_management_caches(**kwargs)


def _upsert_flow_record(
    db: Session,
    flow_record: dict,
    report: dict,
    *,
    dry_run: bool,
    upsert_mode: str,
    source_namespace: str,
    source_version: str,
) -> str | None:
    flow_uuid = str(flow_record["flow_uuid"])
    existing = db.get(FlowRecord, flow_uuid)
    incoming_source = _safe_str(flow_record.get("source"))
    snapshot, snapshot_created = create_flow_version_snapshot(
        db,
        flow_record=flow_record,
        source_namespace=source_namespace,
        source_version=source_version,
        metadata={"source_payload": flow_record.get("source_payload")},
    )
    if snapshot_created and not dry_run:
        # SessionLocal disables autoflush.  Flush each new immutable version so
        # later process imports in the same transaction can resolve it exactly.
        db.flush()
    if existing is not None and _is_protected_builtin_flow(existing) and incoming_source != _safe_str(existing.source):
        report["skipped"] += 1
        report["warnings"].append(
            f"{flow_uuid}@{source_version}: immutable version stored; protected built-in catalog row was not overwritten"
        )
        return flow_uuid
    if existing is not None and upsert_mode == "skip" and not snapshot_created:
        report["skipped"] += 1
        return flow_uuid
    if existing is None:
        report["inserted"] += 1
        if not dry_run:
            db.add(FlowRecord(
                flow_uuid=flow_uuid,
                flow_name=str(flow_record.get("flow_name") or flow_uuid),
                flow_name_en=_safe_str(flow_record.get("flow_name_en")) or None,
                flow_type=str(flow_record.get("flow_type") or "Product flow"),
                default_unit=str(flow_record.get("default_unit") or "kg"),
                unit_group=str(flow_record.get("unit_group") or "Units of mass"),
                compartment=_safe_str(flow_record.get("compartment")) or None,
                subcompartment=_safe_str(flow_record.get("subcompartment")) or None,
                source_updated_at=_safe_str(flow_record.get("source_updated_at")) or None,
                source=incoming_source or TIDAS_FLOW_IMPORT_SOURCE,
                is_custom=False,
                tidas_compatible=bool(flow_record.get("tidas_compatible")),
                tidas_unit_group=_safe_str(flow_record.get("tidas_unit_group")) or None,
                tidas_flow_property_uuid=_safe_str(flow_record.get("tidas_flow_property_uuid")) or None,
                tidas_reference_source=_safe_str(flow_record.get("tidas_reference_source")) or None,
                source_namespace=source_namespace,
                source_version=source_version,
                version_label=snapshot.version_label,
            ))
            # Make the compatibility row visible to subsequent imports in the
            # same caller-managed transaction.  Without this flush, importing
            # another version of the same UUID can enqueue a duplicate row.
            db.flush()
        return flow_uuid
    report["updated"] += 1
    if not dry_run:
        if source_namespace == TG_LEGACY_NAMESPACE and existing.source_namespace in (None, TG_LEGACY_NAMESPACE):
            # The bundled package is authoritative for the TG 1.0 baseline.
            # This also repairs compatibility rows created by the retired
            # catalog-to-snapshot migration, without touching remote versions.
            existing.flow_name = str(flow_record.get("flow_name") or existing.flow_name)
            existing.flow_name_en = _safe_str(flow_record.get("flow_name_en")) or None
            existing.flow_type = str(flow_record.get("flow_type") or existing.flow_type)
            existing.compartment = flow_record.get("compartment") or existing.compartment
            existing.subcompartment = flow_record.get("subcompartment") or existing.subcompartment
            existing.default_unit = str(flow_record.get("default_unit") or existing.default_unit)
            existing.unit_group = str(flow_record.get("unit_group") or existing.unit_group)
            existing.tidas_flow_property_uuid = _safe_str(flow_record.get("tidas_flow_property_uuid")) or None
            existing.source_namespace = source_namespace
            existing.source_version = source_version
            existing.version_label = snapshot.version_label
        else:
            report["warnings"].append(
                f"{flow_uuid}@{source_version}: stored as an immutable Flow version; compatibility catalog was not overwritten"
            )
    return flow_uuid


def import_tidas_flow_rows(
    db: Session,
    rows: list[dict],
    *,
    source_path: str,
    dry_run: bool = False,
    upsert_mode: str = "update",
    strict_mode: bool = False,
    source_label: str = TIDAS_FLOW_IMPORT_SOURCE,
    persist_report: bool = True,
    with_transaction: bool = False,
    source_namespace: str = TG_LEGACY_NAMESPACE,
    require_source_version: bool = False,
) -> TidasImportReportResponse:
    """Import flow rows from TIDAS/ILCD format.

    Args:
        db: Database session.
        rows: List of flow record dicts.
        source_path: Source identifier for reporting.
        dry_run: If True, rollback all changes.
        upsert_mode: "update" or "skip" for existing records.
        strict_mode: If True, rollback on any failure.
        source_label: Source label for imported flows.
        persist_report: If True, persist diagnostic report to DB.
        with_transaction: If True, caller manages transaction (no internal commit/rollback).
                         Caller must commit or rollback after calling.

    Returns:
        TidasImportReportResponse with import statistics.
    """
    payload = type("Payload", (), {"dry_run": dry_run, "upsert_mode": upsert_mode, "strict_mode": strict_mode})()
    report = _build_tidas_base_report(import_type="flows", payload=payload, source_path=source_path)
    report["total_files"] = 1
    for row in rows:
        report["total_records"] += 1
        flow_record, err = _extract_tidas_flow_record(row)
        if err or flow_record is None:
            report["failed"] += 1
            report["errors"].append(f"{source_path}: {err}")
            continue
        _label_imported_elementary_flow_source(flow_record, source_label)
        incoming_version = _safe_str(flow_record.get("source_version"))
        if require_source_version and not incoming_version:
            report["failed"] += 1
            report["errors"].append(f"{source_path}: {flow_record['flow_uuid']} missing exact TIDAS Flow version")
            continue
        resolved_namespace, resolved_version = normalized_flow_identity(
            source_namespace=source_namespace,
            source_version=(
                TG_LEGACY_VERSION
                if source_namespace == TG_LEGACY_NAMESPACE
                else incoming_version
            ),
        )
        if not resolved_version:
            report["failed"] += 1
            report["errors"].append(f"{source_path}: {flow_record['flow_uuid']} missing Flow source version")
            continue
        _upsert_flow_record(
            db,
            flow_record,
            report,
            dry_run=dry_run,
            upsert_mode=upsert_mode,
            source_namespace=resolved_namespace,
            source_version=resolved_version,
        )
    if with_transaction:
        return (
            _persist_tidas_import_report(db, report, commit=False)
            if persist_report
            else TidasImportReportResponse.model_validate(_finalize_tidas_report(report))
        )
    if strict_mode and report["failed"] > 0:
        db.rollback()
    elif dry_run:
        db.rollback()
    else:
        db.commit()
        invalidate_management_caches(flows=True, stats=True, reference_processes=True)
    return _persist_tidas_import_report(db, report) if persist_report else TidasImportReportResponse.model_validate(_finalize_tidas_report(report))


def import_tidas_process_rows(
    db: Session,
    rows: list[dict],
    *,
    source_path: str,
    dry_run: bool = False,
    upsert_mode: str = "update",
    strict_mode: bool = False,
    valid_flow_uuids: set[str] | None = None,
    persist_report: bool = True,
    with_transaction: bool = False,
    flow_source_namespace: str = TG_LEGACY_NAMESPACE,
    require_flow_versions: bool = False,
) -> TidasImportReportResponse:
    """Import process rows from TIDAS/ILCD format.

    Args:
        db: Database session.
        rows: List of process record dicts.
        source_path: Source identifier for reporting.
        dry_run: If True, rollback all changes.
        upsert_mode: "update" or "skip" for existing records.
        strict_mode: If True, rollback on any failure.
        valid_flow_uuids: Pre-computed set of valid flow UUIDs for exchange filtering.
        persist_report: If True, persist diagnostic report to DB.
        with_transaction: If True, caller manages transaction (no internal commit/rollback).

    Returns:
        TidasImportReportResponse with import statistics.
    """
    payload = type("Payload", (), {"dry_run": dry_run, "upsert_mode": upsert_mode, "strict_mode": strict_mode})()
    report = _build_tidas_base_report(import_type="processes", payload=payload, source_path=source_path)
    report["total_files"] = 1
    valid_flow_uuids = set(valid_flow_uuids or _flow_uuid_set_cached(db))
    for row in rows:
        report["total_records"] += 1
        process_record, err = _extract_tidas_process_record(row)
        if err or process_record is None:
            report["failed"] += 1
            report["errors"].append(f"{source_path}: {err}")
            continue
        process_uuid = str(process_record["process_uuid"])
        existing = db.get(ReferenceProcess, process_uuid)
        if existing is not None and upsert_mode == "skip":
            report["skipped"] += 1
            continue
        kept_exchanges, filtered = _filter_exchanges_with_evidence(
            process_uuid=process_uuid,
            exchanges=list(process_record.get("exchanges") or []),
            valid_flow_uuids=valid_flow_uuids,
        )
        missing_versions: list[str] = []
        for exchange in kept_exchanges:
            exchange["flow_source_namespace"] = (
                flow_source_namespace
                if flow_source_namespace == TG_LEGACY_NAMESPACE
                else (_safe_str(exchange.get("flow_source_namespace")) or flow_source_namespace)
            )
            if flow_source_namespace == TG_LEGACY_NAMESPACE:
                exchange["flow_version"] = TG_LEGACY_VERSION
            if require_flow_versions and not _safe_str(exchange.get("flow_version")):
                missing_versions.append(_safe_str(exchange.get("flow_uuid")))
        if missing_versions:
            report["failed"] += 1
            report["errors"].append(
                f"{source_path}: {process_uuid} has exchanges without exact TIDAS Flow versions: "
                + ", ".join(sorted(set(missing_versions))[:10])
            )
            continue
        _hydrate_exchange_flow_semantics(db, kept_exchanges)
        reference_flow_uuid, product_warnings = _reference_flow_uuid_from_quantitative_reference(process_record, kept_exchanges)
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
            "source": "tidas_ref_process_import",
        }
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
            report["inserted"] += 1
            report["imported_process_count"] += 1
            if not dry_run:
                db.add(
                    ReferenceProcess(
                        process_uuid=process_uuid,
                        process_name=str(process_record.get("process_name") or process_uuid),
                        process_name_zh=_safe_str(process_record.get("process_name_zh")) or None,
                        process_name_en=_safe_str(process_record.get("process_name_en")) or None,
                        process_type="unit_process",
                        reference_flow_uuid=reference_flow_uuid,
                        reference_flow_internal_id=_safe_str(process_record.get("reference_flow_internal_id")) or None,
                        process_json=normalized_json,
                        source_file=source_path,
                        source_process_uuid=None,
                        import_mode="locked",
                        import_report_json=process_report.model_dump(mode="json"),
                    )
                )
            continue
        report["updated"] += 1
        report["imported_process_count"] += 1
        if not dry_run:
            existing.process_name = str(process_record.get("process_name") or existing.process_name)
            existing.process_name_zh = _safe_str(process_record.get("process_name_zh")) or None
            existing.process_name_en = _safe_str(process_record.get("process_name_en")) or None
            existing.process_type = "unit_process"
            existing.reference_flow_uuid = reference_flow_uuid
            existing.reference_flow_internal_id = _safe_str(process_record.get("reference_flow_internal_id")) or None
            existing.process_json = normalized_json
            existing.source_file = source_path
            existing.source_process_uuid = None
            existing.import_mode = "locked"
            existing.import_report_json = process_report.model_dump(mode="json")
    filtered_models = [FilteredExchangeEvidence.model_validate(item) for item in report["filtered_exchanges"]]
    report["top_missing_flow_uuids"] = _top_missing_flow_uuids(filtered_models, top_n=10)
    if with_transaction:
        return (
            _persist_tidas_import_report(db, report, commit=False)
            if persist_report
            else TidasImportReportResponse.model_validate(_finalize_tidas_report(report))
        )
    if strict_mode and report["failed"] > 0:
        db.rollback()
    elif dry_run:
        db.rollback()
    else:
        db.commit()
        invalidate_management_caches(stats=True, reference_processes=True)
    return _persist_tidas_import_report(db, report) if persist_report else TidasImportReportResponse.model_validate(_finalize_tidas_report(report))


def import_tidas_model_rows(
    db: Session,
    rows: list[dict],
    *,
    source_path: str,
    dry_run: bool = False,
    strict_mode: bool = False,
    display_lang: str = "zh",
    process_json_by_uuid: dict[str, dict] | None = None,
    project_name: str | None = None,
    persist_report: bool = True,
    with_transaction: bool = False,
    allocation_policy: str = "quantity",
) -> TidasImportReportResponse:
    """Import model rows from TIDAS/ILCD format.

    Args:
        db: Database session.
        rows: List of model record dicts.
        source_path: Source identifier for reporting.
        dry_run: If True, rollback all changes.
        strict_mode: If True, rollback on any failure.
        display_lang: Language for model names (default "zh").
        process_json_by_uuid: Pre-loaded process JSON for graph building.
        project_name: Override project name.
        persist_report: If True, persist diagnostic report to DB.
        with_transaction: If True, caller manages transaction (no internal commit/rollback).

    Returns:
        TidasImportReportResponse with import statistics.
    """
    payload = type("Payload", (), {"dry_run": dry_run, "upsert_mode": "update", "strict_mode": strict_mode})()
    report = _build_tidas_base_report(import_type="models", payload=payload, source_path=source_path)
    report["total_files"] = 1
    for row in rows:
        report["total_records"] += 1
        model_record, err = _extract_tidas_model_record(row)
        if err or model_record is None:
            report["failed"] += 1
            report["errors"].append(f"{source_path}: {err}")
            continue
        model_uuid = str(model_record["model_uuid"])
        if bool(model_record.get("topology_empty")):
            report["model_topology_empty_count"] += 1
            report["warnings"].append(f"{model_uuid}: MODEL_TOPOLOGY_EMPTY")
        for process_uuid in list(model_record.get("process_refs") or []):
            if db.get(ReferenceProcess, process_uuid) is None:
                report["unresolved_items"].append(
                    {
                        "model_uuid": model_uuid,
                        "type": "missing_process_reference",
                        "process_uuid": process_uuid,
                        "reason": "referenced process not found in reference_processes",
                    }
                )
        graph_json, graph_unresolved = _build_tidas_graph_from_model_record(
            db=db,
            model_record=model_record,
            process_json_by_uuid=process_json_by_uuid,
            display_lang=(_safe_str(display_lang) or "zh").lower(),
            allocation_policy=allocation_policy,
        )
        if graph_unresolved:
            report["unresolved_items"].extend(graph_unresolved)
        if graph_json is None:
            report["failed"] += 1
            report["errors"].append(f"{model_uuid}: HybridGraph payload is missing or cannot be derived from TIDAS model")
            continue
        repair_tidas_product_flags(graph_json)
        try:
            graph = HybridGraph.model_validate(graph_json)
        except Exception as exc:  # noqa: BLE001
            report["failed"] += 1
            report["errors"].append(f"{model_uuid}: HybridGraph validation failed ({exc})")
            continue
        report["inserted"] += 1
        if dry_run:
            continue
        model_row = Model(
            name=_safe_str(project_name) or str(model_record.get("model_name") or model_uuid),
            functional_unit=graph.functionalUnit,
            description=f"Imported from TIDAS lifecycle model JSON (source_model_uuid={model_uuid})",
            source_policy="open_mixed",
            allowed_lcia_scope="ef31_only",
            status="active",
            updated_at=datetime.utcnow(),
        )
        db.add(model_row)
        db.flush()
        version = _create_project_version_from_graph_json(db=db, project_id=model_row.id, graph_json=graph.model_dump(mode="python"))
        report["created_projects"].append({"project_id": str(model_row.id), "name": str(model_row.name), "version": version.version})
    report["unresolved_count"] = len(report["unresolved_items"])
    if with_transaction:
        return (
            _persist_tidas_import_report(db, report, commit=False)
            if persist_report
            else TidasImportReportResponse.model_validate(_finalize_tidas_report(report))
        )
    if strict_mode and report["failed"] > 0:
        db.rollback()
    elif dry_run:
        db.rollback()
    elif report["failed"] > 0:
        db.rollback()
    else:
        db.commit()
        invalidate_management_caches(projects=True, stats=True)
    return _persist_tidas_import_report(db, report) if persist_report else TidasImportReportResponse.model_validate(_finalize_tidas_report(report))
