"""Export one exact published project PTS boundary as a local operator action.

This module is deliberately read-only.  It resolves a single
``PtsExternalArtifact`` by its exact id inside one source project and emits a
small, whitelisted boundary document: publication provenance plus the
per-product technosphere inputs and elementary flows.  It never reads or
serializes the source project graph, internal process nodes, PTS resource
definitions, warnings, source process ids, or raw matrices.

The document can be produced from the command line (one UTF-8 JSON document on
stdout, nothing else)::

    python -m app.services.park_pts_export \\
        --source-id NAME --project-id ID --artifact-id ID
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from typing import Any

from sqlalchemy.orm import Session

from ..database import SessionLocal
from ..models import PtsExternalArtifact

SCHEMA_VERSION = "park-pts-boundary/v1"

PARK_PTS_ARTIFACT_NOT_FOUND = "PARK_PTS_ARTIFACT_NOT_FOUND"
PARK_PTS_ARTIFACT_INVALID = "PARK_PTS_ARTIFACT_INVALID"

_SHA256_HEX_RE = re.compile(r"^[0-9a-fA-F]{64}$")


class ParkPtsBoundaryError(ValueError):
    """Raised when a requested published PTS boundary cannot be exported."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code


def _invalid(message: str) -> None:
    raise ParkPtsBoundaryError(PARK_PTS_ARTIFACT_INVALID, message)


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _text(value: object, where: str) -> str:
    if not isinstance(value, str) or not value.strip():
        _invalid(f"{where} must be a nonempty string")
    return value


def _number(
    value: object,
    where: str,
    *,
    positive: bool = False,
    nonnegative: bool = False,
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        _invalid(f"{where} must be a number")
    number = float(value)
    if not math.isfinite(number):
        _invalid(f"{where} must be finite")
    if positive and number <= 0:
        _invalid(f"{where} must be positive")
    if nonnegative and number < 0:
        _invalid(f"{where} must be nonnegative")
    return number


def _add_finite(total: float, amount: float, where: str) -> float:
    result = total + amount
    if not math.isfinite(result):
        _invalid(f"{where} aggregates to a non-finite amount")
    return result


def _product_port_id(process_uuid: str) -> str:
    digest = hashlib.sha256(process_uuid.encode("utf-8")).hexdigest()
    return f"product-{digest}"


def _input_port_id(flow_id: str, unit: str) -> str:
    token = _canonical_json([flow_id, unit])
    digest = hashlib.sha256(token.encode("utf-8")).hexdigest()
    return f"input-{digest}"


def _validated_source(
    *,
    source_id: str,
    project_id: str,
    artifact_id: str,
    published_version: int,
    payload: dict[str, Any],
) -> dict[str, Any]:
    raw_source = payload.get("source")
    if not isinstance(raw_source, dict):
        _invalid("Artifact has no saved-project source object")

    source_project_id = raw_source.get("project_id")
    if not isinstance(source_project_id, str) or source_project_id != project_id:
        _invalid("Artifact source project_id does not match the requested project")

    model_version_id = raw_source.get("model_version_id")
    if not isinstance(model_version_id, str) or not model_version_id.strip():
        _invalid("Artifact source has no model_version_id")

    raw_version_number = raw_source.get("model_version_number")
    if isinstance(raw_version_number, bool):
        _invalid("Artifact source model_version_number must be a positive integer")
    if isinstance(raw_version_number, int):
        model_version_number = raw_version_number
    elif (
        isinstance(raw_version_number, float)
        and math.isfinite(raw_version_number)
        and raw_version_number.is_integer()
    ):
        model_version_number = int(raw_version_number)
    else:
        _invalid("Artifact source model_version_number must be a positive integer")
    if model_version_number <= 0:
        _invalid("Artifact source model_version_number must be a positive integer")

    version_graph_sha256 = raw_source.get("version_graph_sha256")
    if not isinstance(version_graph_sha256, str) or not _SHA256_HEX_RE.fullmatch(
        version_graph_sha256
    ):
        _invalid("Artifact source version_graph_sha256 is not a valid SHA-256 digest")

    return {
        "source_id": source_id,
        "project_id": project_id,
        "model_version_id": model_version_id,
        "model_version_number": model_version_number,
        "artifact_id": artifact_id,
        "published_version": published_version,
        "version_graph_sha256": version_graph_sha256,
    }


def _validated_reference_product(vp: dict[str, Any], index: int) -> tuple[str, str, str]:
    reference_product = vp.get("reference_product")
    if not isinstance(reference_product, dict):
        _invalid(f"virtual_processes[{index}] has no reference_product object")

    flow_id = _text(reference_product.get("flowUuid"), f"virtual_processes[{index}].reference_product.flowUuid")
    label = _text(reference_product.get("name"), f"virtual_processes[{index}].reference_product.name")
    unit = _text(reference_product.get("unit"), f"virtual_processes[{index}].reference_product.unit")

    outputs = vp.get("outputs")
    if not isinstance(outputs, list) or not outputs:
        _invalid(f"virtual_processes[{index}] has no published outputs")

    product_outputs: list[dict[str, Any]] = []
    for output_index, output in enumerate(outputs):
        if not isinstance(output, dict):
            _invalid(f"virtual_processes[{index}].outputs[{output_index}] must be an object")
        if output.get("isProduct") is True:
            product_outputs.append(output)

    if len(product_outputs) != 1:
        _invalid(f"virtual_processes[{index}] must expose exactly one unit reference product")

    product = product_outputs[0]
    if product.get("direction") != "output":
        _invalid(f"virtual_processes[{index}] reference product must be an output")
    if product.get("type") != "technosphere":
        _invalid(f"virtual_processes[{index}] reference product must be technosphere")
    if product.get("flowUuid") != flow_id:
        _invalid(f"virtual_processes[{index}] reference product flowUuid does not match reference_product")
    if product.get("unit") != unit:
        _invalid(f"virtual_processes[{index}] reference product unit does not match reference_product")

    amount = _number(
        product.get("amount"),
        f"virtual_processes[{index}].outputs reference product amount",
        positive=True,
    )
    if amount != 1.0:
        _invalid(f"virtual_processes[{index}] reference product is not normalized to amount 1")

    return flow_id, label, unit


def _validated_inputs(vp: dict[str, Any], index: int) -> list[dict[str, Any]]:
    raw_inputs = vp.get("technosphere_inputs")
    if not isinstance(raw_inputs, list):
        _invalid(f"virtual_processes[{index}] has no technosphere_inputs list")

    totals: dict[tuple[str, str], float] = {}
    for input_index, row in enumerate(raw_inputs):
        where = f"virtual_processes[{index}].technosphere_inputs[{input_index}]"
        if not isinstance(row, dict):
            _invalid(f"{where} must be an object")
        if row.get("direction") != "input":
            _invalid(f"{where}.direction must be input")
        flow_id = _text(row.get("flowUuid"), f"{where}.flowUuid")
        unit = _text(row.get("unit"), f"{where}.unit")
        amount = _number(row.get("amount"), f"{where}.amount", positive=True)
        key = (flow_id, unit)
        totals[key] = _add_finite(totals.get(key, 0.0), amount, where)

    result = [
        {
            "port_id": _input_port_id(flow_id, unit),
            "flow_id": flow_id,
            "unit": unit,
            "amount": amount,
        }
        for (flow_id, unit), amount in totals.items()
    ]
    result.sort(key=lambda item: item["port_id"])
    return result


def _validated_elementary(vp: dict[str, Any], index: int) -> list[dict[str, Any]]:
    raw_elementary = vp.get("elementary_flows")
    if not isinstance(raw_elementary, list):
        _invalid(f"virtual_processes[{index}] has no elementary_flows list")

    totals: dict[tuple[str, str, str], float] = {}
    for elementary_index, row in enumerate(raw_elementary):
        where = f"virtual_processes[{index}].elementary_flows[{elementary_index}]"
        if not isinstance(row, dict):
            _invalid(f"{where} must be an object")
        direction = row.get("direction")
        if direction not in ("input", "output"):
            _invalid(f"{where}.direction must be input or output")
        flow_id = _text(row.get("flowUuid"), f"{where}.flowUuid")
        unit = _text(row.get("unit"), f"{where}.unit")
        amount = _number(row.get("amount"), f"{where}.amount", nonnegative=True)
        key = (flow_id, unit, direction)
        totals[key] = _add_finite(totals.get(key, 0.0), amount, where)

    result = [
        {
            "flow_id": flow_id,
            "unit": unit,
            "direction": direction,
            "amount": amount,
        }
        for (flow_id, unit, direction), amount in totals.items()
    ]
    result.sort(key=lambda item: (item["flow_id"], item["unit"], item["direction"]))
    return result


def build_park_pts_boundary(
    db: Session,
    *,
    source_id: str,
    project_id: str,
    artifact_id: str,
) -> dict:
    """Export the approved boundary of one exact published project PTS artifact.

    ``artifact_id`` must identify an existing ``PtsExternalArtifact`` owned by
    ``project_id``.  ``latest`` / ``active`` / ``draft`` selection is never
    performed.  The returned envelope is deterministic for the same selected
    artifact and ``source_id``.
    """

    resolved_source_id = source_id if isinstance(source_id, str) else ""
    if not resolved_source_id.strip():
        _invalid("source_id must be a nonempty string")

    resolved_project_id = str(project_id or "").strip()
    resolved_artifact_id = str(artifact_id or "").strip()
    if not resolved_project_id or not resolved_artifact_id:
        raise ParkPtsBoundaryError(
            PARK_PTS_ARTIFACT_NOT_FOUND,
            "An exact project_id and artifact_id are required",
        )

    artifact = (
        db.query(PtsExternalArtifact)
        .filter(
            PtsExternalArtifact.id == resolved_artifact_id,
            PtsExternalArtifact.project_id == resolved_project_id,
        )
        .first()
    )
    if artifact is None:
        raise ParkPtsBoundaryError(
            PARK_PTS_ARTIFACT_NOT_FOUND,
            f"Published PTS artifact {resolved_artifact_id} was not found in project {resolved_project_id}",
        )

    published_version = artifact.published_version
    if (
        isinstance(published_version, bool)
        or not isinstance(published_version, int)
        or published_version <= 0
    ):
        _invalid("Artifact published_version must be a positive integer")

    payload = artifact.artifact_json
    if not isinstance(payload, dict):
        _invalid("Artifact payload must be an object")

    if payload.get("ok") is not True:
        _invalid("Artifact is not a successful publication")
    if payload.get("invertible") is not True:
        _invalid("Artifact is not invertible")

    if payload.get("project_id") != str(artifact.project_id):
        _invalid("Artifact payload project_id does not match the stored artifact")
    if payload.get("pts_uuid") != str(artifact.pts_uuid):
        _invalid("Artifact payload pts_uuid does not match the stored artifact")
    if payload.get("graph_hash") != str(artifact.graph_hash):
        _invalid("Artifact payload graph_hash does not match the stored artifact")

    virtual_processes = payload.get("virtual_processes")
    if not isinstance(virtual_processes, list) or not virtual_processes:
        _invalid("Artifact has no published virtual process columns")

    source = _validated_source(
        source_id=resolved_source_id,
        project_id=resolved_project_id,
        artifact_id=str(artifact.id),
        published_version=int(published_version),
        payload=payload,
    )

    products: list[dict[str, Any]] = []
    seen_process_uuids: set[str] = set()
    for index, vp in enumerate(virtual_processes):
        if not isinstance(vp, dict):
            _invalid(f"virtual_processes[{index}] must be an object")

        process_uuid = vp.get("process_uuid")
        if not isinstance(process_uuid, str) or not process_uuid.strip():
            _invalid(f"virtual_processes[{index}] has no process_uuid")
        if process_uuid in seen_process_uuids:
            _invalid(f"virtual_processes[{index}] repeats process_uuid {process_uuid!r}")
        seen_process_uuids.add(process_uuid)

        if vp.get("is_product", True) is not True:
            _invalid(f"virtual_processes[{index}] is not a product column")

        flow_id, label, unit = _validated_reference_product(vp, index)

        products.append(
            {
                "product": {
                    "port_id": _product_port_id(process_uuid),
                    "flow_id": flow_id,
                    "unit": unit,
                },
                "label": label,
                "inputs": _validated_inputs(vp, index),
                "elementary": _validated_elementary(vp, index),
            }
        )

    products.sort(key=lambda item: item["product"]["port_id"])

    document = {
        "schema_version": SCHEMA_VERSION,
        "source": source,
        "products": products,
    }
    document["sha256"] = hashlib.sha256(_canonical_json(document).encode("utf-8")).hexdigest()
    return document


def _write_stream(stream: Any, text: str) -> None:
    data = text.encode("utf-8")
    buffer = getattr(stream, "buffer", None)
    if buffer is not None:
        buffer.write(data)
        buffer.flush()
    else:
        stream.write(text)
        stream.flush()


def _write_stdout(document: dict) -> None:
    text = (
        json.dumps(
            document,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        )
        + "\n"
    )
    _write_stream(sys.stdout, text)


def _write_stderr(text: str) -> None:
    _write_stream(sys.stderr, text + "\n")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.services.park_pts_export",
        description="Export one exact published project PTS boundary as JSON.",
    )
    parser.add_argument("--source-id", required=True, help="Operator-assigned source name")
    parser.add_argument("--project-id", required=True, help="Source project id")
    parser.add_argument("--artifact-id", required=True, help="Exact published artifact id")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)

    with SessionLocal() as db:
        try:
            document = build_park_pts_boundary(
                db,
                source_id=args.source_id,
                project_id=args.project_id,
                artifact_id=args.artifact_id,
            )
        except ParkPtsBoundaryError as exc:
            _write_stderr(str(exc))
            return 1
        except Exception as exc:  # keep stdout exclusively for the document
            _write_stderr(f"PARK_PTS_EXPORT_FAILED: {exc}")
            return 1

    _write_stdout(document)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
