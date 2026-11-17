"""Build a reusable PTS graph from one frozen project ModelVersion.

The builder is deliberately pure: it never touches the database and never
mutates the caller's graph.  It wraps the source project graph as the internal
canvas of a PTS shell understood by the existing ``compile_pts`` pipeline.

The published shell ports are projections of the exact internal products:
one shell output port per internal ``(node, port)`` product, even when several
products share the same Flow UUID.  No name-based matching is used anywhere.
"""

from __future__ import annotations

import copy
import hashlib
import json
import uuid
from typing import Any

from ..schemas import (
    HybridGraph,
    graph_exchange_type_to_flow_semantic,
    is_elementary_flow_semantic,
)

# Fixed namespace: identity depends on the frozen source version, never on a
# mutable "latest" pointer or on the current content of the project.
_IDENTITY_NAMESPACE = uuid.uuid5(
    uuid.NAMESPACE_URL,
    "https://nebula-lca.local/project-pts-publication/v1",
)


class ProjectPtsGraphError(ValueError):
    """Raised when a source graph cannot be published as a PTS graph."""


def _fail(code: str, message: str, **evidence: Any) -> None:
    suffix = ""
    if evidence:
        suffix = "|" + json.dumps({"evidence": evidence}, ensure_ascii=False, sort_keys=True)
    raise ProjectPtsGraphError(f"{code}|{message}{suffix}")


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _graph_sha256(graph: Any) -> str:
    try:
        payload = _canonical_json(graph).encode("utf-8")
    except (TypeError, ValueError) as exc:
        _fail("PROJECT_PTS_GRAPH_NOT_SERIALIZABLE", "Source graph is not JSON serializable")
        raise AssertionError("unreachable") from exc
    return hashlib.sha256(payload).hexdigest()


def _root_canvas_nodes_and_edges(graph: dict[str, Any]) -> tuple[list[Any], list[Any]]:
    nodes = graph.get("nodes")
    edges = graph.get("exchanges")

    metadata = graph.get("metadata")
    canvases = metadata.get("canvases") if isinstance(metadata, dict) else None
    root_canvas: dict[str, Any] | None = None
    if isinstance(canvases, list):
        root_canvas = next(
            (
                canvas
                for canvas in canvases
                if isinstance(canvas, dict)
                and (str(canvas.get("kind") or "") == "root" or str(canvas.get("id") or "") == "root")
            ),
            None,
        )

    root_nodes = root_canvas.get("nodes") if isinstance(root_canvas, dict) else None
    root_edges = root_canvas.get("edges") if isinstance(root_canvas, dict) else None

    # Legacy versions sometimes keep the root topology only under metadata.
    if (not isinstance(nodes, list) or len(nodes) == 0) and isinstance(root_nodes, list) and root_nodes:
        nodes = root_nodes
    if (not isinstance(edges, list) or len(edges) == 0) and isinstance(root_edges, list) and root_edges:
        edges = root_edges

    if edges is None:
        edges = []
    if not isinstance(nodes, list):
        _fail("PROJECT_PTS_GRAPH_INVALID", "Source graph nodes must be a list")
    if not isinstance(edges, list):
        _fail("PROJECT_PTS_GRAPH_INVALID", "Source graph exchanges must be a list")
    if not nodes:
        _fail("PROJECT_PTS_GRAPH_EMPTY", "Source graph contains no nodes")
    if any(not isinstance(node, dict) for node in nodes):
        _fail("PROJECT_PTS_GRAPH_INVALID", "Source graph nodes must be objects")
    if any(not isinstance(edge, dict) for edge in edges):
        _fail("PROJECT_PTS_GRAPH_INVALID", "Source graph exchanges must be objects")
    return nodes, edges


def _is_technosphere_product(port: object) -> bool:
    port_type = getattr(port, "type", None)
    return (
        not is_elementary_flow_semantic(graph_exchange_type_to_flow_semantic(port_type))
        and bool(getattr(port, "isProduct", False))
    )


def _reference_product_ports(node: object) -> list[Any]:
    """Mirror the compiler's product notion: product outputs first, then inputs."""

    outputs = [port for port in getattr(node, "outputs", []) if _is_technosphere_product(port)]
    if outputs:
        return outputs
    return [port for port in getattr(node, "inputs", []) if _is_technosphere_product(port)]


def _allocation_payload(node: object, port: object) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    allocation_factor = getattr(port, "allocationFactor", None)
    if allocation_factor is not None:
        payload["allocationFactor"] = float(allocation_factor)
    allocation_basis = getattr(port, "allocationBasis", None)
    if isinstance(allocation_basis, dict):
        payload["allocationBasis"] = dict(allocation_basis)
    elif str(getattr(node, "allocation_method", "") or "").strip():
        payload["allocationBasis"] = {"method": str(node.allocation_method).strip()}
    allocation_weight = getattr(port, "allocationWeight", None)
    if allocation_weight is not None:
        payload["allocationWeight"] = float(allocation_weight)
    allocation_weight_group = getattr(port, "allocationWeightUnitGroup", None)
    if allocation_weight_group:
        payload["allocationWeightUnitGroup"] = str(allocation_weight_group)
    return payload


def _build_shell_outputs(internal_graph: HybridGraph) -> tuple[list[dict[str, Any]], list[tuple[object, object]]]:
    outputs: list[dict[str, Any]] = []
    products: list[tuple[object, object]] = []
    for node in internal_graph.nodes:
        for index, port in enumerate(_reference_product_ports(node), start=1):
            flow_uuid = str(getattr(port, "flowUuid", "") or "").strip()
            source_node_id = str(getattr(node, "id", "") or "").strip()
            source_process_uuid = str(getattr(node, "process_uuid", "") or "").strip()
            source_port_id = str(getattr(port, "id", "") or "").strip()
            if not flow_uuid:
                _fail(
                    "PROJECT_PTS_PRODUCT_FLOW_MISSING",
                    "Internal product port has no flow UUID",
                    node_id=source_node_id,
                    port_id=source_port_id,
                )
            if not source_node_id:
                _fail("PROJECT_PTS_GRAPH_INVALID", "Internal node has no id")
            product_key = f"{source_node_id}::{source_port_id or index}"
            row: dict[str, Any] = {
                "id": f"out::{source_node_id}::{source_port_id or index}",
                "flowUuid": flow_uuid,
                "name": str(getattr(port, "name", "") or ""),
                "unit": str(getattr(port, "unit", "") or ""),
                "unitGroup": getattr(port, "unitGroup", None),
                "amount": float(getattr(port, "amount", 0.0) or 0.0),
                "type": "technosphere",
                "direction": "output",
                "showOnNode": True,
                "internalExposed": True,
                "isProduct": True,
                "sourceProcessUuid": source_process_uuid,
                "sourceProcessName": str(getattr(node, "name", "") or ""),
                "sourceNodeId": source_node_id,
                "sourcePortId": source_port_id or str(index),
                "port_key": product_key,
                "product_key": product_key,
                "reference_product_flow_uuid": flow_uuid,
                "product_name": str(getattr(port, "name", "") or ""),
            }
            external_sale_amount = getattr(port, "externalSaleAmount", None)
            if external_sale_amount is not None:
                row["externalSaleAmount"] = float(external_sale_amount)
            row.update(_allocation_payload(node, port))
            outputs.append(row)
            products.append((node, port))
    return outputs, products


def _build_shell_inputs(internal_graph: HybridGraph) -> list[dict[str, Any]]:
    incoming_flows_by_node: dict[tuple[str, str], set[str]] = {}
    for edge in internal_graph.exchanges:
        to_node = str(getattr(edge, "toNode", "") or "").strip()
        flow_uuid = str(getattr(edge, "flowUuid", "") or "").strip()
        if to_node and flow_uuid:
            incoming_flows_by_node.setdefault(to_node, set()).add(flow_uuid)

    inputs: list[dict[str, Any]] = []
    for node in internal_graph.nodes:
        node_id = str(getattr(node, "id", "") or "").strip()
        satisfied = incoming_flows_by_node.get(node_id, set())
        for index, port in enumerate(node.inputs, start=1):
            port_type = getattr(port, "type", None)
            if is_elementary_flow_semantic(graph_exchange_type_to_flow_semantic(port_type)):
                continue
            flow_uuid = str(getattr(port, "flowUuid", "") or "").strip()
            if not flow_uuid or flow_uuid in satisfied:
                continue
            port_id = str(getattr(port, "id", "") or "").strip()
            row: dict[str, Any] = {
                "id": f"in::{node_id}::{port_id or index}",
                "flowUuid": flow_uuid,
                "name": str(getattr(port, "name", "") or ""),
                "unit": str(getattr(port, "unit", "") or ""),
                "unitGroup": getattr(port, "unitGroup", None),
                "amount": float(getattr(port, "amount", 0.0) or 0.0),
                "type": "technosphere",
                "direction": "input",
                "showOnNode": bool(getattr(port, "showOnNode", True)),
                "internalExposed": (
                    port.internalExposed
                    if getattr(port, "internalExposed", None) is not None
                    else True
                ),
                "isProduct": False,
                "sourceProcessUuid": str(getattr(node, "process_uuid", "") or ""),
                "sourceProcessName": str(getattr(node, "name", "") or ""),
                "sourceNodeId": node_id,
                "sourcePortId": port_id or str(index),
                "port_key": f"{node_id}::{port_id or index}",
            }
            inputs.append(row)
    return inputs


def build_project_version_pts_graph(
    *,
    project_id: str,
    model_version_id: str,
    graph: dict,
) -> dict:
    """Return ``{pts_uuid, pts_node_id, graph, source}`` for one frozen version.

    ``graph`` is the source project graph.  It is deep-copied; the caller's
    object is never modified.  The returned ``graph`` is a HybridGraph shell
    whose single PTS node carries the full source topology inside
    ``metadata.canvases`` with ``kind == "pts_internal"``.
    """

    resolved_project_id = str(project_id or "").strip()
    resolved_model_version_id = str(model_version_id or "").strip()
    if not resolved_project_id or not resolved_model_version_id:
        _fail(
            "PROJECT_PTS_SOURCE_IDENTITY_MISSING",
            "project_id and model_version_id are required",
        )
    if not isinstance(graph, dict):
        _fail("PROJECT_PTS_GRAPH_INVALID", "Source graph must be an object")

    source_hash = _graph_sha256(graph)
    source_graph = copy.deepcopy(graph)
    source_nodes, source_edges = _root_canvas_nodes_and_edges(source_graph)

    try:
        internal_graph = HybridGraph.model_validate(
            {
                "functionalUnit": str(source_graph.get("functionalUnit") or "PTS"),
                "nodes": source_nodes,
                "exchanges": source_edges,
                "metadata": source_graph.get("metadata") if isinstance(source_graph.get("metadata"), dict) else {},
            }
        )
    except Exception as exc:
        _fail(
            "PROJECT_PTS_GRAPH_INVALID",
            f"Source graph is not a valid HybridGraph: {exc}",
        )

    nested_pts = [
        {
            "node_id": str(node.id or ""),
            "node_name": str(node.name or ""),
            "node_kind": str(node.node_kind or ""),
            "pts_uuid": str(node.pts_uuid or ""),
        }
        for node in internal_graph.nodes
        if node.node_kind == "pts_module"
        or str(node.pts_uuid or "").strip()
        or str(node.pts_published_artifact_id or "").strip()
    ]
    if nested_pts:
        _fail(
            "PROJECT_PTS_NESTED_PTS_UNSUPPORTED",
            "Source graph contains PTS nodes; expand frozen published artifacts before building a project PTS",
            nested_pts=nested_pts,
        )

    shell_outputs, products = _build_shell_outputs(internal_graph)
    if not products:
        _fail(
            "PROJECT_PTS_NO_PRODUCTS",
            "Source graph contains no technosphere product ports",
        )

    shell_inputs = _build_shell_inputs(internal_graph)

    pts_uuid = str(
        uuid.uuid5(
            _IDENTITY_NAMESPACE,
            f"{resolved_project_id}\x1f{resolved_model_version_id}",
        )
    )
    pts_node_id = f"pts-node-{pts_uuid}"
    canvas_id = f"pts-internal-{pts_uuid}"
    first_product_name = str(getattr(products[0][1], "name", "") or "").strip()
    shell_name = f"PTS {resolved_project_id}::{resolved_model_version_id}"

    shell_node = {
        "id": pts_node_id,
        "node_kind": "pts_module",
        "mode": "normalized",
        "pts_uuid": pts_uuid,
        "process_uuid": pts_uuid,
        "name": shell_name,
        "location": "Plant Internal",
        "reference_product": first_product_name or "PTS",
        "inputs": shell_inputs,
        "outputs": shell_outputs,
        "emissions": [],
    }

    # Keep the internal canvas exactly as supplied (deep-copied): the existing
    # compiler re-validates it and all source node/process/port identity,
    # units and allocation basis stay explicit.
    output_graph = {
        "functionalUnit": str(internal_graph.functionalUnit or "PTS"),
        "nodes": [shell_node],
        "exchanges": [],
        "metadata": {
            "canvases": [
                {
                    "id": canvas_id,
                    "kind": "pts_internal",
                    "parentPtsNodeId": pts_node_id,
                    "name": shell_name,
                    "nodes": copy.deepcopy(source_nodes),
                    "edges": copy.deepcopy(source_edges),
                }
            ]
        },
    }

    # Ensure the wrapper the caller receives is itself a valid HybridGraph.
    try:
        HybridGraph.model_validate(output_graph)
    except Exception as exc:
        _fail(
            "PROJECT_PTS_GRAPH_INVALID",
            f"Generated PTS shell is not a valid HybridGraph: {exc}",
        )

    return {
        "pts_uuid": pts_uuid,
        "pts_node_id": pts_node_id,
        "graph": output_graph,
        "source": {
            "project_id": resolved_project_id,
            "model_version_id": resolved_model_version_id,
            "graph_sha256": source_hash,
        },
    }
