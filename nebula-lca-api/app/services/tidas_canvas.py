"""Reconcile workspace edits with the richer graph carried by a TIDAS export."""

from __future__ import annotations

import copy
import math
from collections import Counter, defaultdict

from ..tidas_export import _export_edge_port_ids, _instance_factor_text, _target_request, _tidas_uuid


def _number(value: object, field: str) -> float:
    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError):
        number = math.nan
    if isinstance(value, bool) or not math.isfinite(number):
        raise ValueError(f"invalid XFlow {field}")
    return number


def _sync_connections(graph: dict, changed: set[tuple[str, str, str]], ports: dict) -> None:
    if not changed:
        return
    normalized = {node["id"] for node in graph["nodes"] if node.get("mode") == "normalized"}
    for edge in graph.get("exchanges") or []:
        out_id, in_id = _export_edge_port_ids(edge)
        source = (edge.get("fromNode"), "outputs", out_id)
        target = (edge.get("toNode"), "inputs", in_id)
        if source not in changed and target not in changed:
            continue
        provider, consumer = ports.get(source), ports.get(target)
        if (not provider or not consumer or provider.get("flowUuid") != consumer.get("flowUuid")
                or edge.get("intermediateFlowLinkFactor") or edge.get("intermediate_flow_link_factor")):
            raise ValueError(f"cannot reconcile XFlow quantities on mapped or unresolved edge {edge.get('id')}")
        amount = consumer["amount"]
        dual = edge.get("quantityMode") == "dual" or source[0] in normalized or target[0] in normalized
        edge.update(amount=amount, consumerAmount=amount, unit=consumer["unit"],
                    providerAmount=provider["amount"] if dual else amount)
        if dual:
            edge["quantityMode"] = "dual"
            for side, port in (("provider", provider), ("consumer", consumer)):
                key = side + "Unit" if side + "Unit" in edge else side + "_unit"
                edge[key] = port["unit"]


def canvas_port_items(cell: dict):
    """Compact provider nodes keep unconnected exchanges outside visible ports."""
    data = cell.get("data")
    ports = cell.get("ports")
    hidden = data.get("nebulaHiddenPorts") if isinstance(data, dict) and data.get("nebulaWorkspaceProvider") else []
    visible = ports.get("items") if isinstance(ports, dict) else []
    by_id = {}
    for items in (hidden, visible):
        for item in items if isinstance(items, list) else [items]:
            if not isinstance(item, dict) or not isinstance(item.get("data"), dict):
                continue
            if item.get("id") and item["data"].get("flowId"):
                by_id[str(item["id"])] = item
    for port_id, item in by_id.items():
        output = "output" in str(item.get("group")).lower() or port_id.upper().startswith("OUTPUT:")
        yield ("output" if output else "input"), port_id, item["data"]


def _same_flow_revision(output: dict, input_port: dict) -> bool:
    # A legacy port can omit its revision. Two explicit pins must agree.
    for snake, camel in (("flow_version", "flowVersion"), ("flow_source_namespace", "flowSourceNamespace")):
        left = output.get(snake) or output.get(camel)
        right = input_port.get(snake) or input_port.get(camel)
        if left and right and left != right:
            return False
    return True


def _clear_supplier(port: dict) -> None:
    for field in ("source_node_id", "sourceNodeId", "source_port_id", "sourcePortId",
                  "source_process_uuid", "sourceProcessUuid", "source_process_name", "sourceProcessName"):
        port.pop(field, None)


def retain_canvas_instances(graph: dict, active: set[str]) -> dict:
    """Prune only after the model instances and the editor agree on membership."""
    removed = {node["id"] for node in graph["nodes"]} - active
    if not removed:
        return graph
    request = _target_request(graph)
    if request and request[0] in removed:
        raise ValueError("XFlow removed the configured target product")
    result = copy.deepcopy(graph)
    result["nodes"] = [node for node in result["nodes"] if node["id"] not in removed]
    detached = set()
    retained = []
    for edge in result.get("exchanges") or []:
        if edge["toNode"] in removed:
            continue
        if edge["fromNode"] in removed:
            detached.add((edge["toNode"], _export_edge_port_ids(edge)[1]))
        else:
            retained.append(edge)
    result["exchanges"] = retained
    for node in result["nodes"]:
        for port in node.get("inputs") or []:
            if ((node["id"], port["id"]) in detached
                    or (port.get("source_node_id") or port.get("sourceNodeId")) in removed):
                _clear_supplier(port)
    for key in ("node_positions", "tidas_instance_factors"):
        values = (result.get("metadata") or {}).get(key)
        if isinstance(values, dict):
            for node_id in removed:
                values.pop(node_id, None)
    return result


def _rebind_suppliers(graph: dict, edges: list[dict], ports: dict, complete_sources: set[str],
                      visible: set[tuple[str, str, str]]) -> set[tuple[str, str, str]]:
    """Match by input port: edge IDs and order can change on a workspace save."""
    suppliers = defaultdict(list)
    for link in edges:
        source, target = link.get("source"), link.get("target")
        if isinstance(source, dict) and isinstance(target, dict):
            suppliers[target.get("cell"), target.get("port")].append(link)
    nodes = {node["id"]: node for node in graph["nodes"]}
    changed = set()
    reassigned_waste = set()
    existing = {}
    retained = []
    for edge in graph.get("exchanges") or []:
        old_port, input_id = _export_edge_port_ids(edge)
        target = edge["toNode"], input_id
        if (edge["fromNode"] in complete_sources and target not in suppliers
                and (edge["fromNode"], "output", old_port) in visible
                and (edge["toNode"], "input", input_id) in visible):
            consumer = ports[edge["toNode"], "inputs", input_id]
            _clear_supplier(consumer)
            continue
        existing[target] = edge
        retained.append(edge)
    graph["exchanges"] = retained
    used_ids = {e.get("id") for e in retained}
    for (target_id, input_id), choices in suppliers.items():
        if len(choices) != 1:
            raise ValueError(f"ambiguous XFlow supplier for input {input_id}")
        link = choices[0]
        source_id, source_port = link["source"].get("cell"), link["source"].get("port")
        edge = existing.get((target_id, input_id))
        if edge is None and source_id not in complete_sources:
            continue
        if edge and (source_id, source_port) == (edge["fromNode"], _export_edge_port_ids(edge)[0]):
            continue
        provider = ports.get((source_id, "outputs", source_port))
        key = (target_id, "inputs", input_id)
        consumer = ports.get(key)
        if (not provider or not consumer or provider["flowUuid"] != consumer["flowUuid"]
                or (edge and provider["flowUuid"] != edge["flowUuid"]) or not _same_flow_revision(provider, consumer)):
            raise ValueError(f"invalid XFlow supplier for input {input_id}")
        if edge is None:
            edge_id = link.get("id") or f"edge_xflow_{len(retained) + 1}"
            if edge_id in used_ids or "biosphere" in (provider.get("type"), consumer.get("type")):
                raise ValueError(f"invalid XFlow connection for input {input_id}")
            used_ids.add(edge_id)
            edge = {
                "id": edge_id, "toNode": target_id, "targetHandle": f"in:{input_id}",
                "target_port_id": input_id, "flowUuid": provider["flowUuid"],
                "flowName": provider.get("name") or consumer["name"], "type": "technosphere",
                "quantityMode": "single", "allocation": "none",
            }
            retained.append(edge)
        destination = nodes[edge["toNode"]]
        treatment = (consumer.get("isProduct") and destination.get("reference_product_direction") == "input"
                     and destination.get("reference_product_flow_uuid") == consumer["flowUuid"])
        if treatment:
            # The reference belongs to the treatment input. The emitter's non-product
            # output determines this route's mass, independently of the batch size.
            if (provider.get("isProduct") or provider.get("type") != "technosphere"
                    or consumer.get("type") != "technosphere"):
                raise ValueError(f"invalid XFlow waste supplier for input {input_id}")
            reassigned_waste.add((source_id, source_port))
            edge["quantityMode"] = "dual"
        elif not provider.get("isProduct"):
            raise ValueError(f"invalid XFlow supplier for input {input_id}")
        edge["fromNode"] = source_id
        edge["sourceHandle"] = f"out:{source_port}"
        if "sourcePortId" in edge:
            edge["sourcePortId"] = source_port
        if "source_port_id" in edge or "sourcePortId" not in edge:
            edge["source_port_id"] = source_port
        node = nodes[source_id]
        for snake, camel, value in (
            ("source_node_id", "sourceNodeId", source_id),
            ("source_port_id", "sourcePortId", source_port),
            ("source_process_uuid", "sourceProcessUuid", node.get("process_uuid")),
            ("source_process_name", "sourceProcessName", node.get("name")),
        ):
            for name in (snake, camel):
                if name in consumer:
                    consumer[name] = value
        changed.add(key)
    if reassigned_waste:
        # Validate the final graph so swapping two occupied outputs is order-independent.
        uses = Counter((e["fromNode"], _export_edge_port_ids(e)[0]) for e in graph["exchanges"])
        for source in reassigned_waste:
            if uses[source] > 1:
                raise ValueError(f"ambiguous XFlow waste route for output {source[1]}")
    return changed


def apply_canvas_quantities(graph: dict, cells: list[dict], port_ids: dict | None = None,
                            *, edges: list[dict] | None = None, complete_sources: set[str] | None = None) -> None:
    """Use each model instance's amount while retaining catalog identity and revision."""
    ports = {
        (node["id"], bucket, port["id"]): port
        for node in graph["nodes"]
        for bucket in ("inputs", "outputs")
        for port in node.get(bucket) or []
    }
    changed = set()
    if edges or complete_sources:
        visible = {(cell.get("id"), direction, port_id)
                   for cell in cells for direction, port_id, _ in canvas_port_items(cell)}
        changed = _rebind_suppliers(graph, edges or [], ports, complete_sources or set(), visible)
    for cell in cells:
        node_id = cell.get("id")
        for direction, port_id, details in canvas_port_items(cell):
            if port_ids is not None:
                port_id = port_ids.get((node_id, direction, port_id))
            key = (node_id, direction + "s", port_id)
            port = ports.get(key)
            amount_missing = details.get("amount_missing") is True
            if not port or (details.get("amount") is None and not amount_missing):
                continue
            if port.get("flowUuid") != details["flowId"]:
                raise ValueError(f"XFlow flow identity differs for node {node_id}, port {port_id}")
            raw_amount = details.get("amount")
            amount = 0.0 if raw_amount is None else _number(raw_amount, "exchange amount")
            if amount_missing and amount != 0:
                raise ValueError(f"missing XFlow exchange amount must be blank or zero for node {node_id}, port {port_id}")
            unit = details.get("unit") or port.get("unit")
            if amount != (port.get("amount") or 0.0) or unit != port.get("unit"):
                if (not isinstance(unit, str) or not unit.strip()
                        or details.get("unitGroup") not in (None, "", port.get("unitGroup"))
                        or port.get("unitGroupSwitch") and port.get("unit") != unit):
                    raise ValueError(f"unsupported XFlow unit change for node {node_id}, port {port_id}")
                changed.add(key)
            port.update(amount=amount, unit=unit)
            port.pop("amount_missing", None)
            metadata = port.get("metadata")
            if amount_missing:
                port["metadata"] = {**(metadata or {}), "amount_missing": True}
            elif isinstance(metadata, dict) and "amount_missing" in metadata:
                port["metadata"] = {name: value for name, value in metadata.items() if name != "amount_missing"}
    _sync_connections(graph, changed, ports)


def merge_canvas_edits(graph: dict, cells: list[dict], edges: list[dict], *,
                       complete_sources: set[str] | None = None) -> tuple[dict, bool]:
    """XFlow editors preserve the old graph as opaque data when saving a draft."""
    result = copy.deepcopy(graph)
    nodes = {node["id"]: node for node in result["nodes"]}
    metadata = result.setdefault("metadata", {})
    positions = metadata.setdefault("node_positions", {})
    request = _target_request(graph)
    target_changed = False
    apply_canvas_quantities(result, cells, edges=edges, complete_sources=complete_sources)
    for cell in cells:
        node_id = cell.get("id")
        node = nodes.get(node_id)
        data = cell.get("data")
        if not node or not isinstance(data, dict) or not data.get("id"):
            continue
        process = node.get("process_uuid") or node_id
        if data["id"] not in (process, _tidas_uuid(process)):
            raise ValueError(f"XFlow process identity differs for node {node_id}")
        position = cell.get("position") or cell
        if isinstance(position, dict) and "x" in position and "y" in position:
            positions[node_id] = {axis: _number(position[axis], axis) for axis in ("x", "y")}
        if str(data.get("quantitativeReference")) == "1" and data.get("targetAmount") is not None:
            reference = node.get("reference_product_flow_uuid")
            if not reference and node.get("reference_product_direction") != "input":
                # Older models can declare a product only on the port. Bind
                # the actual marked output, never a same-flow waste input.
                marked = {
                    (port_id, details["flowId"])
                    for direction, port_id, details in canvas_port_items(cell)
                    if direction == "output" and details.get("quantitativeReference") in (True, "true", "1")
                }
                matches = [
                    port for port in node.get("outputs") or []
                    if port.get("isProduct") and (port.get("id"), port.get("flowUuid")) in marked
                ]
                if len(matches) == 1:
                    reference = matches[0]["flowUuid"]
                    node.update(reference_product_flow_uuid=reference, reference_product_direction="output")
            outputs = [p for p in node.get("outputs") or [] if p.get("flowUuid") == reference]
            if reference and len(outputs) == 1 and node.get("reference_product_direction") != "input":
                expected_unit = request[3] if request else outputs[0]["unit"]
                expected = (request[2] if request else
                            float(outputs[0]["amount"]) * float(_instance_factor_text(graph, node_id)))
                target_changed = (
                    (request is not None and request[0] != node_id)
                    or _number(data["targetAmount"], "target amount") != expected
                    or data.get("targetUnit", outputs[0]["unit"]) != expected_unit
                )
    if target_changed:
        metadata.get("project_preferences", {}).pop("target_product", None)
    return result, target_changed
