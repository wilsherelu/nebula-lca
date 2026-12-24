from app.services.tidas_import_core import (
    _adapt_embedded_nebula_graph,
    _apply_tidas_node_positions,
    _build_tidas_graph_from_model_record,
    _build_tidas_graph_from_xflow_record,
    _extract_tidas_flow_record,
    _extract_tidas_model_record,
    _extract_tidas_process_record,
    _infer_unit_defaults_from_flow_dataset,
    _misclassified_elementary_port_uuids,
    _normalize_exchange,
    _restore_standard_reference,
    _restore_xflow_target,
    _xflow_scientific_connections,
    _missing_scientific_edges,
)
from app.database import Base, SessionLocal, engine
from app.models import FlowRecord, ReferenceProcess
from app.services.reference_catalog import (
    TidasAllocationImportError,
    _mark_reference_product_exchange,
    _materialize_process_exchanges_for_graph,
)
import pytest


def test_flat_flow_keeps_explicit_identity_and_canonicalizes_mass_group():
    record, error = _extract_tidas_flow_record({
        "flow_uuid": "feed", "flow_name": "Feed", "flow_name_en": "Feedstock",
        "default_unit": "kg", "unit_group": "Mass units", "flow_type": "Product flow",
    })
    assert not error
    assert record["flow_uuid"] == "feed"
    assert record["flow_name"] == "Feed"
    assert record["flow_name_en"] == "Feedstock"
    assert record["unit_group"] == "Units of mass"


def test_flat_product_roundtrip_reuses_snapshot_but_rejects_changed_property():
    from app.services.flow_versions import create_flow_version_snapshot
    from app.tidas_reference import get_tidas_flow_property_reference

    row = {"flow_uuid": "flat-mass", "flow_name": "Feed", "flow_type": "Intermediate product",
           "unit_group": "Mass units", "default_unit": "kg", "version": "01.02.003"}
    flat, error = _extract_tidas_flow_record(row)
    assert not error and flat["source_version"] == row["version"]
    ref = get_tidas_flow_property_reference("Units of mass")
    assert flat["flow_type"] == "Product flow"
    assert flat["tidas_flow_property_uuid"] == ref["@refObjectId"]
    assert flat["tidas_flow_property_version"] == ref["@version"]
    identity = {"source_namespace": "test", "source_version": row["version"]}
    Base.metadata.create_all(bind=engine)
    with SessionLocal() as db:
        snapshot, created = create_flow_version_snapshot(db, flow_record=flat, **identity)
        assert created
        db.flush()
        explicit = dict(row, flow_type="Product flow", unit_group="Units of mass",
                        flow_property_uuid=ref["@refObjectId"], flow_property_version=ref["@version"])
        record, error = _extract_tidas_flow_record(explicit)
        assert not error
        assert create_flow_version_snapshot(db, flow_record=record, **identity) == (snapshot, False)
        changed, error = _extract_tidas_flow_record(dict(explicit, flow_property_uuid="other-property"))
        assert not error
        with pytest.raises(ValueError, match="snapshot conflict"):
            create_flow_version_snapshot(db, flow_record=changed, **identity)


def test_foreground_linear_edge_preserves_quantity_and_rejects_conflicting_amounts():
    import json
    from pathlib import Path
    from pydantic import ValidationError

    case = Path(__file__).parent / "fixtures/project_cases/chain_two_processes/case.json"
    graph = json.loads(case.read_bytes())["graph"]
    graph["nodes"][0].update(mode="foreground", lci_role="unit_process")
    edge = graph["exchanges"][0]
    edge.update(quantityMode="linear", allocation="", consumerAmount=None, providerAmount=None)
    adapted = _adapt_embedded_nebula_graph(graph, validate_bindings=True)
    assert adapted["nodes"][0]["mode"] == "normalized"
    assert adapted["exchanges"][0]["quantityMode"] == "single"
    assert adapted["exchanges"][0]["amount"] == edge["amount"]
    assert edge["quantityMode"] == "linear"
    edge["consumerAmount"] = edge["amount"] + 1
    with pytest.raises(ValidationError):
        _adapt_embedded_nebula_graph(graph)


def test_embedded_project_preserves_quantity_coproduct_on_reopen():
    import json
    from pathlib import Path
    from app.services.graph_storage import repair_tidas_product_flags

    case = Path(__file__).parent / "fixtures/project_cases/chain_two_processes/case.json"
    graph = json.loads(case.read_bytes())["graph"]
    outputs = graph["nodes"][0]["outputs"]
    main = outputs[0]
    main.update(is_reference_product=True, unitGroup="Mass units")
    outputs.append({**main, "id": "co", "flowUuid": "coproduct", "amount": 1 / 3,
                    "is_reference_product": False})
    outputs.append({**outputs[-1], "id": "by", "flowUuid": "byproduct", "isProduct": False})
    adapted = _adapt_embedded_nebula_graph(graph, validate_bindings=True)
    repair_tidas_product_flags(adapted)
    node = adapted["nodes"][0]
    ports = {p["id"]: p for p in node["outputs"]}
    assert node["reference_product_flow_uuid"] == main["flowUuid"]
    assert ports[main["id"]]["unitGroup"] == "Units of mass"
    assert ports["co"]["isProduct"] and ports["co"]["allocationBasis"]["method"] == "quantity"
    assert not ports["by"]["isProduct"]
    assert repair_tidas_product_flags(adapted) == []


def test_legacy_target_requires_one_unambiguous_product_and_matching_unit():
    from types import SimpleNamespace
    from app.tidas_export import _target_instance_factor, _with_legacy_functional_target

    model = SimpleNamespace(reference_product=None, functional_unit=None)
    port = {"id": "out", "isProduct": True, "flowUuid": "brick", "name": "clay brick", "amount": 2, "unit": "kg"}
    node = {"id": "p", "process_uuid": "proc-1", "outputs": [port]}
    graph = {"nodes": [node], "functionalUnit": "3 kg clay brick"}
    restored = _with_legacy_functional_target(model, graph)
    assert _target_instance_factor(restored) == ("p", "1.5")
    assert "metadata" not in graph and "reference_product_flow_uuid" not in node
    for unit in ("3 g clay brick", "0 kg clay brick", "3 kg unknown", "NaN kg clay brick"):
        other = {**graph, "functionalUnit": unit}
        assert _with_legacy_functional_target(model, other) is other
    ambiguous = {**graph, "nodes": [node, {**node, "id": "q", "process_uuid": "proc-2"}]}
    assert _with_legacy_functional_target(model, ambiguous) is ambiguous


def test_legacy_canvas_uses_marked_output_when_target_quantity_changes():
    from app.services.tidas_canvas import merge_canvas_edits

    output = {"id": "out", "flowUuid": "brick", "name": "brick", "isProduct": True, "unit": "kg", "amount": 2}
    graph = {"nodes": [{"id": "p", "process_uuid": "proc", "outputs": [output]}], "exchanges": []}
    cell = {
        "id": "p", "data": {"id": "proc", "quantitativeReference": "1", "targetAmount": 4, "targetUnit": "kg"},
        "ports": {"items": [{"id": "out", "group": "groupOutput", "data": {
            "flowId": "brick", "quantitativeReference": True, "amount": 2, "unit": "kg",
        }}]},
    }
    merged, changed = merge_canvas_edits(graph, [cell], [])
    assert changed
    assert merged["nodes"][0]["reference_product_flow_uuid"] == "brick"
    assert merged["nodes"][0]["reference_product_direction"] == "output"
    assert "reference_product_flow_uuid" not in graph["nodes"][0]


def test_tidas_layout_preserves_source_coordinates() -> None:
    nodes = [
        {"id": "upstream", "inputs": [], "outputs": []},
        {"id": "downstream", "inputs": [], "outputs": []},
    ]
    positions = {
        "upstream": {"x": 880.0, "y": 420.0},
        "downstream": {"x": 120.0, "y": 80.0},
    }

    _apply_tidas_node_positions(nodes=nodes, xflow_edges=[], positions=positions)

    assert nodes[0]["position"] == {"x": 880.0, "y": 420.0}
    assert nodes[1]["position"] == {"x": 120.0, "y": 80.0}


def test_workspace_reconnects_same_flow_by_target_port_without_mutating_embedded_graph():
    def supplier(name):
        return {
            "id": name, "process_uuid": name, "mode": "normalized",
            "outputs": [{"id": "out", "flowUuid": "power", "amount": 1, "unit": "kWh", "isProduct": True}],
        }

    inputs = [
        {"id": port, "flowUuid": "power", "amount": amount, "unit": "kWh", "source_node_id": source}
        for port, amount, source in (("one", 3, "a"), ("two", 2, "b"))
    ]
    graph = {
        "functionalUnit": "1 item",
        "nodes": [supplier("a"), supplier("b"), {"id": "factory", "inputs": inputs}],
        "exchanges": [
            {"fromNode": p["source_node_id"], "toNode": "factory", "sourcePortId": "out",
             "targetPortId": p["id"], "flowUuid": "power", "quantityMode": "dual"}
            for p in inputs
        ],
    }
    canvas = {
        "nodes": [{"id": node["id"], "data": {"id": node["id"]}} for node in graph["nodes"]],
        "edges": [
            {"id": "new-1", "source": {"cell": "a", "port": "out"}, "target": {"cell": "factory", "port": "two"}},
            {"id": "new-2", "source": {"cell": "b", "port": "out"}, "target": {"cell": "factory", "port": "one"}},
        ],
    }
    row = {"id": "model", "json_tg": {"graph": graph, "xflow": canvas}}
    record, error = _extract_tidas_model_record(row)
    assert error is None
    updated = record["graph_json"]
    assert [(e["fromNode"], e["targetPortId"], e["consumerAmount"]) for e in updated["exchanges"]] == [
        ("b", "one", 3), ("a", "two", 2),
    ]
    assert [p["source_node_id"] for p in updated["nodes"][-1]["inputs"]] == ["b", "a"]
    assert [p["source_node_id"] for p in inputs] == ["a", "b"]
    canvas["edges"][0]["source"]["port"] = "missing"
    record, error = _extract_tidas_model_record(row)
    assert record is None and "invalid XFlow supplier" in error


def _waste_route_swap():
    waste = {"flowUuid": "waste", "flow_version": "v1", "type": "technosphere", "isProduct": False}
    source = {"id": "generator", "outputs": [
        {**waste, "id": "first", "amount": 300, "unit": "g"},
        {**waste, "id": "second", "amount": 0.1, "unit": "kg"},
    ]}
    graph = {"nodes": [source], "exchanges": []}
    links = []
    for name, old, new, amount, unit in (("a", "first", "second", 2, "kg"), ("b", "second", "first", 1000, "g")):
        graph["nodes"].append({
            "id": name, "reference_product_direction": "input", "reference_product_flow_uuid": "waste",
            "inputs": [{**waste, "id": "reference", "isProduct": True,
                        "amount": amount, "unit": unit, "sourcePortId": old}],
        })
        graph["exchanges"].append({
            "fromNode": "generator", "toNode": name, "flowUuid": "waste", "source_port_id": old,
            "target_port_id": "reference", "sourceHandle": "out:" + old,
        })
        links.insert(0, {"source": {"cell": "generator", "port": new}, "target": {"cell": name, "port": "reference"}})
    return graph, links


def test_workspace_reassigns_waste_by_output_port_and_preserves_both_treatment_batches():
    from app.services.tidas_canvas import merge_canvas_edits

    graph, links = _waste_route_swap()
    updated, _ = merge_canvas_edits(graph, [], links)
    assert [(e["source_port_id"], e["sourceHandle"], e["toNode"], e["quantityMode"], e["providerAmount"],
             e["provider_unit"], e["consumerAmount"], e["consumer_unit"]) for e in updated["exchanges"]] == [
        ("second", "out:second", "a", "dual", 0.1, "kg", 2, "kg"),
        ("first", "out:first", "b", "dual", 300, "g", 1000, "g"),
    ]
    assert [n["inputs"][0]["sourcePortId"] for n in updated["nodes"][1:]] == ["second", "first"]
    assert [e["source_port_id"] for e in graph["exchanges"]] == ["first", "second"]


@pytest.mark.parametrize("problem", ["reused", "ambiguous", "not-treatment", "biosphere", "flow", "version", "source"])
def test_workspace_rejects_incompatible_waste_reassignment(problem):
    from app.services.tidas_canvas import merge_canvas_edits

    graph, links = _waste_route_swap()
    source, treatment, _ = graph["nodes"]
    output = source["outputs"][1]
    if problem == "reused":
        links.pop(0)  # B keeps its existing output, which A now requests.
    elif problem == "ambiguous":
        links.append({"source": {"cell": "generator", "port": "first"}, "target": links[1]["target"]})
    elif problem == "not-treatment":
        treatment["reference_product_direction"] = "output"
    elif problem == "biosphere":
        output["type"] = "biosphere"
    elif problem == "flow":
        output["flowUuid"] = "other"
    elif problem == "version":
        output.pop("flow_version")
        output["flowVersion"] = "v2"
    elif problem == "source":
        output["flowSourceNamespace"] = "custom"
        treatment["inputs"][0]["flow_source_namespace"] = "catalog"
    with pytest.raises(ValueError, match="(ambiguous|invalid) XFlow"):
        merge_canvas_edits(graph, [], links)


def _power_canvas_model(embedded, connected):
    ports = [
        {"id": "out", "name": "power", "isProduct": True, "flowUuid": "power",
         "type": "technosphere", "amount": 3.6, "unit": "MJ"},
        {"id": "in", "name": "power", "isProduct": False, "flowUuid": "power",
         "type": "technosphere", "amount": 0.5, "unit": "kWh"},
    ]
    instances, cells, nodes = [], [], []
    for i, name in enumerate(["supplier", "user"]):
        instances.append({"@dataSetInternalID": i, "referenceToProcess": {"@refObjectId": name}})
        cells.append({
            "id": name, "data": {"id": name, "index": i},
            "ports": {"items": [{"group": ("output", "input")[i], "id": ports[i]["id"], "data": {"flowId": "power"}}]},
        })
        nodes.append({"id": name, "mode": "normalized", ("outputs", "inputs")[i]: [ports[i]]})
    if embedded:
        ports[1].update(source_node_id="supplier", sourceProcessName="Power", source_port_id="out")
    instances[0]["connections"] = {"outputExchange": [
        {"@flowUUID": "power", "downstreamProcess": {"@id": 1, "@flowUUID": "power"}},
    ] if connected else []}
    embedded_edge = {"id": "old", "fromNode": "supplier", "toNode": "user", "source_port_id": "out",
                     "target_port_id": "in", "flowUuid": "power"}
    link = {"id": "new", "source": {"cell": "supplier", "port": "out"}, "target": {"cell": "user", "port": "in"}}
    return {
        "id": "model",
        "lifeCycleModelDataSet": {"lifeCycleModelInformation": {"technology": {"processes": {"processInstance": instances}}}},
        "json_tg": {
            "graph": {"functionalUnit": "1 item", "nodes": nodes, "exchanges": [embedded_edge] if embedded else []},
            "xflow": {"nodes": cells, "edges": [link] if connected else []},
        },
    }


def test_workspace_removes_last_connection_and_stale_input_binding_only_after_confirmed_deletion():
    row = _power_canvas_model(embedded=True, connected=False)
    record, error = _extract_tidas_model_record(row)
    assert error is None
    graph = record["graph_json"]
    assert graph["exchanges"] == []
    port = graph["nodes"][1]["inputs"][0]
    assert port["amount"] == 0.5 and port["unit"] == "kWh"
    assert not any(name.startswith("source") for name in port)
    assert row["json_tg"]["graph"]["nodes"][1]["inputs"][0]["source_node_id"] == "supplier"


def test_workspace_adds_confirmed_connection_without_confusing_batch_and_consumed_units():
    record, error = _extract_tidas_model_record(_power_canvas_model(embedded=False, connected=True))
    assert error is None
    edge, = record["graph_json"]["exchanges"]
    assert (edge["fromNode"], edge["source_port_id"], edge["toNode"], edge["target_port_id"]) == (
        "supplier", "out", "user", "in",
    )
    assert (edge["quantityMode"], edge["providerAmount"], edge["provider_unit"],
            edge["consumerAmount"], edge["consumer_unit"]) == ("dual", 3.6, "MJ", 0.5, "kWh")


@pytest.mark.parametrize("incomplete", ["canvas", "science", "port", "instance", "still-connected"])
def test_workspace_preserves_a_link_if_projections_do_not_confirm_removal(incomplete):
    row = _power_canvas_model(embedded=True, connected=incomplete == "still-connected")
    instances = row["lifeCycleModelDataSet"]["lifeCycleModelInformation"]["technology"]["processes"]["processInstance"]
    xflow = row["json_tg"]["xflow"]
    if incomplete == "canvas":
        xflow.pop("edges")
    elif incomplete == "science":
        instances[0].pop("connections")
    elif incomplete == "port":
        xflow["nodes"][1].pop("ports")
    elif incomplete == "instance":
        xflow["nodes"][1]["data"]["index"] = 0
    else:
        xflow["edges"] = []
    record, error = _extract_tidas_model_record(row)
    assert error is None
    assert record["graph_json"]["exchanges"] == row["json_tg"]["graph"]["exchanges"]


def test_confirmed_supplier_deletion_clears_binding_but_keeps_input_and_user_edits():
    row = _power_canvas_model(embedded=True, connected=False)
    old = row["json_tg"]["graph"]
    old["nodes"][1]["technology_description"] = "edited"
    old["metadata"] = {"node_positions": {"supplier": {}, "user": {"x": 1, "y": 2}},
                       "tidas_instance_factors": {"supplier": 2, "user": 1}}
    instances = row["lifeCycleModelDataSet"]["lifeCycleModelInformation"]["technology"]["processes"]["processInstance"]
    row["json_tg"]["xflow"]["nodes"].pop(0)
    partial, error = _extract_tidas_model_record(row)
    assert not error and len(partial["graph_json"]["nodes"]) == 2
    instances.pop(0)
    instances[0]["connections"] = {"outputExchange": []}
    record, error = _extract_tidas_model_record(row)
    assert not error
    graph = record["graph_json"]
    user, = graph["nodes"]
    assert user["technology_description"] == "edited" and graph["exchanges"] == []
    port, = user["inputs"]
    assert (port["amount"], port["unit"]) == (0.5, "kWh")
    assert not any(key.startswith("source") for key in port)
    assert graph["metadata"] == {"node_positions": {"user": {"x": 1, "y": 2}}, "tidas_instance_factors": {"user": 1}}
    assert record["process_refs"] == ["user"]
    assert len(old["nodes"]) == 2 and old["nodes"][1]["inputs"][0]["source_node_id"] == "supplier"


@pytest.mark.parametrize("problem", ["instance", "node", "version", "dangling"])
@pytest.mark.parametrize("embedded", [True, False])
def test_workspace_rejects_contradictory_instance_identities(problem, embedded):
    row = _power_canvas_model(embedded=True, connected=True)
    if not embedded:
        del row["json_tg"]["graph"]
    instances = row["lifeCycleModelDataSet"]["lifeCycleModelInformation"]["technology"]["processes"]["processInstance"]
    canvas = row["json_tg"]["xflow"]
    if problem == "instance":
        instances[1]["@dataSetInternalID"] = "0"
    elif problem == "node":
        canvas["nodes"][1]["id"] = "supplier"
    elif problem == "version":
        instances[0]["referenceToProcess"]["@version"] = "01.01.000"
        canvas["nodes"][0]["data"]["version"] = "02.00.000"
    else:
        canvas["edges"][0]["target"]["cell"] = "deleted"
    record, error = _extract_tidas_model_record(row)
    assert record is None and "XFlow" in error


def test_new_instance_preserves_existing_process_and_binds_renamed_port_by_exchange_zero():
    row = _power_canvas_model(embedded=True, connected=True)
    canvas = row["json_tg"]["xflow"]
    instances = row["lifeCycleModelDataSet"]["lifeCycleModelInformation"]["technology"]["processes"]["processInstance"]
    row["json_tg"]["graph"]["nodes"][0]["process_uuid"] = "supplier"
    instances[1]["connections"] = {"outputExchange": []}
    instances.insert(0, {**instances[0], "@dataSetInternalID": 2})
    instances[1]["connections"] = {"outputExchange": []}
    canvas["nodes"].insert(0, {
        "id": "clone", "data": {"id": "supplier", "index": 2}, "x": 400, "y": 200,
        "ports": {"items": [{"id": "new-out", "group": "output",
                             "data": {"flowId": "power", "amount": 7.2, "exchangeInternalId": 0}}]},
    })
    canvas["edges"][0]["source"] = {"cell": "clone", "port": "new-out"}
    source = {
        "process_uuid": "supplier", "process_name": "Supplier", "reference_flow_uuid": "power",
        "exchanges": [{"direction": "output", "flow_uuid": "power", "flow_type": "Product flow",
                       "unit": "MJ", "unit_group": "Units of energy", "amount": 3.6,
                       "exchange_internal_id": "0", "is_reference_flow": True, "isProduct": True}],
    }
    record, error = _extract_tidas_model_record(row)
    assert not error
    Base.metadata.create_all(bind=engine)
    with SessionLocal() as db:
        db.merge(FlowRecord(flow_uuid="power", flow_name="power", flow_type="Product flow",
                            default_unit="MJ", unit_group="Units of energy"))
        db.flush()
        graph, unresolved = _build_tidas_graph_from_model_record(
            db=db, model_record=record, process_json_by_uuid={"supplier": source},
        )
        assert not unresolved
        old, user, clone = graph["nodes"]
        assert old["process_uuid"] == "supplier" and clone["process_uuid"] != "supplier"
        assert old["outputs"][0]["amount"] == source["exchanges"][0]["amount"] == 3.6
        assert clone["outputs"][0]["amount"] == 7.2
        assert graph["metadata"]["node_positions"]["clone"] == {"x": 400, "y": 200}
        edge, = graph["exchanges"]
        assert (edge["fromNode"], edge["source_port_id"], edge["target_port_id"]) == ("clone", "new-out", "in")
        assert user["inputs"][0]["source_node_id"] == "clone"
        assert edge["providerAmount"] == 7.2 and edge["consumerAmount"] == 0.5


def test_tidas_layout_fallback_places_provider_left_of_consumer() -> None:
    nodes = [
        {"id": "consumer", "inputs": [], "outputs": []},
        {"id": "provider", "inputs": [], "outputs": []},
        {"id": "middle", "inputs": [], "outputs": []},
    ]
    edges = [
        {"source": {"cell": "provider"}, "target": {"cell": "middle"}},
        {"source": {"cell": "middle"}, "target": {"cell": "consumer"}},
    ]
    positions: dict[str, dict[str, float]] = {}

    _apply_tidas_node_positions(nodes=nodes, xflow_edges=edges, positions=positions)

    assert positions["provider"]["x"] < positions["middle"]["x"] < positions["consumer"]["x"]
    assert all(node.get("position") == positions[node["id"]] for node in nodes)


def _flow_row(flow_type: str, classification: dict) -> dict:
    return {
        "flowDataSet": {
            "flowInformation": {
                "dataSetInformation": {
                    "common:UUID": f"flow-{flow_type}",
                    "name": {"baseName": {"#text": flow_type, "@xml:lang": "en"}},
                },
                "classificationInformation": classification,
            },
            "modellingAndValidation": {"LCIMethod": {"typeOfDataSet": flow_type}},
        }
    }


def test_extract_flow_record_uses_authoritative_ilcd_dataset_type() -> None:
    elementary, error = _extract_tidas_flow_record(_flow_row(
        "Elementary flow",
        {
            "common:elementaryFlowCategorization": {
                "common:category": [{"#text": "Emissions"}, {"#text": "Emissions to air"}]
            }
        },
    ))
    product, product_error = _extract_tidas_flow_record(_flow_row(
        "Product flow",
        {"common:classification": {"common:class": {"#text": "Energy carriers"}}},
    ))

    assert error is None
    assert elementary is not None
    assert elementary["flow_type"] == "Elementary flow"
    assert elementary["compartment"] == "Emissions;Emissions to air"
    assert product_error is None
    assert product is not None
    assert product["flow_type"] == "Product flow"


def test_import_contract_detects_elementary_flow_emitted_as_technosphere() -> None:
    graph = {
        "nodes": [{
            "inputs": [{"flowUuid": "elementary-1", "type": "technosphere"}],
            "outputs": [{"flowUuid": "product-1", "type": "technosphere"}],
        }]
    }

    assert _misclassified_elementary_port_uuids(graph, {"elementary-1"}) == ["elementary-1"]


@pytest.mark.parametrize("nested", [True, False])
def test_extract_model_record_reads_standard_dataset_and_xflow(nested) -> None:
    row = {
        "json": {"lifeCycleModelDataSet": {
            "lifeCycleModelInformation": {
                "dataSetInformation": {
                    "common:UUID": "model-1",
                    "name": {"baseName": {"#text": "模型", "@xml:lang": "zh"}},
                },
                "technology": {
                    "processes": {
                        "processInstance": {
                            "referenceToProcess": {"@refObjectId": "process-1"}
                        }
                    }
                },
            }
        }},
        "json_tg": {
            "xflow": {
                "nodes": [{"id": "node-1", "data": {"id": "process-1"}}],
                "edges": [{"id": "edge-1"}],
            }
        },
    }

    if not nested:
        row["json_tg"] = row["json_tg"]["xflow"]
    record, error = _extract_tidas_model_record(row)

    assert error is None
    assert record is not None
    assert record["model_uuid"] == "model-1"
    assert record["model_name"] == "模型"
    assert record["process_refs"] == ["process-1"]
    assert record["topology_empty"] is False
    assert len(record["xflow_nodes"]) == 1
    assert record["xflow_edges"] == [{"id": "edge-1"}]


def test_canvas_exchange_recovery_requires_unique_matching_process_and_flow():
    link = {"downstream_instance_id": "1", "flow_uuid": "power", "downstream_flow_uuid": "power",
            "source_exchange_id": "0", "target_exchange_id": "2"}
    record = {
        "model_instances": [
            {"instance_id": "0", "process_uuid": "provider", "output_connections": [link]},
            {"instance_id": "1", "process_uuid": "plant"},
        ],
        "xflow_nodes": [
            {"id": "consumer", "data": {"index": 1, "id": "plant"}},
            {"id": "supplier", "data": {"index": 0, "id": "provider"}},
        ],
    }
    assert _xflow_scientific_connections(record) == {("supplier", "consumer", "power", "power"): link}
    record["xflow_nodes"][1]["data"]["id"] = "different"
    assert not _xflow_scientific_connections(record)
    record["xflow_nodes"][1]["data"]["id"] = "provider"
    record["model_instances"][0]["output_connections"].append({**link, "target_exchange_id": "3"})
    assert not _xflow_scientific_connections(record)


def test_missing_canvas_edge_restores_only_unique_unoccupied_scientific_input():
    def resolve(node, direction, flow, exchange):
        return "input-0" if exchange == "0" else ""

    links = {("a", "b", "power", "power"): {"source_exchange_id": "1", "target_exchange_id": "0"}}
    restored, = _missing_scientific_edges(links, [], resolve)
    assert restored["source"]["cell"] == "a" and restored["target"]["cell"] == "b"
    assert restored["standard_connection"]["target_exchange_id"] == "0"
    for supplier in ("a", "other"):
        edge = {"fromNode": supplier, "toNode": "b", "flowUuid": "power", "targetPortId": "input-0"}
        assert not list(_missing_scientific_edges(links, [edge], resolve))
    links["other", "b", "power", "power"] = {"target_exchange_id": "0"}
    assert not list(_missing_scientific_edges(links, [], resolve))


def test_extract_model_record_preserves_standard_ilcd_connections() -> None:
    row = {
        "lifeCycleModelDataSet": {
            "lifeCycleModelInformation": {
                "quantitativeReference": {"referenceToReferenceProcess": 0},
                "dataSetInformation": {
                    "common:UUID": "model-standard",
                    "name": {"baseName": {"#text": "Standard model", "@xml:lang": "en"}},
                },
                "technology": {
                    "processes": {
                        "processInstance": [
                            {
                                "@dataSetInternalID": "0",
                                "@x": "120",
                                "@y": "240",
                                "referenceToProcess": {"@refObjectId": "process-a"},
                                "connections": {
                                    "outputExchange": {
                                        "@flowUUID": "flow-a",
                                        "downstreamProcess": {"@id": "1", "@flowUUID": "flow-a"},
                                    }
                                },
                            },
                            {
                                "@dataSetInternalID": "1",
                                "referenceToProcess": {"@refObjectId": "process-b"},
                            },
                        ]
                    }
                },
            }
        }
    }

    record, error = _extract_tidas_model_record(row)

    assert error is None
    assert record is not None
    assert record["topology_empty"] is False
    assert record["model_instances"][0]["output_connections"] == [{
        "flow_uuid": "flow-a",
        "downstream_instance_id": "1",
        "downstream_flow_uuid": "flow-a",
    }]
    assert record["model_instances"][0]["position"] == {"x": "120", "y": "240"}
    assert record["reference_instance_ids"] == ["0"]


@pytest.mark.parametrize("ids,scale,explicit,expected", [
    (["0"], 1, None, "1 item Final product"),
    (["0"], 1, "Custom service", "Custom service"),
    (["0"], 3, "3 item Final product", "3 item Final product"),
    (["0", "1"], 1, None, "1 unit"),
    (["0"], 3, None, "3 item Final product"),
    (["0"], "0.5", None, "0.5 item Final product"),
    (["0"], "NaN", None, "1 unit"),
    (["0"], "inf", None, "1 unit"),
    (["0"], 0, None, "1 unit"),
    (["0"], -1, None, "1 unit"),
    (["unknown"], 1, None, "1 unit"),
])
def test_standard_reference_unit_uses_unique_target_not_model_title(ids, scale, explicit, expected):
    record = {"model_name": "A project", "functional_unit": explicit, "reference_instance_ids": ids,
              "model_instances": [{"instance_id": "0", "multiplication_factor": scale}]}
    graph = {"functionalUnit": explicit or "1 unit", "nodes": [{
        "id": "node-tidas-instance-0", "process_uuid": "proc", "reference_product_flow_uuid": "final",
        "outputs": [{"flowUuid": "other", "name": "Other", "unit": "kg", "amount": 1},
                    {"flowUuid": "final", "name": "Final product", "unit": "item", "amount": 1}],
    }]}
    _restore_standard_reference(record, graph)
    assert graph["functionalUnit"] == expected
    if ids == ["0"]:
        assert record["reference_product"] == "Final product"
    if expected != "1 unit":
        assert record["functional_unit"] == expected
    target = graph.get("metadata", {}).get("project_preferences", {}).get("target_product")
    if expected != "1 unit" and explicit != "Custom service":
        assert target == {
            "process_uuid": "proc", "flow_uuid": "final", "quantity": float(scale),
            "quantity_mode": "functional_unit", "lock_to_functional_unit": True,
        }
    else:
        assert target is None


@pytest.mark.parametrize("location", [{"@location": "GLO"}, "GLO"])
def test_standard_process_location_is_a_code(location):
    record, error = _extract_tidas_process_record({"processDataSet": {"processInformation": {
        "dataSetInformation": {"common:UUID": "proc"},
        "geography": {"locationOfOperationSupplyOrProduction": location},
    }}})
    assert not error
    assert record["location"] == "GLO"


def test_bundle_flow_versions_are_scoped_and_immutable():
    from app.services.flow_versions import (
        bundle_flow_snapshots, create_flow_version_snapshot, flow_snapshot_content_hash,
        restore_bundle_flow_snapshots,
    )

    Base.metadata.create_all(bind=engine)
    db = SessionLocal()
    try:
        for version in ("1", "2"):
            create_flow_version_snapshot(
                db, flow_record={"flow_uuid": "snapshot-test", "flow_name": "Test",
                                 "unit_group": "Units of mass", "default_unit": "kg",
                                 "tidas_unit_group_uuid": "mass"},
                source_namespace="test", source_version=version,
            )
        db.flush()
        port = {"flowUuid": "snapshot-test", "flow_source_namespace": "test", "flow_version": "1"}
        graph = {"nodes": [{"inputs": [port], "outputs": [port]}]}
        row, = bundle_flow_snapshots(db, graph)["snapshot-test"]
        assert row["source_version"] == "1" and row["unit_group_uuid"] == "mass"
        db.rollback()
        restore_bundle_flow_snapshots(db, "snapshot-test", [row])
        db.flush()
        assert bundle_flow_snapshots(db, graph)["snapshot-test"] == [row]
        changed = {**row, "default_unit": "g"}
        with pytest.raises(ValueError, match="Invalid bundled"):
            restore_bundle_flow_snapshots(db, "snapshot-test", [changed])
        changed.pop("content_hash")
        changed["content_hash"] = flow_snapshot_content_hash(changed)
        with pytest.raises(ValueError, match="immutable"):
            restore_bundle_flow_snapshots(db, "snapshot-test", [changed])
        assert bundle_flow_snapshots(db, graph)["snapshot-test"] == [row]
    finally:
        db.rollback()
        db.close()


def test_process_name_roundtrip_preserves_localized_parts_and_honors_renames():
    from app.tidas_export import _tidas_process_name

    def localized(zh, en):
        return [{"@xml:lang": "zh", "#text": zh}, {"@xml:lang": "en", "#text": en}]

    name = {
        "baseName": localized("钢材", "Steel"),
        "treatmentStandardsRoutes": localized("电炉", "Electric furnace"),
        "mixAndLocationTypes": localized("区域", "Regional"),
        "functionalUnitFlowProperties": localized("质量", "Mass"),
    }
    row = {"processDataSet": {"processInformation": {"dataSetInformation": {
        "common:UUID": "steel", "name": name,
    }}}}
    record, error = _extract_tidas_process_record(row)
    assert not error
    assert record["process_name_en"] == "Steel; Electric furnace; Regional; Mass"
    for label in ("钢材; 电炉; 区域; 质量", record["process_name_en"]):
        assert _tidas_process_name(label, None, record) == name
    renamed = _tidas_process_name("Steel; revised", None, record)
    assert renamed["baseName"] == [{"@xml:lang": "en", "#text": "Steel; revised"}]


def test_xflow_target_converts_quantity_and_exports_the_edited_version(monkeypatch):
    from types import SimpleNamespace
    from app.tidas_export import _derive_model_functional_unit, _target_instance_factor

    monkeypatch.setattr("app.flow_unit_semantics.build_unit_reference_maps", lambda db: (
        {("mass", "g"): 0.001, ("mass", "kg"): 1}, {"mass": "kg"},
    ))
    record = {"reference_instance_ids": ["0"], "xflow_nodes": [
        {"id": "target", "data": {"index": 0, "targetAmount": 3000, "targetUnit": "g"}},
    ]}
    graph = {"nodes": [{"id": "target", "process_uuid": "p", "reference_product_flow_uuid": "b",
                        "outputs": [{"flowUuid": "b", "name": "B", "unitGroup": "mass", "unit": "kg", "amount": 2}]}]}
    _restore_xflow_target(object(), record, graph)
    assert graph["functionalUnit"] == "3 kg B"
    assert _target_instance_factor(graph) == ("target", "1.5")
    graph["functionalUnit"] = "0.5 kg B"
    assert _target_instance_factor(graph) == ("target", "0.25")
    assert _derive_model_functional_unit(SimpleNamespace(functional_unit="3 kg B"), graph) == "0.5 kg B"
    graph["functionalUnit"] = "500 g B"
    assert _target_instance_factor(graph) is None


@pytest.mark.parametrize("mode", ["custom", "functional_unit"])
def test_target_unit_survives_a_wire_roundtrip_while_science_uses_product_batches(monkeypatch, mode):
    from app.services.tidas_canvas import merge_canvas_edits
    from app.tidas_export import _build_tidas_xflow, _target_instance_factor
    from app.services.tidas_import_core import _restore_xflow_node_ids

    monkeypatch.setattr("app.tidas_export.build_unit_reference_maps", lambda db: (
        {("mass", "kg"): 1, ("mass", "g"): 0.001}, {"mass": "kg"},
    ))
    output = {"id": "out", "flowUuid": "product", "isProduct": True, "name": "product",
              "amount": 2, "unit": "kg", "unitGroup": "mass"}
    config = {"node_id": "n", "process_uuid": "p", "port_id": "out", "flow_uuid": "product",
              "quantity_mode": mode, "quantity": 3000, "unit": "g"}
    graph = {"functionalUnit": "3000 g product", "metadata": {"project_preferences": {"target_product": config}},
             "nodes": [{"id": "n", "process_uuid": "p", "name": "test", "outputs": [output]}]}
    assert _target_instance_factor(graph, object()) == ("n", "1.5")
    instances = [{"internal_id": "0", "node_id": "n", "process_uuid": "p"}]
    xflow = _build_tidas_xflow(graph, instances, "0", {("p", "Output", "out"): "0"}, {"p": "0"})
    assert xflow["nodes"][0]["id"] == "0"
    cell, = _restore_xflow_node_ids(xflow, instances)["nodes"]
    assert cell["id"] == "n"
    assert (cell["data"]["targetAmount"], cell["data"]["targetUnit"]) == (3000, "g")
    updated, edited = merge_canvas_edits(graph, [cell], [])
    assert not edited and updated["metadata"]["project_preferences"]["target_product"] == config
    cell["data"]["targetAmount"] = 1500
    _, edited = merge_canvas_edits(graph, [cell], [])
    assert edited
    config["unit"] = "unknown"
    graph["functionalUnit"] = "3000 unknown product"
    assert _target_instance_factor(graph, object()) is None


def test_instance_factor_export_uses_node_identity_and_keeps_default_for_new_nodes():
    from app.tidas_export import _instance_factor_text

    graph = {"metadata": {"tidas_instance_factors": {"supplier": 0.5, "target": 3, "invalid": "nan"}}}
    assert [_instance_factor_text(graph, node) for node in ("target", "new", "supplier", "invalid")] == [
        "3", "1", "0.5", "1",
    ]


def test_xflow_reused_process_is_materialized_as_unique_node_instance() -> None:
    Base.metadata.create_all(bind=engine)
    db = SessionLocal()
    try:
        source_uuid = "process-reused"
        source_json = {
            "process_uuid": source_uuid,
            "process_name": "Reused process",
            "exchanges": [],
        }
        db.add(ReferenceProcess(
            process_uuid=source_uuid,
            process_name="Reused process",
            process_type="unit_process",
            process_json=source_json,
            import_mode="locked",
        ))
        db.flush()

        graph, unresolved = _build_tidas_graph_from_xflow_record(
            db=db,
            model_record={
                "model_uuid": "model-reused",
                "model_name": "Repeated process model",
                "xflow_nodes": [
                    {"id": "0", "data": {"id": source_uuid}},
                    {"id": "2", "data": {"id": source_uuid}},
                ],
                "xflow_edges": [],
            },
            process_json_by_uuid={source_uuid: source_json},
            display_lang="en",
            allocation_policy="quantity",
        )

        assert graph is not None
        assert unresolved == []
        process_uuids = [node["process_uuid"] for node in graph["nodes"]]
        assert process_uuids[0] == source_uuid
        assert process_uuids[1] != source_uuid
        assert len(set(process_uuids)) == 2
        db.flush()
        alias = db.get(ReferenceProcess, process_uuids[1])
        assert alias is not None
        assert alias.source_process_uuid == source_uuid
        assert alias.process_json["source_process_uuid"] == source_uuid
    finally:
        db.rollback()
        db.close()


def test_standard_categories_override_legacy_compartment_and_preserve_level_order():
    row = _flow_row("Elementary flow", {})
    info = row["flowDataSet"]["flowInformation"]
    info["compartment"] = "water"
    info["dataSetInformation"]["classificationInformation"] = {
        "common:elementaryFlowCategorization": [{"common:category": [
            {"@level": "1", "#text": "Emissions to air"},
            {"@level": "0", "#text": "Emissions"},
        ]}],
    }
    record, error = _extract_tidas_flow_record(row)
    assert not error and record["compartment"] == "Emissions;Emissions to air"


def test_native_flow_compartment_survives_without_classification():
    record, error = _extract_tidas_flow_record({"flowDataSet": {"flowInformation": {
        "dataSetInformation": {"common:UUID": "air-flow"}, "compartment": "air",
    }}})
    assert not error and record["compartment"] == "air"


def test_calorific_flow_property_resolves_to_energy_default() -> None:
    flow_dataset = {
        "flowProperties": {
            "flowProperty": {
                "referenceToFlowPropertyDataSet": {
                    "common:shortDescription": {
                        "#text": "Net calorific value",
                        "@xml:lang": "en",
                    }
                }
            }
        }
    }

    assert _infer_unit_defaults_from_flow_dataset(flow_dataset) == ("MJ", "Units of energy")


def test_flow_unit_inference_uses_only_quantitative_reference_property() -> None:
    flow_dataset = {
        "flowInformation": {
            "quantitativeReference": {"referenceToReferenceFlowProperty": "0"},
        },
        "flowProperties": {
            "flowProperty": [
                {
                    "@dataSetInternalID": "0",
                    "referenceToFlowPropertyDataSet": {
                        "@refObjectId": "mass-property",
                        "common:shortDescription": {"#text": "Mass", "@xml:lang": "en"},
                    },
                },
                {
                    "@dataSetInternalID": "1",
                    "referenceToFlowPropertyDataSet": {
                        "@refObjectId": "calorific-property",
                        "common:shortDescription": {"#text": "Net calorific value", "@xml:lang": "en"},
                    },
                },
            ]
        },
    }

    assert _infer_unit_defaults_from_flow_dataset(flow_dataset) == ("kg", "Units of mass")


def test_normalize_exchange_uses_only_explicit_allocation_factor() -> None:
    reference = _normalize_exchange({
        "flow_uuid": "flow-1",
        "direction": "output",
        "is_reference_flow": True,
    })
    allocated = _normalize_exchange({
        "flow_uuid": "flow-2",
        "direction": "output",
        "allocationFactor": 0.25,
    })
    marker_only = _normalize_exchange({
        "flow_uuid": "flow-3",
        "direction": "output",
        "productOutput": True,
    })

    assert reference["isProduct"] is True
    assert allocated["isProduct"] is True
    assert allocated["allocationFactor"] == 0.25
    assert marker_only["isProduct"] is False


def _allocated_output(internal_id: str, flow_uuid: str, fraction: float, unit_group: str) -> dict:
    return {
        "exchange_internal_id": internal_id,
        "flow_uuid": flow_uuid,
        "direction": "output",
        "flow_type": "Product flow",
        "unit_group": unit_group,
        "amount": 10.0,
        "tidasAllocationPresent": True,
        "tidasAllocatedFraction": fraction,
    }


def test_normalize_exchange_preserves_standard_tidas_allocated_fraction() -> None:
    exchange = _normalize_exchange({
        "flow_uuid": "flow-1",
        "exchangeDirection": "Output",
        "allocations": {"allocation": {"@allocatedFraction": "25"}},
    })

    assert exchange["tidasAllocatedFraction"] == 25.0
    assert exchange["tidasAllocationPresent"] is True
    assert exchange["allocationFactor"] is None


def test_same_group_import_policy_selects_quantity_or_tidas_factors() -> None:
    for policy, expected_method in (("quantity", "quantity"), ("tidas", "manual_factor")):
        exchanges = [
            _allocated_output("1", "flow-a", 1, "Units of mass"),
            _allocated_output("2", "flow-b", 3, "Units of mass"),
        ]

        _mark_reference_product_exchange(
            process_uuid="process-1",
            process_json={"reference_flow_internal_id": "1"},
            exchanges=exchanges,
            allocation_policy=policy,
        )

        assert [row["isProduct"] for row in exchanges] == [True, True]
        assert {row["allocationBasis"]["method"] for row in exchanges} == {expected_method}
        if policy == "tidas":
            assert [row["allocationFactor"] for row in exchanges] == [0.25, 0.75]
        else:
            assert [row["allocationFactor"] for row in exchanges] == [None, None]


def test_graph_materialization_does_not_mutate_raw_process_exchanges() -> None:
    raw_exchanges = [
        _allocated_output("1", "flow-a", 1, "Units of mass"),
        _allocated_output("2", "flow-b", 3, "Units of mass"),
    ]

    graph_exchanges, reference_flow_uuid, _warnings = _materialize_process_exchanges_for_graph(
        process_uuid="process-1",
        process_json={"reference_flow_internal_id": "1"},
        exchanges=raw_exchanges,
        allocation_policy="tidas",
    )

    assert reference_flow_uuid == "flow-a"
    assert all("isProduct" not in row for row in raw_exchanges)
    assert all("allocationBasis" not in row for row in raw_exchanges)
    assert [row["isProduct"] for row in graph_exchanges] == [True, True]
    assert [row["allocationFactor"] for row in graph_exchanges] == [0.25, 0.75]


def test_cross_group_import_requires_complete_tidas_factors() -> None:
    exchanges = [
        _allocated_output("1", "flow-a", 2, "Units of mass"),
        _allocated_output("2", "flow-b", 3, "Units of energy"),
    ]

    _, warnings = _mark_reference_product_exchange(
        process_uuid="process-1",
        process_json={"reference_flow_internal_id": "1"},
        exchanges=exchanges,
        allocation_policy="quantity",
    )

    assert [row["allocationFactor"] for row in exchanges] == [0.4, 0.6]
    assert any("required automatically" in warning for warning in warnings)

    exchanges[1]["tidasAllocatedFraction"] = None
    with pytest.raises(TidasAllocationImportError):
        _mark_reference_product_exchange(
            process_uuid="process-1",
            process_json={"reference_flow_internal_id": "1"},
            exchanges=exchanges,
            allocation_policy="quantity",
        )


def test_allocated_non_product_exchange_is_not_defined_as_product() -> None:
    reference = _allocated_output("1", "flow-a", 1, "Units of mass")
    elementary = {
        "exchange_internal_id": "2",
        "flow_uuid": "flow-emission",
        "direction": "output",
        "flow_type": "Elementary flow",
        "unit_group": "Units of mass",
        "tidasAllocatedFraction": 1,
    }

    _mark_reference_product_exchange(
        process_uuid="process-1",
        process_json={"reference_flow_internal_id": "1"},
        exchanges=[reference, elementary],
        allocation_policy="tidas",
    )

    assert reference["isProduct"] is True
    assert elementary["isProduct"] is False


def test_adapt_editable_tidas_copy_to_clone():
    import json
    from pathlib import Path
    from pydantic import ValidationError

    graph = json.loads((Path(__file__).parent / "fixtures/project_cases/chain_two_processes/case.json").read_bytes())["graph"]
    graph["nodes"][0].update(mode="balanced", lci_role="foreground", import_mode="editable_tidas_copy")
    snapshot = json.loads(json.dumps(graph))

    result = _adapt_embedded_nebula_graph(graph, validate_bindings=True)
    assert isinstance(result, dict)
    first = result["nodes"][0]
    assert first["mode"] == "balanced"
    assert not first.get("lci_role")
    assert first["import_mode"] == "editable_clone"
    assert graph == snapshot

    bad = json.loads((Path(__file__).parent / "fixtures/project_cases/chain_two_processes/case.json").read_bytes())["graph"]
    bad["nodes"][0].update(mode="balanced", lci_role="bogus_role")
    with pytest.raises(ValidationError):
        _adapt_embedded_nebula_graph(bad, validate_bindings=True)
