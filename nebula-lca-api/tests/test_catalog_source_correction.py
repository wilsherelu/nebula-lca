from importlib import import_module

import pytest
from app import solver_adapter
from app.main import _graph_with_solver_unit_defaults, to_tiangong_like
from app.models import ReferenceProcess, FlowRecord
from app.schemas import FlowPort
from app.services.reference_catalog import _build_imported_process_ports
from test_ef31_sparse_lcia_runtime import _db_session, _seed_lci_vector, _graph


@pytest.mark.parametrize("compartment,direction,amount,expected", [
    ("natural resource / in air", "input", -1.0596941621236358, -1.0596941621236358),
    ("natural resource", "input", 0.2, 0.2),
    ("water", "output", -0.4, -0.4),
    ("air", "input", 2, -2),
    ("air", "input", -2, 2),
    ("water", "output", -0.25, -0.25),
])
def test_signed_catalog_exchange_and_manual_port(compartment, direction, amount, expected):
    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        db.get(FlowRecord, "flow-co2").compartment = compartment
        ex = dict(flow_uuid="flow-co2", direction=direction, amount=amount,
                  flow_type="Elementary flow", exchange_internal_id=0)
        db.add(ReferenceProcess(process_uuid="unit", process_name="unit", process_type="unit_process",
                                process_json={"exchanges": [ex]}))
        db.flush()
        inputs, outputs = _build_imported_process_ports(exchanges=[ex], flow_meta_by_uuid={})
        assert (inputs + outputs)[0].data_set_internal_id == "0"
        graph = _graph()
        node = graph.nodes[0]
        node.node_kind = "unit_process"
        node.process_uuid = "unit"
        source = FlowPort(id="source", flowUuid="flow-co2", name="CO2", unit="kg",
                          unitGroup="mass", amount=amount, type="biosphere", direction=direction,
                          metadata={"data_set_internal_id": 0})
        rows = getattr(node, direction + "s")
        rows.append(source)
        if amount == -0.25:
            rows.append(source.model_copy(update={"id": "manual", "metadata": None, "amount": -0.5}))
        def normalize():
            return _graph_with_solver_unit_defaults(
                db=db, graph=graph, unit_factor_by_group_and_name={("mass", "kg"): 1},
                reference_unit_by_group={"mass": "kg"})
        normalized = normalize()
        result = [p.amount for p in getattr(normalized.nodes[0], direction + "s") if p.type == "biosphere"]
        assert result == ([expected, 0.5] if amount == -0.25 else [expected])
        assert source.amount == amount and source.direction == direction
        snapshot = to_tiangong_like(normalized, flow_type_by_uuid={"flow-co2": "Elementary flow",
                                    "product-flow": "Product flow"}, flow_source_by_uuid={})
        solver_adapter._ensure_embedded_solver_core()
        matrices = import_module("app.core.matrix_builder").build_matrices_from_snapshot(snapshot)
        assert matrices["B"]["rows"] == ["flow-co2"]
        total = matrices["B"]["data"][0]["value"]
        assert total == (0.25 if amount == -0.25 else expected)
        if amount == -1.0596941621236358:
            assert -total == 1.0596941621236358
            source.metadata = {"data_set_internal_id": "unmatched"}
            assert normalize().nodes[0].inputs[0].amount == abs(amount)
            # A returned package reindexes scientific exchanges but records the
            # original editor port as source_exchange_id during normalization.
            db.get(ReferenceProcess, "unit").process_json = {
                "exchanges": [{**ex, "exchange_internal_id": "3", "source_exchange_id": source.id}],
            }
            db.flush()
            source.metadata = {"data_set_internal_id": "37"}
            assert normalize().nodes[0].inputs[0].amount == amount
            source.metadata = None
            assert normalize().nodes[0].inputs[0].amount == abs(amount)
    finally:
        db.close()
        engine.dispose()


def test_signed_background_inventory_is_not_reoriented():
    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        graph = _graph()
        graph.nodes[0].inputs.append(FlowPort(
            id="signed", flowUuid="flow-co2", name="CO2", unit="kg", unitGroup="mass",
            amount=-7, direction="input", type="biosphere", metadata={"data_set_internal_id": 0},
        ))
        normalized = _graph_with_solver_unit_defaults(
            db=db, graph=graph, unit_factor_by_group_and_name={("mass", "kg"): 1},
            reference_unit_by_group={"mass": "kg"})
        assert normalized.nodes[0].inputs[0].amount == -7
    finally:
        db.close()
        engine.dispose()
