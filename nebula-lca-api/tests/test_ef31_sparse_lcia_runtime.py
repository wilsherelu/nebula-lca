"""Tests for direct sparse EF 3.1 LCIA over compressed LCI vectors."""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

import pytest
from openpyxl import Workbook
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.lci_vector_codec import pack_lci_vector
from app.models import (
    Base,
    FlowRecord,
    LciBiosphereFlowKey,
    LciProcessVector,
    LciVectorAxis,
    ReferenceProcess,
    UnitDefinition,
    UnitGroup,
)
from app.schema_maintenance import ensure_lci_exchange_matrix_table
from app.schemas import FlowPort, HybridEdge, HybridGraph, HybridNode
from app.services.ef31_sparse_lcia_runtime import (
    load_active_ef31_sparse_runtime,
    try_run_direct_sparse_lcia,
    try_run_hybrid_sparse_lcia,
)


def _db_session():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    ensure_lci_exchange_matrix_table(engine)
    Session = sessionmaker(bind=engine)
    db = Session()
    return db, engine


def _write_runtime(root: Path, *, include_ch4: bool = True) -> None:
    root.mkdir(parents=True, exist_ok=True)
    flows = [("flow-co2", "Carbon dioxide")]
    if include_ch4:
        flows.append(("flow-ch4", "Methane"))
    with (root / "flow_index.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, delimiter=";")
        writer.writerow(["flow_index", "FlowUUID", "FlowName"])
        for idx, row in enumerate(flows):
            writer.writerow([idx, row[0], row[1]])
    with (root / "indicator_index.csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle, delimiter=";")
        writer.writerow(["indicator_index", "method_en", "method_zh", "indicator_en", "indicator_zh", "ecoinvent_category"])
        writer.writerow([0, "EF v3.1", "EF v3.1", "Climate change", "Climate change", "Climate change"])
    with (root / "lcia_factors.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, delimiter=";")
        writer.writerow(["row", "column", "coefficient"])
        writer.writerow([0, 0, 1.0])
        if include_ch4:
            writer.writerow([0, 1, 25.0])


def _seed_lci_vector(db) -> None:
    db.add(UnitGroup(name="mass", reference_unit="kg"))
    db.add(UnitDefinition(unit_group="mass", unit_name="kg", factor_to_reference=1.0, is_reference=True))
    db.add(FlowRecord(flow_uuid="product-flow", flow_name="product", flow_type="product_flow", default_unit="kg", unit_group="mass"))
    db.add(FlowRecord(flow_uuid="flow-co2", flow_name="Carbon dioxide", flow_type="elementary_flow", default_unit="kg", unit_group="mass", compartment="air"))
    db.add(FlowRecord(flow_uuid="flow-ch4", flow_name="Methane", flow_type="elementary_flow", default_unit="kg", unit_group="mass", compartment="air"))
    db.add(
        ReferenceProcess(
            process_uuid="proc-lci",
            process_name="LCI process",
            process_type="lci_dataset",
            reference_flow_uuid="product-flow",
            process_json={
                "reference_product_amount": 1.0,
                "reference_product_unit": "kg",
            },
        )
    )
    co2_key = LciBiosphereFlowKey(flow_uuid="flow-co2", compartment="air", subcompartment="", direction="output", canonical_unit="kg")
    ch4_key = LciBiosphereFlowKey(flow_uuid="flow-ch4", compartment="air", subcompartment="", direction="output", canonical_unit="kg")
    db.add_all([co2_key, ch4_key])
    db.flush()
    packed = pack_lci_vector([int(co2_key.flow_key_id), int(ch4_key.flow_key_id)], [1.0, 0.1])
    db.add(
        LciProcessVector(
            process_uuid="proc-lci",
            nnz=packed.nnz,
            flow_key_ids_blob=packed.flow_key_ids_blob,
            amounts_blob=packed.amounts_blob,
            checksum=packed.checksum,
            source="test",
            source_package_version="test",
        )
    )
    db.commit()


def _seed_uncompressed_lci_vector(db) -> None:
    db.add(UnitGroup(name="mass", reference_unit="kg"))
    db.add(UnitDefinition(unit_group="mass", unit_name="kg", factor_to_reference=1.0, is_reference=True))
    db.add(FlowRecord(flow_uuid="product-flow", flow_name="product", flow_type="product_flow", default_unit="kg", unit_group="mass"))
    db.add(FlowRecord(flow_uuid="flow-co2", flow_name="Carbon dioxide", flow_type="elementary_flow", default_unit="kg", unit_group="mass", compartment="air"))
    db.add(
        ReferenceProcess(
            process_uuid="proc-lci",
            process_name="LCI process",
            process_type="lci_dataset",
            reference_flow_uuid="product-flow",
            process_json={
                "reference_product_amount": 1.0,
                "reference_product_unit": "kg",
            },
        )
    )
    co2_key = LciBiosphereFlowKey(flow_uuid="flow-co2", compartment="air", subcompartment="", direction="output", canonical_unit="kg")
    db.add(co2_key)
    db.flush()
    packed = pack_lci_vector([int(co2_key.flow_key_id)], [1.0], compression_level=0)
    db.add(
        LciProcessVector(
            process_uuid="proc-lci",
            nnz=packed.nnz,
            flow_key_ids_blob=packed.flow_key_ids_blob,
            amounts_blob=packed.amounts_blob,
            compression=packed.compression,
            checksum=packed.checksum,
            source="test",
            source_package_version="test",
        )
    )
    db.commit()


def _graph(amount: float = 1.0) -> HybridGraph:
    return HybridGraph(
        functionalUnit=f"{amount} kg product",
        nodes=[
            HybridNode(
                id="node-lci",
                node_kind="lci_dataset",
                mode="normalized",
                process_uuid="proc-lci",
                name="LCI process",
                location="GLO",
                reference_product="product",
                inputs=[],
                outputs=[
                    FlowPort(
                        id="out-product",
                        flowUuid="product-flow",
                        name="product",
                        unit="kg",
                        unitGroup="mass",
                        amount=amount,
                        type="technosphere",
                        direction="output",
                        isProduct=True,
                    )
                ],
            )
        ],
        exchanges=[],
    )


def test_saved_inventory_detects_revision_checksum_and_missing_vector():
    from app.services.lci_runtime import bind_linked_inventory, linked_inventory_changed

    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        graph = _graph(amount=2.0)
        vector = db.get(LciProcessVector, "proc-lci")
        assert not linked_inventory_changed(db, graph)  # no revision in legacy saves
        bind_linked_inventory(db, graph)
        assert not linked_inventory_changed(db, graph)
        vector.source_package_version = "second"
        db.flush()
        assert linked_inventory_changed(db, graph)
        bind_linked_inventory(db, graph)
        assert not linked_inventory_changed(db, graph)
        vector.checksum = "0" * 64
        db.flush()
        assert linked_inventory_changed(db, graph)
        bind_linked_inventory(db, graph)
        db.delete(vector)
        db.flush()
        assert linked_inventory_changed(db, graph)
    finally:
        db.close()
        engine.dispose()


def test_tiangong_background_is_pinned_once_in_self_contained_exports():
    from app.main import _has_ecoinvent_lcia_content
    from app.services.lci_runtime import expand_lci_vectors_into_graph
    from app.tidas_export import _with_bundled_inventory

    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        vector = db.get(LciProcessVector, "proc-lci")
        graph = _graph(amount=2.0)
        raw = graph.model_dump(mode="json", by_alias=True)
        vector.source = "ecoinvent_3.11"
        db.flush()
        assert _has_ecoinvent_lcia_content(graph, db)
        assert _with_bundled_inventory(db, raw, "self_contained") is raw
        vector.source = "tiangong"
        db.flush()
        assert not _has_ecoinvent_lcia_content(graph, db)
        assert _with_bundled_inventory(db, raw, "platform_light") is raw
        pinned = _with_bundled_inventory(db, raw, "self_contained")
        assert len(raw["nodes"][0]["outputs"]) == 1
        assert pinned["metadata"]["tidas_inventory_revisions"]["node-lci"]["version"] == "test"
        restored = HybridGraph.model_validate(pinned)
        assert [p.amount for p in restored.nodes[0].outputs] == [2, 2, 0.2]
        assert expand_lci_vectors_into_graph(db, restored).expanded_port_count == 0
        db.delete(vector)
        db.flush()
        assert not expand_lci_vectors_into_graph(db, restored).missing_vectors
        assert expand_lci_vectors_into_graph(db, graph).missing_vectors == ["proc-lci"]
    finally:
        db.close()
        engine.dispose()


@pytest.mark.parametrize("compartment,amount,expected_input,expected_output", [
    ("Air; urban", 1, -1, 1),
    ("emissions/water", -2, -2, 2),
    ("Natural resources, water", 3, 3, -3),
    ("land use/land transformation", -2, 2, -2),
    (None, -4, None, None),
])
def test_foreground_direction_uses_compartment(compartment, amount, expected_input, expected_output):
    from app.main import _foreground_elementary_amount

    assert _foreground_elementary_amount(amount, "input", compartment) == expected_input
    assert _foreground_elementary_amount(amount, "output", compartment) == expected_output


def test_repeated_inventory_keys_survive_legacy_reads_and_sync():
    from types import SimpleNamespace
    from app.api.data_platforms import _upsert_lci_vector
    from app.services.lci_runtime import load_process_vectors

    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        key = db.query(LciBiosphereFlowKey).filter_by(flow_uuid="flow-co2").one().flow_key_id
        legacy = pack_lci_vector([key] * 3, [1e16, 1.0, -1e16])
        row = db.get(LciProcessVector, "proc-lci")
        row.nnz = legacy.nnz
        row.flow_key_ids_blob = legacy.flow_key_ids_blob
        row.amounts_blob = legacy.amounts_blob
        row.checksum = legacy.checksum
        db.flush()
        assert load_process_vectors(db, ["proc-lci"])["proc-lci"] == {key: 1.0}
        assert row.nnz == 3

        base = {"flow_uuid": "flow-co2", "unit": "kg", "compartment": "air", "direction": "output"}
        items = [{**base, "amount": n} for n in (1.0, 2.0, -0.5)]
        items.extend([{**base, "amount": 4.0, "direction": "input"},
                      {**base, "amount": 5.0, "unit": "g"},
                      {**base, "amount": 6.0, "compartment": "water"}])
        for ordered in (items, items[::-1]):
            assert _upsert_lci_vector(db, account=SimpleNamespace(platform="tiangong"),
                                      process_uuid="proc-lci", vector_payload={"items": ordered}, warnings=[])
            db.flush()
            assert row.nnz == 4
            assert sorted(load_process_vectors(db, ["proc-lci"])["proc-lci"].values()) == [2.5, 4, 5, 6]
    finally:
        db.close()
        engine.dispose()


def test_sparse_inventory_combines_grams_and_kilograms_before_characterization(tmp_path: Path) -> None:
    from app.services.ef31_sparse_lcia_runtime import InventoryUnitError, characterize_inventory

    _write_runtime(tmp_path)
    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        runtime = load_active_ef31_sparse_runtime(runtime_root=tmp_path)
        kg = db.query(LciBiosphereFlowKey).filter_by(flow_uuid="flow-co2").one()
        grams = LciBiosphereFlowKey(flow_uuid="flow-co2", direction="output", canonical_unit="g")
        db.add(grams)
        db.add(UnitDefinition(unit_group="mass", unit_name="g", factor_to_reference=0.001, is_reference=False))
        db.flush()
        inventory = {kg.flow_key_id: 1, grams.flow_key_id: 500}
        assert characterize_inventory(db, inventory, runtime)["values"] == [1.5]
        grams.canonical_unit = "kWh"
        db.flush()
        with pytest.raises(InventoryUnitError, match="kWh to kg"):
            characterize_inventory(db, inventory, runtime)
    finally:
        db.close()
        engine.dispose()


@pytest.mark.parametrize("compression_level", [0, 1])
@pytest.mark.parametrize("shared_axis", [False, True])
def test_inventory_checksum_covers_decodable_amounts_and_keys(compression_level, shared_axis):
    from app.services.lci_runtime import InventoryChecksumMismatch, load_process_vectors
    from app.tidas_export import _with_bundled_inventory

    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        vector = db.get(LciProcessVector, "proc-lci")
        vector.source = "tiangong"
        original = load_process_vectors(db, ["proc-lci"])
        keys = sorted(original["proc-lci"])
        packed = pack_lci_vector(keys, [1.0, 0.1], compression_level=compression_level)
        vector.compression = packed.compression
        vector.amounts_blob = packed.amounts_blob
        if shared_axis:
            axis = LciVectorAxis(nnz=2, flow_key_ids_blob=packed.flow_key_ids_blob,
                                 compression=packed.compression, checksum="synthetic")
            db.add(axis)
            db.flush()
            vector.axis_id = axis.axis_id
            vector.flow_key_ids_blob = None
        else:
            vector.flow_key_ids_blob = packed.flow_key_ids_blob
        db.flush()
        assert load_process_vectors(db, ["proc-lci"]) == original
        vector.amounts_blob = pack_lci_vector(keys, [10.0, 0.1], compression_level=compression_level).amounts_blob
        db.flush()
        with pytest.raises(InventoryChecksumMismatch):
            _with_bundled_inventory(db, _graph(amount=2.0).model_dump(mode="json"), "self_contained")
        vector.amounts_blob = packed.amounts_blob
        changed = pack_lci_vector([101, 102], [1.0, 0.1], compression_level=compression_level)
        if shared_axis:
            axis.flow_key_ids_blob = changed.flow_key_ids_blob
        else:
            vector.flow_key_ids_blob = changed.flow_key_ids_blob
        db.flush()
        with pytest.raises(InventoryChecksumMismatch):
            load_process_vectors(db, ["proc-lci"])
        vector.checksum = None
        db.flush()
        assert load_process_vectors(db, ["proc-lci"])["proc-lci"] == {101: 1.0, 102: 0.1}
    finally:
        db.close()
        engine.dispose()


@pytest.mark.parametrize("damage", ["inline", "axis", "axis_length", "axis_conflict", "axis_blob", "amounts"])
def test_invalid_inventory_vector_blocks_calculation_and_export(tmp_path: Path, damage: str) -> None:
    from app.services.lci_runtime import InvalidInventoryVector, load_process_vectors
    from app.tidas_export import _with_bundled_inventory

    _write_runtime(tmp_path)
    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        vector = db.get(LciProcessVector, "proc-lci")
        vector.source = "tiangong"
        original = load_process_vectors(db, ["proc-lci"])
        axis = LciVectorAxis(nnz=vector.nnz, flow_key_ids_blob=vector.flow_key_ids_blob, checksum="synthetic")
        db.add(axis)
        db.flush()
        vector.axis_id = axis.axis_id
        vector.flow_key_ids_blob = None
        db.flush()
        assert load_process_vectors(db, ["proc-lci"]) == original
        if damage == "inline":
            vector.axis_id = None
        elif damage == "axis":
            vector.axis_id = axis.axis_id + 1
        elif damage == "axis_length":
            axis.nnz = 1
            axis.flow_key_ids_blob = pack_lci_vector([1], [1.0]).flow_key_ids_blob
        elif damage == "axis_conflict":
            vector.flow_key_ids_blob = pack_lci_vector([101, 102], [1.0, 0.1]).flow_key_ids_blob
        elif damage == "axis_blob":
            axis.flow_key_ids_blob = b"invalid"
        else:
            vector.amounts_blob = b"invalid"
        db.flush()
        graph = _graph(amount=2.0)
        with pytest.raises(InvalidInventoryVector) as error:
            try_run_direct_sparse_lcia(db=db, graph=graph, lcia_methods=["EF v3.1"], runtime_root=tmp_path)
        assert error.value.details["process_uuids"] == ["proc-lci"]
        with pytest.raises(InvalidInventoryVector):
            _with_bundled_inventory(db, graph.model_dump(mode="json", by_alias=True), "self_contained")
    finally:
        db.close()
        engine.dispose()


def test_incomplete_flow_index_blocks_partial_inventory_and_export(tmp_path: Path) -> None:
    from app.services.lci_runtime import MissingInventoryFlowKeys
    from app.tidas_export import _with_bundled_inventory

    _write_runtime(tmp_path)
    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        db.get(LciProcessVector, "proc-lci").source = "tiangong"
        key = db.query(LciBiosphereFlowKey).order_by(LciBiosphereFlowKey.flow_key_id).first()
        missing_id = key.flow_key_id
        db.delete(key)
        db.flush()
        graph = _graph(amount=2.0)
        with pytest.raises(MissingInventoryFlowKeys) as direct:
            try_run_direct_sparse_lcia(db=db, graph=graph, lcia_methods=["EF v3.1"], runtime_root=tmp_path)
        assert direct.value.ids == [missing_id]
        raw = graph.model_dump(mode="json", by_alias=True)
        with pytest.raises(MissingInventoryFlowKeys) as export:
            _with_bundled_inventory(db, raw, "self_contained")
        assert export.value.ids == [missing_id]
        assert _with_bundled_inventory(db, raw, "platform_light") is raw
    finally:
        db.close()
        engine.dispose()


def test_direct_sparse_lcia_scales_lci_vector_by_demand(tmp_path: Path) -> None:
    runtime_root = tmp_path / "runtime"
    _write_runtime(runtime_root)
    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        runtime = load_active_ef31_sparse_runtime(runtime_root=runtime_root)
        assert runtime is not None

        result = try_run_direct_sparse_lcia(
            db=db,
            graph=_graph(amount=2.0),
            lcia_methods=["EF v3.1"],
            runtime_root=runtime_root,
        )

        assert result is not None
        solver_output = result.solver_output
        assert solver_output["lci_vector_runtime"]["mode"] == "direct_sparse_ef31_v1"
        assert solver_output["process_index"] == ["proc-lci"]
        assert solver_output["values"] == [[7.0]]
        assert solver_output["summary"]["missing_ef31_flow_count"] == 0
    finally:
        db.close()
        engine.dispose()


@pytest.mark.parametrize("reference,unit,co2_unit,expected", [
    (1.0, "kg", "kg", [7.5, 3.5]),
    (2.0, "kg", "kg", [4.0, 1.75]),
    (2000.0, "g", "kg", [4.0, 1.75]),
    (2000.0, "g", "g", [3.001, 1.2505]),
])
def test_hybrid_sparse_lcia_keeps_terminal_lci_vectors_compressed(tmp_path: Path, reference, unit, co2_unit, expected, monkeypatch) -> None:
    runtime_root = tmp_path / "runtime-hybrid"
    _write_runtime(runtime_root)
    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        db.get(ReferenceProcess, "proc-lci").process_json = {
            "reference_product_amount": reference, "reference_product_unit": unit,
        }
        db.query(LciBiosphereFlowKey).filter_by(flow_uuid="flow-co2").one().canonical_unit = co2_unit
        db.add(UnitDefinition(unit_group="mass", unit_name="g", factor_to_reference=0.001, is_reference=False))
        db.add(FlowRecord(
            flow_uuid="foreground-product",
            flow_name="foreground product",
            flow_type="product_flow",
            default_unit="kg",
            unit_group="mass",
        ))
        db.commit()
        graph = HybridGraph(
            functionalUnit="1 kg foreground product",
            nodes=[
                HybridNode(
                    id="node-foreground",
                    node_kind="unit_process",
                    mode="balanced",
                    process_uuid="proc-foreground",
                    name="Foreground",
                    location="GLO",
                    reference_product="foreground product",
                    inputs=[FlowPort(
                        id="in-lci",
                        flowUuid="product-flow",
                        name="product",
                        unit="kg",
                        unitGroup="mass",
                        amount=2.0,
                        type="technosphere",
                        direction="input",
                    )],
                    outputs=[
                        FlowPort(
                            id="out-foreground",
                            flowUuid="foreground-product",
                            name="foreground product",
                            unit="kg",
                            unitGroup="mass",
                            amount=1.0,
                            type="technosphere",
                            direction="output",
                            isProduct=True,
                        ),
                        FlowPort(
                            id="out-direct-co2",
                            flowUuid="flow-co2",
                            name="Carbon dioxide",
                            unit="kg",
                            unitGroup="mass",
                            amount=0.5,
                            type="biosphere",
                            direction="output",
                        ),
                    ],
                ),
                _graph().nodes[0],
            ],
            exchanges=[HybridEdge(
                id="edge-lci",
                fromNode="node-lci",
                toNode="node-foreground",
                sourceHandle="out:out-product",
                targetHandle="in:in-lci",
                sourcePortId="out-product",
                targetPortId="in-lci",
                flowUuid="product-flow",
                flowName="product",
                quantityMode="single",
                amount=2.0,
                unit="kg",
                type="technosphere",
            )],
        )

        from app.services import ef31_sparse_lcia_runtime as sparse
        original = sparse.apply_elementary_mappings_to_snapshot

        def check_native(snapshot, *, preserve_native_uuids):
            assert "flow-co2" in preserve_native_uuids
            return original(snapshot, preserve_native_uuids=preserve_native_uuids)

        monkeypatch.setattr(sparse, "apply_elementary_mappings_to_snapshot", check_native)
        result = try_run_hybrid_sparse_lcia(
            db=db,
            graph=graph,
            lcia_methods=["EF v3.1"],
            flow_type_by_uuid={
                "foreground-product": "product_flow",
                "product-flow": "product_flow",
                "flow-co2": "elementary_flow",
            },
            runtime_root=runtime_root,
        )

        assert result is not None
        output = result.solver_output
        assert output["lci_vector_runtime"]["mode"] == "hybrid_sparse_ef31_v1"
        assert output["lci_vector_runtime"]["materialized_port_count"] == 0
        assert output["process_index"] == ["proc-foreground", "proc-lci"]
        assert output["values"][0] == pytest.approx(expected)
        basis, = output["lci_vector_runtime"]["provenance"]
        assert basis["reference_unit"] == unit and basis["reference_amount"] == reference
        assert basis["scale"] == (1.0 if reference == 1.0 else 0.5)
        assert output["summary"]["elementary_flow_count"] == 2
    finally:
        db.close()
        engine.dispose()


def test_direct_sparse_lcia_skips_manual_lci_nodes(tmp_path: Path) -> None:
    runtime_root = tmp_path / "runtime"
    _write_runtime(runtime_root)
    db, engine = _db_session()
    try:
        graph = _graph()
        graph.nodes[0].process_uuid = "lci_manual_001"

        result = try_run_direct_sparse_lcia(
            db=db,
            graph=graph,
            lcia_methods=["EF v3.1"],
            runtime_root=runtime_root,
        )

        assert result is None
    finally:
        db.close()
        engine.dispose()


def test_direct_sparse_lcia_reports_missing_cf_flows(tmp_path: Path) -> None:
    runtime_root = tmp_path / "runtime-missing"
    _write_runtime(runtime_root, include_ch4=False)
    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        result = try_run_direct_sparse_lcia(
            db=db,
            graph=_graph(amount=1.0),
            lcia_methods=["EF v3.1"],
            runtime_root=runtime_root,
        )

        assert result is not None
        solver_output = result.solver_output
        assert solver_output["values"] == [[1.0]]
        assert solver_output["missing_ef31_flow_uuids"] == ["flow-ch4"]
        assert solver_output["missing_ef31_flows"][0]["amount"] == 0.1
    finally:
        db.close()
        engine.dispose()


def test_direct_sparse_lcia_merges_desktop_baseline_runtime(monkeypatch, tmp_path: Path) -> None:
    runtime_root = tmp_path / "runtime-active"
    _write_runtime(runtime_root, include_ch4=False)
    bundle_root = tmp_path / "bundle"
    _write_runtime(bundle_root / "solver-data" / "EF3.1", include_ch4=True)
    monkeypatch.setattr(sys, "_MEIPASS", str(bundle_root), raising=False)
    monkeypatch.setattr("app.services.ef31_sparse_lcia_runtime.settings.desktop_mode", True)

    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        result = try_run_direct_sparse_lcia(
            db=db,
            graph=_graph(amount=1.0),
            lcia_methods=["EF v3.1"],
            runtime_root=runtime_root,
        )

        assert result is not None
        solver_output = result.solver_output
        assert solver_output["values"] == [[3.5]]
        assert solver_output["missing_ef31_flow_uuids"] == []
        assert solver_output["summary"]["ef31_runtime_source_count"] == 2
    finally:
        db.close()
        engine.dispose()


def test_direct_sparse_lcia_reads_uncompressed_lci_vector(tmp_path: Path) -> None:
    runtime_root = tmp_path / "runtime-none"
    _write_runtime(runtime_root, include_ch4=False)
    db, engine = _db_session()
    try:
        _seed_uncompressed_lci_vector(db)
        result = try_run_direct_sparse_lcia(
            db=db,
            graph=_graph(amount=2.0),
            lcia_methods=["EF v3.1"],
            runtime_root=runtime_root,
        )

        assert result is not None
        assert result.solver_output["values"] == [[2.0]]
    finally:
        db.close()
        engine.dispose()


def test_direct_sparse_lcia_filters_selected_method_family(tmp_path: Path) -> None:
    runtime_root = tmp_path / "runtime-method-filter"
    _write_runtime(runtime_root)
    with (runtime_root / "indicator_index.csv").open("a", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle, delimiter=";")
        writer.writerow([1, "EF v3.1 no LT", "EF v3.1 no LT", "Climate change no LT", "Climate change no LT", "Climate change no LT"])
    with (runtime_root / "lcia_factors.csv").open("a", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, delimiter=";")
        writer.writerow([1, 0, 10.0])

    db, engine = _db_session()
    try:
        _seed_lci_vector(db)
        result = try_run_direct_sparse_lcia(
            db=db,
            graph=_graph(amount=1.0),
            lcia_methods=["EF v3.1"],
            runtime_root=runtime_root,
        )

        assert result is not None
        assert len(result.solver_output["indicator_index"]) == 1
        assert result.solver_output["indicator_index"][0]["method_en"] == "EF v3.1"
        assert result.solver_output["values"] == [[3.5]]
    finally:
        db.close()
        engine.dispose()


def test_lcia_upload_runtime_becomes_active_ef31_runtime(tmp_path: Path) -> None:
    from app.lcia_runtime import generate_lcia_runtime_artifact

    workbook = Workbook()
    default = workbook.active
    workbook.remove(default)

    cf_sheet = workbook.create_sheet("CFs")
    cf_sheet.append(["Method", "Category", "Indicator", "Name", "Compartment", "Subcompartment", "CF"])
    cf_sheet.append(["EF v3.1", "Climate change", "GWP 100a", "Carbon dioxide", "air", "", 1.0])
    cf_sheet.append(["ReCiPe 2016 midpoint", "Climate change", "GWP 100a", "Carbon dioxide", "air", "", 1.25])

    ind_sheet = workbook.create_sheet("Indicators")
    ind_sheet.append(["Method", "Category", "Indicator", "Indicator Unit"])
    ind_sheet.append(["EF v3.1", "Climate change", "GWP 100a", "kg CO2 eq"])
    ind_sheet.append(["ReCiPe 2016 midpoint", "Climate change", "GWP 100a", "kg CO2 eq"])

    xlsx_path = tmp_path / "LCIA Implementation 3.11.xlsx"
    workbook.save(xlsx_path)

    runtime_root = tmp_path / "runtime" / "ef31"
    artifact_dir = runtime_root / "lcia-job"
    manifest = generate_lcia_runtime_artifact(
        xlsx_path,
        [
            {
                "flow_uuid": "flow-co2",
                "flow_name": "Carbon dioxide",
                "compartment": "air",
                "subcompartment": "",
            }
        ],
        output_root=artifact_dir,
        activate=True,
    )

    assert manifest["factors_count"] == 2
    assert (runtime_root / "active_manifest.json").exists()

    runtime = load_active_ef31_sparse_runtime(runtime_root=runtime_root)
    assert runtime is not None
    assert {row["method_en"] for row in runtime.indicator_index} == {"EF v3.1", "ReCiPe 2016 midpoint"}
    assert runtime.cf_by_flow_uuid == {"flow-co2": [(0, 1.0), (1, 1.25)]}


def test_lcia_runtime_fallback_uses_only_ecoinvent_lci_flow_space(tmp_path: Path, monkeypatch) -> None:
    from app.api.ef31_chunked_import import _ecoinvent_elementary_flows_for_lcia
    import app.config as config

    monkeypatch.setattr(config, "PROJECT_ROOT", tmp_path)
    (tmp_path / "import-cache" / "job_extract").mkdir(parents=True)
    db, engine = _db_session()
    try:
        db.add_all(
            [
                FlowRecord(
                    flow_uuid="eco-flow",
                    flow_name="Eco flow",
                    flow_type="Elementary flow",
                    default_unit="kg",
                    unit_group="mass",
                    source="ecoinvent_3.11",
                    compartment="air",
                ),
                FlowRecord(
                    flow_uuid="legacy-ef-flow",
                    flow_name="Legacy EF flow",
                    flow_type="Elementary flow",
                    default_unit="kg",
                    unit_group="mass",
                    source="ef3.1",
                    compartment="air",
                ),
                FlowRecord(
                    flow_uuid="eco-not-in-vector",
                    flow_name="Unused Eco flow",
                    flow_type="Elementary flow",
                    default_unit="kg",
                    unit_group="mass",
                    source="ecoinvent_3.11",
                    compartment="water",
                ),
                FlowRecord(
                    flow_uuid="shared-builtin-flow",
                    flow_name="Shared builtin flow",
                    flow_type="Elementary flow",
                    default_unit="kg",
                    unit_group="mass",
                    source="ef3.1",
                    compartment="air",
                ),
                LciBiosphereFlowKey(
                    flow_uuid="eco-flow",
                    compartment="air",
                    subcompartment="",
                    direction="output",
                    canonical_unit="kg",
                ),
                LciBiosphereFlowKey(
                    flow_uuid="shared-builtin-flow",
                    compartment="air",
                    subcompartment="",
                    direction="output",
                    canonical_unit="kg",
                ),
            ]
        )
        db.commit()

        flows = _ecoinvent_elementary_flows_for_lcia(db)

        assert {item["flow_uuid"] for item in flows} == {"eco-flow", "shared-builtin-flow"}
    finally:
        db.close()
        engine.dispose()


def test_lcia_runtime_fallback_preserves_lci_flow_key_subcompartment(tmp_path: Path, monkeypatch) -> None:
    from app.api.ef31_chunked_import import _ecoinvent_elementary_flows_for_lcia
    import app.config as config

    monkeypatch.setattr(config, "PROJECT_ROOT", tmp_path)
    (tmp_path / "import-cache" / "job_extract").mkdir(parents=True)
    db, engine = _db_session()
    try:
        db.add_all(
            [
                FlowRecord(
                    flow_uuid="eco-flow",
                    flow_name="Eco flow",
                    flow_type="Elementary flow",
                    default_unit="kg",
                    unit_group="mass",
                    source="ecoinvent_3.11",
                    compartment="air",
                ),
                LciBiosphereFlowKey(
                    flow_uuid="eco-flow",
                    compartment="air",
                    subcompartment="urban air close to ground",
                    direction="output",
                    canonical_unit="kg",
                ),
            ]
        )
        db.commit()

        flows = _ecoinvent_elementary_flows_for_lcia(db)

        assert flows == [
            {
                "flow_uuid": "eco-flow",
                "flow_name": "Eco flow",
                "compartment": "air",
                "subcompartment": "urban air close to ground",
            }
        ]
    finally:
        db.close()
        engine.dispose()


def test_lcia_runtime_force_activate_replaces_broader_existing_runtime(tmp_path: Path) -> None:
    from app.lcia_runtime import generate_lcia_runtime_artifact
    from app.services.ef31_runtime_csv import ACTIVE_MANIFEST_NAME

    runtime_root = tmp_path / "runtime" / "ef31"
    old_dir = runtime_root / "old"
    old_dir.mkdir(parents=True)
    (old_dir / "flow_index.csv").write_text("flow_index;FlowUUID;FlowName\n0;old-flow;Old\n", encoding="utf-8")
    (old_dir / "indicator_index.csv").write_text(
        "indicator_index;method_en;method_zh;indicator_en;indicator_zh;ecoinvent_category\n"
        + "\n".join(f"{idx};EF v3.1;EF v3.1;old {idx};;old" for idx in range(25)),
        encoding="utf-8",
    )
    (old_dir / "lcia_factors.csv").write_text(
        "row;column;coefficient\n" + "\n".join(f"{idx};0;1" for idx in range(25)),
        encoding="utf-8",
    )
    (runtime_root / ACTIVE_MANIFEST_NAME).write_text(
        f'{{"artifact_dir": "{old_dir.as_posix()}", "flows_count": 9999, "indicators_count": 25, "factors_count": 9999}}',
        encoding="utf-8",
    )

    workbook = Workbook()
    ws = workbook.active
    ws.title = "CFs"
    ws.append(["Method", "Category", "Indicator", "Name", "Compartment", "Subcompartment", "CF"])
    ws.append(["EF v3.1", "Climate change", "GWP 100a", "Carbon dioxide", "air", "", 1.0])
    ind_sheet = workbook.create_sheet("Indicators")
    ind_sheet.append(["Method", "Category", "Indicator", "Indicator Unit"])
    ind_sheet.append(["EF v3.1", "Climate change", "GWP 100a", "kg CO2 eq"])
    xlsx_path = tmp_path / "LCIA Implementation 3.11.xlsx"
    workbook.save(xlsx_path)

    new_dir = runtime_root / "new"
    manifest = generate_lcia_runtime_artifact(
        xlsx_path,
        [{"flow_uuid": "flow-co2", "flow_name": "Carbon dioxide", "compartment": "air", "subcompartment": ""}],
        output_root=new_dir,
        activate=True,
        force_activate=True,
    )

    active = json.loads((runtime_root / ACTIVE_MANIFEST_NAME).read_text(encoding="utf-8"))
    assert manifest["factors_count"] == 1
    assert active["artifact_dir"] == str(new_dir)
