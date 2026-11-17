"""Real G/B/LCIA coverage tests for the public EF3.1 runtime.

These use the shipped public runtime and the validated flow-mapping package.
No characterization matrix is mocked and no characterization factor is invented.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from app.config import settings
from app.schemas import FlowPort, HybridEdge, HybridGraph, HybridNode
from app.services.public_flow_mapping_service import (
    apply_elementary_mappings_to_snapshot,
)
from app.solver_adapter import run_tiangong_lcia


WORKSPACE_ROOT = Path(__file__).resolve().parents[2]
PUBLIC_RUNTIME = WORKSPACE_ROOT / "nebula-lca-solver" / "data" / "EF3.1-public"

CO2_FOSSIL_UUID = "08a91e70-3ddc-11dd-923d-0050c2490048"
ECOINVENT_CO2_UUID = "349b29d1-3e58-4c66-98b9-9d1a076efd2e"
MAPPED_SOURCE_UUID = "0009a787-4fe4-48ad-ad29-cc9735fa5a3d"
MAPPED_TARGET_UUID = "cbbbf558-24bb-5fc2-b289-b1a630a86ab2"
ELECTRICITY_FLOW_UUID = "test-electricity-flow"
B_PRODUCT_FLOW_UUID = "test-product-b"
PRODUCT_FLOW_UUID = "test-product"


@pytest.fixture()
def public_runtime(monkeypatch):
    assert PUBLIC_RUNTIME.is_dir(), f"public EF3.1 runtime missing: {PUBLIC_RUNTIME}"
    monkeypatch.setattr(settings, "desktop_mode", True)
    monkeypatch.setattr(settings, "public_characterization_only", True)
    monkeypatch.setattr(settings, "nebula_lca_ef31_dir", str(PUBLIC_RUNTIME))
    return PUBLIC_RUNTIME


def _write_small_runtime(root: Path, flows: list[tuple[str, str]]) -> None:
    root.mkdir(parents=True, exist_ok=True)
    with (root / "flow_index.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, delimiter=";")
        writer.writerow(["flow_index", "FlowUUID", "FlowName"])
        for idx, (flow_uuid, flow_name) in enumerate(flows):
            writer.writerow([idx, flow_uuid, flow_name])
    with (root / "indicator_index.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, delimiter=";")
        writer.writerow([
            "indicator_index",
            "method_en",
            "method_zh",
            "indicator_en",
            "indicator_zh",
            "ecoinvent_category",
        ])
        writer.writerow([0, "EF v3.1", "EF v3.1", "Climate change", "气候变化", "climate change"])
    with (root / "lcia_factors.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, delimiter=";")
        writer.writerow(["row", "column", "coefficient"])
        writer.writerow([0, 0, 1.0])


def _biosphere_port(port_id: str, flow_uuid: str, amount: float) -> FlowPort:
    return FlowPort(
        id=port_id,
        flowUuid=flow_uuid,
        name="carbon dioxide (fossil)",
        unit="kg",
        unitGroup="mass",
        amount=amount,
        type="biosphere",
        direction="output",
    )


def _product_port(port_id: str, flow_uuid: str, name: str, unit: str, amount: float = 1.0) -> FlowPort:
    return FlowPort(
        id=port_id,
        flowUuid=flow_uuid,
        name=name,
        unit=unit,
        unitGroup="unit",
        amount=amount,
        type="technosphere",
        direction="output",
        isProduct=True,
    )


def _two_product_electricity_graph() -> HybridGraph:
    electricity_02 = HybridNode(
        id="node-electricity",
        node_kind="unit_process",
        mode="balanced",
        process_uuid="node-electricity",
        name="Electricity (0.2 kg CO2/kWh)",
        location="CN",
        reference_product="electricity",
        inputs=[],
        outputs=[
            _product_port("out-electricity", ELECTRICITY_FLOW_UUID, "electricity", "kWh"),
            _biosphere_port("emission-co2-02", CO2_FOSSIL_UUID, 0.2),
        ],
    )
    electricity_03 = HybridNode(
        id="node-electricity-other",
        node_kind="unit_process",
        mode="balanced",
        process_uuid="node-electricity-other",
        name="Electricity (0.3 kg CO2/kWh)",
        location="CN",
        reference_product="electricity",
        inputs=[],
        outputs=[
            _product_port("out-electricity-other", ELECTRICITY_FLOW_UUID, "electricity", "kWh"),
            _biosphere_port("emission-co2-03", CO2_FOSSIL_UUID, 0.3),
        ],
    )
    target_b = HybridNode(
        id="node-b",
        node_kind="unit_process",
        mode="balanced",
        process_uuid="node-b",
        name="Product B",
        location="CN",
        reference_product="product B",
        inputs=[
            FlowPort(
                id="in-electricity",
                flowUuid=ELECTRICITY_FLOW_UUID,
                name="electricity",
                unit="kWh",
                unitGroup="energy",
                amount=2.0,
                type="technosphere",
                direction="input",
            )
        ],
        outputs=[
            _product_port("out-product-b", B_PRODUCT_FLOW_UUID, "product B", "unit"),
            _biosphere_port("emission-co2-b", CO2_FOSSIL_UUID, 0.5),
        ],
    )
    return HybridGraph(
        functionalUnit="1 unit product B",
        nodes=[electricity_02, electricity_03, target_b],
        exchanges=[
            HybridEdge(
                id="edge-b-electricity",
                fromNode="node-electricity",
                toNode="node-b",
                sourceHandle="out:out-electricity",
                targetHandle="in:in-electricity",
                source_port_id="out-electricity",
                target_port_id="in-electricity",
                flowUuid=ELECTRICITY_FLOW_UUID,
                flowName="electricity",
                quantityMode="single",
                amount=2.0,
                unit="kWh",
                type="technosphere",
            )
        ],
    )


def _single_source_flow_graph(source_uuid: str, amount: float = 2.5) -> HybridGraph:
    process = HybridNode(
        id="node-source",
        node_kind="unit_process",
        mode="balanced",
        process_uuid="node-source",
        name="Source process",
        location="GLO",
        reference_product="product",
        inputs=[],
        outputs=[
            _product_port("out-product", PRODUCT_FLOW_UUID, "product", "kg"),
            FlowPort(
                id="out-elementary",
                flowUuid=source_uuid,
                name="source elementary flow",
                unit="kg",
                unitGroup="mass",
                amount=amount,
                type="biosphere",
                direction="output",
            ),
        ],
    )
    return HybridGraph(
        functionalUnit=f"{amount} kg product",
        nodes=[process],
        exchanges=[],
    )


def _climate_value(output: dict, process_uuid: str) -> tuple[float, int]:
    indicator_index = output.get("indicator_index") or []
    climate_idx = next(
        idx
        for idx, item in enumerate(indicator_index)
        if str(item.get("canonical_indicator_key") or "").strip().lower() == "climate change"
    )
    process_index = output.get("process_index") or []
    process_idx = process_index.index(process_uuid)
    return float(output["values"][climate_idx][process_idx]), climate_idx


def test_public_runtime_keeps_native_covered_elementary_flow(public_runtime: Path) -> None:
    graph = _two_product_electricity_graph()

    result = run_tiangong_lcia(graph, lcia_methods=["EF v3.1"])
    output = result["solver_output"]

    assert output["summary"]["missing_ef31_flow_count"] == 0
    assert output["missing_ef31_flow_uuids"] == []
    assert output["elementary_flow_mappings"] == []

    snapshot = result["tiangong_like_input"]
    co2_exchanges = [
        exchange
        for exchange in snapshot["exchanges"]
        if exchange.get("flow_uuid") == CO2_FOSSIL_UUID
    ]
    assert co2_exchanges, "the covered native CO2 UUID must remain in the snapshot"
    assert {exchange["process_uuid"]: exchange["amount"] for exchange in co2_exchanges} == {
        "node-electricity": 0.2,
        "node-electricity-other": 0.3,
        "node-b": 0.5,
    }
    assert all(
        exchange["flow_uuid"] != ECOINVENT_CO2_UUID
        for exchange in snapshot["exchanges"]
    )

    value, _ = _climate_value(output, "node-b")
    assert value == pytest.approx(0.9)
    # The 0.3 kg CO2/kWh product shares the flow UUID but is not connected to B.
    assert value != pytest.approx(0.5 + 2 * 0.3)

    other_value, _ = _climate_value(output, "node-electricity-other")
    assert other_value == pytest.approx(0.3)


def test_uncovered_source_maps_to_target_covered_by_runtime(monkeypatch, tmp_path: Path) -> None:
    runtime_root = tmp_path / "runtime-target-covered"
    _write_small_runtime(runtime_root, [(MAPPED_TARGET_UUID, "mapped elementary flow")])
    monkeypatch.setattr(settings, "desktop_mode", True)
    monkeypatch.setattr(settings, "public_characterization_only", True)
    monkeypatch.setattr(settings, "nebula_lca_ef31_dir", str(runtime_root))

    result = run_tiangong_lcia(
        _single_source_flow_graph(MAPPED_SOURCE_UUID),
        lcia_methods=["EF v3.1"],
    )
    output = result["solver_output"]

    assert output["summary"]["missing_ef31_flow_count"] == 0
    assert output["elementary_flow_mappings"] == [{
        "source_flow_uuid": MAPPED_SOURCE_UUID,
        "target_flow_uuid": MAPPED_TARGET_UUID,
        "amount_factor": 1.0,
        "mapping_level": "L1",
        "package_id": "nebula-flow-mapping",
        "package_version": "1.0.0",
    }]

    snapshot = result["tiangong_like_input"]
    assert {flow["flow_uuid"] for flow in snapshot["flows"]} == {
        PRODUCT_FLOW_UUID,
        MAPPED_TARGET_UUID,
    }
    elementary_exchange = next(
        exchange
        for exchange in snapshot["exchanges"]
        if exchange.get("exchange_id") == "node-source::out-elementary"
    )
    assert elementary_exchange["flow_uuid"] == MAPPED_TARGET_UUID
    assert elementary_exchange["amount"] == pytest.approx(2.5)

    value, _ = _climate_value(output, "node-source")
    assert value == pytest.approx(2.5)


def test_flow_missing_from_both_source_and_target_runtime_stays_explicitly_missing(
    monkeypatch,
    tmp_path: Path,
) -> None:
    runtime_root = tmp_path / "runtime-uncovered"
    _write_small_runtime(runtime_root, [("unrelated-flow-uuid", "unrelated flow")])
    monkeypatch.setattr(settings, "desktop_mode", True)
    monkeypatch.setattr(settings, "public_characterization_only", True)
    monkeypatch.setattr(settings, "nebula_lca_ef31_dir", str(runtime_root))

    result = run_tiangong_lcia(
        _single_source_flow_graph(MAPPED_SOURCE_UUID),
        lcia_methods=["EF v3.1"],
    )
    output = result["solver_output"]

    assert output["summary"]["missing_ef31_flow_count"] == 1
    assert output["missing_ef31_flow_uuids"] == [MAPPED_TARGET_UUID]
    assert output["missing_ef31_flows"][0]["flow_uuid"] == MAPPED_TARGET_UUID

    value, _ = _climate_value(output, "node-source")
    assert value == pytest.approx(0.0)


def test_mapping_preserve_parameter_defaults_to_legacy_behaviour() -> None:
    source_snapshot = {
        "flows": [{
            "flow_uuid": MAPPED_SOURCE_UUID,
            "flow_name": "source elementary flow",
            "flow_type": "Elementary flow",
        }],
        "exchanges": [{
            "exchange_id": "exchange-1",
            "flow_uuid": MAPPED_SOURCE_UUID,
            "amount": 2.5,
        }],
    }
    preserved_snapshot = {
        "flows": [dict(source_snapshot["flows"][0])],
        "exchanges": [dict(source_snapshot["exchanges"][0])],
    }

    preserved_trace = apply_elementary_mappings_to_snapshot(
        preserved_snapshot,
        preserve_native_uuids={MAPPED_SOURCE_UUID},
    )
    assert preserved_trace == []
    assert preserved_snapshot["flows"][0]["flow_uuid"] == MAPPED_SOURCE_UUID
    assert preserved_snapshot["exchanges"][0]["flow_uuid"] == MAPPED_SOURCE_UUID
    assert preserved_snapshot["exchanges"][0]["amount"] == pytest.approx(2.5)

    legacy_trace = apply_elementary_mappings_to_snapshot(source_snapshot)
    assert legacy_trace[0]["source_flow_uuid"] == MAPPED_SOURCE_UUID
    assert legacy_trace[0]["target_flow_uuid"] == MAPPED_TARGET_UUID
    assert source_snapshot["flows"][0]["flow_uuid"] == MAPPED_TARGET_UUID
    assert source_snapshot["exchanges"][0]["flow_uuid"] == MAPPED_TARGET_UUID
