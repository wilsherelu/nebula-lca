import { describe, expect, it } from "vitest";
import {
  parsePtsSyntheticProductProcess,
  resolvePtsResultPort,
  resolvePtsResultPortMatch,
  type PtsResultPortLike,
} from "./ptsProductResults";

const flowUuid = "flow-electricity";
const ptsUuid = "pts-electricity";

const buildPorts = (): PtsResultPortLike[] => [
  {
    id: "out-electricity",
    name: "Electricity production",
    flowUuid,
    sourceProcessUuid: "process-electricity",
    sourceNodeId: "node-electricity",
    sourcePortId: "out-electricity",
    portKey: "node-electricity::out-electricity",
    productKey: "node-electricity::out-electricity",
  },
  {
    id: "out-electricity-2",
    name: "Electricity production alt",
    flowUuid,
    sourceProcessUuid: "process-electricity-2",
    sourceNodeId: "node-electricity-2",
    sourcePortId: "out-electricity-2",
    portKey: "node-electricity-2::out-electricity-2",
    productKey: "node-electricity-2::out-electricity-2",
  },
];

const fullProcessUuid = (sourceProcess: string, sourcePort: string): string =>
  `${ptsUuid}::product::${sourceProcess}::${sourcePort}::${flowUuid}`;

describe("resolvePtsResultPort", () => {
  it("uses the internal source port when the normalized virtual port has a different id", () => {
    const ports = buildPorts().map((port) => ({ ...port, sourceProcessUuid: "same-process" }));
    const row = {
      process_uuid: fullProcessUuid("same-process", "out-electricity-2"),
      product_flow_uuid: flowUuid,
      product_port_id: "out_9",
    };
    expect(resolvePtsResultPort(row, ports)?.sourcePortId).toBe("out-electricity-2");
  });

  it("does not use a stable key that conflicts with the explicit source", () => {
    const row = {
      product_flow_uuid: flowUuid,
      product_key: "node-electricity::out-electricity",
      source_process_uuid: "process-electricity-2",
      source_port_id: "out-electricity-2",
    };
    expect(resolvePtsResultPort(row, buildPorts())).toBeNull();
  });

  it("keeps each same-flow product bound to its own source port when row and port orders are shuffled", () => {
    const ports = buildPorts().reverse();
    const rows = [
      {
        product_key: "result-alt",
        process_uuid: fullProcessUuid("process-electricity-2", "out-electricity-2"),
        product_port_id: "out-electricity-2",
        product_flow_uuid: flowUuid,
        product_name: "Electricity production alt",
      },
      {
        product_key: "result-main",
        process_uuid: fullProcessUuid("process-electricity", "out-electricity"),
        product_port_id: "out-electricity",
        product_flow_uuid: flowUuid,
        product_name: "Electricity production",
      },
    ];
    const values = [0.3, 0.2];

    const mapped = rows.map((row, index) => ({
      productKey: row.product_key,
      value: values[index],
      port: resolvePtsResultPort(row, ports),
    }));

    expect(mapped[0].productKey).toBe("result-alt");
    expect(mapped[0].value).toBe(0.3);
    expect(mapped[0].port?.name).toBe("Electricity production alt");
    expect(mapped[1].productKey).toBe("result-main");
    expect(mapped[1].value).toBe(0.2);
    expect(mapped[1].port?.name).toBe("Electricity production");
  });

  it("matches from the synthetic process UUID even when the row omits explicit port fields", () => {
    const row = {
      product_key: "result-2",
      process_uuid: `pts-electricity::product::process-electricity-2::out-electricity-2::${flowUuid}`,
    };

    expect(resolvePtsResultPort(row, buildPorts())?.sourcePortId).toBe("out-electricity-2");
    expect(resolvePtsResultPort(row, buildPorts())?.sourceProcessUuid).toBe("process-electricity-2");
  });

  it("does not use array position or the first same-flow port when the source is missing", () => {
    const ports = buildPorts().map((port) => ({ id: port.id, flowUuid: port.flowUuid }));
    const row = { product_key: "result-without-source", product_flow_uuid: flowUuid };

    expect(resolvePtsResultPort(row, ports)).toBeNull();
    expect(resolvePtsResultPortMatch(row, ports).reason).toBe("ambiguous_flow_duplicates");
  });

  it("rejects a same-flow duplicate even when only a source process identity is present", () => {
    const row = {
      product_key: "result-main",
      product_flow_uuid: flowUuid,
      source_process_uuid: "process-electricity",
    };
    const ports = buildPorts().map((port) => ({
      id: port.id,
      flowUuid: port.flowUuid,
      sourceNodeId: port.sourceNodeId,
      sourcePortId: port.sourcePortId,
    }));

    expect(resolvePtsResultPort(row, ports)).toBeNull();
    expect(resolvePtsResultPortMatch(row, ports).reason).toBe("ambiguous_flow_duplicates");
  });

  it("supports the historical simplified UUID only when the Flow is unique", () => {
    const row = { process_uuid: `pts-electricity::product::${flowUuid}` };
    const singlePort = buildPorts().slice(0, 1);

    expect(resolvePtsResultPort(row, singlePort)?.sourcePortId).toBe("out-electricity");
    expect(resolvePtsResultPort(row, buildPorts())).toBeNull();
    expect(resolvePtsResultPortMatch(row, buildPorts()).reason).toBe("ambiguous_flow_duplicates");
  });

  it("supports the intermediate four-part UUID by source process", () => {
    const row = {
      process_uuid: `pts-electricity::product::process-electricity-2::${flowUuid}`,
      product_flow_uuid: flowUuid,
    };

    expect(resolvePtsResultPort(row, buildPorts())?.sourcePortId).toBe("out-electricity-2");
    expect(resolvePtsResultPortMatch(row, buildPorts()).reason).toBe("matched_source_process");
  });

  it("prefers an explicit stable port key", () => {
    const row = {
      product_key: "result-alt",
      product_flow_uuid: flowUuid,
      port_key: "node-electricity-2::out-electricity-2",
    };

    expect(resolvePtsResultPort(row, buildPorts())?.sourceProcessUuid).toBe("process-electricity-2");
    expect(resolvePtsResultPortMatch(row, buildPorts()).reason).toBe("matched_stable_key");
  });

  it("returns null when an explicit source cannot be reconciled with the same-flow ports", () => {
    const row = {
      product_flow_uuid: flowUuid,
      source_process_uuid: "process-unknown",
    };

    expect(resolvePtsResultPort(row, buildPorts())).toBeNull();
  });

  it("only uses the unique-flow fallback when the Flow is not duplicated", () => {
    const row = {
      product_flow_uuid: flowUuid,
      product_port_id: "out-missing",
    };

    expect(resolvePtsResultPort(row, buildPorts().slice(0, 1))?.sourcePortId).toBe("out-electricity");
    expect(resolvePtsResultPort(row, buildPorts())).toBeNull();
  });

  it("parses the full, intermediate, historical and duplicate-suffixed UUID shapes", () => {
    expect(parsePtsSyntheticProductProcess(fullProcessUuid("proc", "port"))).toEqual({
      ptsUuid,
      sourceIdentity: "proc",
      sourcePortId: "port",
      flowUuid,
    });
    expect(parsePtsSyntheticProductProcess(`pts::product::proc::${flowUuid}`)).toEqual({
      ptsUuid: "pts",
      sourceIdentity: "proc",
      flowUuid,
    });
    expect(parsePtsSyntheticProductProcess(`pts::product::${flowUuid}`)).toEqual({
      ptsUuid: "pts",
      flowUuid,
    });
    expect(
      parsePtsSyntheticProductProcess(`pts::product::proc::port::${flowUuid}::dup2`),
    ).toEqual({
      ptsUuid: "pts",
      sourceIdentity: "proc",
      sourcePortId: "port",
      flowUuid,
    });
  });
});
