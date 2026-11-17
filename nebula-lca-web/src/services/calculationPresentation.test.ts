import { describe, expect, it } from "vitest";
import {
  assessCalculationCoverage,
  classifyRunEndpointFailure,
  formatCalculationCoverageNotice,
} from "./calculationPresentation";

describe("assessCalculationCoverage", () => {
  it("treats a complete run, including a real zero, as fully covered", () => {
    const coverage = assessCalculationCoverage(
      { missing_ef31_flow_count: 0, unlinked_technosphere_input_count: 0 },
      { missing_ef31_flow_uuids: [], issues: [] },
    );

    expect(coverage).toEqual({ characterizationComplete: true, upstreamComplete: true });
    expect(formatCalculationCoverageNotice(coverage, "zh")).toBe("");
  });

  it("marks characterization incomplete when the summary count is positive", () => {
    const coverage = assessCalculationCoverage(
      { missing_ef31_flow_count: 1 },
      { missing_ef31_flow_uuids: [] },
    );

    expect(coverage.characterizationComplete).toBe(false);
    expect(coverage.upstreamComplete).toBe(true);
  });

  it("marks characterization incomplete when missing flow UUIDs are reported", () => {
    const coverage = assessCalculationCoverage(
      {},
      { missing_ef31_flow_uuids: ["349b29d1-3e58-4c66-98b9-9d1a076efd2e"] },
    );

    expect(coverage.characterizationComplete).toBe(false);
  });

  it("marks upstream incomplete from the unlinked input count", () => {
    const coverage = assessCalculationCoverage({ unlinked_technosphere_input_count: 1 }, {});

    expect(coverage.characterizationComplete).toBe(true);
    expect(coverage.upstreamComplete).toBe(false);
  });

  it("marks upstream incomplete from the structured issue code", () => {
    const coverage = assessCalculationCoverage(
      {},
      { issues: [{ code: "UNLINKED_POSITIVE_TECHNOSPHERE_INPUT", node_id: "n1" }] },
    );

    expect(coverage.upstreamComplete).toBe(false);
  });
});

describe("formatCalculationCoverageNotice", () => {
  it("distinguishes a background-only gap from a characterization gap", () => {
    const backgroundOnly = formatCalculationCoverageNotice(
      { characterizationComplete: true, upstreamComplete: false },
      "zh",
    );
    expect(backgroundOnly).toContain("背景数据未完整关联");

    const characterization = formatCalculationCoverageNotice(
      { characterizationComplete: false, upstreamComplete: true },
      "zh",
    );
    expect(characterization).toContain("缺少表征因子");
    expect(characterization).not.toContain("背景数据");
  });
});

describe("classifyRunEndpointFailure", () => {
  it("does not fall back on a 502 whose body mentions not found", () => {
    const failure = classifyRunEndpointFailure(
      502,
      '{"detail":"tiangong solver api failed: background artifact not found"}',
    );

    expect(failure.tryNextEndpoint).toBe(false);
    expect(failure.message).toContain("background artifact not found");
  });

  it.each([400, 409])("keeps the real business error for HTTP %s", (status) => {
    const failure = classifyRunEndpointFailure(status, '{"detail":{"code":"BAD_INPUT"}}');

    expect(failure.tryNextEndpoint).toBe(false);
    expect(failure.message).toContain("BAD_INPUT");
  });

  it.each([404, 405])("tries the next endpoint on route-unavailable HTTP %s", (status) => {
    expect(classifyRunEndpointFailure(status, "Not Found").tryNextEndpoint).toBe(true);
    expect(classifyRunEndpointFailure(status, "").tryNextEndpoint).toBe(true);
  });

  it("keeps a structured 404 business error instead of treating it as a missing route", () => {
    const failure = classifyRunEndpointFailure(
      404,
      '{"detail":{"code":"SOME_RECORD_NOT_FOUND","message":"requested record not found"}}',
    );

    expect(failure.tryNextEndpoint).toBe(false);
    expect(failure.ptsPublicationMissing).toBe(false);
  });

  it("recognizes the published-artifact error without falling back", () => {
    const failure = classifyRunEndpointFailure(
      404,
      '{"detail":{"code":"ARTIFACT_NOT_FOUND","message":"published external artifact not found"}}',
    );

    expect(failure.tryNextEndpoint).toBe(false);
    expect(failure.ptsPublicationMissing).toBe(true);
  });

  it("reports a diagnosable status message when a route response has no body", () => {
    expect(classifyRunEndpointFailure(405, "").message).toBe("HTTP 405");
  });
});
