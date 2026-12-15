export const UNLINKED_POSITIVE_TECHNOSPHERE_INPUT = "UNLINKED_POSITIVE_TECHNOSPHERE_INPUT";

export type CalculationCoverage = {
  characterizationComplete: boolean;
  upstreamComplete: boolean;
};

type RecordLike = Record<string, unknown> | null | undefined;

export function readProductIndicatorValue(row: unknown, column: number): number | null {
  const entry: unknown = Array.isArray(row) ? row[column] : column === 0 ? row : undefined;
  if (typeof entry !== "number" && (typeof entry !== "string" || !entry.trim())) {
    return null;
  }
  const value = Number(entry);
  return Number.isFinite(value) ? value : null;
}

type ProductUnitBasis = {
  unit: string;
  unitGroup?: string;
  flowDefaultUnit?: string;
  flowDefaultUnitGroup?: string;
  resultFactorToFlowDefaultUnit?: number;
};

export function targetQuantityInProductUnits(
  quantity: number,
  targetUnit: string,
  product: ProductUnitBasis,
  unitFactors: ReadonlyMap<string, number>,
  referenceUnits: ReadonlyMap<string, string>,
): number | null {
  if (!targetUnit || targetUnit === product.unit) return quantity;
  if (!product.unit) return null;
  const factorFor = (group: string | undefined, unit: string) => {
    if (!group) return undefined;
    const factor = unitFactors.get(`${group}::${unit}`) ?? (referenceUnits.get(group) === unit ? 1 : undefined);
    return factor !== undefined && Number.isFinite(factor) && factor > 0 ? factor : undefined;
  };
  const targetFactor = factorFor(product.unitGroup, targetUnit);
  const productFactor = factorFor(product.unitGroup, product.unit);
  if (targetFactor !== undefined && productFactor !== undefined) {
    const amount = quantity * (targetFactor / productFactor);
    return Number.isFinite(amount) && amount > 0 ? amount : null;
  }
  const flowDefaultUnit = product.flowDefaultUnit;
  const conversion = product.resultFactorToFlowDefaultUnit;
  if (!flowDefaultUnit || conversion === undefined || !Number.isFinite(conversion) || conversion <= 0) return null;
  const flowDefaultTargetFactor = factorFor(product.flowDefaultUnitGroup, targetUnit);
  const flowDefaultFactor = factorFor(product.flowDefaultUnitGroup, flowDefaultUnit);
  const quantityInDefaultUnit = targetUnit === flowDefaultUnit
    ? quantity
    : flowDefaultTargetFactor !== undefined && flowDefaultFactor !== undefined
      ? quantity * (flowDefaultTargetFactor / flowDefaultFactor)
      : null;
  const amount = quantityInDefaultUnit === null ? NaN : quantityInDefaultUnit * conversion;
  return Number.isFinite(amount) && amount > 0 ? amount : null;
}

function readCount(value: unknown): number {
  const parsed = typeof value === "number" ? value : Number(value ?? 0);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 0;
}

function readIssueList(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function hasIssueCode(issues: unknown[], code: string): boolean {
  return issues.some(
    (issue) =>
      Boolean(issue)
      && typeof issue === "object"
      && String((issue as Record<string, unknown>).code ?? "").trim() === code,
  );
}

export function assessCalculationCoverage(
  summary: RecordLike,
  lciResult: RecordLike,
): CalculationCoverage {
  const missingFlowCount = Math.max(
    readCount(summary?.missing_ef31_flow_count),
    readCount(lciResult?.missing_ef31_flow_count),
  );
  const missingFlowUuids = [
    ...readIssueList(lciResult?.missing_ef31_flow_uuids),
    ...readIssueList(summary?.missing_ef31_flow_uuids),
  ];
  const unlinkedInputCount = Math.max(
    readCount(summary?.unlinked_technosphere_input_count),
    readCount(lciResult?.unlinked_technosphere_input_count),
  );
  const issues = readIssueList(lciResult?.issues);

  return {
    characterizationComplete: missingFlowCount === 0 && missingFlowUuids.length === 0,
    upstreamComplete:
      unlinkedInputCount === 0 && !hasIssueCode(issues, UNLINKED_POSITIVE_TECHNOSPHERE_INPUT),
  };
}

export function formatCalculationCoverageNotice(
  coverage: CalculationCoverage,
  language: "zh" | "en",
): string {
  if (!coverage.characterizationComplete && !coverage.upstreamComplete) {
    return language === "zh"
      ? "缺少表征因子，结果不完整；部分背景数据也未完整关联。以下数值仅为已覆盖部分，不能作为完整生命周期足迹。"
      : "Characterization factors are missing, so results are incomplete; some background data is also unlinked. Values below cover only the resolved portion and are not a complete life-cycle footprint.";
  }
  if (!coverage.characterizationComplete) {
    return language === "zh"
      ? "缺少表征因子，结果不完整。以下数值仅为已覆盖部分，不能作为完整结论。"
      : "Characterization factors are missing, so results are incomplete. Values below cover only the resolved portion and are not a complete conclusion.";
  }
  if (!coverage.upstreamComplete) {
    return language === "zh"
      ? "背景数据未完整关联，结果仅覆盖已关联部分。"
      : "Background data is not fully linked; results cover only the linked portion.";
  }
  return "";
}

export type RunEndpointFailure = {
  tryNextEndpoint: boolean;
  ptsPublicationMissing: boolean;
  message: string;
};

const PTS_PUBLICATION_ERROR_MARKERS = [
  "pts_published_artifact_not_found",
  "published external artifact not found",
];

function isStructuredBusinessError(bodyText: string): boolean {
  let parsed: unknown;
  try {
    parsed = JSON.parse(bodyText);
  } catch {
    return false;
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    return false;
  }
  const record = parsed as Record<string, unknown>;
  const detail = record.detail;
  if (detail && typeof detail === "object" && !Array.isArray(detail)) {
    const detailRecord = detail as Record<string, unknown>;
    return Boolean(detailRecord.code || detailRecord.message || detailRecord.error);
  }
  return Boolean(record.code || record.error);
}

export function classifyRunEndpointFailure(status: number, bodyText: string): RunEndpointFailure {
  const message = String(bodyText ?? "").trim();
  const normalized = message.toLowerCase();
  const ptsPublicationMissing = PTS_PUBLICATION_ERROR_MARKERS.some((marker) =>
    normalized.includes(marker),
  );
  if (ptsPublicationMissing) {
    return { tryNextEndpoint: false, ptsPublicationMissing: true, message };
  }
  // Only an explicit route-unavailable status may fall through to the next
  // endpoint. Structured business errors (including ones whose text says
  // "not found") must keep their real diagnostic meaning.
  const routeUnavailable =
    (status === 404 || status === 405) && !isStructuredBusinessError(message);
  return {
    tryNextEndpoint: routeUnavailable,
    ptsPublicationMissing: false,
    message: message || `HTTP ${status}`,
  };
}
