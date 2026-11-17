type UnknownRecord = Record<string, unknown>;

export type PtsResultPortLike = {
  id?: string;
  name?: string;
  legacyPortId?: string;
  legacy_port_id?: string;
  flowUuid?: string;
  flow_uuid?: string;
  portKey?: string;
  port_key?: string;
  productKey?: string;
  product_key?: string;
  sourceProcessUuid?: string;
  source_process_uuid?: string;
  sourceNodeId?: string;
  source_node_id?: string;
  sourcePortId?: string;
  source_port_id?: string;
};

export type PtsSyntheticProductProcess = {
  ptsUuid: string;
  sourceIdentity?: string;
  sourcePortId?: string;
  flowUuid: string;
};

export type PtsResultPortResolutionReason =
  | "matched_source_port"
  | "matched_source_process"
  | "matched_stable_key"
  | "matched_unique_flow"
  | "missing_row"
  | "no_ports"
  | "flow_not_found"
  | "ambiguous_source"
  | "ambiguous_flow_duplicates"
  | "no_match";

export type PtsResultPortResolution<T> = {
  port: T | null;
  reason: PtsResultPortResolutionReason;
  flowUuid: string;
  sourceIdentity: string;
  sourcePortId: string;
  candidateCount: number;
};

const asRecord = (value: unknown): UnknownRecord =>
  value && typeof value === "object" && !Array.isArray(value) ? (value as UnknownRecord) : {};

const text = (value: unknown): string => {
  if (typeof value === "string") {
    return value.trim();
  }
  return value === null || value === undefined ? "" : String(value).trim();
};

const pickText = (record: UnknownRecord, keys: string[]): string => {
  for (const key of keys) {
    const value = text(record[key]);
    if (value) {
      return value;
    }
  }
  return "";
};

const canonicalId = (value: string): string => value.trim().replace(/ /g, "_");

const sameId = (left: string, right: string): boolean => {
  if (!left || !right) {
    return false;
  }
  return left === right || canonicalId(left) === canonicalId(right);
};

const stripDupSuffix = (value: string): string => value.replace(/::dup\d+$/i, "");

export const parsePtsSyntheticProductProcess = (raw: unknown): PtsSyntheticProductProcess | null => {
  const cleaned = stripDupSuffix(text(raw));
  if (!cleaned) {
    return null;
  }
  const parts = cleaned.split("::").map((part) => part.trim());
  if (parts.length < 3 || parts[1] !== "product") {
    return null;
  }
  const ptsUuid = parts[0] ?? "";
  const flowUuid = parts[parts.length - 1] ?? "";
  if (!ptsUuid || !flowUuid) {
    return null;
  }
  if (parts.length === 3) {
    return { ptsUuid, flowUuid };
  }
  const sourceIdentity = parts[2] || undefined;
  if (parts.length === 4) {
    return { ptsUuid, sourceIdentity, flowUuid };
  }
  return {
    ptsUuid,
    sourceIdentity,
    sourcePortId: parts[3] || undefined,
    flowUuid: parts.slice(4).join("::"),
  };
};

const portFlowUuid = (port: PtsResultPortLike): string =>
  text(port.flowUuid) || text(port.flow_uuid);

const portSourceValues = (port: PtsResultPortLike): string[] =>
  [
    text(port.sourceProcessUuid),
    text(port.source_process_uuid),
    text(port.sourceNodeId),
    text(port.source_node_id),
  ].filter(Boolean);

const portKeyValues = (port: PtsResultPortLike): string[] =>
  [
    text(port.portKey),
    text(port.port_key),
    text(port.productKey),
    text(port.product_key),
  ].filter(Boolean);

const portIdValues = (port: PtsResultPortLike): string[] =>
  [
    text(port.sourcePortId),
    text(port.source_port_id),
    text(port.id),
    text(port.legacyPortId),
    text(port.legacy_port_id),
  ].filter(Boolean);

const matchesSuffixedKey = (candidate: string, value: string): boolean => {
  if (sameId(candidate, value)) {
    return true;
  }
  return candidate.endsWith(`::${value}`) || canonicalId(candidate).endsWith(`::${canonicalId(value)}`);
};

const portMatchesPortId = (port: PtsResultPortLike, portId: string): boolean => {
  if (!portId) {
    return false;
  }
  if (portIdValues(port).some((value) => matchesSuffixedKey(value, portId))) {
    return true;
  }
  return portKeyValues(port).some((value) => matchesSuffixedKey(value, portId));
};

const portMatchesStableKey = (port: PtsResultPortLike, key: string): boolean => {
  if (!key) {
    return false;
  }
  return portKeyValues(port).some((value) => matchesSuffixedKey(value, key)) ||
    portIdValues(port).some((value) => matchesSuffixedKey(value, key));
};

const portMatchesSource = (port: PtsResultPortLike, sourceIdentity: string): boolean => {
  if (!sourceIdentity) {
    return false;
  }
  return portSourceValues(port).some((value) => sameId(value, sourceIdentity));
};

const resolution = <T>(
  port: T | null,
  reason: PtsResultPortResolutionReason,
  context: {
    flowUuid: string;
    sourceIdentity: string;
    sourcePortId: string;
    candidateCount: number;
  },
): PtsResultPortResolution<T> => ({ port, reason, ...context });

export const resolvePtsResultPortMatch = <T extends PtsResultPortLike>(
  row: object | null | undefined,
  ports: readonly T[],
): PtsResultPortResolution<T> => {
  const record = asRecord(row);
  const allPorts = ports.filter((port): port is T => Boolean(port));
  const parsed = parsePtsSyntheticProductProcess(record.process_uuid ?? record.processUuid);
  const flowUuid =
    pickText(record, ["product_flow_uuid", "productFlowUuid", "flow_uuid", "flowUuid"]) ||
    parsed?.flowUuid ||
    "";
  const explicitSourceProcess = pickText(record, [
    "source_process_uuid",
    "sourceProcessUuid",
    "source_process_id",
    "sourceProcessId",
  ]);
  const explicitSourceNode = pickText(record, ["source_node_id", "sourceNodeId", "source_node"]);
  const explicitSource = explicitSourceProcess || explicitSourceNode || parsed?.sourceIdentity || "";
  const explicitPortId = pickText(record, [
    "product_port_id",
    "productPortId",
    "source_port_id",
    "sourcePortId",
  ]);
  // product_port_id may identify a normalized virtual output (out_1),
  // whereas the synthetic process identity preserves the internal source.
  const sourcePortId = pickText(record, ["source_port_id", "sourcePortId"]) || parsed?.sourcePortId || explicitPortId;
  const stableKeys = [
    pickText(record, ["port_key", "portKey"]),
    pickText(record, ["source_port_key", "sourcePortKey"]),
    pickText(record, ["product_port_key", "productPortKey"]),
    pickText(record, ["product_key", "productKey"]),
  ].filter(Boolean);
  const context = {
    flowUuid,
    sourceIdentity: explicitSource,
    sourcePortId,
    candidateCount: allPorts.length,
  };

  if (!row || Object.keys(record).length === 0) {
    return resolution<T>(null, "missing_row", context);
  }
  if (allPorts.length === 0) {
    return resolution<T>(null, "no_ports", context);
  }

  const scope = flowUuid
    ? allPorts.filter((port) => sameId(portFlowUuid(port), flowUuid))
    : allPorts.slice();
  context.candidateCount = scope.length;
  if (flowUuid && scope.length === 0) {
    return resolution<T>(null, "flow_not_found", context);
  }

  const stableMatched = scope.filter((port) => stableKeys.some((key) => portMatchesStableKey(port, key)));
  if (stableMatched.length > 0) {
    const narrowed = stableMatched.filter(
      (port) =>
        (!explicitSource || portMatchesSource(port, explicitSource)) &&
        (!sourcePortId || portMatchesPortId(port, sourcePortId)),
    );
    const candidates = narrowed;
    if (candidates.length === 1) {
      return resolution(candidates[0], "matched_stable_key", context);
    }
    return resolution<T>(null, "ambiguous_source", context);
  }

  if (sourcePortId) {
    const portMatched = scope.filter((port) => portMatchesPortId(port, sourcePortId));
    if (portMatched.length > 0) {
      const sourceMatched = explicitSource
        ? portMatched.filter((port) => portMatchesSource(port, explicitSource))
        : portMatched;
      if (sourceMatched.length === 1) {
        return resolution(sourceMatched[0], "matched_source_port", context);
      }
      if (sourceMatched.length > 1) {
        return resolution<T>(null, "ambiguous_source", context);
      }
      return resolution<T>(null, "no_match", context);
    }
  }

  if (explicitSource) {
    const sourceMatched = scope.filter((port) => portMatchesSource(port, explicitSource));
    if (sourceMatched.length === 1) {
      return resolution(sourceMatched[0], "matched_source_process", context);
    }
    if (sourceMatched.length > 1) {
      return resolution<T>(null, "ambiguous_source", context);
    }
  }

  if (flowUuid && scope.length === 1) {
    return resolution(scope[0], "matched_unique_flow", context);
  }
  if (flowUuid) {
    return resolution<T>(null, "ambiguous_flow_duplicates", context);
  }
  return resolution<T>(null, "no_match", context);
};

export const resolvePtsResultPort = <T extends PtsResultPortLike>(
  row: object | null | undefined,
  ports: readonly T[],
): T | null => resolvePtsResultPortMatch(row, ports).port;
