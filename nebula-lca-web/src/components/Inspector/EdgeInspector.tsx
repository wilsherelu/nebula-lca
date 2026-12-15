import { getApiBase } from "../../apiBase";
import type { Edge } from "@xyflow/react";
import { useEffect, useMemo, useState } from "react";
import type { LcaEdgeData } from "../../model/exchange";
import { isWasteTreatmentOutputPort, parseHandlePortId, useLcaGraphStore } from "../../store/lcaGraphStore";

type UnitDefinition = {
  unit_group: string;
  unit_name: string;
  factor_to_reference: number;
  is_reference: boolean;
};
type CatalogFlow = {
  flow_uuid: string;
  unit_group: string;
};

type Props = {
  edge: Edge<LcaEdgeData>;
  onClose?: () => void;
};

const API_BASE = getApiBase();

export function EdgeInspector({ edge, onClose }: Props) {
  const applyFlowBalance = useLcaGraphStore((state) => state.applyFlowBalance);
  const setWasteTreatmentBalance = useLcaGraphStore((state) => state.setWasteTreatmentBalance);
  const closeInspector = useLcaGraphStore((state) => state.closeInspector);
  const unitAutoScaleEnabled = useLcaGraphStore((state) => state.unitAutoScaleEnabled);
  const uiLanguage = useLcaGraphStore((state) => state.uiLanguage);
  const nodes = useLcaGraphStore((state) => state.nodes);
  const edges = useLcaGraphStore((state) => state.edges);
  const data = edge.data;
  if (!data) {
    return null;
  }
  const t = (zh: string, en: string) => (uiLanguage === "zh" ? zh : en);
  const handleClose = onClose ?? (() => closeInspector());

  const sourceNode = nodes.find((n) => n.id === edge.source);
  const sourcePortId = parseHandlePortId(edge.sourceHandle, "out:");
  const matchingOutputs = sourceNode?.data.outputs.filter((port) => port.flowUuid === data.flowUuid) ?? [];
  const sourcePort =
    matchingOutputs.find((port) => port.id === sourcePortId) ??
    (matchingOutputs.length === 1 ? matchingOutputs[0] : undefined);
  const wasteTreatmentRoute = isWasteTreatmentOutputPort(sourcePort);
  const sourceActualTotal = sourcePort?.amount ?? 0;
  const sourceUnset = sourcePort?.metadata?.amount_missing === true;
  const sourceActualExternalSale = sourcePort?.externalSaleAmount ?? 0;
  const sourceActualUnit = sourcePort?.unit ?? data.unit ?? "kg";
  const sourceMode = sourceNode?.data.nodeKind === "unit_process" ? sourceNode.data.mode : "normalized";

  const fanoutEdges = useMemo(() => {
    if (!sourcePort) {
      return [];
    }
    return edges.filter((item) => {
      if (item.source !== edge.source || item.data?.flowUuid !== data.flowUuid) {
        return false;
      }
      const sourceHandlePortId = parseHandlePortId(item.sourceHandle, "out:");
      if (sourceHandlePortId && sourceHandlePortId !== sourcePort.id) {
        return false;
      }
      if (wasteTreatmentRoute && item.id !== edge.id) {
        return false;
      }
      const target = nodes.find((n) => n.id === item.target);
      return Boolean(target?.data.inputs.some((p) => p.flowUuid === data.flowUuid));
    });
  }, [data.flowUuid, edge.id, edge.source, edges, nodes, sourcePort, wasteTreatmentRoute]);

  const relationRows = useMemo(
    () =>
      fanoutEdges
        .flatMap((item) => {
          const target = nodes.find((n) => n.id === item.target);
          if (!target) return [];
          const targetMode = target?.data.nodeKind === "unit_process" ? target.data.mode : "normalized";
          const targetPortId = parseHandlePortId(item.targetHandle, "in:");
          const matchingInputs = target.data.inputs.filter((port) => port.flowUuid === data.flowUuid);
          const targetPort =
            target.data.inputs.find((port) => port.id === targetPortId) ??
            (matchingInputs.length === 1 ? matchingInputs[0] : undefined);
          if (!targetPort) return [];
          return [{
            edgeId: item.id,
            targetId: target.id,
            targetName: target.data.name,
            targetPortNumber: target.data.inputs.indexOf(targetPort) + 1,
            targetMode,
            dual: item.data?.quantityMode === "dual",
            amount: targetPort.amount,
            unset: targetPort.metadata?.amount_missing === true,
            unit: targetPort.unit || item.data?.consumerUnit || item.data?.unit,
            unitGroup: targetPort.unitGroup,
            customBasis: Boolean(targetPort.unitGroupSwitch),
          }];
        })
        .sort((a, b) => a.targetName.localeCompare(b.targetName, "zh-CN") || a.targetPortNumber - b.targetPortNumber),
    [data.flowUuid, fanoutEdges, nodes],
  );
  const rowDisplayName = (row: typeof relationRows[number]) =>
    relationRows.some((other) => other.edgeId !== row.edgeId && other.targetId === row.targetId)
      ? `${row.targetName} · ${t(`输入 ${row.targetPortNumber}`, `Input ${row.targetPortNumber}`)}`
      : row.targetName;

  const [draftSourceTotal, setDraftSourceTotal] = useState(0);
  const [draftExternalSale, setDraftExternalSale] = useState(0);
  const [draftRows, setDraftRows] = useState<Record<string, number>>({});
  const [draftUnit, setDraftUnit] = useState(sourceActualUnit);
  const routeInput = wasteTreatmentRoute ? relationRows[0] : undefined;
  const [sourceMissing, setSourceMissing] = useState(sourceUnset);
  const [missingRows, setMissingRows] = useState<ReadonlySet<string>>(() => new Set());
  const inputMissing = missingRows.size > 0;
  const [draftInputUnits, setDraftInputUnits] = useState<Record<string, string>>({});
  // A treatment batch defines its own reference quantity, not the emitted mass.
  const treatmentBatch = routeInput?.targetMode === "normalized";
  const separateUnits = treatmentBatch || relationRows.some((row) =>
    (!wasteTreatmentRoute && row.dual) || (row.unit && row.unit !== sourceActualUnit));
  const rowUnit = (row: typeof relationRows[number]) =>
    separateUnits ? draftInputUnits[row.edgeId] || row.unit || sourceActualUnit : draftUnit;
  const inputUnit = relationRows.length ? rowUnit(relationRows[0]) : draftUnit;
  const [autoBalanceWarning, setAutoBalanceWarning] = useState("");
  const [unitDefinitions, setUnitDefinitions] = useState<UnitDefinition[]>([]);
  const [flowUnitGroupByUuid, setFlowUnitGroupByUuid] = useState<Record<string, string>>({});
  const sourceUnitGroupRaw = sourcePort?.unitGroup || flowUnitGroupByUuid[data.flowUuid];

  const relationRowsRevision = useMemo(
    () =>
      relationRows
        .map((row) => `${row.edgeId}:${row.unset ? "missing" : row.amount}:${row.unit}`)
        .sort()
        .join("|"),
    [relationRows],
  );

  useEffect(() => {
    const rows = Object.fromEntries(relationRows.map((row) => [row.edgeId, row.amount]));
    setDraftSourceTotal(sourceActualTotal);
    setSourceMissing(sourceUnset);
    setMissingRows(new Set(relationRows.filter((row) => row.unset).map((row) => row.edgeId)));
    setDraftExternalSale(sourceActualExternalSale);
    setDraftRows(rows);
    setDraftUnit(sourceActualUnit);
    setDraftInputUnits({});
    setAutoBalanceWarning("");
  }, [edge.id, sourceActualTotal, sourceActualExternalSale, sourceActualUnit, relationRowsRevision, sourceUnset]);

  useEffect(() => {
    let canceled = false;
    fetch(`${API_BASE}/reference/units`)
      .then((resp) => {
        if (!resp.ok) {
          throw new Error(`HTTP ${resp.status}`);
        }
        return resp.json() as Promise<UnitDefinition[]>;
      })
      .then((rows) => {
        if (!canceled) {
          setUnitDefinitions(rows);
        }
      })
      .catch(() => {
        if (!canceled) {
          setUnitDefinitions([]);
        }
      });
    return () => {
      canceled = true;
    };
  }, []);

  const normalizedUnitGroupLookup = useMemo(() => {
    const normalize = (value: string) => value.trim().toLowerCase();
    const map = new Map<string, string>();
    for (const row of unitDefinitions) {
      if (!row.unit_group) {
        continue;
      }
      const norm = normalize(row.unit_group);
      if (!map.has(norm)) {
        map.set(norm, row.unit_group);
      }
    }
    return map;
  }, [unitDefinitions]);

  const sourceUnitGroup = useMemo(() => {
    if (!sourceUnitGroupRaw) {
      return undefined;
    }
    if (unitDefinitions.some((row) => row.unit_group === sourceUnitGroupRaw)) {
      return sourceUnitGroupRaw;
    }
    return normalizedUnitGroupLookup.get(sourceUnitGroupRaw.trim().toLowerCase());
  }, [normalizedUnitGroupLookup, sourceUnitGroupRaw, unitDefinitions]);

  useEffect(() => {
    if (sourcePort?.unitGroup || !data.flowUuid || flowUnitGroupByUuid[data.flowUuid]) {
      return;
    }
    let canceled = false;
    fetch(`${API_BASE}/reference/flows/${encodeURIComponent(data.flowUuid)}`)
      .then(async (resp) => {
        if (!resp.ok) {
          return null;
        }
        const row = (await resp.json()) as CatalogFlow;
        if (!row.flow_uuid || !row.unit_group) {
          return null;
        }
        return { flowUuid: row.flow_uuid, unitGroup: row.unit_group };
      })
      .then((payload) => {
        if (canceled || !payload) {
          return;
        }
        setFlowUnitGroupByUuid((prev) => ({
          ...prev,
          [payload.flowUuid]: payload.unitGroup,
        }));
      })
      .catch(() => {
        // ignore
      });
    return () => {
      canceled = true;
    };
  }, [data.flowUuid, flowUnitGroupByUuid, sourcePort?.unitGroup]);

  const unitFactor = (unit: string) => unitDefinitions.find((item) =>
    item.unit_group === sourceUnitGroup && item.unit_name === unit)?.factor_to_reference;
  const displayRows = relationRows.map((row) => {
    const unit = rowUnit(row);
    const value = draftRows[row.edgeId] ?? row.amount;
    const from = unitFactor(unit);
    const to = unitFactor(draftUnit);
    const groupsDiffer = row.unitGroup && sourceUnitGroupRaw &&
      row.unitGroup.trim().toLowerCase() !== sourceUnitGroupRaw.trim().toLowerCase();
    // Never infer a conversion between distinct measurement bases from a unit label.
    const factor = groupsDiffer || row.customBasis || sourcePort?.unitGroupSwitch ? undefined
      : unit === draftUnit ? 1
      : from && to && from > 0 && to > 0 && Number.isFinite(from / to) ? from / to : undefined;
    return { ...row, value, factor, converted: factor ? value * factor : undefined };
  });
  const canSum = displayRows.length > 0 && displayRows.every((row) => Number.isFinite(row.converted));
  const draftInputTotal = displayRows.reduce((sum, row) => sum + (row.converted ?? 0), 0);
  const internalRequiredTotal = draftSourceTotal - draftExternalSale;
  const allBalanced = canSum && sourceMode === "balanced" && relationRows.every((row) => row.targetMode === "balanced");
  const balanceGap = internalRequiredTotal - draftInputTotal;
  const balancedOk = !sourceMissing && !inputMissing && allBalanced && Math.abs(balanceGap) < 1e-9;
  const canConfirm =
    Boolean(sourcePort) && relationRows.length > 0 && !sourceMissing && !inputMissing &&
    Number.isFinite(draftSourceTotal) &&
    Number.isFinite(draftExternalSale) &&
    draftExternalSale >= 0 &&
    (!wasteTreatmentRoute || draftSourceTotal >= 0) &&
    relationRows.every((row) => {
      const amount = draftRows[row.edgeId] ?? row.amount;
      return Number.isFinite(amount) && (!wasteTreatmentRoute || amount >= 0);
    });
  const title = t("线配平", "Flow Balance");
  const unitOptions = useMemo(() => {
    const groupUnits = sourceUnitGroup
      ? unitDefinitions.filter((item) => item.unit_group === sourceUnitGroup).map((item) => item.unit_name)
      : [];
    return Array.from(
      new Set(
        [sourceActualUnit, ...relationRows.map((row) => row.unit ?? ""), ...groupUnits]
          .map((u) => u.trim())
          .filter((u) => u.length > 0),
      ),
    );
  }, [relationRows, sourceActualUnit, sourceUnitGroup, unitDefinitions]);

  const convertValue = async (value: number, fromUnit: string, toUnit: string): Promise<number> => {
    if (!Number.isFinite(value) || fromUnit === toUnit) {
      return value;
    }
    try {
      const resp = await fetch(`${API_BASE}/units/convert`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          value,
          from_unit: fromUnit,
          to_unit: toUnit,
          unit_group: sourceUnitGroup,
        }),
      });
      if (!resp.ok) {
        return value;
      }
      const payload = (await resp.json()) as { converted_value?: number };
      return Number.isFinite(payload.converted_value) ? Number(payload.converted_value) : value;
    } catch {
      return value;
    }
  };

  const onChangeDraftUnit = async (nextUnit: string, input?: typeof relationRows[number]) => {
    if (separateUnits) {
      const previous = input ? rowUnit(input) : draftUnit;
      if (previous === nextUnit) return;
      let scale = 1;
      if (unitAutoScaleEnabled) {
        const from = unitFactor(previous);
        const to = unitFactor(nextUnit);
        if (!from || !to || from <= 0 || to <= 0 || !Number.isFinite(from / to)) {
          setAutoBalanceWarning(t("缺少有效的单位换算系数，已保留原单位。", "Missing unit conversion factor. Original unit retained."));
          return;
        }
        scale = from / to;
      }
      setAutoBalanceWarning("");
      if (input) {
        setDraftRows((rows) => ({ ...rows, [input.edgeId]: (rows[input.edgeId] ?? input.amount) * scale }));
        setDraftInputUnits((units) => ({ ...units, [input.edgeId]: nextUnit }));
      } else {
        setDraftSourceTotal(draftSourceTotal * scale);
        setDraftExternalSale(draftExternalSale * scale);
        setDraftUnit(nextUnit);
      }
      return;
    }
    if (nextUnit === draftUnit) {
      return;
    }
    if (!unitAutoScaleEnabled) {
      setDraftUnit(nextUnit);
      return;
    }
    const oldUnit = draftUnit;
    const nextSource = await convertValue(draftSourceTotal, oldUnit, nextUnit);
    const nextSale = await convertValue(draftExternalSale, oldUnit, nextUnit);
    const nextRows: Record<string, number> = {};
    for (const row of relationRows) {
      const current = draftRows[row.edgeId] ?? row.amount;
      nextRows[row.edgeId] = await convertValue(current, oldUnit, nextUnit);
    }
    setDraftSourceTotal(nextSource);
    setDraftExternalSale(nextSale);
    setDraftRows(nextRows);
    setDraftUnit(nextUnit);
  };

  const runAutoBalance = () => {
    setAutoBalanceWarning("");
    if (!canSum || treatmentBatch || sourceMissing) return;
    const EPS = 1e-6;
    if (displayRows.some((row) => row.value < -EPS) || draftSourceTotal < -EPS || draftExternalSale < -EPS) {
      setAutoBalanceWarning(t("检测到负值，无法自动配平。请先修正为非负数。", "Negative values detected. Please make all values non-negative before auto-balance."));
      return;
    }

    if (wasteTreatmentRoute) {
      // A balanced waste route has one producer and one treatment input.
      const row = displayRows[0];
      if (!row.factor) return;
      const inputChanged = Math.abs(row.value - row.amount) > EPS;
      if (!inputMissing && inputChanged && row.value > EPS) {
        if (Math.abs(draftSourceTotal - sourceActualTotal) > EPS && Math.abs(balanceGap) > EPS) {
          setAutoBalanceWarning(t("两端均已修改，请手动配平。", "Both sides changed. Balance manually."));
          return;
        }
        setDraftSourceTotal(draftInputTotal + draftExternalSale);
      } else if (internalRequiredTotal >= -EPS) {
        setDraftRows({ [row.edgeId]: Math.max(0, internalRequiredTotal) / row.factor });
        setMissingRows(new Set());
      }
      return;
    }

    // Preserve entered demands. Fill a unique gap in its own unit, then
    // increase supply only when the known demand and external sale require it.
    const gaps = displayRows.filter((row) => inputMissing
      ? missingRows.has(row.edgeId)
      : Math.abs(row.converted ?? 0) < EPS);
    if (gaps.length > 1) {
      setAutoBalanceWarning(t("有多个待配平输入，请先填写至多只剩一项。", "Enter all but one of the missing or zero inputs."));
      return;
    }
    const gap = gaps[0];
    const residual = balanceGap + (gap?.converted ?? 0);
    if (gap?.factor && residual >= -EPS) {
      setDraftRows({ ...draftRows, [gap.edgeId]: Math.max(0, residual) / gap.factor });
      setMissingRows(new Set());
    } else if (balanceGap < -EPS) {
      setDraftSourceTotal(draftInputTotal + draftExternalSale);
    } else if (!gap && draftExternalSale < EPS && balanceGap > EPS) {
      setDraftExternalSale(draftSourceTotal - draftInputTotal);
    } else if (Math.abs(balanceGap) < EPS) {
      setAutoBalanceWarning(t("已配平，无需自动配平。", "Already balanced. Auto-balance is not needed."));
    }
  };

  const commitEditingThen = (fn: () => void) => {
    const active = document.activeElement;
    if (active instanceof HTMLInputElement || active instanceof HTMLSelectElement || active instanceof HTMLTextAreaElement) {
      active.blur();
    }
    window.setTimeout(fn, 0);
  };

  const onAutoBalance = () => {
    commitEditingThen(runAutoBalance);
  };

  const onConfirm = () => {
    commitEditingThen(() => {
      if (!canConfirm) {
        return;
      }
      if (wasteTreatmentRoute) {
        const row = relationRows.find((item) => item.edgeId === edge.id);
        if (!row) return;
        setWasteTreatmentBalance(edge.id, {
          sourceAmount: draftSourceTotal,
          inputAmount: draftRows[edge.id] ?? row.amount,
          externalSaleAmount: draftExternalSale,
          unit: draftUnit,
          inputUnit,
        });
        handleClose();
        return;
      }
      const saved = applyFlowBalance(edge.id, {
        sourceAmount: draftSourceTotal,
        externalSaleAmount: draftExternalSale,
        unit: draftUnit,
        inputs: relationRows.map((row) => ({ edgeId: row.edgeId, amount: draftRows[row.edgeId] ?? row.amount, unit: rowUnit(row) })),
      });
      if (saved) handleClose();
      else setAutoBalanceWarning(t("配平连线已变化，请重新打开。", "Balance connections changed. Reopen the dialog."));
    });
  };

  return (
    <div className="inspector-block edge-balance-layout">
      <h3>{title}</h3>
      <div className={balancedOk ? "mode-hint balanced-ok" : allBalanced ? "mode-hint balanced" : "mode-hint normalized"}>
        {treatmentBatch
          ? t("处理批量独立于废物产生量", "The treatment batch is independent of waste output")
          : !canSum
          ? t("关联端口缺少单位换算依据", "Unit conversion unavailable for linked ports")
          : balancedOk
          ? t("已配平", "Balanced")
          : allBalanced
            ? t("输出需满足输入总量", "Outputs must match total inputs")
            : t("不需要满足守恒", "Conservation not required")}
      </div>
      {autoBalanceWarning && <div className="mode-hint balanced">{autoBalanceWarning}</div>}
      <div className="balance-summary">
        <span>{`${t("清单输出", "Inventory output")}: ${sourceMissing ? "—" : draftSourceTotal} ${draftUnit}`}</span>
        <span>{`${t("清单输入合计", "Inventory input total")}: ${inputMissing ? "—" : treatmentBatch && routeInput
          ? (draftRows[routeInput.edgeId] ?? routeInput.amount) + " " + inputUnit
          : canSum ? Number(draftInputTotal.toPrecision(12)) + " " + draftUnit : "—"}`}</span>
        <span>{`${t("外售量", "External sale")}: ${draftExternalSale}`}</span>
        {allBalanced && !sourceMissing && !inputMissing && <span className={Math.abs(balanceGap) < 1e-9 ? "ok" : "warn"}>{`${t("差值", "Gap")}: ${balanceGap}`}</span>}
      </div>
      <div className="balance-columns">
        <section className="balance-col source">
          <h4>{t("输出过程", "Output Process")}</h4>
          <div className="balance-card">
            <div className="balance-name">{sourceNode?.data.name ?? edge.source}</div>
            <div className="amount-unit-block">
              <div className="amount-unit-label-row amount-unit-label-row-3">
                <span>{t("产量", "Output Amount")}</span>
                <span>{t("外售量", "External Sale")}</span>
                <span>{t("单位", "Unit")}</span>
              </div>
              <div className="amount-unit-row amount-unit-row-3">
                <input
                  type="number"
                  aria-label={wasteTreatmentRoute ? t("分路产量", "Route output amount") : t("产量", "Output amount")}
                  placeholder={sourceMissing ? t("待填写", "Required") : undefined}
                  value={sourceMissing ? "" : Number.isFinite(draftSourceTotal) ? draftSourceTotal : 0}
                  onChange={(event) => {
                    setSourceMissing(event.target.value === "");
                    const value = Number(event.target.value) || 0;
                    setDraftSourceTotal(value);
                  }}
                />
                <input
                  type="number"
                  min={0}
                  aria-label={t("外售量", "External sale")}
                  disabled={wasteTreatmentRoute}
                  value={Number.isFinite(draftExternalSale) ? draftExternalSale : 0}
                  onChange={(event) => {
                    const value = Number(event.target.value);
                    setDraftExternalSale(Number.isFinite(value) ? Math.max(0, value) : 0);
                  }}
                />
                <select
                  aria-label={wasteTreatmentRoute ? t("分路产量单位", "Route output unit") : t("产量单位", "Output unit")}
                  value={draftUnit}
                  onChange={(event) => {
                    void onChangeDraftUnit(event.target.value);
                  }}
                >
                  {unitOptions.map((unit) => (
                    <option key={unit} value={unit}>
                      {unit}
                    </option>
                  ))}
                </select>
              </div>
            </div>
          </div>
        </section>

        <section className="balance-col target">
          <h4>{t("输入过程", "Input Process")}</h4>
          <div className="balance-list">
            {relationRows.map((row) => (
              <div className="balance-card" key={row.edgeId}>
                <div className="balance-name">{rowDisplayName(row)}</div>
                <div className="amount-unit-block">
                  <div className="amount-unit-label-row amount-unit-label-row-2">
                    <span>{t("输入量", "Input Amount")}</span>
                    <span>{t("单位", "Unit")}</span>
                  </div>
                  <div className="amount-unit-row amount-unit-row-2">
                    <input
                      type="number"
                      aria-label={wasteTreatmentRoute ? t("分路输入量", "Route input amount") : `${rowDisplayName(row)} ${t("输入量", "input amount")}`}
                      placeholder={missingRows.has(row.edgeId) ? t("待填写", "Required") : undefined}
                      value={missingRows.has(row.edgeId) ? "" : (draftRows[row.edgeId] ?? row.amount)}
                      onChange={(event) => {
                        const blank = event.target.value === "";
                        setMissingRows((previous) => {
                          const next = new Set(previous);
                          if (blank) next.add(row.edgeId);
                          else next.delete(row.edgeId);
                          return next;
                        });
                        const value = Number(event.target.value) || 0;
                        setDraftRows((prev) => ({
                          ...prev,
                          [row.edgeId]: value,
                        }));
                      }}
                    />
                    <select
                      aria-label={wasteTreatmentRoute ? t("分路输入单位", "Route input unit") : `${rowDisplayName(row)} ${t("输入单位", "input unit")}`}
                      value={rowUnit(row)}
                      onChange={(event) => {
                        void onChangeDraftUnit(event.target.value, row);
                      }}
                    >
                      {unitOptions.map((unit) => (
                        <option key={unit} value={unit}>
                          {unit}
                        </option>
                      ))}
                    </select>
                  </div>
                </div>
              </div>
            ))}
            {relationRows.length === 0 && <div className="table-empty">{t("暂无下游输入关系", "No downstream input relations")}</div>}
          </div>
        </section>
      </div>

      <div className="balance-actions bottom">
        <button type="button" onClick={onAutoBalance} disabled={sourceMissing || treatmentBatch || !canSum}>
          {t("自动配平", "Auto Balance")}
        </button>
        <button type="button" className="primary" disabled={!canConfirm} onClick={onConfirm}>
          {t("确认并保存", "Confirm and Save")}
        </button>
        <button type="button" onClick={handleClose}>
          {t("取消", "Cancel")}
        </button>
      </div>
    </div>
  );
}
