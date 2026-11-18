from __future__ import annotations

import math
import re
from typing import Annotated, Any, Literal

import numpy as np
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator, model_validator

from ..provider_schemas import ProviderEngineIdentity
from .provider_contract import ProviderContractError

RESULT_SCHEMA_VERSION = "park-activity-solve-result/v1"
MAX_ACTIVITY_COUNT = 256
MAX_ACTIVITY_ID_LENGTH = 128
CONDITION_NUMBER_LIMIT = 1e10
# A solved coefficient may undershoot zero by 1e-12 * max(abs(x)) from rounding only.
NEGATIVE_TOLERANCE_FACTOR = 1e-12
RESIDUAL_TOLERANCE_FACTOR = 1e-10


def _finite_json_number(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("coefficients must be finite JSON numbers")
    try:
        result = float(value)
    except (OverflowError, ValueError) as exc:
        raise ValueError("coefficients must be finite JSON numbers") from exc
    if not math.isfinite(result):
        raise ValueError("coefficients must be finite JSON numbers")
    return result


FiniteNumber = Annotated[float, BeforeValidator(_finite_json_number)]
MatrixRow = Annotated[list[FiniteNumber], Field(max_length=MAX_ACTIVITY_COUNT)]


class ParkActivitySolveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["park-activity-solve-request/v1"]
    basis_sha256: str
    activity_ids: list[str] = Field(min_length=1, max_length=MAX_ACTIVITY_COUNT)
    G: list[MatrixRow] = Field(max_length=MAX_ACTIVITY_COUNT)
    d: list[FiniteNumber] = Field(min_length=1, max_length=MAX_ACTIVITY_COUNT)

    @field_validator("basis_sha256", mode="before")
    @classmethod
    def validate_basis_sha256(cls, value: Any) -> str:
        if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("basis_sha256 must be 64 lowercase hexadecimal characters")
        return value

    @model_validator(mode="before")
    @classmethod
    def bound_dimensions(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        for field_name in ("activity_ids", "G", "d"):
            sequence = value.get(field_name)
            if isinstance(sequence, (list, tuple)) and len(sequence) > MAX_ACTIVITY_COUNT:
                raise ValueError(f"{field_name} must contain at most {MAX_ACTIVITY_COUNT} entries")
        matrix = value.get("G")
        if isinstance(matrix, (list, tuple)):
            for row in matrix:
                if isinstance(row, (list, tuple)) and len(row) > MAX_ACTIVITY_COUNT:
                    raise ValueError(f"G rows must contain at most {MAX_ACTIVITY_COUNT} entries")
        return value

    @field_validator("activity_ids", mode="before")
    @classmethod
    def require_string_activity_ids(cls, value: Any) -> Any:
        if not isinstance(value, (list, tuple)):
            raise ValueError("activity_ids must be a list of strings")
        if any(not isinstance(activity_id, str) for activity_id in value):
            raise ValueError("activity IDs must be strings")
        return value

    @field_validator("activity_ids")
    @classmethod
    def validate_activity_ids(cls, value: list[str]) -> list[str]:
        for activity_id in value:
            if not activity_id or activity_id != activity_id.strip():
                raise ValueError("activity IDs must be non-empty and trimmed")
            if len(activity_id) > MAX_ACTIVITY_ID_LENGTH:
                raise ValueError(f"activity IDs must be at most {MAX_ACTIVITY_ID_LENGTH} characters")
        if len(set(value)) != len(value):
            raise ValueError("activity IDs must be unique")
        if value != sorted(value):
            raise ValueError("activity IDs must be sorted")
        return value

    @model_validator(mode="after")
    def validate_equation(self) -> "ParkActivitySolveRequest":
        count = len(self.activity_ids)
        if len(self.G) != count:
            raise ValueError("G must have exactly one row per activity ID")
        for row in self.G:
            if len(row) != count:
                raise ValueError("G must be square in activity ID order")
        for index, row in enumerate(self.G):
            for column, coefficient in enumerate(row):
                if index == column:
                    if coefficient > 1:
                        raise ValueError("G diagonal coefficients must be <= 1")
                elif coefficient > 0:
                    raise ValueError("G off-diagonal coefficients must be <= 0")
        if len(self.d) != count:
            raise ValueError("d must have exactly one coefficient per activity ID")
        if any(component < 0 for component in self.d):
            raise ValueError("d coefficients must be nonnegative")
        if not any(component > 0 for component in self.d):
            raise ValueError("d must have at least one positive component")
        return self


class ParkActivitySolveResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["park-activity-solve-result/v1"]
    basis_sha256: str
    activity_ids: list[str]
    activity: list[float]
    condition_number: float
    max_relative_residual: float
    engine: ProviderEngineIdentity


def _ill_conditioned(message: str) -> ProviderContractError:
    return ProviderContractError(
        422,
        "PARK_ACTIVITY_ILL_CONDITIONED",
        message,
    )


def solve_park_activity(
    request: ParkActivitySolveRequest,
    *,
    engine: ProviderEngineIdentity,
) -> ParkActivitySolveResponse:
    matrix = np.asarray(request.G, dtype=np.float64)
    demand = np.asarray(request.d, dtype=np.float64)

    try:
        with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
            condition_number = float(np.linalg.cond(matrix, 2))
    except np.linalg.LinAlgError as exc:
        raise _ill_conditioned("The activity matrix cannot be conditioned.") from exc

    if not math.isfinite(condition_number):
        raise _ill_conditioned("The activity matrix has a non-finite condition number.")
    if condition_number > CONDITION_NUMBER_LIMIT:
        raise _ill_conditioned("The activity matrix exceeds the supported condition limit.")

    try:
        with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
            activity = np.linalg.solve(matrix, demand)
    except np.linalg.LinAlgError as exc:
        raise _ill_conditioned("The activity matrix is singular.") from exc

    if not np.all(np.isfinite(activity)):
        raise _ill_conditioned("The activity solve produced non-finite coefficients.")

    max_abs_activity = float(np.max(np.abs(activity)))
    negative_tolerance = NEGATIVE_TOLERANCE_FACTOR * max_abs_activity
    negative_indices = np.flatnonzero(activity < -negative_tolerance)
    if negative_indices.size:
        raise ProviderContractError(
            422,
            "PARK_ACTIVITY_NEGATIVE",
            "The activity solve produced negative coefficients beyond numerical roundoff.",
            activity_ids=[request.activity_ids[int(index)] for index in negative_indices],
        )

    activity = np.where(activity <= 0, 0.0, activity)

    with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
        scale = np.abs(matrix) @ np.abs(activity) + np.abs(demand)
        residual = np.abs(matrix @ activity - demand)

    finite_rows = np.isfinite(scale) & np.isfinite(residual)
    if not np.all(finite_rows):
        raise ProviderContractError(
            422,
            "PARK_ACTIVITY_UNBALANCED",
            "The activity solve produced a non-finite row scale or residual.",
            activity_ids=[
                request.activity_ids[int(index)]
                for index in np.flatnonzero(~finite_rows)
            ],
        )

    unbalanced_indices = np.flatnonzero(residual > RESIDUAL_TOLERANCE_FACTOR * scale)
    if unbalanced_indices.size:
        raise ProviderContractError(
            422,
            "PARK_ACTIVITY_UNBALANCED",
            "The activity solve does not balance the equation within tolerance.",
            activity_ids=[request.activity_ids[int(index)] for index in unbalanced_indices],
        )

    relative_residual = np.zeros_like(residual)
    positive_scale = scale > 0
    relative_residual[positive_scale] = residual[positive_scale] / scale[positive_scale]
    max_relative_residual = float(np.max(relative_residual))
    if not math.isfinite(max_relative_residual):
        raise ProviderContractError(
            422,
            "PARK_ACTIVITY_UNBALANCED",
            "The activity solve produced a non-finite relative residual.",
        )

    return ParkActivitySolveResponse(
        schema_version=RESULT_SCHEMA_VERSION,
        basis_sha256=request.basis_sha256,
        activity_ids=list(request.activity_ids),
        activity=[float(value) for value in activity],
        condition_number=condition_number,
        max_relative_residual=max_relative_residual,
        engine=engine,
    )