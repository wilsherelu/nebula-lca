from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.responses import Response
from fastapi.routing import APIRoute
from sqlalchemy.orm import Session

from ..database import get_db
from ..provider_schemas import (
    ProviderCatalogResolveRequest,
    ProviderCatalogResolveResponse,
    ProviderModelSnapshot,
    ProviderSolveRequest,
    ProviderSolveResponse,
)
from ..services.provider_v1 import (
    ProviderContractError,
    engine_identity,
    get_model_snapshot,
    resolve_catalog,
    resolve_flow_candidates,
    provider_solve_runtime_fingerprint,
    solve_provider,
)
from ..services.provider_idempotency import execute_idempotent_solve
from ..services.park_activity_solve import (
    ParkActivitySolveRequest,
    ParkActivitySolveResponse,
    solve_park_activity,
)


router = APIRouter(prefix="/api/provider/v1", tags=["provider-v1"])


def _raise_contract_error(exc: ProviderContractError) -> None:
    detail = {"code": exc.code, "message": exc.message}
    if exc.details:
        detail["details"] = exc.details
    headers = None
    retry_after = exc.details.get("retry_after_seconds")
    if exc.code == "IDEMPOTENCY_REQUEST_IN_PROGRESS" and retry_after is not None:
        headers = {"Retry-After": str(retry_after)}
    raise HTTPException(status_code=exc.status_code, detail=detail, headers=headers) from exc


@router.get(
    "/models/{project_id}/versions/{version}/snapshot",
    response_model=ProviderModelSnapshot,
)
def model_snapshot(project_id: str, version: int, db: Session = Depends(get_db)) -> ProviderModelSnapshot:
    try:
        return get_model_snapshot(db, project_id, version)
    except ProviderContractError as exc:
        _raise_contract_error(exc)


@router.post("/solve", response_model=ProviderSolveResponse)
def solve(
    payload: ProviderSolveRequest,
    db: Session = Depends(get_db),
) -> ProviderSolveResponse | Response:
    try:
        if payload.idempotency_key is not None:
            frozen_body = execute_idempotent_solve(
                db,
                payload,
                runtime_fingerprint_factory=lambda: provider_solve_runtime_fingerprint(
                    db,
                    payload,
                ),
                solve=lambda run_id: solve_provider(db, payload, run_id=run_id),
            )
            return Response(content=frozen_body, media_type="application/json")
        response = solve_provider(db, payload)
    except ProviderContractError as exc:
        _raise_contract_error(exc)

    return response


class _ParkInventoryRoute(APIRoute):
    def get_route_handler(self):
        handle = super().get_route_handler()

        async def handle_without_echoing_invalid_values(request):
            try:
                return await handle(request)
            except RequestValidationError as exc:
                # JSON exponent overflow can reach validation as infinity.
                # Returning the raw input would make the 422 body unencodable.
                detail = [
                    {key: error[key] for key in ("loc", "msg", "type")}
                    for error in exc.errors()
                ]
                raise HTTPException(status_code=422, detail=detail) from exc

        return handle_without_echoing_invalid_values


_park_inventory = APIRouter(route_class=_ParkInventoryRoute)


@_park_inventory.post("/park-inventory/solve", response_model=ParkActivitySolveResponse)
def park_inventory_solve(payload: ParkActivitySolveRequest) -> ParkActivitySolveResponse:
    try:
        return solve_park_activity(payload, engine=engine_identity())
    except ProviderContractError as exc:
        _raise_contract_error(exc)


router.include_router(_park_inventory)


@router.post("/catalog/resolve", response_model=ProviderCatalogResolveResponse)
def catalog_resolve(
    payload: ProviderCatalogResolveRequest,
    db: Session = Depends(get_db),
) -> ProviderCatalogResolveResponse:
    try:
        return ProviderCatalogResolveResponse(
            items=resolve_catalog(db, payload),
            candidate_sets=resolve_flow_candidates(db, payload),
        )
    except ProviderContractError as exc:
        _raise_contract_error(exc)
