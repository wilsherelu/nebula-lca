import fastapi
import pytest

from app.api.projects import validate_version_edit


KNOWN_FALSE_CODES = (
    "INVALID_EDGE_PORT_BINDING",
    "DUPLICATE_EDGE_BINDING",
    "DUPLICATE_PROCESS_NAME",
)


def _graph_json():
    return {"nodes": [], "edges": []}


@pytest.mark.parametrize("code", KNOWN_FALSE_CODES)
def test_validate_version_edit_returns_false_for_known_contract_errors(
    monkeypatch, code
):
    def raise_contract_error(*args, **kwargs):
        raise fastapi.HTTPException(status_code=400, detail={"code": code})

    monkeypatch.setattr(
        "app.api.projects.validate_graph_contract", raise_contract_error
    )

    assert validate_version_edit(_graph_json()) is False


@pytest.mark.parametrize("code", ["UNKNOWN_ERROR", "INVALID_NODE_TYPE"])
def test_validate_version_edit_reraises_other_http_exceptions(monkeypatch, code):
    error = fastapi.HTTPException(status_code=400, detail={"code": code})

    def raise_contract_error(*args, **kwargs):
        raise error

    monkeypatch.setattr(
        "app.api.projects.validate_graph_contract", raise_contract_error
    )

    with pytest.raises(fastapi.HTTPException) as exc_info:
        validate_version_edit(_graph_json())

    assert exc_info.value is error


def test_validate_version_edit_reraises_non_http_exceptions(monkeypatch):
    error = RuntimeError("unexpected contract failure")

    def raise_contract_error(*args, **kwargs):
        raise error

    monkeypatch.setattr(
        "app.api.projects.validate_graph_contract", raise_contract_error
    )

    with pytest.raises(RuntimeError) as exc_info:
        validate_version_edit(_graph_json())

    assert exc_info.value is error
