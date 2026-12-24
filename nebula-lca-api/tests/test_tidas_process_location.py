import pytest

from app.services.tidas_import_core import _process_location


def _row_with_location(location):
    return {
        "processDataSet": {
            "processInformation": {
                "geography": {
                    "locationOfOperationSupplyOrProduction": location,
                }
            }
        }
    }


def _info_with_location(location):
    return {
        "geography": {
            "locationOfOperationSupplyOrProduction": location,
        }
    }


def test_root_at_overrides_extension_cn():
    row = _row_with_location({"@location": " AT "})
    info = _info_with_location({"@location": "CN"})
    assert _process_location(row, info, {"location": "FR"}) == "AT"


def test_nested_de_falls_back_within_location_dict():
    row = _row_with_location(
        {"@location": "   ", "location": {"@location": "", "#text": " DE "}}
    )
    info = _info_with_location("CN")
    assert _process_location(row, info, {"location": "FR"}) == "DE"


def test_geography_location_falls_back_to_de():
    row = {
        "processDataSet": {
            "processInformation": {
                "geography": {"location": {"@location": " DE "}}
            }
        }
    }
    info = _info_with_location("CN")
    assert _process_location(row, info, {}) == "DE"


def test_blank_root_falls_back_to_extension_cn():
    row = _row_with_location(" \t\n ")
    info = _info_with_location({"location": " CN "})
    assert _process_location(row, info, {"location": "FR"}) == "CN"


@pytest.mark.parametrize(
    ("row", "info", "payload"),
    [
        ({}, {}, {}),
        (None, None, None),
        ({"processDataSet": {"processInformation": {}}}, {}, {"location": "   "}),
        ({"processDataSet": []}, {"geography": "invalid"}, {"location": 123}),
    ],
)
def test_missing_returns_empty_string(row, info, payload):
    assert _process_location(row, info, payload) == ""
