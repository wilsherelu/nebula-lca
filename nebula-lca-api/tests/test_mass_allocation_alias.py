import pytest

from app.allocation import calculate_product_allocation


def _factor_values(result, products):
    if isinstance(result.factors, dict):
        return [result.factors[product["id"]] for product in products]
    return list(result.factors)


def test_calculate_product_allocation_uses_mass_alias_and_unit_factors():
    products = [
        {"id": "kg-product", "unitGroup": "mass", "unit": "kg", "amount": 1},
        {"id": "g-product", "unitGroup": "mass", "unit": "g", "amount": 500},
    ]
    unit_factor_by_group_and_name = {
        ("Units of mass", "kg"): 1.0,
        ("Units of mass", "g"): 0.001,
        ("unrelated", "kg"): 9.0,
    }

    result = calculate_product_allocation(
        products,
        process_uuid="p",
        unit_factor_by_group_and_name=unit_factor_by_group_and_name,
    )

    assert _factor_values(result, products) == pytest.approx([2 / 3, 1 / 3])


def test_calculate_product_allocation_requires_manual_for_unknown_unit():
    products = [
        {"id": "kg-product", "unitGroup": "mass", "unit": "kg", "amount": 1},
        {"id": "unknown-product", "unitGroup": "mass", "unit": "lb", "amount": 500},
    ]
    unit_factor_by_group_and_name = {
        ("Units of mass", "kg"): 1.0,
        ("Units of mass", "g"): 0.001,
        ("unrelated", "kg"): 9.0,
    }

    result = calculate_product_allocation(
        products,
        process_uuid="p",
        unit_factor_by_group_and_name=unit_factor_by_group_and_name,
    )

    assert result.manual_required
