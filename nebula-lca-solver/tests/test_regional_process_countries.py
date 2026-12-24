import numpy as np
from app.core.regional import apply_regional


def test_apply_regional_matches_country_per_process_and_falls_back():
    b_matrix = {"countries": ["AT", "DE", "CN", ""]}
    c_matrix = {
        "rows": ["acid"],
        "cols": ["f"],
        "regional": [
            {"row": "acid", "col": "f", "values": {"AT": 1.72, "DE": 4.0, "": 3.02}}
        ],
    }
    b = np.array([[-2.5, 3.0, -1.5, 4.0]], dtype=float)
    c = np.array([[3.02]], dtype=float)

    b_before = b.copy()
    c_before = c.copy()

    actual = apply_regional(b_matrix, c_matrix, b, c)

    assert isinstance(actual, np.ndarray)
    expected = np.array(
        [
            [
                -2.5 * 1.72,  # AT regional value
                3.0 * 4.0,    # DE regional value
                -1.5 * 3.02,  # CN missing -> default c
                4.0 * 3.02,   # "" regional value
            ]
        ],
        dtype=float,
    )
    np.testing.assert_allclose(actual, expected)
    np.testing.assert_array_equal(b, b_before)
    np.testing.assert_array_equal(c, c_before)
