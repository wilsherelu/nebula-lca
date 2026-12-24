from pathlib import Path

import numpy as np

from app.core.ef31_runtime_cache import Ef31RuntimeCache
from app.core.lcia import compute_lcia
from app.core.matrix_builder import _build_matrix
from app.core.regional import process_country


def test_country_selection_precedes_supply_chain_aggregation():
    root = str(Path(__file__).resolve().parents[1] / "data/EF3.1")
    flow = "08a91e70-3ddc-11dd-96ae-0050c2490048"
    ids = ["p1", "p2", "p3", "p4", "p5"]
    a = _build_matrix(ids, ids, {**{(p, p): 1 for p in ids}, ("p1", "p2"): -2})
    b = _build_matrix([flow], ids, {(flow, p): 1 for p in ids})
    b["countries"] = [process_country(x) for x in ("at", "DE", "", "CN", "GLO")]
    cache = Ef31RuntimeCache()
    for pack in (cache.build_c_matrix_from_dir(root, b), cache.build_c_matrix_from_sources([root], b)):
        c = pack["C"]
        assert len(c["rows"]) == 25
        np.testing.assert_allclose(compute_lcia(a, b, c)[0], [1.72, 7.44, 3.02, 3.02, 3.02])


def test_explicit_zero_is_not_a_missing_factor():
    a = _build_matrix(["p"], ["p"], {("p", "p"): 1})
    b = _build_matrix(["f"], ["p"], {("f", "p"): 3})
    b["countries"] = ["AT"]
    c = _build_matrix([0], ["f"], {(0, "f"): 2})
    c["regional"] = [{"row": 0, "col": "f", "values": {"": 2, "AT": 0}}]
    assert compute_lcia(a, b, c)[0, 0] == 0
