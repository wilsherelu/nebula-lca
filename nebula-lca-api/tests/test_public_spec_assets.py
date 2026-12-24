"""The public desktop payload may only carry license-verifiable characterization assets."""
from __future__ import annotations

import re
from pathlib import Path

SPEC = Path(__file__).resolve().parents[1] / "pyinstaller" / "nebula-lca-public.spec"


def _packed_files() -> list[str]:
    text = SPEC.read_text(encoding="utf-8")
    block = text.split("files = [", 1)[1].split("]", 1)[0]
    return re.findall(r'"([^"]+)"', block)


def test_public_spec_keeps_api_metadata_separate_from_solver_tables() -> None:
    packed = _packed_files()
    assert "EF3.1/indicator_index.csv" in packed, "indicator/unit metadata table must ship"
    for forbidden in ("EF3.1/flow_index.csv", "EF3.1/lcia_factors.csv"):
        assert forbidden not in packed, f"{forbidden} would duplicate the solver tables"


def test_public_runtime_ignores_stale_local_characterization(monkeypatch, tmp_path):
    from app import solver_adapter
    configured = tmp_path / "verified-public"
    monkeypatch.setattr(solver_adapter.settings, "desktop_mode", True)
    monkeypatch.setattr(solver_adapter.settings, "public_characterization_only", True)
    monkeypatch.setattr(solver_adapter.settings, "nebula_lca_ef31_dir", str(configured))
    monkeypatch.setattr(solver_adapter.settings, "nebula_lca_runtime_root", str(tmp_path / "stale"))
    assert solver_adapter._embedded_ef31_candidates() == [configured]


def test_public_spec_packs_license_clean_characterization_tables() -> None:
    text = SPEC.read_text(encoding="utf-8")
    assert 'ef31_public = solver_root / "data" / "EF3.1"' in text
    assert 'Path("data") / "ef31-characterization"' in text
    assert 'for _name in ("flow_index.csv", "indicator_index.csv", "lcia_factors.csv", "regional_factors.csv"):' in text
    assert "raise FileNotFoundError(f\"Public EF3.1 characterization asset missing" in text


def test_public_spec_never_packs_the_bundled_ef31_runtime() -> None:
    """The ecoinvent LCIA-implementation runtime must not ship, under any destination.

    ``desktop_entry._seed_runtime_if_needed`` copies ``_internal/runtime`` into the user's data
    dir on first boot, and ``solver_adapter._embedded_ef31_candidates`` puts that copy FIRST in
    the merged characterization order — so shipping it would let an unlicensed method package
    outrank the license-clean trio without any code change being visible in the payload layout.
    """
    text = SPEC.read_text(encoding="utf-8")
    code = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    assert "release_assets" not in code, "public spec must not resolve the official EF3.1 runtime"
    assert "lcia-official" not in code
    assert 'Path("runtime")' not in code
    assert '"runtime/ef31"' not in code and "'runtime/ef31'" not in code


def test_ef31_public_dataset_and_frozen_bundle(tmp_path, monkeypatch):
    import csv
    import sys

    data_dir = SPEC.parents[2] / 'nebula-lca-solver' / 'data' / 'EF3.1'

    def count_rows(path):
        with path.open('r', encoding='utf-8-sig', newline='') as handle:
            reader = csv.reader(handle, delimiter=';')
            next(reader, None)
            return sum(1 for row in reader if any(cell.strip() for cell in row))

    def extract_indicator_ids(path, expected_rows):
        with path.open('r', encoding='utf-8-sig', newline='') as handle:
            reader = csv.reader(handle, delimiter=';')
            header = next(reader, None)
            assert header is not None, f'{path.name} is empty'
            ids = set()
            row_count = 0
            for row in reader:
                ids.add(int(row[0]))
                row_count += 1
            assert row_count == expected_rows
            return ids

    assert extract_indicator_ids(data_dir / 'indicator_index.csv', 25) == set(range(25))
    assert count_rows(data_dir / 'flow_index.csv') == 89070
    assert extract_indicator_ids(data_dir / 'lcia_factors.csv', 319575) == set(range(25))

    characterization_dir = tmp_path / 'data' / 'ef31-characterization'
    characterization_dir.mkdir(parents=True)
    for filename in ('flow_index.csv', 'indicator_index.csv', 'lcia_factors.csv'):
        (characterization_dir / filename).touch()

    monkeypatch.setattr(sys, '_MEIPASS', str(tmp_path), raising=False)
    from app.config import _default_ef31_dir

    assert _default_ef31_dir() == str(characterization_dir)
