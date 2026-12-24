import csv
import math
import re
from pathlib import Path

import numpy as np


_COUNTRY_RE = re.compile(r"^[A-Z]{2}$")


def process_country(location):
    if location is None:
        return "CN"
    if not isinstance(location, str):
        return ""
    value = location.strip().upper()
    if not value or value == "中国" or value.startswith("CN-"):
        return "CN"
    # Regional labels outside the ILCD country list use unspecified factors.
    if value in {"SX", "BL", "GG", "MF", "SS", "CW", "JE", "CS", "IM"}:
        return ""
    if _COUNTRY_RE.fullmatch(value):
        return value
    return ""


def load_regional(root, factors):
    path = Path(root) / "regional_factors.csv"
    regional = {}
    if not path.is_file():
        return regional

    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle, delimiter=";")
        try:
            header = next(reader)
        except StopIteration:
            return regional
        header = [column.strip() for column in header]
        try:
            indicator_pos = header.index("indicator_index")
            flow_pos = header.index("flow_index")
            location_pos = header.index("location")
            value_pos = header.index("value")
        except ValueError as exc:
            raise ValueError("invalid regional_factors.csv header") from exc

        required_length = max(indicator_pos, flow_pos, location_pos, value_pos) + 1
        for row in reader:
            if not row or all(not cell.strip() for cell in row):
                continue
            if len(row) < required_length:
                row = row + [""] * (required_length - len(row))
            try:
                flow_idx = int(row[flow_pos].strip())
                indicator_idx = int(row[indicator_pos].strip())
            except ValueError as exc:
                raise ValueError("invalid regional factor index") from exc

            raw_location = row[location_pos].strip()
            location = raw_location.upper()

            try:
                value = float(row[value_pos].strip())
            except ValueError as exc:
                raise ValueError("invalid regional factor value") from exc
            if not math.isfinite(value):
                raise ValueError("non-finite regional factor value")

            flow_group = regional.setdefault(flow_idx, {})
            indicator_group = flow_group.setdefault(indicator_idx, {})
            if location in indicator_group:
                raise ValueError("duplicate country in regional factors")
            indicator_group[location] = value

    for flow_idx, indicator_groups in regional.items():
        if flow_idx in factors and factors[flow_idx] is not None:
            entries = factors[flow_idx]
            entries[:] = [
                (indicator_idx, value)
                for indicator_idx, value in entries
                if indicator_idx not in indicator_groups
            ]
            for indicator_idx, location_values in indicator_groups.items():
                if "" in location_values:
                    entries.append((indicator_idx, location_values[""]))
        else:
            defaults = [
                (indicator_idx, location_values[""])
                for indicator_idx, location_values in indicator_groups.items()
                if "" in location_values
            ]
            if defaults:
                factors[flow_idx] = defaults

    return regional



def apply_regional(b_matrix: dict, c_matrix: dict, b: np.ndarray, c: np.ndarray) -> np.ndarray:
    cb = c @ b
    countries, entries = list(b_matrix.get("countries") or []), c_matrix.get("regional") or []
    rows, cols = list(c_matrix.get("rows") or []), list(c_matrix.get("cols") or [])
    for entry in entries:
        row, col = entry.get("row"), entry.get("col")
        if row not in rows or col not in cols:
            continue
        ri, fi, values = rows.index(row), cols.index(col), entry.get("values") or {}
        default = values.get("", 0.0)
        for ci, country in enumerate(countries):
            if country in values:
                cb[ri, ci] += (values[country] - default) * b[fi, ci]
    return cb
