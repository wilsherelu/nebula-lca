from __future__ import annotations

import importlib
import json
import sys
import types
from pathlib import Path
from urllib import request, error
from urllib.parse import urlsplit

from numpy.linalg import LinAlgError

from .config import WORKSPACE_ROOT, settings
from .schemas import HybridGraph
from .solver import to_tiangong_like
from .services.public_flow_mapping_service import apply_elementary_mappings_to_snapshot


def _open_solver_request(req: request.Request, *, timeout: float):
    host = (urlsplit(req.full_url).hostname or "").casefold()
    if host in {"127.0.0.1", "localhost", "::1"}:
        return request.build_opener(request.ProxyHandler({})).open(req, timeout=timeout)
    return request.urlopen(req, timeout=timeout)


def _ensure_embedded_solver_core() -> None:
    if "app.core.matrix_builder" in sys.modules:
        return
    pyinstaller_root = Path(getattr(sys, "_MEIPASS", ""))
    bundled_core = pyinstaller_root / "solver-core"
    solver_core = bundled_core if bundled_core.exists() else WORKSPACE_ROOT / "nebula-lca-solver" / "app" / "core"
    if not solver_core.exists():
        alt = WORKSPACE_ROOT / "ref_code" / "nebula-lca-solver" / "app" / "core"
        solver_core = alt if alt.exists() else solver_core
    if not solver_core.exists():
        raise RuntimeError(f"embedded solver core not found: {solver_core}")
    core_package = types.ModuleType("app.core")
    core_package.__path__ = [str(solver_core)]  # type: ignore[attr-defined]
    sys.modules.setdefault("app.core", core_package)


def build_tiangong_technosphere(snapshot: dict) -> dict:
    try:
        _ensure_embedded_solver_core()
    except RuntimeError:
        # Server installations can deploy the Python solver in a separate image.
        url = settings.nebula_lca_solver_api_url.rstrip("/") + "/v1/technosphere"
        req = request.Request(
            url,
            data=json.dumps({"snapshot": snapshot}, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with _open_solver_request(req, timeout=120) as resp:
            return json.loads(resp.read().decode("utf-8"))
    matrix_builder = importlib.import_module("app.core.matrix_builder")
    return matrix_builder.build_matrices_from_snapshot(snapshot)["A"]


def _resolve_runtime_csv_dir(path: Path) -> Path:
    if path.is_file() and path.name == "active_manifest.json":
        manifest_path = path
    else:
        manifest_path = path / "active_manifest.json"
    if manifest_path.exists():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            artifact_dir = str(manifest.get("artifact_dir") or "").strip()
            if artifact_dir:
                return Path(artifact_dir)
        except Exception:
            pass
    return path


def _has_ef31_runtime_csvs(path: Path) -> bool:
    return (
        (path / "flow_index.csv").exists()
        and (path / "indicator_index.csv").exists()
        and (path / "lcia_factors.csv").exists()
    )


def _embedded_ef31_candidates() -> list[Path]:
    if settings.public_characterization_only:
        # Explicit public builds cannot auto-merge old user runtime or developer assets.
        return [Path(settings.nebula_lca_ef31_dir)]
    candidates: list[Path] = []
    pyinstaller_root_raw = str(getattr(sys, "_MEIPASS", "") or "").strip()
    if settings.desktop_mode:
        runtime_root = Path(settings.nebula_lca_runtime_root)
        candidates.extend([
            runtime_root / "ef31",
            runtime_root / "ef31" / "active_manifest.json",
        ])
        if pyinstaller_root_raw:
            pyinstaller_root = Path(pyinstaller_root_raw)
            candidates.extend([
                pyinstaller_root / "runtime" / "ef31",
                pyinstaller_root / "solver-data" / "EF3.1",
            ])
    candidates.append(Path(settings.nebula_lca_ef31_dir))
    return candidates


def _resolve_embedded_ef31_dirs() -> list[Path]:
    resolved_dirs: list[Path] = []
    seen: set[str] = set()
    for candidate in _embedded_ef31_candidates():
        resolved = _resolve_runtime_csv_dir(candidate)
        key = str(resolved.resolve()) if resolved.exists() else str(resolved)
        if key in seen:
            continue
        if _has_ef31_runtime_csvs(resolved):
            seen.add(key)
            resolved_dirs.append(resolved)
    if resolved_dirs:
        return resolved_dirs
    checked = [str(_resolve_runtime_csv_dir(candidate)) for candidate in _embedded_ef31_candidates()]
    raise FileNotFoundError("EF3.1 runtime CSVs not found; checked: " + "; ".join(checked))


def _resolve_embedded_ef31_dir() -> Path:
    return _resolve_embedded_ef31_dirs()[0]


def _run_embedded_lcia(snapshot: dict, lcia_methods: list[str]) -> dict:
    _ensure_embedded_solver_core()
    lcia_module = importlib.import_module("app.core.lcia")
    matrix_builder = importlib.import_module("app.core.matrix_builder")
    runtime_cache = importlib.import_module("app.core.ef31_runtime_cache")

    base = matrix_builder.build_matrices_from_snapshot(snapshot)
    issues = base.setdefault("issues", [])
    b_matrix = base["B"]
    ef31_dirs = _resolve_embedded_ef31_dirs()
    c_pack = runtime_cache.GLOBAL_EF31_RUNTIME_CACHE.build_c_matrix_from_sources(
        [str(path) for path in ef31_dirs],
        b_matrix,
        lcia_methods=lcia_methods,
        issues=issues,
    )
    c_matrix = c_pack["C"]
    values = lcia_module.compute_lcia(base["A"], b_matrix, c_matrix)
    indicator_lookup = c_pack.get("indicator_lookup", {})
    flow_name_map = {
        item.get("flow_uuid", ""): item.get("flow_name", "")
        for item in (snapshot.get("flows") or [])
        if item.get("flow_uuid")
    }
    runtime_flow_uuids = set(c_pack.get("runtime_flow_uuids", set()))
    missing_ef31_flow_uuids = [uuid for uuid in (b_matrix.get("rows") or []) if uuid not in runtime_flow_uuids]
    return {
        "summary": {
            "process_count": len(base["A"]["rows"]),
            "elementary_flow_count": len(b_matrix["rows"]),
            "indicator_count": len(c_matrix["rows"]),
            "issue_count": len(issues),
            "missing_ef31_flow_count": len(missing_ef31_flow_uuids),
            "ef31_runtime_cache_hit": bool(c_pack.get("cache_hit", False)),
            "ef31_runtime_source_count": int(c_pack.get("runtime_source_count", 0)),
            "ef31_runtime_sources": [str(path) for path in ef31_dirs],
        },
        "missing_ef31_flow_uuids": missing_ef31_flow_uuids,
        "missing_ef31_flows": [
            {"flow_uuid": uuid, "flow_name": flow_name_map.get(uuid, ""), "covered_by_runtime_sources": 0}
            for uuid in missing_ef31_flow_uuids
        ],
        "indicator_index": [
            {"indicator_index": idx, **(indicator_lookup.get(idx, {}))}
            for idx in c_matrix["rows"]
        ],
        "process_index": base["A"]["rows"],
        "values": values.tolist(),
        "mmr_path": None,
        "issues": issues,
    }


def _run_embedded_pts_compile(payload: dict) -> dict:
    _ensure_embedded_solver_core()
    pts_compile = importlib.import_module("app.core.pts_compile")
    result = pts_compile.compile_pts_from_payload(payload)
    return {
        "matrix_size": int(result.get("matrix_size", 0)),
        "invertible": bool(result.get("invertible", True)),
        "warnings": result.get("warnings", []),
        "virtual_processes": result.get("virtual_processes", []),
    }


def _source_elementary_flow_uuids(snapshot: dict) -> set[str]:
    return {
        str(flow.get("flow_uuid") or "").strip()
        for flow in (snapshot.get("flows") or [])
        if str(flow.get("flow_type") or "") == "Elementary flow"
        and str(flow.get("flow_uuid") or "").strip()
    }


def _runtime_covered_elementary_uuids(snapshot: dict, runtime_dirs=None) -> set[str]:
    """Return source elementary UUIDs already characterized by the active runtime.

    Reuses the solver's in-process runtime cache so the flow index is parsed once
    per runtime directory instead of once per calculation.
    """
    source_uuids = _source_elementary_flow_uuids(snapshot)
    if not source_uuids:
        return set()
    _ensure_embedded_solver_core()
    runtime_cache = importlib.import_module("app.core.ef31_runtime_cache")
    covered: set[str] = set()
    for ef_dir in runtime_dirs if runtime_dirs is not None else _resolve_embedded_ef31_dirs():
        source, _ = runtime_cache.GLOBAL_EF31_RUNTIME_CACHE._get_source(str(ef_dir))
        covered.update(source.flow_uuid_to_index.keys())
    return source_uuids & covered


def run_tiangong_lcia(
    graph: HybridGraph,
    *,
    flow_type_by_uuid: dict[str, str] | None = None,
    flow_source_by_uuid: dict[str, str] | None = None,
    lcia_methods: list[str] | None = None,
) -> dict:
    snapshot = to_tiangong_like(
        graph,
        flow_type_by_uuid=flow_type_by_uuid,
        flow_source_by_uuid=flow_source_by_uuid,
    )
    # The embedded runtime characterizes flows by their own UUIDs. Do not map a
    # source flow that the selected runtime already covers into another database.
    preserve_native_uuids = (
        _runtime_covered_elementary_uuids(snapshot) if settings.desktop_mode else None
    )
    elementary_mapping_trace = apply_elementary_mappings_to_snapshot(
        snapshot,
        preserve_native_uuids=preserve_native_uuids,
    )
    payload = json.dumps(
        {"snapshot": snapshot, "lcia_methods": lcia_methods or ["EF v3.1"]},
        ensure_ascii=False,
    ).encode("utf-8")
    if settings.desktop_mode:
        solver_output = _run_embedded_lcia(snapshot, lcia_methods or ["EF v3.1"])
        solver_output["elementary_flow_mappings"] = elementary_mapping_trace
        return {
            "tiangong_like_input": snapshot,
            "solver_output": solver_output,
        }
    api_url = settings.nebula_lca_solver_api_url.rstrip("/") + "/v1/lcia"
    req = request.Request(
        api_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with _open_solver_request(req, timeout=120) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="ignore")
        if exc.code == 400:
            try:
                response = json.loads(detail)
            except json.JSONDecodeError:
                response = None
            reason = response.get("detail") if isinstance(response, dict) else None
            if reason == "Singular matrix" or (
                isinstance(reason, dict) and reason.get("code") == "TECHNOSPHERE_MATRIX_SINGULAR"
            ):
                raise LinAlgError("Singular technosphere matrix") from exc
        raise RuntimeError(f"tiangong solver api failed (status={exc.code}): {detail}") from exc
    except Exception as exc:
        raise RuntimeError(f"tiangong solver api request failed: {exc}") from exc

    return {
        "tiangong_like_input": snapshot,
        "solver_output": {**data, "elementary_flow_mappings": elementary_mapping_trace},
    }


def run_tiangong_pts_compile(payload: dict) -> dict:
    if settings.desktop_mode:
        return _run_embedded_pts_compile(payload)
    body = json.dumps({"payload": payload}, ensure_ascii=False).encode("utf-8")
    api_url = settings.nebula_lca_solver_api_url.rstrip("/") + "/v1/pts/compile"
    req = request.Request(
        api_url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with _open_solver_request(req, timeout=120) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="ignore")
        raise RuntimeError(f"tiangong pts api failed (status={exc.code}): {detail}") from exc
    except Exception as exc:
        raise RuntimeError(f"tiangong pts api request failed: {exc}") from exc
