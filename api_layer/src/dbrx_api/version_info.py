"""Application version from repo ``config.json`` ``appVersion`` (EDP pipeline source of truth)."""

from __future__ import annotations

import json
from pathlib import Path

_FALLBACK = "0.0.1"


def _config_paths() -> list[Path]:
    """Repo root first, then ``api_layer/config.json`` (e.g. Azure bundle without monorepo root)."""
    api_layer = Path(__file__).resolve().parent.parent.parent
    repo_root = api_layer.parent
    return [repo_root / "config.json", api_layer / "config.json"]


def read_app_version() -> str:
    """Return ``appVersion`` from the first readable ``config.json``, else ``_FALLBACK``."""
    for cfg in _config_paths():
        try:
            if not cfg.is_file():
                continue
            data = json.loads(cfg.read_text(encoding="utf-8"))
            v = data.get("appVersion")
            if isinstance(v, (int, float)):
                v = str(v)
            if isinstance(v, str) and v.strip():
                return v.strip()
        except Exception:
            continue
    return _FALLBACK


VERSION: str = read_app_version()
