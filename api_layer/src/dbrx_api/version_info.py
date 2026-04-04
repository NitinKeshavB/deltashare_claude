"""Application version from repo ``config.json`` ``appVersion`` (EDP pipeline source of truth)."""

from __future__ import annotations

import json
import os
from pathlib import Path

_FALLBACK = "0.0.1"


def _config_paths() -> list[Path]:
    """Resolve ``config.json`` search paths for dev vs Azure artifact layouts.

    ``bundle_root`` is the directory that contains ``src/dbrx_api`` (locally ``api_layer/``,
    on App Service the Oryx extract dir e.g. ``/tmp/...``). EDP ``config.json`` must be
    **included in the deployment artifact at ``bundle_root/config.json``** (alongside ``src/``).

    When running from a git checkout, we also load ``<repo>/config.json`` if ``bundle_root``
    is named ``api_layer`` (monorepo layout).
    """
    bundle_root = Path(__file__).resolve().parent.parent.parent
    paths: list[Path] = [bundle_root / "config.json"]
    # Monorepo: .../repo/api_layer/src/dbrx_api/version_info.py → repo/config.json
    if bundle_root.name == "api_layer":
        repo_cfg = bundle_root.parent / "config.json"
        if repo_cfg not in paths:
            paths.append(repo_cfg)
    return paths


def read_app_version() -> str:
    """Return version from ``APP_VERSION`` env, else ``appVersion`` in config, else ``_FALLBACK``."""
    env_v = os.environ.get("APP_VERSION", "").strip()
    if env_v:
        return env_v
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
