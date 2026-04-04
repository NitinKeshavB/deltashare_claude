"""Application version from ``api_layer/version.txt`` (beside ``src/``)."""

from __future__ import annotations

from pathlib import Path

_FALLBACK = "0.0.1"


def _version_file_path() -> Path:
    """``api_layer/version.txt`` when ``version_info`` lives under ``src/dbrx_api``."""
    return Path(__file__).resolve().parent.parent.parent / "version.txt"


def read_app_version() -> str:
    """Return the first non-empty line of ``version.txt``, else ``_FALLBACK``."""
    path = _version_file_path()
    try:
        if path.is_file():
            raw = path.read_text(encoding="utf-8").strip()
            if raw:
                return raw
    except Exception:
        pass
    return _FALLBACK
