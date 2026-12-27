#!/usr/bin/env python3
"""Thin re-export shim to canonical `2_Resources/cli_bridges/codex_cli_bridge.py`."""

import sys
from pathlib import Path

def _find_resources_dir() -> Path:
    here = Path(__file__).resolve()
    for p in here.parents:
        cand = p / "2_Resources" / "cli_bridges"
        if cand.is_dir():
            return cand.parent
    return Path.home() / "Antigravity_Workspace" / "2_Resources"

_RES = str(_find_resources_dir())
if _RES not in sys.path:
    sys.path.insert(0, _RES)

from cli_bridges.codex_cli_bridge import (  # noqa: E402,F401
    CODEX_SEARCH_PATHS,
    main,
    probe_codex,
    query_codex,
    query_codex_structured,
    resolve_codex_binary,
)

__all__ = [
    "CODEX_SEARCH_PATHS",
    "probe_codex",
    "query_codex",
    "query_codex_structured",
    "resolve_codex_binary",
]

if __name__ == "__main__":
    raise SystemExit(main())
