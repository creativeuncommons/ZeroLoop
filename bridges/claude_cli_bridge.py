#!/usr/bin/env python3
"""Thin re-export shim to canonical `2_Resources/cli_bridges/claude_cli_bridge.py`."""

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

from cli_bridges.claude_cli_bridge import (  # noqa: E402,F401
    CLAUDE_SEARCH_PATHS,
    DEFAULT_CLAUDE_OPUS_MODEL,
    DEFAULT_CLAUDE_SONNET_MODEL,
    build_claude_command,
    main,
    probe_claude,
    query_claude,
    query_claude_structured,
    resolve_claude_binary,
)

__all__ = [
    "CLAUDE_SEARCH_PATHS",
    "DEFAULT_CLAUDE_OPUS_MODEL",
    "DEFAULT_CLAUDE_SONNET_MODEL",
    "build_claude_command",
    "probe_claude",
    "query_claude",
    "query_claude_structured",
    "resolve_claude_binary",
]

if __name__ == "__main__":
    raise SystemExit(main())
