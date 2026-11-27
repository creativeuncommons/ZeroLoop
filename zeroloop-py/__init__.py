"""
ZeroLoop Package Root
=====================
Zero-Dependency Crash-Proof Durable Agent State Machine.
"""

from .zeroloop import (
    LoopState,
    EventType,
    LoopEvent,
    LoopReceipt,
    LoopPausedException,
    IllegalTransitionError,
    ZeroLoopPayloadLimitError,
    LoopReconciliationRequired,
    EventJournal,
    JournalStore,
    DurableLoop,
    durable_loop,
    compute_idempotency_key,
    bounded_canonical_json,
    resolve_journal_path,
    prune_journals,
    list_loops,
    inspect_loop,
    print_claude_desktop_config,
    serve_mcp_stdio,
    main,
)

__version__ = "0.1.0"
__all__ = [
    "LoopState",
    "EventType",
    "LoopEvent",
    "LoopReceipt",
    "LoopPausedException",
    "IllegalTransitionError",
    "ZeroLoopPayloadLimitError",
    "LoopReconciliationRequired",
    "EventJournal",
    "JournalStore",
    "DurableLoop",
    "durable_loop",
    "compute_idempotency_key",
    "bounded_canonical_json",
    "resolve_journal_path",
    "prune_journals",
    "list_loops",
    "inspect_loop",
    "print_claude_desktop_config",
    "serve_mcp_stdio",
    "main",
]
