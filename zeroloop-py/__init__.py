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
from .audit_outbox_v2 import (
    AuditEventClass,
    OutboxExportState,
    AuditOutboxError,
    AuditChainVerification,
    AuditEventRecord,
    compute_salted_payload_digest,
    compute_chain_event_hash,
    verify_audit_chain_kernel,
    AuditOutboxV2,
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
    "AuditEventClass",
    "OutboxExportState",
    "AuditOutboxError",
    "AuditChainVerification",
    "AuditEventRecord",
    "compute_salted_payload_digest",
    "compute_chain_event_hash",
    "verify_audit_chain_kernel",
    "AuditOutboxV2",
]
