#!/usr/bin/env python3
"""
ZeroLoop v2.0 — Same-DB Transactional Security Audit Outbox & Erasable Payload Store
=====================================================================================
Pure Python standard library implementation conforming to ADR-018 Decision 10 (Gate G4, R1 hardened):
- Shares the **same authoritative database** as `BudgetLedgerV2` (single SQLite WAL file
  with `secure_delete=ON` or PostgreSQL via `PostgresBudgetBackend`) with `append_in_tx(tx, ...)`
  so mandatory security/auth/approval events commit atomically with dispatch state.
- Enforces 3 distinct event classes:
  * `SECURITY_MANDATORY`: transactional outbox; fails closed on write failure or
    `max_pending_outbox` exhaustion (serialized under PG advisory lock).
  * `OPERATIONAL_TELEMETRY`: bounded in-memory ring buffer with dedicated lock and
    `dropped_count` (fail-open; never stalls mandatory DB transactions).
  * `DEBUG_DIAGNOSTIC`: disabled by default in production.
- Separates immutable hash-chained metadata (`audit_chain_events`) from salted erasable
  payload storage (`audit_erasable_payloads`). Calling `erase_payload()` is idempotent,
  requires verified deletion (`rowcount == 1`), reserves `ERASURE_TOMBSTONE` strictly for
  `erase_payload()`, and appends an immutable tombstone without rewriting historical hashes.
- `verify_chain()` uses a single SQL statement snapshot and independently reports:
  * `chain_integrity_ok` (hash linkage, seq continuity, valid tombstone semantics)
  * `available_count`, `erased_tombstone_count`, `missing_unexplained_count`,
    `digest_mismatch_count`, `unreadable_count`, `tombstoned_but_present_count`,
    `invalid_tombstone_count`.
- `BYOKGuard` is enforced identically on BOTH writes AND reads, binding `tenant_id`,
  `record_type`, and `record_id` to the authoritative chain event row.
- Atomic outbox claims (`claim_token` + `claim_expires_at_ms` lease, `FOR UPDATE SKIP LOCKED`
  on PostgreSQL) and conditional terminal transitions prevent late overwrites.
- Note (honest narrowed claim per ADR-018): Payload erasure separation enables verifiable
  chain continuity after deletion of sensitive record payloads; it does NOT by itself
  prove full regulatory compliance (e.g., GDPR) across backups, exports, or linkable IDs.

Zero third-party dependencies: 100% Python standard library.
"""

from __future__ import annotations

import base64
import collections
import contextlib
import hashlib
import hmac
import json
import os
import re
import secrets
import sqlite3
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Deque, Dict, List, Mapping, Optional, Sequence, Tuple

INT64_MAX = (1 << 63) - 1
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_B64URL_RE = re.compile(r"^[A-Za-z0-9_-]+={0,2}$")
_GENESIS_PREV_HASH = "0" * 64
_ANCHOR_HMAC_DOMAIN = "zerostack.audit.anchor.v1"
_PG_ADVISORY_LOCK_KEY = 782461093


class AuditEventClass(str, Enum):
    SECURITY_MANDATORY = "SECURITY_MANDATORY"
    OPERATIONAL_TELEMETRY = "OPERATIONAL_TELEMETRY"
    DEBUG_DIAGNOSTIC = "DEBUG_DIAGNOSTIC"


class OutboxExportState(str, Enum):
    PENDING = "PENDING"
    EXPORTED = "EXPORTED"
    PARTIAL_REJECTED = "PARTIAL_REJECTED"
    PERMANENTLY_REJECTED = "PERMANENTLY_REJECTED"
    INVALID_ACK = "INVALID_ACK"
    DEAD_LETTERED = "DEAD_LETTERED"


_TERMINAL_EXPORT_STATES = frozenset({
    OutboxExportState.EXPORTED.value,
    OutboxExportState.PARTIAL_REJECTED.value,
    OutboxExportState.PERMANENTLY_REJECTED.value,
    OutboxExportState.INVALID_ACK.value,
    OutboxExportState.DEAD_LETTERED.value,
})


class AuditOutboxError(RuntimeError):
    """Raised when a mandatory security audit write, erasure, or check fails closed."""

    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class AuditChainVerification:
    chain_integrity_ok: bool
    total_events: int
    available_count: int
    erased_tombstone_count: int
    missing_unexplained_count: int
    digest_mismatch_count: int
    unreadable_count: int = 0
    tombstoned_but_present_count: int = 0
    invalid_tombstone_count: int = 0
    broken_at_seq: Optional[int] = None
    error_code: Optional[str] = None
    head_hash: str = _GENESIS_PREV_HASH
    note: str = (
        "Chain integrity and payload availability are reported independently. "
        "Erasure separation does not alone establish full GDPR compliance across backups or exports."
    )


@dataclass(frozen=True)
class AuditEventRecord:
    seq_no: int
    event_id: str
    tenant_id: str
    event_class: AuditEventClass
    event_type: str
    actor_principal: str
    occurred_at_ms: int
    salted_payload_digest: str
    tombstone_target_event_id: Optional[str]
    prev_hash: str
    event_hash: str
    export_state: str = OutboxExportState.PENDING.value
    claim_token: Optional[str] = None


def _canon_jcs(obj: Any) -> str:
    try:
        from zeromcp_jcs import jcs_dumps
    except ImportError:
        from zeromcp.zeromcp_jcs import jcs_dumps
    return jcs_dumps(obj)


def _default_clock_ms() -> int:
    return time.time_ns() // 1_000_000


def _validate_nonempty_str(val: Any, label: str, *, allow_empty: bool = False) -> str:
    if type(val) is not str or _CONTROL_RE.search(val):
        raise AuditOutboxError("AUDIT_INVALID_INPUT", f"{label} must be a control-free string")
    if not allow_empty and not val.strip():
        raise AuditOutboxError("AUDIT_INVALID_INPUT", f"{label} must be non-empty")
    return val


def _b64url_decode_strict(raw: str) -> bytes:
    """Strict base64url decoder matching Rust `g4_runtime.rs::base64url_decode` identically."""
    if type(raw) is not str or not raw or not _B64URL_RE.fullmatch(raw):
        raise ValueError("Invalid base64url characters")
    trimmed = raw.rstrip("=")
    if not trimmed or (len(trimmed) % 4) == 1:
        raise ValueError("Invalid base64url length")
    pad = "=" * ((4 - len(trimmed) % 4) % 4)
    return base64.urlsafe_b64decode((trimmed + pad).encode("ascii"))


def _ct_eq_str(a: Any, b: Any) -> bool:
    if type(a) is not str or type(b) is not str:
        return False
    return hmac.compare_digest(a.encode("utf-8"), b.encode("utf-8"))


def compute_salted_payload_digest(salt_b64: str, canonical_payload_bytes: bytes) -> str:
    """Computes SHA-256 over length-prefixed salt + canonical payload bytes."""
    salt_raw = _b64url_decode_strict(salt_b64)
    h = hashlib.sha256()
    h.update(b"zerostack.audit.payload.v1\x00")
    h.update(len(salt_raw).to_bytes(4, "big"))
    h.update(salt_raw)
    h.update(canonical_payload_bytes)
    return h.hexdigest()


def compute_chain_event_hash(
    *,
    seq_no: int,
    event_id: str,
    tenant_id: str,
    event_class: str,
    event_type: str,
    actor_principal: str,
    occurred_at_ms: int,
    salted_payload_digest: str,
    tombstone_target_event_id: Optional[str],
    prev_hash: str,
) -> str:
    body = {
        "actor_principal": actor_principal,
        "event_class": event_class,
        "event_id": event_id,
        "event_type": event_type,
        "occurred_at_ms": str(occurred_at_ms),
        "prev_hash": prev_hash,
        "salted_payload_digest": salted_payload_digest,
        "seq_no": str(seq_no),
        "tenant_id": tenant_id,
        "tombstone_target_event_id": tombstone_target_event_id or "",
    }
    return hashlib.sha256((b"zerostack.audit.chain.v1\x00" + _canon_jcs(body).encode("utf-8"))).hexdigest()


def verify_audit_chain_kernel(
    events: Sequence[Mapping[str, Any]],
    payloads: Mapping[str, Any],
    *,
    unreadable_event_ids: Sequence[str] = (),
) -> AuditChainVerification:
    """
    Pure verification kernel matching Rust `zeroguard-rs/src/g4_runtime.rs::verify_audit_chain_rs`.
    Independently evaluates:
      1. Immutable hash chain linkage, field integrity, and tombstone semantics (`chain_integrity_ok`).
      2. Payload availability & salted digest verification (`available_count`,
         `erased_tombstone_count`, `missing_unexplained_count`, `digest_mismatch_count`,
         `unreadable_count`, `tombstoned_but_present_count`, `invalid_tombstone_count`).
    Never crashes on corrupt salt, non-ASCII hash fields, or malformed row types.
    """
    unreadable_set = {str(x) for x in unreadable_event_ids}
    prev = _GENESIS_PREV_HASH
    seen_targets: Dict[str, Tuple[int, str, str]] = {}  # event_id -> (seq_no, tenant_id, event_type)
    valid_tombstones = set()
    invalid_tombstones = 0

    available = 0
    erased_tombstoned = 0
    missing_unexplained = 0
    digest_mismatches = 0
    unreadable_cnt = 0
    tombstoned_present = 0
    chain_ok = True
    broken_seq: Optional[int] = None
    err_code: Optional[str] = None
    expected_seq = 1

    # Pass 1: verify chain linkage, hash, and strict tombstone semantics in sequence order
    parsed_events: List[Tuple[str, str, str]] = []  # (event_id, event_type, salted_digest)
    for ev in events:
        raw_seq = ev.get("seq_no")
        raw_ts = ev.get("occurred_at_ms")
        raw_id = ev.get("event_id")
        raw_ten = ev.get("tenant_id")
        raw_cls = ev.get("event_class")
        raw_type = ev.get("event_type")
        raw_actor = ev.get("actor_principal")
        raw_dig = ev.get("salted_payload_digest")
        raw_prev = ev.get("prev_hash")
        raw_hash = ev.get("event_hash")
        raw_tgt = ev.get("tombstone_target_event_id")

        if (
            type(raw_seq) is not int
            or type(raw_ts) is not int
            or type(raw_id) is not str
            or type(raw_ten) is not str
            or type(raw_cls) is not str
            or type(raw_type) is not str
            or type(raw_actor) is not str
            or type(raw_dig) is not str
            or type(raw_prev) is not str
            or type(raw_hash) is not str
            or (raw_tgt is not None and type(raw_tgt) is not str)
        ):
            if chain_ok:
                chain_ok = False
                broken_seq = raw_seq if type(raw_seq) is int else expected_seq
                err_code = "AUDIT_EVENT_CORRUPT"
            parsed_events.append((str(raw_id), str(raw_type), str(raw_dig)))
            expected_seq += 1
            continue

        event_ok = True
        if raw_seq != expected_seq or not _ct_eq_str(raw_prev, prev):
            event_ok = False
            if chain_ok:
                chain_ok = False
                broken_seq = raw_seq
                err_code = "AUDIT_CHAIN_LINK_BROKEN"

        tgt_opt = raw_tgt if raw_tgt else None
        try:
            expected_hash = compute_chain_event_hash(
                seq_no=raw_seq,
                event_id=raw_id,
                tenant_id=raw_ten,
                event_class=raw_cls,
                event_type=raw_type,
                actor_principal=raw_actor,
                occurred_at_ms=raw_ts,
                salted_payload_digest=raw_dig,
                tombstone_target_event_id=tgt_opt,
                prev_hash=raw_prev,
            )
        except Exception:
            expected_hash = ""

        if not expected_hash or not _ct_eq_str(expected_hash, raw_hash):
            event_ok = False
            if chain_ok:
                chain_ok = False
                broken_seq = raw_seq
                err_code = "AUDIT_EVENT_HASH_MISMATCH"

        if raw_id in seen_targets:
            event_ok = False
            if chain_ok:
                chain_ok = False
                broken_seq = raw_seq
                err_code = "AUDIT_DUPLICATE_EVENT_ID"

        if raw_type == "ERASURE_TOMBSTONE":
            tgt_info = seen_targets.get(tgt_opt or "")
            if (
                not event_ok
                or tgt_opt is None
                or tgt_info is None
                or tgt_info[0] >= raw_seq
                or tgt_info[1] != raw_ten
                or tgt_info[2] == "ERASURE_TOMBSTONE"
                or tgt_opt in valid_tombstones
            ):
                invalid_tombstones += 1
                if chain_ok:
                    chain_ok = False
                    broken_seq = raw_seq
                    err_code = "AUDIT_INVALID_TOMBSTONE"
            else:
                valid_tombstones.add(tgt_opt)
        elif tgt_opt is not None:
            invalid_tombstones += 1
            if chain_ok:
                chain_ok = False
                broken_seq = raw_seq
                err_code = "AUDIT_INVALID_TOMBSTONE"

        seen_targets[raw_id] = (raw_seq, raw_ten, raw_type)
        parsed_events.append((raw_id, raw_type, raw_dig))
        prev = raw_hash
        expected_seq = raw_seq + 1

    # Pass 2: independently report payload availability vs digest validity
    for ev_id, _ev_type, ev_dig in parsed_events:
        if ev_id in unreadable_set:
            unreadable_cnt += 1
            if ev_id in valid_tombstones:
                tombstoned_present += 1
        elif ev_id in payloads:
            if ev_id in valid_tombstones:
                tombstoned_present += 1
            else:
                salt_b64, plain_bytes = payloads[ev_id]
                try:
                    calc = compute_salted_payload_digest(salt_b64, plain_bytes)
                    if _ct_eq_str(calc, ev_dig):
                        available += 1
                    else:
                        digest_mismatches += 1
                except Exception:
                    digest_mismatches += 1
        elif ev_id in valid_tombstones:
            erased_tombstoned += 1
        else:
            missing_unexplained += 1

    return AuditChainVerification(
        chain_integrity_ok=chain_ok,
        total_events=len(events),
        available_count=available,
        erased_tombstone_count=erased_tombstoned,
        missing_unexplained_count=missing_unexplained,
        digest_mismatch_count=digest_mismatches,
        unreadable_count=unreadable_cnt,
        tombstoned_but_present_count=tombstoned_present,
        invalid_tombstone_count=invalid_tombstones,
        broken_at_seq=broken_seq,
        error_code=err_code,
        head_hash=prev,
    )


def _is_nonpersistent_sqlite_path(path: str) -> bool:
    s = path.strip()
    return not s or s == ":memory:" or "mode=memory" in s.lower()


def _is_sqlite_wal_reset_safe(sqlite_version: Optional[str] = None) -> bool:
    raw = sqlite_version or sqlite3.sqlite_version
    nums: List[int] = []
    for p in raw.split(".")[:3]:
        m = re.match(r"^([0-9]+)", p)
        nums.append(int(m.group(1)) if m else 0)
    while len(nums) < 3:
        nums.append(0)
    maj, mino, pat = nums[0], nums[1], nums[2]
    return (maj, mino, pat) >= (3, 51, 3) or (maj == 3 and mino == 50 and pat >= 7) or (maj == 3 and mino == 44 and pat >= 6)


def _open_hardened_sqlite(db_path: str, *, single_coordinator: bool, vendor_backport_attested: bool) -> sqlite3.Connection:
    if type(single_coordinator) is not bool or type(vendor_backport_attested) is not bool:
        raise AuditOutboxError("AUDIT_INVALID_INPUT", "single_coordinator and vendor_backport_attested must be strict bools")
    if not (_is_sqlite_wal_reset_safe() or single_coordinator or vendor_backport_attested):
        raise AuditOutboxError(
            "SQLITE_WAL_UNSAFE",
            f"SQLite {sqlite3.sqlite_version} is outside patched WAL-reset branches; pass single_coordinator=True or use Postgres",
        )
    parent = os.path.dirname(os.path.abspath(db_path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=5.0, isolation_level=None, check_same_thread=False)
    jm_row = conn.execute("PRAGMA journal_mode=WAL;").fetchone()
    jm = str(jm_row[0]).lower() if jm_row else ""
    if jm != "wal":
        conn.close()
        raise AuditOutboxError("SQLITE_WAL_UNSAFE", f"Failed to enable SQLite WAL journal_mode (got {jm!r})")
    conn.execute("PRAGMA synchronous=FULL;")
    conn.execute("PRAGMA secure_delete=ON;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute("PRAGMA foreign_keys=ON;")
    if sys.platform == "darwin":
        conn.execute("PRAGMA fullfsync=ON;")
    return conn


class _LocalSQLiteTx:
    is_postgres = False

    def __init__(self, conn: sqlite3.Connection):
        self._conn = conn

    def execute_raw(self, sql: str, params: Sequence[Any] = ()) -> Any:
        return self._conn.execute(sql, tuple(params))

    def fetchone(self, sql: str, params: Sequence[Any] = ()) -> Optional[Tuple[Any, ...]]:
        r = self._conn.execute(sql, tuple(params)).fetchone()
        return tuple(r) if r is not None else None

    def fetchall(self, sql: str, params: Sequence[Any] = ()) -> List[Tuple[Any, ...]]:
        return [tuple(r) for r in self._conn.execute(sql, tuple(params)).fetchall()]


class AuditOutboxV2:
    """Same-DB transactional security audit outbox with separated erasable payloads."""

    def __init__(
        self,
        *,
        budget_ledger: Optional[Any] = None,
        db_path: Optional[str] = None,
        pg_backend: Optional[Any] = None,
        byok_guard: Optional[Any] = None,
        deployment_profile: str = "Solo/Local",
        allow_plaintext_local: bool = False,
        single_coordinator: bool = False,
        vendor_backport_attested: bool = False,
        max_pending_outbox: int = 100_000,
        operational_queue_size: int = 4_096,
        debug_enabled: bool = False,
        clock_ms: Optional[Callable[[], int]] = None,
    ):
        provided = sum(1 for x in (budget_ledger, db_path, pg_backend) if x is not None)
        if provided != 1:
            raise ValueError("Provide exactly one of budget_ledger, db_path, or pg_backend")
        if type(max_pending_outbox) is not int or max_pending_outbox < 1:
            raise ValueError("max_pending_outbox must be a positive int")
        if type(operational_queue_size) is not int or operational_queue_size < 1:
            raise ValueError("operational_queue_size must be a positive int")
        if type(allow_plaintext_local) is not bool or type(debug_enabled) is not bool:
            raise ValueError("allow_plaintext_local and debug_enabled must be strict bools")
        if type(single_coordinator) is not bool or type(vendor_backport_attested) is not bool:
            raise ValueError("single_coordinator and vendor_backport_attested must be strict bools")

        if deployment_profile != "Solo/Local":
            if db_path is not None and _is_nonpersistent_sqlite_path(db_path):
                raise AuditOutboxError("AUDIT_STORAGE_INVALID", "Non-persistent SQLite path forbidden outside Solo/Local")
            if allow_plaintext_local:
                raise AuditOutboxError("BYOK_REQUIRED", "allow_plaintext_local is forbidden outside Solo/Local")
            if byok_guard is None or getattr(byok_guard, "provider", None) is None:
                raise AuditOutboxError("BYOK_REQUIRED", "Enterprise AuditOutboxV2 requires an active BYOKGuard provider")
        else:
            if byok_guard is not None and getattr(byok_guard, "required", False) and allow_plaintext_local:
                raise AuditOutboxError("BYOK_REQUIRED", "allow_plaintext_local conflicts with BYOKGuard(required=True)")
            if (byok_guard is None or getattr(byok_guard, "provider", None) is None) and not allow_plaintext_local:
                raise AuditOutboxError(
                    "BYOK_REQUIRED",
                    "Configure BYOKGuard with a vetted AEAD/KMS provider or explicitly set allow_plaintext_local=True in Solo/Local",
                )

        self._ledger = budget_ledger
        self._pg_backend = pg_backend if pg_backend is not None else getattr(budget_ledger, "_pg_backend", None)
        self._byok_guard = byok_guard
        self._deployment_profile = str(deployment_profile)
        self._allow_plaintext_local = allow_plaintext_local
        self._max_pending_outbox = max_pending_outbox
        self._debug_enabled = debug_enabled
        self._clock_ms = clock_ms or _default_clock_ms
        self._lock = threading.RLock()
        self._op_lock = threading.Lock()
        self._conn: Optional[sqlite3.Connection] = None
        self._op_queue: Deque[Dict[str, Any]] = collections.deque(maxlen=operational_queue_size)
        self.operational_dropped_count: int = 0
        self._closed = False

        prefix = getattr(self._pg_backend, "table_prefix", "zs_") if self._pg_backend is not None else ""
        self._t_chain = f"{prefix}audit_chain_events"
        self._t_payload = f"{prefix}audit_erasable_payloads"

        if db_path is not None:
            self._conn = _open_hardened_sqlite(
                db_path,
                single_coordinator=single_coordinator,
                vendor_backport_attested=vendor_backport_attested,
            )
        self._init_schema()

    @contextlib.contextmanager
    def _tx(self):
        if self._closed:
            raise AuditOutboxError("AUDIT_CLOSED", "AuditOutboxV2 is closed")
        # Enter external ledger/PG tx BEFORE acquiring self._lock to avoid lock-order deadlocks.
        if self._ledger is not None:
            with self._ledger.atomic_tx() as tx:
                if self._closed:
                    raise AuditOutboxError("AUDIT_CLOSED", "AuditOutboxV2 is closed")
                yield tx
        elif self._pg_backend is not None:
            with self._pg_backend.transaction() as tx:
                if self._closed:
                    raise AuditOutboxError("AUDIT_CLOSED", "AuditOutboxV2 is closed")
                yield tx
        else:
            with self._lock:
                if self._closed or self._conn is None:
                    raise AuditOutboxError("AUDIT_CLOSED", "AuditOutboxV2 is closed")
                if self._conn.in_transaction:
                    sp = f"zs_aud_{uuid.uuid4().hex[:8]}"
                    self._conn.execute(f"SAVEPOINT {sp};")
                    try:
                        yield _LocalSQLiteTx(self._conn)
                        self._conn.execute(f"RELEASE SAVEPOINT {sp};")
                    except BaseException:
                        self._conn.execute(f"ROLLBACK TO SAVEPOINT {sp};")
                        self._conn.execute(f"RELEASE SAVEPOINT {sp};")
                        raise
                else:
                    self._conn.execute("BEGIN IMMEDIATE;")
                    try:
                        yield _LocalSQLiteTx(self._conn)
                        self._conn.execute("COMMIT;")
                    except BaseException:
                        if self._conn.in_transaction:
                            self._conn.execute("ROLLBACK;")
                        raise

    def close(self) -> None:
        with self._lock:
            self._closed = True
            if self._conn is not None:
                try:
                    self._conn.close()
                except Exception:
                    pass
                self._conn = None

    def _init_schema(self) -> None:
        with self._tx() as tx:
            if tx.is_postgres:
                # Allow least-privilege DML-only runtime roles (without CREATE/ALTER on `public`)
                # when tables, migration columns, and export index are pre-created by init-app-role.sql.
                req_tables = (self._t_chain, self._t_payload)
                found_tables = {
                    str(r[0])
                    for r in tx.fetchall(
                        "SELECT table_name FROM information_schema.tables "
                        "WHERE table_schema = current_schema() AND table_name IN (?, ?)",
                        req_tables,
                    )
                }
                if all(t in found_tables for t in req_tables):
                    found_cols = {
                        str(r[0])
                        for r in tx.fetchall(
                            "SELECT column_name FROM information_schema.columns "
                            "WHERE table_schema = current_schema() AND table_name = ? "
                            "AND column_name IN ('claim_token', 'claim_expires_at_ms')",
                            (self._t_chain,),
                        )
                    }
                    if "claim_token" in found_cols and "claim_expires_at_ms" in found_cols:
                        return
            pk_def = "BIGINT PRIMARY KEY" if tx.is_postgres else "INTEGER PRIMARY KEY"
            ts_type = "BIGINT" if tx.is_postgres else "INTEGER"
            if not tx.is_postgres:
                with contextlib.suppress(Exception):
                    tx.execute_raw("PRAGMA secure_delete=ON;")
            tx.execute_raw(
                f"""
                CREATE TABLE IF NOT EXISTS {self._t_chain} (
                    seq_no {pk_def},
                    event_id TEXT UNIQUE NOT NULL,
                    tenant_id TEXT NOT NULL,
                    event_class TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    actor_principal TEXT NOT NULL,
                    occurred_at_ms {ts_type} NOT NULL,
                    salted_payload_digest TEXT NOT NULL,
                    tombstone_target_event_id TEXT,
                    prev_hash TEXT NOT NULL,
                    event_hash TEXT NOT NULL,
                    export_state TEXT NOT NULL DEFAULT 'PENDING',
                    export_attempts {ts_type} NOT NULL DEFAULT 0,
                    next_attempt_at_ms {ts_type} NOT NULL DEFAULT 0,
                    claim_token TEXT,
                    claim_expires_at_ms {ts_type} NOT NULL DEFAULT 0,
                    last_export_error TEXT
                )
                """
            )
            tx.execute_raw(
                f"""
                CREATE TABLE IF NOT EXISTS {self._t_payload} (
                    event_id TEXT PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    salt_b64 TEXT NOT NULL,
                    payload_blob TEXT NOT NULL,
                    is_byok_encrypted {ts_type} NOT NULL DEFAULT 0,
                    erased_at_ms {ts_type}
                )
                """
            )
            # Safe additive column migration for existing pre-R1 tables (SQLite + PostgreSQL)
            if not tx.is_postgres:
                cols = {str(r[1]) for r in tx.fetchall(f"PRAGMA table_info({self._t_chain})")}
                if "claim_token" not in cols:
                    tx.execute_raw(f"ALTER TABLE {self._t_chain} ADD COLUMN claim_token TEXT")
                if "claim_expires_at_ms" not in cols:
                    tx.execute_raw(f"ALTER TABLE {self._t_chain} ADD COLUMN claim_expires_at_ms INTEGER NOT NULL DEFAULT 0")
            else:
                tx.execute_raw(f"ALTER TABLE {self._t_chain} ADD COLUMN IF NOT EXISTS claim_token TEXT")
                tx.execute_raw(f"ALTER TABLE {self._t_chain} ADD COLUMN IF NOT EXISTS claim_expires_at_ms BIGINT NOT NULL DEFAULT 0")
            tx.execute_raw(
                f"CREATE INDEX IF NOT EXISTS idx_{self._t_chain}_export "
                f"ON {self._t_chain} (export_state, next_attempt_at_ms, claim_expires_at_ms)"
            )

    def _encode_payload_blob(self, plain_bytes: bytes, *, tenant_id: str, event_id: str) -> Tuple[str, int]:
        if self._byok_guard is not None and getattr(self._byok_guard, "provider", None) is not None:
            env = self._byok_guard.protect(
                plain_bytes,
                record_type="audit_payload",
                tenant_id=tenant_id,
                record_id=event_id,
            )
            blob = json.dumps(
                {
                    "envelope_version": env.envelope_version,
                    "record_type": env.record_type,
                    "tenant_id": env.tenant_id,
                    "record_id": env.record_id,
                    "key_version": env.key_version,
                    "algorithm": env.algorithm,
                    "ciphertext_b64": env.ciphertext_b64,
                    "nonce_b64": env.nonce_b64,
                },
                separators=(",", ":"),
            )
            return blob, 1
        if not self._allow_plaintext_local or self._deployment_profile != "Solo/Local":
            raise AuditOutboxError("BYOK_REQUIRED", "Refusing plaintext audit payload persistence")
        return base64.urlsafe_b64encode(plain_bytes).decode("ascii").rstrip("="), 0

    def _decode_payload_blob(self, blob: str, is_byok: int, *, tenant_id: str, event_id: str) -> bytes:
        if is_byok == 1:
            if self._byok_guard is None or getattr(self._byok_guard, "provider", None) is None:
                raise AuditOutboxError("BYOK_REQUIRED", "BYOKGuard required to decrypt audit payload")
            from zerostack.byok import BYOKEnvelope
            try:
                from zeromcp_jcs import parse_json_strict
            except ImportError:
                from zeromcp.zeromcp_jcs import parse_json_strict
            d = parse_json_strict(blob)
            env = BYOKEnvelope(
                envelope_version=d["envelope_version"],
                record_type=d["record_type"],
                tenant_id=d["tenant_id"],
                record_id=d["record_id"],
                key_version=d["key_version"],
                algorithm=d["algorithm"],
                ciphertext_b64=d["ciphertext_b64"],
                nonce_b64=d["nonce_b64"],
            )
            return self._byok_guard.unprotect(
                env,
                expected_tenant_id=tenant_id,
                expected_record_type="audit_payload",
                expected_record_id=event_id,
            )
        if is_byok != 0:
            raise AuditOutboxError("BYOK_INVALID_FLAG", f"Unexpected is_byok_encrypted flag: {is_byok!r}")
        if (self._byok_guard is not None and getattr(self._byok_guard, "required", False)) or not self._allow_plaintext_local or self._deployment_profile != "Solo/Local":
            raise AuditOutboxError("BYOK_REQUIRED", "Plaintext payload row rejected under active encryption policy")
        return _b64url_decode_strict(blob)

    def _validate_tx(self, tx: Any) -> None:
        if self._closed:
            raise AuditOutboxError("AUDIT_CLOSED", "AuditOutboxV2 is closed")
        for attr in ("execute_raw", "fetchone", "fetchall", "is_postgres"):
            if not hasattr(tx, attr):
                raise AuditOutboxError("AUDIT_INVALID_TX", f"Transaction object missing required attribute {attr!r}")

    def _append_in_tx_internal(
        self,
        tx: Any,
        *,
        event_type: str,
        tenant_id: str,
        actor_principal: str,
        payload: Mapping[str, Any],
        event_id: Optional[str] = None,
        occurred_at_ms: Optional[int] = None,
        tombstone_target_event_id: Optional[str] = None,
        bypass_capacity_for_tombstone: bool = False,
        internal_erasure: bool = False,
    ) -> AuditEventRecord:
        self._validate_tx(tx)
        ev_type = _validate_nonempty_str(event_type, "event_type")
        if not internal_erasure:
            if ev_type == "ERASURE_TOMBSTONE":
                raise AuditOutboxError("AUDIT_INVALID_INPUT", "ERASURE_TOMBSTONE is reserved strictly for erase_payload()")
            if tombstone_target_event_id is not None:
                raise AuditOutboxError("AUDIT_INVALID_INPUT", "tombstone_target_event_id is reserved strictly for erase_payload()")
            if bypass_capacity_for_tombstone:
                raise AuditOutboxError("AUDIT_INVALID_INPUT", "Capacity bypass is reserved strictly for erase_payload()")
        elif tombstone_target_event_id is not None and type(tombstone_target_event_id) is not str:
            raise AuditOutboxError("AUDIT_INVALID_INPUT", "tombstone_target_event_id must be a string")

        ten = _validate_nonempty_str(tenant_id, "tenant_id").strip().lower()
        actor = _validate_nonempty_str(actor_principal, "actor_principal")
        ev_id = _validate_nonempty_str(event_id, "event_id") if event_id is not None else f"evt-{uuid.uuid4().hex}"
        if occurred_at_ms is None:
            now_ms = self._clock_ms()
        else:
            now_ms = occurred_at_ms
        if type(now_ms) is not int or now_ms < 0 or now_ms > INT64_MAX:
            raise AuditOutboxError("AUDIT_INVALID_INPUT", "occurred_at_ms must be a strict int within signed i64 range")
        if not isinstance(payload, Mapping):
            raise AuditOutboxError("AUDIT_INVALID_INPUT", "payload must be a mapping")

        # Acquire PG advisory lock BEFORE checking capacity AND reading chain tail!
        if tx.is_postgres:
            tx.execute_raw(f"SELECT pg_advisory_xact_lock({_PG_ADVISORY_LOCK_KEY})")

        if not (internal_erasure and bypass_capacity_for_tombstone):
            cnt_row = tx.fetchone(
                f"SELECT COUNT(*) FROM {self._t_chain} WHERE export_state IN (?, ?)",
                (OutboxExportState.PENDING.value, OutboxExportState.DEAD_LETTERED.value),
            )
            pending_cnt = int(cnt_row[0]) if cnt_row else 0
            if pending_cnt >= self._max_pending_outbox:
                raise AuditOutboxError(
                    "AUDIT_OUTBOX_FULL",
                    f"Security audit outbox capacity reached ({pending_cnt}/{self._max_pending_outbox}); failing closed",
                )

        plain_bytes = _canon_jcs(dict(payload)).encode("utf-8")
        salt_b64 = base64.urlsafe_b64encode(secrets.token_bytes(16)).decode("ascii").rstrip("=")
        salted_digest = compute_salted_payload_digest(salt_b64, plain_bytes)
        blob, is_byok = self._encode_payload_blob(plain_bytes, tenant_id=ten, event_id=ev_id)

        tail = tx.fetchone(
            f"SELECT seq_no, event_hash FROM {self._t_chain} ORDER BY seq_no DESC LIMIT 1"
        )
        if tail is None:
            next_seq = 1
            prev_hash = _GENESIS_PREV_HASH
        else:
            next_seq = int(tail[0]) + 1
            prev_hash = str(tail[1])

        ev_hash = compute_chain_event_hash(
            seq_no=next_seq,
            event_id=ev_id,
            tenant_id=ten,
            event_class=AuditEventClass.SECURITY_MANDATORY.value,
            event_type=ev_type,
            actor_principal=actor,
            occurred_at_ms=now_ms,
            salted_payload_digest=salted_digest,
            tombstone_target_event_id=tombstone_target_event_id,
            prev_hash=prev_hash,
        )
        tx.execute_raw(
            f"""
            INSERT INTO {self._t_chain} (
                seq_no, event_id, tenant_id, event_class, event_type, actor_principal,
                occurred_at_ms, salted_payload_digest, tombstone_target_event_id,
                prev_hash, event_hash, export_state, export_attempts, next_attempt_at_ms,
                claim_token, claim_expires_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, NULL, 0)
            """,
            (
                next_seq, ev_id, ten, AuditEventClass.SECURITY_MANDATORY.value,
                ev_type, actor, now_ms, salted_digest, tombstone_target_event_id,
                prev_hash, ev_hash, OutboxExportState.PENDING.value,
            ),
        )
        tx.execute_raw(
            f"""
            INSERT INTO {self._t_payload} (
                event_id, tenant_id, salt_b64, payload_blob, is_byok_encrypted, erased_at_ms
            ) VALUES (?, ?, ?, ?, ?, NULL)
            """,
            (ev_id, ten, salt_b64, blob, is_byok),
        )
        return AuditEventRecord(
            seq_no=next_seq,
            event_id=ev_id,
            tenant_id=ten,
            event_class=AuditEventClass.SECURITY_MANDATORY,
            event_type=ev_type,
            actor_principal=actor,
            occurred_at_ms=now_ms,
            salted_payload_digest=salted_digest,
            tombstone_target_event_id=tombstone_target_event_id,
            prev_hash=prev_hash,
            event_hash=ev_hash,
            export_state=OutboxExportState.PENDING.value,
        )

    def append_in_tx(
        self,
        tx: Any,
        *,
        event_type: str,
        tenant_id: str,
        actor_principal: str,
        payload: Mapping[str, Any],
        event_id: Optional[str] = None,
        occurred_at_ms: Optional[int] = None,
    ) -> AuditEventRecord:
        """
        Appends a mandatory security audit event inside an existing DB transaction.
        Shares the exact ACID boundary with `BudgetLedgerV2` / `HITLApprovalStore`.
        """
        return self._append_in_tx_internal(
            tx,
            event_type=event_type,
            tenant_id=tenant_id,
            actor_principal=actor_principal,
            payload=payload,
            event_id=event_id,
            occurred_at_ms=occurred_at_ms,
            internal_erasure=False,
        )

    def append(
        self,
        *,
        event_type: str,
        tenant_id: str,
        actor_principal: str,
        payload: Mapping[str, Any],
        event_class: AuditEventClass = AuditEventClass.SECURITY_MANDATORY,
        event_id: Optional[str] = None,
        occurred_at_ms: Optional[int] = None,
    ) -> Optional[AuditEventRecord]:
        if event_class == AuditEventClass.DEBUG_DIAGNOSTIC:
            if not self._debug_enabled:
                return None
            with self._op_lock:
                if len(self._op_queue) == self._op_queue.maxlen:
                    self.operational_dropped_count += 1
                self._op_queue.append({"event_class": event_class.value, "event_type": event_type})
            return None
        if event_class == AuditEventClass.OPERATIONAL_TELEMETRY:
            with self._op_lock:
                if len(self._op_queue) == self._op_queue.maxlen:
                    self.operational_dropped_count += 1
                self._op_queue.append({
                    "event_class": event_class.value,
                    "event_type": event_type,
                    "tenant_id": tenant_id,
                    "payload": dict(payload),
                })
            return None
        with self._tx() as tx:
            return self._append_in_tx_internal(
                tx,
                event_type=event_type,
                tenant_id=tenant_id,
                actor_principal=actor_principal,
                payload=payload,
                event_id=event_id,
                occurred_at_ms=occurred_at_ms,
                internal_erasure=False,
            )

    def erase_payload(
        self,
        event_id: str,
        tenant_id: str,
        *,
        reason: str,
        actor_principal: str,
    ) -> AuditEventRecord:
        """
        Idempotently deletes a sensitive payload row from `audit_erasable_payloads`
        (verifying `rowcount == 1`) and appends an immutable `ERASURE_TOMBSTONE` to
        `audit_chain_events` without rewriting history.
        """
        ten = _validate_nonempty_str(tenant_id, "tenant_id").strip().lower()
        ev_id = _validate_nonempty_str(event_id, "event_id")
        rsn = _validate_nonempty_str(reason, "reason")
        actor = _validate_nonempty_str(actor_principal, "actor_principal")
        with self._tx() as tx:
            if tx.is_postgres:
                tx.execute_raw(f"SELECT pg_advisory_xact_lock({_PG_ADVISORY_LOCK_KEY})")
            row = tx.fetchone(
                f"SELECT tenant_id, event_type FROM {self._t_chain} WHERE event_id = ?",
                (ev_id,),
            )
            if row is None:
                raise AuditOutboxError("AUDIT_EVENT_NOT_FOUND", f"Unknown event_id: {ev_id!r}")
            if str(row[0]) != ten:
                raise AuditOutboxError("AUDIT_TENANT_MISMATCH", "Cannot erase event belonging to another tenant")
            if str(row[1]) == "ERASURE_TOMBSTONE":
                raise AuditOutboxError("AUDIT_INVALID_INPUT", "Cannot erase an ERASURE_TOMBSTONE event")

            prior = tx.fetchone(
                f"""
                SELECT seq_no, event_id, tenant_id, event_class, event_type, actor_principal,
                       occurred_at_ms, salted_payload_digest, tombstone_target_event_id,
                       prev_hash, event_hash, export_state
                FROM {self._t_chain}
                WHERE event_type = 'ERASURE_TOMBSTONE' AND tombstone_target_event_id = ?
                LIMIT 1
                """,
                (ev_id,),
            )
            if prior is not None:
                # Ensure payload row really is gone on idempotent retry
                p_exists = tx.fetchone(f"SELECT 1 FROM {self._t_payload} WHERE event_id = ?", (ev_id,))
                if p_exists is not None:
                    raise AuditOutboxError("AUDIT_ERASURE_INCOMPLETE", "Tombstone exists but payload row is still present")
                return AuditEventRecord(
                    seq_no=int(prior[0]), event_id=str(prior[1]), tenant_id=str(prior[2]),
                    event_class=AuditEventClass(str(prior[3])), event_type=str(prior[4]),
                    actor_principal=str(prior[5]), occurred_at_ms=int(prior[6]),
                    salted_payload_digest=str(prior[7]), tombstone_target_event_id=str(prior[8]),
                    prev_hash=str(prior[9]), event_hash=str(prior[10]), export_state=str(prior[11]),
                )

            cur = tx.execute_raw(
                f"DELETE FROM {self._t_payload} WHERE event_id = ? AND tenant_id = ?",
                (ev_id, ten),
            )
            rc = getattr(cur, "rowcount", None)
            if rc != 1:
                raise AuditOutboxError(
                    "AUDIT_PAYLOAD_ALREADY_MISSING",
                    f"Expected exactly 1 payload row deleted for {ev_id!r}, got {rc!r}",
                )
            rec = self._append_in_tx_internal(
                tx,
                event_type="ERASURE_TOMBSTONE",
                tenant_id=ten,
                actor_principal=actor,
                payload={"erased_event_id": ev_id, "reason": rsn},
                tombstone_target_event_id=ev_id,
                bypass_capacity_for_tombstone=True,
                internal_erasure=True,
            )
        # Best-effort WAL truncation checkpoint on local SQLite (standalone or shared ledger)
        ckpt_conn = self._conn if self._conn is not None else getattr(self._ledger, "_conn", None)
        if ckpt_conn is not None:
            with self._lock:
                with contextlib.suppress(Exception):
                    ckpt_conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        return rec

    def verify_chain(self) -> AuditChainVerification:
        """
        Single-statement MVCC snapshot verification of chain integrity AND payload availability.
        """
        with self._tx() as tx:
            rows = tx.fetchall(
                f"""
                SELECT c.seq_no, c.event_id, c.tenant_id, c.event_class, c.event_type,
                       c.actor_principal, c.occurred_at_ms, c.salted_payload_digest,
                       c.tombstone_target_event_id, c.prev_hash, c.event_hash,
                       p.event_id, p.tenant_id, p.salt_b64, p.payload_blob, p.is_byok_encrypted
                FROM {self._t_chain} c
                LEFT JOIN {self._t_payload} p ON c.event_id = p.event_id
                ORDER BY c.seq_no ASC
                """
            )
        events: List[Dict[str, Any]] = []
        payloads: Dict[str, Tuple[str, bytes]] = {}
        unreadable_ids: List[str] = []
        for r in rows:
            ev_id = str(r[1])
            chain_ten = str(r[2])
            events.append({
                "seq_no": r[0],
                "event_id": r[1],
                "tenant_id": r[2],
                "event_class": r[3],
                "event_type": r[4],
                "actor_principal": r[5],
                "occurred_at_ms": r[6],
                "salted_payload_digest": r[7],
                "tombstone_target_event_id": r[8],
                "prev_hash": r[9],
                "event_hash": r[10],
            })
            if r[11] is not None:  # payload row present
                p_ten = r[12]
                salt_b64 = r[13]
                blob = r[14]
                is_byok = r[15]
                if p_ten != chain_ten:
                    unreadable_ids.append(ev_id)
                    continue
                try:
                    plain = self._decode_payload_blob(
                        str(blob),
                        int(is_byok),
                        tenant_id=chain_ten,
                        event_id=ev_id,
                    )
                    payloads[ev_id] = (str(salt_b64), plain)
                except Exception:
                    unreadable_ids.append(ev_id)
        return verify_audit_chain_kernel(events, payloads, unreadable_event_ids=unreadable_ids)

    def compute_checkpoint_anchor(self, *, hmac_key: Optional[bytes] = None) -> Dict[str, Any]:
        with self._tx() as tx:
            row = tx.fetchone(
                f"""
                SELECT seq_no, event_hash, COUNT(*) OVER()
                FROM {self._t_chain}
                ORDER BY seq_no DESC
                LIMIT 1
                """
            )
        anchor: Dict[str, Any] = {
            "last_seq_no": int(row[0]) if row else 0,
            "head_hash": str(row[1]) if row else _GENESIS_PREV_HASH,
            "event_count": int(row[2]) if row else 0,
            "anchored_at_ms": str(self._clock_ms()),
        }
        if hmac_key is not None:
            if len(hmac_key) < 32:
                raise AuditOutboxError("AUDIT_INVALID_INPUT", "Checkpoint HMAC key must be >= 32 bytes")
            sig_body = {"domain": _ANCHOR_HMAC_DOMAIN, **anchor}
            anchor["hmac_sha256"] = hmac.new(
                hmac_key, _canon_jcs(sig_body).encode("utf-8"), hashlib.sha256
            ).hexdigest()
        return anchor

    def verify_checkpoint_anchor(
        self,
        anchor: Mapping[str, Any],
        *,
        hmac_key: Optional[bytes] = None,
    ) -> Tuple[bool, str]:
        if not isinstance(anchor, Mapping):
            return False, "AUDIT_ANCHOR_INVALID"
        req_keys = {"last_seq_no", "head_hash", "event_count", "anchored_at_ms"}
        allowed_keys = req_keys | {"hmac_sha256"}
        if not req_keys.issubset(anchor.keys()) or not set(anchor.keys()).issubset(allowed_keys):
            return False, "AUDIT_ANCHOR_INVALID"
        has_sig = "hmac_sha256" in anchor
        if has_sig and hmac_key is None:
            return False, "AUDIT_ANCHOR_KEY_REQUIRED"
        if hmac_key is not None:
            if len(hmac_key) < 32:
                return False, "AUDIT_INVALID_INPUT"
            sig = anchor.get("hmac_sha256")
            if type(sig) is not str or not _HEX64_RE.fullmatch(sig):
                return False, "AUDIT_ANCHOR_INVALID"
            body = {"domain": _ANCHOR_HMAC_DOMAIN, **{k: anchor[k] for k in req_keys}}
            expected = hmac.new(hmac_key, _canon_jcs(body).encode("utf-8"), hashlib.sha256).hexdigest()
            if not _ct_eq_str(expected, sig):
                return False, "AUDIT_ANCHOR_SIGNATURE_MISMATCH"
        target_seq = anchor["last_seq_no"]
        expected_count = anchor["event_count"]
        head_hash = anchor["head_hash"]
        if type(target_seq) is not int or target_seq < 0 or type(expected_count) is not int or expected_count < 0 or type(head_hash) is not str:
            return False, "AUDIT_ANCHOR_INVALID"
        if target_seq == 0:
            if expected_count != 0 or not _ct_eq_str(head_hash, _GENESIS_PREV_HASH):
                return False, "AUDIT_ANCHOR_TRUNCATED"
            return True, "OK"
        with self._tx() as tx:
            prefix_rows = tx.fetchall(
                f"""
                SELECT seq_no, event_id, tenant_id, event_class, event_type,
                       actor_principal, occurred_at_ms, salted_payload_digest,
                       tombstone_target_event_id, prev_hash, event_hash
                FROM {self._t_chain}
                WHERE seq_no <= ?
                ORDER BY seq_no ASC
                """,
                (target_seq,),
            )
        if not prefix_rows or int(prefix_rows[-1][0]) != target_seq or len(prefix_rows) != expected_count:
            return False, "AUDIT_ANCHOR_TRUNCATED"
        events = [
            {
                "seq_no": r[0], "event_id": r[1], "tenant_id": r[2],
                "event_class": r[3], "event_type": r[4], "actor_principal": r[5],
                "occurred_at_ms": r[6], "salted_payload_digest": r[7],
                "tombstone_target_event_id": r[8], "prev_hash": r[9], "event_hash": r[10],
            }
            for r in prefix_rows
        ]
        chk = verify_audit_chain_kernel(events, {})
        if not chk.chain_integrity_ok:
            return False, "AUDIT_ANCHOR_REWRITTEN"
        if not _ct_eq_str(str(prefix_rows[-1][10]), head_hash):
            return False, "AUDIT_ANCHOR_REWRITTEN"
        return True, "OK"

    def claim_pending_outbox(
        self,
        *,
        limit: int = 64,
        lease_ms: int = 30_000,
        now_ms: Optional[int] = None,
    ) -> List[AuditEventRecord]:
        eff_now = int(self._clock_ms() if now_ms is None else now_ms)
        lim = max(1, min(int(limit), 512))
        lease_until = eff_now + max(1_000, int(lease_ms))
        token = f"clm-{uuid.uuid4().hex}"
        with self._tx() as tx:
            if tx.is_postgres:
                rows = tx.fetchall(
                    f"""
                    SELECT seq_no, event_id, tenant_id, event_class, event_type, actor_principal,
                           occurred_at_ms, salted_payload_digest, tombstone_target_event_id,
                           prev_hash, event_hash, export_state
                    FROM {self._t_chain}
                    WHERE export_state = ? AND next_attempt_at_ms <= ? AND claim_expires_at_ms <= ?
                    ORDER BY seq_no ASC
                    LIMIT {lim}
                    FOR UPDATE SKIP LOCKED
                    """,
                    (OutboxExportState.PENDING.value, eff_now, eff_now),
                )
            else:
                rows = tx.fetchall(
                    f"""
                    SELECT seq_no, event_id, tenant_id, event_class, event_type, actor_principal,
                           occurred_at_ms, salted_payload_digest, tombstone_target_event_id,
                           prev_hash, event_hash, export_state
                    FROM {self._t_chain}
                    WHERE export_state = ? AND next_attempt_at_ms <= ? AND claim_expires_at_ms <= ?
                    ORDER BY seq_no ASC
                    LIMIT {lim}
                    """,
                    (OutboxExportState.PENDING.value, eff_now, eff_now),
                )
            for r in rows:
                tx.execute_raw(
                    f"""
                    UPDATE {self._t_chain}
                    SET claim_token = ?, claim_expires_at_ms = ?
                    WHERE event_id = ? AND export_state = ?
                    """,
                    (token, lease_until, str(r[1]), OutboxExportState.PENDING.value),
                )
        return [
            AuditEventRecord(
                seq_no=int(r[0]), event_id=str(r[1]), tenant_id=str(r[2]),
                event_class=AuditEventClass(str(r[3])), event_type=str(r[4]),
                actor_principal=str(r[5]), occurred_at_ms=int(r[6]),
                salted_payload_digest=str(r[7]),
                tombstone_target_event_id=str(r[8]) if r[8] is not None else None,
                prev_hash=str(r[9]), event_hash=str(r[10]), export_state=str(r[11]),
                claim_token=token,
            )
            for r in rows
        ]

    def outbox_state_counts(self) -> Dict[str, int]:
        with self._tx() as tx:
            rows = tx.fetchall(f"SELECT export_state, COUNT(*) FROM {self._t_chain} GROUP BY export_state")
        return {str(r[0]): int(r[1]) for r in rows}

    def requeue_outbox(
        self,
        event_ids: Sequence[str],
        *,
        tenant_id: str,
        actor_principal: str,
        reason: str,
    ) -> int:
        """
        Audited operator recovery path: moves `DEAD_LETTERED`, `PERMANENTLY_REJECTED`, or
        `INVALID_ACK` rows back to `PENDING` (clearing attempts/lease) and records a
        mandatory `OUTBOX_REQUEUED` audit event inside the same transaction.
        """
        if not event_ids:
            return 0
        ten = _validate_nonempty_str(tenant_id, "tenant_id").strip().lower()
        actor = _validate_nonempty_str(actor_principal, "actor_principal")
        rsn = _validate_nonempty_str(reason, "reason")
        recoverable = (
            OutboxExportState.DEAD_LETTERED.value,
            OutboxExportState.PERMANENTLY_REJECTED.value,
            OutboxExportState.INVALID_ACK.value,
        )
        requeued = 0
        with self._tx() as tx:
            if tx.is_postgres:
                tx.execute_raw(f"SELECT pg_advisory_xact_lock({_PG_ADVISORY_LOCK_KEY})")
            for ev_id in event_ids:
                cur = tx.execute_raw(
                    f"""
                    UPDATE {self._t_chain}
                    SET export_state = ?, export_attempts = 0, next_attempt_at_ms = 0,
                        claim_token = NULL, claim_expires_at_ms = 0, last_export_error = NULL
                    WHERE event_id = ? AND tenant_id = ? AND export_state IN (?, ?, ?)
                    """,
                    (OutboxExportState.PENDING.value, ev_id, ten, *recoverable),
                )
                if getattr(cur, "rowcount", 0) == 1:
                    requeued += 1
            if requeued > 0:
                self._append_in_tx_internal(
                    tx,
                    event_type="OUTBOX_REQUEUED",
                    tenant_id=ten,
                    actor_principal=actor,
                    payload={"requeued_count": str(requeued), "reason": rsn},
                    bypass_capacity_for_tombstone=True,
                    internal_erasure=True,
                )
        return requeued

    def record_export_outcome(
        self,
        event_ids: Sequence[str],
        disposition: str,
        *,
        claim_token: Optional[str] = None,
        error: str = "",
        max_attempts: int = 12,
        backoff_base_ms: int = 1000,
    ) -> int:
        """
        Conditionally applies OTLP exporter disposition ONLY to `PENDING` rows
        (and matching `claim_token` when supplied). Terminal states are immutable.
        Returns count of rows actually updated.
        """
        if not event_ids:
            return 0
        now_ms = int(self._clock_ms())
        err_trunc = _CONTROL_RE.sub(" ", str(error))[:512] if error else None
        updated = 0
        token_clause = " AND claim_token = ? AND claim_expires_at_ms > ?" if claim_token is not None else " AND claim_token IS NULL"
        token_args: Tuple[Any, ...] = (claim_token, now_ms) if claim_token is not None else ()

        with self._tx() as tx:
            for ev_id in event_ids:
                if disposition in _TERMINAL_EXPORT_STATES:
                    cur = tx.execute_raw(
                        f"""
                        UPDATE {self._t_chain}
                        SET export_state = ?, export_attempts = export_attempts + 1,
                            claim_token = NULL, claim_expires_at_ms = 0, last_export_error = ?
                        WHERE event_id = ? AND export_state = ?{token_clause}
                        """,
                        (disposition, err_trunc, ev_id, OutboxExportState.PENDING.value, *token_args),
                    )
                    if getattr(cur, "rowcount", 0) == 1:
                        updated += 1
                elif disposition == "RETRYABLE":
                    row = tx.fetchone(
                        f"SELECT export_attempts FROM {self._t_chain} WHERE event_id = ? AND export_state = ?{token_clause}",
                        (ev_id, OutboxExportState.PENDING.value, *token_args),
                    )
                    if row is None:
                        continue
                    att = int(row[0]) + 1
                    if att >= max_attempts:
                        cur = tx.execute_raw(
                            f"""
                            UPDATE {self._t_chain}
                            SET export_state = ?, export_attempts = ?,
                                claim_token = NULL, claim_expires_at_ms = 0, last_export_error = ?
                            WHERE event_id = ? AND export_state = ?{token_clause}
                            """,
                            (OutboxExportState.DEAD_LETTERED.value, att, err_trunc, ev_id, OutboxExportState.PENDING.value, *token_args),
                        )
                    else:
                        jitter = secrets.randbelow(max(1, backoff_base_ms // 2))
                        delay = min(60_000, backoff_base_ms * (1 << (att - 1)) + jitter)
                        cur = tx.execute_raw(
                            f"""
                            UPDATE {self._t_chain}
                            SET export_attempts = ?, next_attempt_at_ms = ?,
                                claim_token = NULL, claim_expires_at_ms = 0, last_export_error = ?
                            WHERE event_id = ? AND export_state = ?{token_clause}
                            """,
                            (att, now_ms + delay, err_trunc, ev_id, OutboxExportState.PENDING.value, *token_args),
                        )
                    if getattr(cur, "rowcount", 0) == 1:
                        updated += 1
                else:
                    raise AuditOutboxError("AUDIT_INVALID_INPUT", f"Unknown export disposition: {disposition!r}")
        return updated


__all__ = [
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
