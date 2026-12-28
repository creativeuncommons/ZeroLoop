#!/usr/bin/env python3
"""
ZeroLoop: Zero-Dependency Crash-Proof Durable Agent State Machine
=================================================================
Ultra-lean, event-sourced, deterministic durable execution runtime for autonomous AI agents.
Pure Python standard library (sqlite3, json, hashlib, uuid, time, dataclasses, enum).

Guarantees:
1. Zero External Dependencies: Pure stdlib SQLite WAL storage.
2. Deterministic Crash Recovery: Commit-before-step journal with replay cursor and sub-5ms rehydration.
3. Cryptographic Event Chaining: Tamper-evident SHA-256 hash linked journal (v2 + legacy v1 verification).
4. Idempotency Gate: Atomic claim + hash(step_idx, tool_name, inputs) + INDETERMINATE reconciliation guard.
5. Native Human-in-the-Loop: Transactional pause/resume with zero compute consumption while paused.
6. Configurable Storage Ceilings: Cross-process locked FIFO pruning against disk and age thresholds.
"""

import os
import re
import sys
import copy
import json
import math
import time
import uuid
import shutil
import random
import hashlib
import inspect
import sqlite3
import pathlib
import datetime
import argparse
import functools
import threading
import contextlib
from enum import Enum
from dataclasses import dataclass, field, asdict
from typing import Dict, Any, List, Optional, Tuple, Callable, Union, Protocol, runtime_checkable

try:
    import fcntl
except ImportError:  # Windows fallback
    fcntl = None

# -----------------------------------------------------------------------------
# Global Environment Constants, Bounds & Defaults
# -----------------------------------------------------------------------------
ENV_STORAGE_DIR = "ZEROLOOP_STORAGE_DIR"
ENV_MAX_STORAGE_MB = "ZEROLOOP_MAX_STORAGE_MB"
ENV_RETENTION_DAYS = "ZEROLOOP_RETENTION_DAYS"
ENV_MIN_DISK_FREE_GB = "ZEROLOOP_MIN_DISK_FREE_GB"
ENV_SHARD_SUBDIRS = "ZEROLOOP_SHARD_SUBDIRS"

DEFAULT_STORAGE_DIR = os.path.abspath(".zeroloop/journals")
DEFAULT_MAX_STORAGE_MB = 250.0
DEFAULT_RETENTION_DAYS = 7
DEFAULT_MIN_DISK_FREE_GB = 5.0
GENESIS_HASH = "0" * 64
CURRENT_HASH_VERSION = 2

MAX_PAYLOAD_BYTES = 1_048_576      # 1 MiB canonical payload limit
MAX_JSON_DEPTH = 32                # Maximum nesting depth
MAX_COLLECTION_ITEMS = 10_000      # Maximum cumulative dict entries / list items per payload
MAX_READ_BYTES = 32 * 1024 * 1024  # 32 MiB bounded event-read ceiling

_LAST_PRUNE_SWEEP: Dict[str, float] = {}

_STRING_META_KEYS = frozenset({
    "loop_id",
    "task_name",
    "state",
    "pause_reason",
    "error_message",
    "error_type",
    "current_step_name",
    "owner_token",
    "trace_id",
    "traceparent",
    "root_span_id",
})
_INT_META_KEYS = frozenset({
    "current_step_idx",
    "completed_steps",
    "duplicate_tool_calls_prevented",
    "crash_recoveries",
    "hash_version",
    "state_version",
})
_FLOAT_META_KEYS = frozenset({
    "total_cost_usd",
    "active_duration_s",
    "paused_duration_s",
    "created_at_ts",
    "paused_at_ts",
    "updated_at_ts",
})
_BOOL_META_KEYS = frozenset({
    "active_step_running",
    "resumed_from_pause",
})

_EPOCH_UTC = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)


class IllegalTransitionError(RuntimeError):
    """Raised when an invalid state transition is requested on DurableLoop."""


class ZeroLoopPayloadLimitError(ValueError):
    """Raised when a payload or event read exceeds documented size, depth, or item bounds."""


class LoopReconciliationRequired(RuntimeError):
    """Raised when an atomic tool invocation is mid-flight (CLAIMED) or INDETERMINATE and requires reconciliation."""
    def __init__(self, loop_id: str, tool_name: str, idempotency_key: str, status: str, message: str = ""):
        self.loop_id = loop_id
        self.tool_name = tool_name
        self.idempotency_key = idempotency_key
        self.status = status
        detail = message or (
            f"Loop [{loop_id}] tool '{tool_name}' (key={idempotency_key[:12]}...) is {status}; "
            "reconcile via loop.reconcile_tool_call() before retrying."
        )
        super().__init__(detail)


class LoopPausedException(Exception):
    """Raised when execution yields for human-in-the-loop approval or async pause."""
    def __init__(self, loop_id: str, reason: str, checkpoint: Optional[Dict[str, Any]] = None):
        super().__init__(f"Loop [{loop_id}] paused: {reason}")
        self.loop_id = loop_id
        self.reason = reason
        self.checkpoint = checkpoint or {}


class LoopCrashRecoveryException(Exception):
    """Raised during simulated crash testing."""


def _sanitize_diagnostic(text: Any, max_chars: int = 256) -> str:
    """Renders bounded, control-char-safe diagnostic text for storage/logs."""
    s = "" if text is None else str(text)
    cleaned = []
    for ch in s[:max_chars * 2]:
        code = ord(ch)
        if ch in ("\n", "\r", "\t"):
            cleaned.append(" ")
        elif code < 0x20 or (0x7F <= code <= 0x9F):
            cleaned.append(f"\\x{code:02x}")
        else:
            cleaned.append(ch)
        if len(cleaned) >= max_chars:
            break
    out = "".join(cleaned)
    if len(s) > max_chars:
        return out[: max(0, max_chars - 3)] + "..."
    return out


def _format_ns_iso(ts_ns: int) -> str:
    sec, rem_ns = divmod(int(ts_ns), 1_000_000_000)
    dt = datetime.datetime.fromtimestamp(sec, datetime.timezone.utc).replace(microsecond=rem_ns // 1_000)
    return dt.isoformat(timespec="microseconds")


_ISO_FRAC_RE = re.compile(r"^(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2})\.(\d+)([Zz]|[+-]\d{2}:\d{2})$")


def _parse_iso_to_epoch_micros(ts_iso: str) -> Optional[int]:
    if not isinstance(ts_iso, str) or not ts_iso:
        return None
    m = _ISO_FRAC_RE.match(ts_iso)
    if m:
        prefix, frac, tz = m.groups()
        frac6 = (frac + "000000")[:6]
        tz_norm = "+00:00" if tz in ("Z", "z") else tz
        normalized = f"{prefix}.{frac6}{tz_norm}"
    elif ts_iso.endswith(("Z", "z")):
        normalized = ts_iso[:-1] + "+00:00"
    else:
        normalized = ts_iso
    try:
        dt = datetime.datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None
    dt_utc = dt.astimezone(datetime.timezone.utc)
    return (dt_utc - _EPOCH_UTC) // datetime.timedelta(microseconds=1)


def take_bounded_slice(data: Any, max_len: int = 100_000) -> Any:
    """Bounded stream slice preventing memory exhaustion from unbounded journal frames."""
    if isinstance(data, (str, list, bytes)):
        return data[:max_len]
    return data


def _validate_and_normalize(
    obj: Any,
    *,
    strict_replay: bool = False,
    _depth: int = 0,
    _counter: Optional[List[int]] = None,
) -> Any:
    """Validates nesting depth, collection item ceiling, and finite JSON types prior to encoding."""
    if _depth > MAX_JSON_DEPTH:
        raise ZeroLoopPayloadLimitError(f"ZeroLoop payload exceeds max nesting depth ({MAX_JSON_DEPTH})")
    if _counter is None:
        _counter = [0]

    if obj is None or isinstance(obj, (bool, int, str)):
        return obj
    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise ZeroLoopPayloadLimitError("Non-finite float (NaN/Inf) is not allowed in ZeroLoop payloads")
        return obj
    if isinstance(obj, dict):
        out: Dict[str, Any] = {}
        for k, v in obj.items():
            _counter[0] += 1
            if _counter[0] > MAX_COLLECTION_ITEMS:
                raise ZeroLoopPayloadLimitError(f"ZeroLoop payload exceeds max collection items ({MAX_COLLECTION_ITEMS})")
            if not isinstance(k, str):
                if strict_replay:
                    raise TypeError(f"JSON replay object keys must be strings, got {type(k).__name__}")
                sk = str(k)
            else:
                sk = k
            out[sk] = _validate_and_normalize(
                v, strict_replay=strict_replay, _depth=_depth + 1, _counter=_counter
            )
        return out
    if isinstance(obj, (list, tuple)):
        if strict_replay and isinstance(obj, tuple) is False and type(obj) is not list:
            # custom list subclass check skipped safely; normalize to list
            pass
        out_list: List[Any] = []
        for item in obj:
            _counter[0] += 1
            if _counter[0] > MAX_COLLECTION_ITEMS:
                raise ZeroLoopPayloadLimitError(f"ZeroLoop payload exceeds max collection items ({MAX_COLLECTION_ITEMS})")
            out_list.append(
                _validate_and_normalize(
                    item, strict_replay=strict_replay, _depth=_depth + 1, _counter=_counter
                )
            )
        return out_list

    if strict_replay:
        raise TypeError(f"Unsupported non-JSON-replayable type in ZeroLoop tool input/output: {type(obj).__name__}")
    return _sanitize_diagnostic(obj, max_chars=4096)


def bounded_canonical_json(
    obj: Any,
    *,
    max_bytes: int = MAX_PAYLOAD_BYTES,
    strict_replay: bool = False,
) -> str:
    """Deterministically validates depth/items/bytes BEFORE allocating full canonical JSON buffers."""
    normalized = _validate_and_normalize(obj, strict_replay=strict_replay)
    encoded = json.dumps(normalized, sort_keys=True, separators=(",", ":"), allow_nan=False)
    if len(encoded.encode("utf-8")) > max_bytes:
        raise ZeroLoopPayloadLimitError(f"ZeroLoop payload exceeds max size ({max_bytes} bytes)")
    return encoded


def canonical_json(obj: Any) -> str:
    """Serializes arbitrary dictionary/primitives into bounded deterministic sorted JSON."""
    return bounded_canonical_json(obj, max_bytes=MAX_PAYLOAD_BYTES, strict_replay=False)


def _decode_meta_value(key: str, raw: Optional[str], default: Any = None) -> Any:
    """Schema-aware typed metadata decoder preserving identifiers/names as strings."""
    if raw is None:
        return default
    if key in _STRING_META_KEYS:
        if raw.startswith('"'):
            try:
                decoded = json.loads(raw)
                return decoded if isinstance(decoded, str) else str(raw)
            except Exception:
                return str(raw)
        return str(raw)
    if key in _INT_META_KEYS:
        try:
            val = json.loads(raw) if raw.lstrip().startswith('"') else json.loads(raw)
            return int(val)
        except Exception:
            try:
                return int(raw)
            except Exception:
                return default
    if key in _FLOAT_META_KEYS:
        try:
            val = json.loads(raw)
            return float(val)
        except Exception:
            try:
                return float(raw)
            except Exception:
                return default
    if key in _BOOL_META_KEYS:
        if raw in ("true", "True", '"true"', "1"):
            return True
        if raw in ("false", "False", '"false"', "0"):
            return False
        try:
            return bool(json.loads(raw))
        except Exception:
            return default
    try:
        return json.loads(raw)
    except Exception:
        return raw


def compute_idempotency_key(step_idx: int, tool_name: str, inputs: Any) -> str:
    """
    Computes deterministic idempotency token: hash(step_idx, tool_name, sanitized_inputs).
    Guarantees replay safety across process crashes.
    """
    payload = f"{step_idx}:{tool_name}:{canonical_json(inputs)}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


# -----------------------------------------------------------------------------
# State Machine Lifecycle & Events
# -----------------------------------------------------------------------------
class LoopState(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


_ALLOWED_TRANSITIONS: Dict[LoopState, frozenset] = {
    LoopState.PENDING: frozenset({LoopState.RUNNING, LoopState.FAILED}),
    LoopState.RUNNING: frozenset({LoopState.PAUSED, LoopState.COMPLETED, LoopState.FAILED}),
    LoopState.PAUSED: frozenset({LoopState.RUNNING, LoopState.FAILED}),
    LoopState.COMPLETED: frozenset(),
    LoopState.FAILED: frozenset(),
}


class EventType(str, Enum):
    LOOP_INIT = "LOOP_INIT"
    STATE_TRANSITION = "STATE_TRANSITION"
    STEP_START = "STEP_START"
    STEP_COMPLETE = "STEP_COMPLETE"
    THOUGHT = "THOUGHT"
    TOOL_CALL_START = "TOOL_CALL_START"
    TOOL_CALL_RESULT = "TOOL_CALL_RESULT"
    COST_RECORDED = "COST_RECORDED"
    PAUSE_REQUESTED = "PAUSE_REQUESTED"
    RESUME_ACK = "RESUME_ACK"
    LOOP_COMPLETE = "LOOP_COMPLETE"
    LOOP_FAIL = "LOOP_FAIL"


@dataclass
class LoopEvent:
    event_id: int
    event_uuid: str
    timestamp_ns: int
    timestamp_iso: str
    event_type: str
    step_idx: int
    payload: Dict[str, Any]
    prev_event_hash: str
    event_hash: str

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class LoopReceipt:
    loop_id: str
    total_steps: int
    duplicate_tool_calls_prevented: int
    crash_recoveries: int
    active_duration_s: float
    paused_duration_s: float
    total_cost_usd: float
    chain_verified: bool
    total_events: int
    state: str = LoopState.COMPLETED.value
    final_output: Optional[Any] = None

    def render(self) -> str:
        """Renders standard instant value receipt."""
        verif_str = (
            f"VERIFIED ({self.total_events}/{self.total_events} events cryptographically chained)"
            if self.chain_verified
            else "FAILED (Integrity Compromised)"
        )

        paused_str = ""
        if self.paused_duration_s > 0:
            if self.paused_duration_s >= 3600:
                h = int(self.paused_duration_s // 3600)
                m = int((self.paused_duration_s % 3600) // 60)
                paused_str = f" (Paused for {h}h {m}m awaiting approval)"
            elif self.paused_duration_s >= 60:
                m = int(self.paused_duration_s // 60)
                s = int(self.paused_duration_s % 60)
                paused_str = f" (Paused for {m}m {s}s awaiting approval)"
            else:
                paused_str = f" (Paused for {self.paused_duration_s:.2f}s awaiting approval)"

        lines = [
            f"⚡ ZeroLoop Execution Receipt [{self.loop_id}]:",
            f"• Total Steps: {self.total_steps} completed ({self.duplicate_tool_calls_prevented} duplicates, {self.crash_recoveries} crash recoveries)",
            f"• Duration: {self.active_duration_s:.2f}s active{paused_str}",
            f"• Total Cost: ${self.total_cost_usd:.4f} (routed via HyperGate)",
            f"• Journal Integrity: {verif_str}",
        ]
        return "\n".join(lines)


# -----------------------------------------------------------------------------
# Pluggable Journal Storage Protocol & Path Sharding
# -----------------------------------------------------------------------------
@runtime_checkable
class JournalStore(Protocol):
    """Protocol for pluggable durable loop event journals (SQLite WAL or Postgres)."""
    def atomic(self): ...
    def set_meta(self, key: str, value: Any): ...
    def get_meta(self, key: str, default: Any = None) -> Any: ...
    def get_latest_event_hash(self) -> Tuple[int, str]: ...
    def record_event(self, event_type: Union[str, EventType], payload: Dict[str, Any], step_idx: int = 0) -> LoopEvent: ...
    def get_idempotent_result(self, idempotency_key: str, default: Any = None) -> Any: ...
    def store_idempotent_result(self, idempotency_key: str, tool_name: str, step_idx: int, inputs: Any, output: Any): ...
    def save_checkpoint(self, step_idx: int, context: Dict[str, Any], step_name: str = ""): ...
    def get_latest_checkpoint(self) -> Optional[Tuple[int, Dict[str, Any], str]]: ...
    def get_events(self, limit: Optional[int] = None) -> List[LoopEvent]: ...
    def verify_chain(self) -> Tuple[bool, int, str]: ...
    def close(self): ...


def resolve_journal_path(
    storage_dir: str,
    loop_id: str,
    sharded_subdirs: bool = False,
    create_dirs: bool = True,
) -> str:
    """
    Resolves the SQLite journal path for a loop_id safely inside storage_dir.
    When sharded_subdirs=True, distributes journals across a 2-level hex trie
    (<storage_dir>/<aa>/<bb>/<loop_id>.db) to eliminate directory inode bottlenecks at 100k+ loops.
    """
    if not isinstance(loop_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", loop_id):
        raise ValueError(f"Invalid loop_id {loop_id!r}: must match ^[A-Za-z0-9_-]{{1,64}}$")
    s_dir = os.path.abspath(storage_dir)
    if not sharded_subdirs:
        if create_dirs:
            os.makedirs(s_dir, mode=0o700, exist_ok=True)
        resolved = os.path.abspath(os.path.join(s_dir, f"{loop_id}.db"))
    else:
        digest = hashlib.sha256(loop_id.encode("utf-8")).hexdigest()
        shard_dir = os.path.join(s_dir, digest[:2], digest[2:4])
        if create_dirs:
            os.makedirs(shard_dir, mode=0o700, exist_ok=True)
        resolved = os.path.abspath(os.path.join(shard_dir, f"{loop_id}.db"))
    if os.path.commonpath([s_dir, resolved]) != s_dir:
        raise ValueError(f"Resolved journal path escapes storage_dir: {loop_id!r}")
    return resolved


def _iter_journal_db_paths(storage_dir: str) -> List[str]:
    """Discovers flat and 2-level hex-sharded *.db journal paths under storage_dir."""
    s_dir = os.path.abspath(storage_dir)
    if not os.path.exists(s_dir):
        return []

    found: List[str] = []

    def _scan(path: str, depth: int):
        try:
            with os.scandir(path) as it:
                for entry in it:
                    try:
                        if entry.is_file() and entry.name.endswith(".db"):
                            found.append(entry.path)
                        elif entry.is_dir(follow_symlinks=False) and depth < 2 and len(entry.name) == 2:
                            _scan(entry.path, depth + 1)
                    except OSError:
                        continue
        except OSError:
            pass

    _scan(s_dir, 0)
    return sorted(found, reverse=True)


@contextlib.contextmanager
def _journal_file_lock(db_path: str, *, non_blocking: bool = False, cleanup_lock: bool = False):
    """Advisory cross-process lock scoping prune/open coordination (POSIX flock + Windows msvcrt)."""
    lock_path = f"{os.path.abspath(db_path)}.lock"
    fd = None
    acquired = False
    use_msvcrt = False
    msvcrt_mod = None
    try:
        os.makedirs(os.path.dirname(lock_path), mode=0o700, exist_ok=True)
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
        if fcntl is not None:
            flags = fcntl.LOCK_EX | (fcntl.LOCK_NB if non_blocking else 0)
            try:
                fcntl.flock(fd, flags)
                acquired = True
            except BlockingIOError:
                acquired = False
        elif sys.platform == "win32":
            import msvcrt as _msvcrt
            msvcrt_mod = _msvcrt
            use_msvcrt = True
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                if os.fstat(fd).st_size == 0:
                    os.write(fd, b"\x00")
                    os.lseek(fd, 0, os.SEEK_SET)
                if non_blocking:
                    try:
                        _msvcrt.locking(fd, _msvcrt.LK_NBLCK, 1)
                        acquired = True
                    except OSError:
                        acquired = False
                else:
                    while True:
                        try:
                            os.lseek(fd, 0, os.SEEK_SET)
                            _msvcrt.locking(fd, _msvcrt.LK_LOCK, 1)
                            acquired = True
                            break
                        except OSError:
                            time.sleep(0.01)
            except OSError:
                acquired = False
        else:
            acquired = True
        yield acquired
    finally:
        if fd is not None:
            if acquired:
                if fcntl is not None:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_UN)
                    except OSError:
                        pass
                elif use_msvcrt and msvcrt_mod is not None:
                    try:
                        os.lseek(fd, 0, os.SEEK_SET)
                        msvcrt_mod.locking(fd, msvcrt_mod.LK_UNLCK, 1)
                    except OSError:
                        pass
            try:
                os.close(fd)
            except OSError:
                pass
            if cleanup_lock and acquired:
                try:
                    os.unlink(lock_path)
                except OSError:
                    pass


# -----------------------------------------------------------------------------
# Event Journal (Hardened SQLite WAL Event-Sourced Store)
# -----------------------------------------------------------------------------
class EventJournal:
    """
    Atomic SQLite WAL event-sourced journal.
    Supports strict read-only inspection/verification, exclusive creation, BaseException rollback,
    atomic idempotency claiming, and unbounded chain streaming.
    """
    def __init__(self, db_path: str, *, read_only: bool = False, exclusive_create: bool = False):
        self.db_path = os.path.abspath(db_path)
        self.read_only = bool(read_only)
        self._lock = threading.RLock()
        self._read_lock = threading.RLock()
        self._conn: Optional[sqlite3.Connection] = None
        self._read_conn: Optional[sqlite3.Connection] = None
        self._tx_depth: int = 0
        self._tx_owner_tid: Optional[int] = None

        if self.read_only:
            if not os.path.exists(self.db_path):
                raise FileNotFoundError(f"ZeroLoop journal not found at {self.db_path}")
            self._validate_read_only_schema()
            return

        os.makedirs(os.path.dirname(self.db_path), mode=0o700, exist_ok=True)
        if exclusive_create:
            fd = os.open(
                self.db_path,
                os.O_CREAT | os.O_EXCL | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0),
                0o600,
            )
            os.close(fd)
        elif not os.path.exists(self.db_path):
            fd = os.open(
                self.db_path,
                os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0),
                0o600,
            )
            os.close(fd)
        self._init_db()

    def _validate_read_only_schema(self):
        with self._read_lock:
            rconn = self._get_read_connection()
            rows = rconn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('meta', 'events');"
            ).fetchall()
            tables = {r["name"] for r in rows}
            if not {"meta", "events"}.issubset(tables):
                raise ValueError(f"File '{self.db_path}' is not a valid ZeroLoop journal (missing core tables)")

    def _require_writable(self):
        if self.read_only:
            raise RuntimeError("EventJournal opened read-only; write operations are disabled")

    def _exec_with_busy_retry(self, conn: sqlite3.Connection, sql: str, max_retries: int = 25):
        for attempt in range(max_retries):
            try:
                return conn.execute(sql)
            except sqlite3.OperationalError as e:
                msg = str(e).lower()
                if ("locked" in msg or "busy" in msg) and attempt < max_retries - 1:
                    delay = min(0.002 * (1.4 ** attempt) + random.uniform(0.0, 0.003), 0.15)
                    time.sleep(delay)
                    continue
                raise

    def _get_connection(self) -> sqlite3.Connection:
        self._require_writable()
        if self._conn is None:
            conn = sqlite3.connect(
                self.db_path,
                timeout=30.0,
                check_same_thread=False,
                isolation_level=None,
            )
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout=5000;")
            self._exec_with_busy_retry(conn, "PRAGMA journal_mode=WAL;")
            self._exec_with_busy_retry(conn, "PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA temp_store=MEMORY;")
            conn.execute("PRAGMA cache_size=-64000;")
            conn.execute("PRAGMA wal_autocheckpoint=1000;")
            conn.execute("PRAGMA foreign_keys=ON;")
            try:
                conn.execute("PRAGMA mmap_size=268435456;")
            except sqlite3.Error:
                pass
            self._conn = conn
        return self._conn

    def _get_read_connection(self) -> sqlite3.Connection:
        if self._read_conn is None:
            db_uri = pathlib.Path(self.db_path).resolve().as_uri() + "?mode=ro"
            rconn = sqlite3.connect(
                db_uri,
                uri=True,
                timeout=30.0,
                check_same_thread=False,
                isolation_level=None,
            )
            rconn.row_factory = sqlite3.Row
            rconn.execute("PRAGMA query_only=ON;")
            rconn.execute("PRAGMA busy_timeout=5000;")
            self._read_conn = rconn
        return self._read_conn

    def _in_current_thread_tx(self) -> bool:
        return (not self.read_only) and self._tx_depth > 0 and self._tx_owner_tid == threading.get_ident()

    def _begin_immediate_with_retry(self, conn: sqlite3.Connection, max_retries: int = 25):
        for attempt in range(max_retries):
            try:
                conn.execute("BEGIN IMMEDIATE;")
                return
            except sqlite3.OperationalError as e:
                msg = str(e).lower()
                if ("locked" in msg or "busy" in msg) and attempt < max_retries - 1:
                    delay = min(0.002 * (1.4 ** attempt) + random.uniform(0.0, 0.003), 0.15)
                    time.sleep(delay)
                    continue
                raise

    @contextlib.contextmanager
    def atomic(self):
        """Re-entrant atomic write transaction rolling back on BaseException and discarding wedged connections."""
        self._require_writable()
        with self._lock:
            conn = self._get_connection()
            is_outer = self._tx_depth == 0
            if is_outer:
                self._begin_immediate_with_retry(conn)
                self._tx_owner_tid = threading.get_ident()
            self._tx_depth += 1
            succeeded = False
            try:
                yield conn
                succeeded = True
            except BaseException:
                if is_outer:
                    try:
                        conn.execute("ROLLBACK;")
                    except BaseException:
                        try:
                            conn.close()
                        except Exception:
                            pass
                        self._conn = None
                raise
            finally:
                self._tx_depth -= 1
                if is_outer:
                    self._tx_owner_tid = None
                    if succeeded:
                        try:
                            conn.execute("COMMIT;")
                        except BaseException:
                            try:
                                conn.execute("ROLLBACK;")
                            except BaseException:
                                pass
                            try:
                                conn.close()
                            except Exception:
                                pass
                            self._conn = None
                            raise

    def _init_db(self):
        ddl_statements = [
            """
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_uuid TEXT NOT NULL UNIQUE,
                timestamp_ns INTEGER NOT NULL,
                timestamp_iso TEXT NOT NULL,
                event_type TEXT NOT NULL,
                step_idx INTEGER NOT NULL DEFAULT 0,
                payload_json TEXT NOT NULL,
                prev_event_hash TEXT NOT NULL,
                event_hash TEXT NOT NULL
            );
            """,
            "CREATE INDEX IF NOT EXISTS idx_events_step ON events (step_idx);",
            "CREATE INDEX IF NOT EXISTS idx_events_type ON events (event_type);",
            """
            CREATE TABLE IF NOT EXISTS idempotency_index (
                idempotency_key TEXT PRIMARY KEY,
                tool_name TEXT NOT NULL,
                step_idx INTEGER NOT NULL,
                input_hash TEXT NOT NULL,
                output_json TEXT NOT NULL,
                executed_at_iso TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'COMMITTED'
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS step_checkpoints (
                step_idx INTEGER PRIMARY KEY,
                context_json TEXT NOT NULL,
                step_name TEXT,
                timestamp_iso TEXT NOT NULL
            );
            """,
        ]
        with self.atomic() as conn:
            for stmt in ddl_statements:
                conn.execute(stmt)
            cols = {r["name"] for r in conn.execute("PRAGMA table_info(idempotency_index);").fetchall()}
            if "status" not in cols:
                conn.execute(
                    "ALTER TABLE idempotency_index ADD COLUMN status TEXT NOT NULL DEFAULT 'COMMITTED';"
                )

    def set_meta(self, key: str, value: Any):
        self._require_writable()
        val_str = json.dumps(value)
        with self.atomic() as conn:
            conn.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value;",
                (key, val_str),
            )

    def get_meta(self, key: str, default: Any = None) -> Any:
        if self._in_current_thread_tx():
            conn = self._get_connection()
            row = conn.execute("SELECT value FROM meta WHERE key=?;", (key,)).fetchone()
        else:
            with self._read_lock:
                rconn = self._get_read_connection()
                row = rconn.execute("SELECT value FROM meta WHERE key=?;", (key,)).fetchone()
        if not row:
            return default
        return _decode_meta_value(key, row["value"], default=default)

    def get_latest_event_hash(self) -> Tuple[int, str]:
        if self._in_current_thread_tx():
            conn = self._get_connection()
            row = conn.execute("SELECT event_id, event_hash FROM events ORDER BY event_id DESC LIMIT 1;").fetchone()
        else:
            with self._read_lock:
                rconn = self._get_read_connection()
                row = rconn.execute("SELECT event_id, event_hash FROM events ORDER BY event_id DESC LIMIT 1;").fetchone()
        if not row:
            return 0, GENESIS_HASH
        return row["event_id"], row["event_hash"]

    @staticmethod
    def _compute_event_hash(
        hash_version: int,
        prev_hash: str,
        ev_id: int,
        ev_uuid: str,
        ev_type: str,
        step_idx: int,
        payload_str: str,
        ts_ns: int,
        ts_iso: str,
    ) -> str:
        if hash_version >= 2:
            preimage = f"v2:{prev_hash}:{ev_id}:{ev_uuid}:{ev_type}:{step_idx}:{payload_str}:{ts_ns}:{ts_iso}"
        else:
            preimage = f"{prev_hash}:{ev_id}:{ev_type}:{step_idx}:{payload_str}:{ts_ns}"
        return hashlib.sha256(preimage.encode("utf-8")).hexdigest()

    def record_event(self, event_type: Union[str, EventType], payload: Dict[str, Any], step_idx: int = 0) -> LoopEvent:
        self._require_writable()
        ev_type = event_type.value if isinstance(event_type, EventType) else str(event_type)
        ev_uuid = f"ev_{uuid.uuid4().hex}"
        now_ns = time.time_ns()
        now_iso = _format_ns_iso(now_ns)
        payload_str = canonical_json(payload)

        with self.atomic() as conn:
            cursor = conn.cursor()
            last_row = cursor.execute(
                "SELECT event_id, event_hash FROM events ORDER BY event_id DESC LIMIT 1;"
            ).fetchone()
            if last_row:
                prev_id = last_row["event_id"]
                prev_hash = last_row["event_hash"]
                next_id = prev_id + 1
            else:
                prev_hash = GENESIS_HASH
                next_id = 1

            hv_row = cursor.execute("SELECT value FROM meta WHERE key='hash_version';").fetchone()
            hash_version = _decode_meta_value("hash_version", hv_row["value"], default=1) if hv_row else 1

            event_hash = self._compute_event_hash(
                hash_version, prev_hash, next_id, ev_uuid, ev_type, step_idx, payload_str, now_ns, now_iso
            )

            cursor.execute(
                """
                INSERT INTO events (
                    event_uuid, timestamp_ns, timestamp_iso, event_type,
                    step_idx, payload_json, prev_event_hash, event_hash
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (ev_uuid, now_ns, now_iso, ev_type, step_idx, payload_str, prev_hash, event_hash),
            )
            real_id = next_id

        return LoopEvent(
            event_id=real_id,
            event_uuid=ev_uuid,
            timestamp_ns=now_ns,
            timestamp_iso=now_iso,
            event_type=ev_type,
            step_idx=step_idx,
            payload=payload,
            prev_event_hash=prev_hash,
            event_hash=event_hash,
        )

    _IDEMPOTENCY_MISS = object()

    def get_idempotent_record(self, idempotency_key: str) -> Optional[Tuple[str, Any]]:
        """Returns (status, decoded_output) if a record exists for idempotency_key."""
        sql = "SELECT status, output_json FROM idempotency_index WHERE idempotency_key=?;"
        if self._in_current_thread_tx():
            row = self._get_connection().execute(sql, (idempotency_key,)).fetchone()
        else:
            with self._read_lock:
                try:
                    row = self._get_read_connection().execute(sql, (idempotency_key,)).fetchone()
                except sqlite3.OperationalError:
                    # Legacy DB without status column before write migration
                    r2 = self._get_read_connection().execute(
                        "SELECT output_json FROM idempotency_index WHERE idempotency_key=?;",
                        (idempotency_key,),
                    ).fetchone()
                    if not r2:
                        return None
                    try:
                        return "COMMITTED", json.loads(r2["output_json"])
                    except Exception:
                        return "COMMITTED", r2["output_json"]
        if not row:
            return None
        status = row["status"] or "COMMITTED"
        try:
            decoded = json.loads(row["output_json"])
        except Exception:
            decoded = row["output_json"]
        return status, decoded

    def claim_idempotent_invocation(
        self,
        idempotency_key: str,
        tool_name: str,
        step_idx: int,
        inputs: Any,
    ) -> Tuple[str, Any]:
        """Atomically claims execution or returns existing record ('NEW'|'CLAIMED'|'INDETERMINATE'|'COMMITTED', output)."""
        self._require_writable()
        input_hash = hashlib.sha256(canonical_json(inputs).encode("utf-8")).hexdigest()
        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
        with self.atomic() as conn:
            row = conn.execute(
                "SELECT status, output_json FROM idempotency_index WHERE idempotency_key=?;",
                (idempotency_key,),
            ).fetchone()
            if row:
                status = row["status"] or "COMMITTED"
                try:
                    decoded = json.loads(row["output_json"])
                except Exception:
                    decoded = row["output_json"]
                return status, decoded
            conn.execute(
                """
                INSERT INTO idempotency_index (
                    idempotency_key, tool_name, step_idx, input_hash, output_json, executed_at_iso, status
                ) VALUES (?, ?, ?, ?, 'null', ?, 'CLAIMED');
                """,
                (idempotency_key, tool_name, step_idx, input_hash, now_iso),
            )
            return "NEW", None

    def mark_idempotent_status(
        self,
        idempotency_key: str,
        status: str,
        output: Any = None,
        *,
        strict_replay: bool = False,
    ):
        """Updates status ('COMMITTED' or 'INDETERMINATE') and normalized output inside transaction."""
        self._require_writable()
        output_str = bounded_canonical_json(output, strict_replay=strict_replay)
        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
        with self.atomic() as conn:
            conn.execute(
                """
                UPDATE idempotency_index
                SET status=?, output_json=?, executed_at_iso=?
                WHERE idempotency_key=?;
                """,
                (status, output_str, now_iso, idempotency_key),
            )

    def clear_idempotent_claim(self, idempotency_key: str) -> bool:
        """Clears a non-committed idempotency claim during explicit operator reconciliation."""
        self._require_writable()
        with self.atomic() as conn:
            cur = conn.execute(
                "DELETE FROM idempotency_index WHERE idempotency_key=?;",
                (idempotency_key,),
            )
            return cur.rowcount > 0

    def get_idempotent_result(self, idempotency_key: str, default: Any = None) -> Any:
        """Returns cached output ONLY if committed; misses on absent, CLAIMED, or INDETERMINATE."""
        rec = self.get_idempotent_record(idempotency_key)
        if not rec or rec[0] != "COMMITTED":
            return default
        return rec[1]

    def store_idempotent_result(self, idempotency_key: str, tool_name: str, step_idx: int, inputs: Any, output: Any):
        """Indexes committed tool output against the cryptographic idempotency token."""
        self._require_writable()
        input_hash = hashlib.sha256(canonical_json(inputs).encode("utf-8")).hexdigest()
        output_str = canonical_json(output)
        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
        with self.atomic() as conn:
            conn.execute(
                """
                INSERT INTO idempotency_index (
                    idempotency_key, tool_name, step_idx, input_hash, output_json, executed_at_iso, status
                ) VALUES (?, ?, ?, ?, ?, ?, 'COMMITTED')
                ON CONFLICT(idempotency_key) DO UPDATE SET output_json=excluded.output_json, status='COMMITTED', executed_at_iso=excluded.executed_at_iso;
                """,
                (idempotency_key, tool_name, step_idx, input_hash, output_str, now_iso),
            )

    def save_checkpoint(self, step_idx: int, context: Dict[str, Any], step_name: str = ""):
        """Stores deterministic context state at step completion (rolling last 50 checkpoints)."""
        self._require_writable()
        ctx_str = canonical_json(context)
        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
        with self.atomic() as conn:
            conn.execute(
                """
                INSERT INTO step_checkpoints (step_idx, context_json, step_name, timestamp_iso)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(step_idx) DO UPDATE SET context_json=excluded.context_json, step_name=excluded.step_name, timestamp_iso=excluded.timestamp_iso;
                """,
                (step_idx, ctx_str, step_name, now_iso),
            )
            conn.execute(
                """
                DELETE FROM step_checkpoints WHERE step_idx NOT IN (
                    SELECT step_idx FROM step_checkpoints ORDER BY step_idx DESC LIMIT 50
                );
                """
            )

    def get_latest_checkpoint(self) -> Optional[Tuple[int, Dict[str, Any], str]]:
        sql = "SELECT step_idx, context_json, step_name FROM step_checkpoints ORDER BY step_idx DESC LIMIT 1;"
        if self._in_current_thread_tx():
            row = self._get_connection().execute(sql).fetchone()
        else:
            with self._read_lock:
                row = self._get_read_connection().execute(sql).fetchone()
        if not row:
            return None
        try:
            ctx = json.loads(row["context_json"])
        except Exception:
            ctx = {}
        return row["step_idx"], ctx, row["step_name"] or ""

    def get_events(
        self,
        limit: Optional[int] = None,
        offset: int = 0,
        max_bytes: int = MAX_READ_BYTES,
    ) -> List[LoopEvent]:
        """Reads journal events in chronological order with explicit byte and pagination validation."""
        if limit is not None:
            if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
                raise ValueError(f"limit must be None or integer >= 1, got {limit!r}")
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
            raise ValueError(f"offset must be integer >= 0, got {offset!r}")
        if not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or max_bytes < 1:
            raise ValueError(f"max_bytes must be integer >= 1, got {max_bytes!r}")

        sql_limit = -1 if limit is None else limit
        sql = (
            "SELECT event_id, event_uuid, timestamp_ns, timestamp_iso, event_type, "
            "step_idx, payload_json, prev_event_hash, event_hash "
            "FROM events ORDER BY event_id ASC LIMIT ? OFFSET ?;"
        )

        def _fetch_rows(conn: sqlite3.Connection) -> List[LoopEvent]:
            cursor = conn.execute(sql, (sql_limit, offset))
            events: List[LoopEvent] = []
            total_bytes = 0
            for r in cursor:
                p_json = r["payload_json"]
                total_bytes += len(p_json.encode("utf-8"))
                if total_bytes > max_bytes:
                    raise ZeroLoopPayloadLimitError(
                        f"Event read exceeded byte ceiling ({total_bytes} > {max_bytes} bytes)"
                    )
                try:
                    payload = json.loads(p_json)
                except Exception:
                    payload = {"raw": p_json}
                events.append(
                    LoopEvent(
                        event_id=r["event_id"],
                        event_uuid=r["event_uuid"],
                        timestamp_ns=r["timestamp_ns"],
                        timestamp_iso=r["timestamp_iso"],
                        event_type=r["event_type"],
                        step_idx=r["step_idx"],
                        payload=payload,
                        prev_event_hash=r["prev_event_hash"],
                        event_hash=r["event_hash"],
                    )
                )
            return events

        if self._in_current_thread_tx():
            return _fetch_rows(self._get_connection())
        with self._read_lock:
            return _fetch_rows(self._get_read_connection())

    def verify_chain(self) -> Tuple[bool, int, str]:
        """
        Cryptographically validates every event link, canonical payload hash (v1 & v2),
        and timestamp_ns <-> timestamp_iso correspondence using unbounded streaming.
        """
        def _verify_on_conn(conn: sqlite3.Connection) -> Tuple[bool, int, str]:
            hv_row = conn.execute("SELECT value FROM meta WHERE key='hash_version';").fetchone()
            hash_version = _decode_meta_value("hash_version", hv_row["value"], default=1) if hv_row else 1

            cursor = conn.execute(
                "SELECT event_id, event_uuid, timestamp_ns, timestamp_iso, event_type, "
                "step_idx, payload_json, prev_event_hash, event_hash "
                "FROM events ORDER BY event_id ASC;"
            )
            count = 0
            expected_prev = GENESIS_HASH
            for r in cursor:
                count += 1
                ev_id = r["event_id"]
                if r["prev_event_hash"] != expected_prev:
                    return (
                        False,
                        ev_id,
                        f"Broken link at event {ev_id}: expected prev_hash {expected_prev}, got {r['prev_event_hash']}",
                    )
                parsed_us = _parse_iso_to_epoch_micros(r["timestamp_iso"])
                if hash_version >= 2 and (parsed_us is None or parsed_us != (int(r["timestamp_ns"]) // 1_000)):
                    return False, ev_id, f"Mismatched timestamp_iso at event {ev_id}"

                calc_hash = self._compute_event_hash(
                    hash_version,
                    expected_prev,
                    ev_id,
                    r["event_uuid"],
                    r["event_type"],
                    r["step_idx"],
                    r["payload_json"],
                    r["timestamp_ns"],
                    r["timestamp_iso"],
                )
                if calc_hash != r["event_hash"]:
                    return False, ev_id, f"Tampered event payload at event {ev_id}"
                expected_prev = r["event_hash"]

            if count == 0:
                return True, 0, "EMPTY_JOURNAL"
            return True, count, "VERIFIED"

        if self._in_current_thread_tx():
            return _verify_on_conn(self._get_connection())
        with self._read_lock:
            return _verify_on_conn(self._get_read_connection())

    def close(self):
        with self._read_lock:
            if self._read_conn is not None:
                try:
                    self._read_conn.close()
                except Exception:
                    pass
                finally:
                    self._read_conn = None
        with self._lock:
            if self._conn is not None:
                try:
                    if self._tx_depth > 0:
                        try:
                            self._conn.execute("ROLLBACK;")
                        except Exception:
                            pass
                        self._tx_depth = 0
                        self._tx_owner_tid = None
                    self._conn.close()
                except Exception:
                    pass
                finally:
                    self._conn = None


# -----------------------------------------------------------------------------
# Storage Ceilings & Auto-Pruning Engine
# -----------------------------------------------------------------------------
def get_storage_config(
    storage_dir: Optional[str] = None,
    max_storage_mb: Optional[float] = None,
    retention_days: Optional[int] = None,
    min_disk_free_gb: Optional[float] = None,
) -> Tuple[str, float, int, float]:
    """Resolves storage directory and pruning thresholds from arguments or environment."""
    s_dir = storage_dir or os.getenv(ENV_STORAGE_DIR) or DEFAULT_STORAGE_DIR
    s_dir = os.path.abspath(s_dir)

    max_mb = max_storage_mb
    if max_mb is None:
        try:
            max_mb = float(os.getenv(ENV_MAX_STORAGE_MB, str(DEFAULT_MAX_STORAGE_MB)))
        except ValueError:
            max_mb = DEFAULT_MAX_STORAGE_MB

    ret_days = retention_days
    if ret_days is None:
        try:
            ret_days = int(os.getenv(ENV_RETENTION_DAYS, str(DEFAULT_RETENTION_DAYS)))
        except ValueError:
            ret_days = DEFAULT_RETENTION_DAYS

    min_free_gb = min_disk_free_gb
    if min_free_gb is None:
        try:
            min_free_gb = float(os.getenv(ENV_MIN_DISK_FREE_GB, str(DEFAULT_MIN_DISK_FREE_GB)))
        except ValueError:
            min_free_gb = DEFAULT_MIN_DISK_FREE_GB

    return s_dir, max_mb, ret_days, min_free_gb


def _read_journal_state_ro(db_path: str) -> Optional[str]:
    temp_conn = None
    try:
        db_uri = pathlib.Path(db_path).resolve().as_uri() + "?mode=ro"
        temp_conn = sqlite3.connect(db_uri, uri=True, timeout=2.0)
        temp_conn.execute("PRAGMA query_only=ON;")
        rows = dict(temp_conn.execute("SELECT key, value FROM meta WHERE key IN ('state', 'loop_id');").fetchall())
        if "loop_id" in rows and "state" in rows:
            return _decode_meta_value("state", rows["state"], default=None)
    except Exception:
        return None
    finally:
        if temp_conn is not None:
            try:
                temp_conn.close()
            except Exception:
                pass
    return None


def prune_journals(
    storage_dir: Optional[str] = None,
    max_storage_mb: Optional[float] = None,
    retention_days: Optional[int] = None,
    min_disk_free_gb: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Audits completed/failed journals and performs FIFO auto-pruning with per-journal file locking.
    PROTECTS: Active/Paused loops are NEVER pruned. Consistent 5-key schema even when dir is absent.
    """
    s_dir, max_mb, ret_days, min_free_gb = get_storage_config(
        storage_dir, max_storage_mb, retention_days, min_disk_free_gb
    )

    if not os.path.exists(s_dir):
        return {
            "pruned_count": 0,
            "reclaimed_bytes": 0,
            "reclaimed_mb": 0.0,
            "total_journals": 0,
            "remaining_journals": 0,
        }

    now_ts = time.time()
    retention_cutoff_ts = now_ts - (ret_days * 86400)

    journal_entries = []
    total_size_bytes = 0

    for db_path in _iter_journal_db_paths(s_dir):
        try:
            st = os.stat(db_path)
            wal_path = db_path + "-wal"
            shm_path = db_path + "-shm"
            db_size = st.st_size
            for aux in (wal_path, shm_path):
                try:
                    db_size += os.stat(aux).st_size
                except FileNotFoundError:
                    pass
        except OSError:
            continue

        total_size_bytes += db_size
        loop_state = _read_journal_state_ro(db_path)

        journal_entries.append({
            "db_path": db_path,
            "wal_path": wal_path,
            "shm_path": shm_path,
            "mtime": st.st_mtime,
            "ino": getattr(st, "st_ino", None),
            "dev": getattr(st, "st_dev", None),
            "size_bytes": db_size,
            "state": loop_state,
        })

    journal_entries.sort(key=lambda x: x["mtime"])

    disk_free_bytes = shutil.disk_usage(s_dir).free
    min_free_bytes = int(min_free_gb * 1024 * 1024 * 1024)
    max_storage_bytes = int(max_mb * 1024 * 1024)

    pruned_count = 0
    reclaimed_bytes = 0

    for entry in journal_entries:
        if entry["state"] not in (LoopState.COMPLETED.value, LoopState.FAILED.value):
            continue

        needs_prune = False
        if entry["mtime"] < retention_cutoff_ts:
            needs_prune = True
        elif (total_size_bytes - reclaimed_bytes) > max_storage_bytes:
            needs_prune = True
        elif (disk_free_bytes + reclaimed_bytes) < min_free_bytes:
            needs_prune = True

        if not needs_prune:
            continue

        db_path = entry["db_path"]
        with _journal_file_lock(db_path, non_blocking=True, cleanup_lock=True) as locked:
            if not locked:
                continue
            try:
                cur_st = os.stat(db_path)
            except FileNotFoundError:
                continue
            except OSError:
                continue
            if entry["ino"] is not None and (cur_st.st_ino != entry["ino"] or cur_st.st_dev != entry["dev"]):
                continue
            fresh_state = _read_journal_state_ro(db_path)
            if fresh_state not in (LoopState.COMPLETED.value, LoopState.FAILED.value):
                continue
            for p in (db_path, entry["wal_path"], entry["shm_path"]):
                try:
                    os.remove(p)
                except FileNotFoundError:
                    pass
                except OSError:
                    pass
            reclaimed_bytes += entry["size_bytes"]
            pruned_count += 1

    return {
        "pruned_count": pruned_count,
        "reclaimed_bytes": reclaimed_bytes,
        "reclaimed_mb": round(reclaimed_bytes / (1024 * 1024), 3),
        "total_journals": len(journal_entries),
        "remaining_journals": len(journal_entries) - pruned_count,
    }


# -----------------------------------------------------------------------------
# DurableLoop Core State Machine
# -----------------------------------------------------------------------------
class DurableLoop:
    """
    Event-sourced durable state machine managing agent execution.
    Provides deterministic replay cursor, atomic idempotent claims, strict transitions,
    rollback-safe transactions, and side-effect-free read-only inspection.
    """
    def __init__(
        self,
        loop_id: Optional[str] = None,
        storage_dir: Optional[str] = None,
        task_name: str = "agent_loop",
        initial_context: Optional[Dict[str, Any]] = None,
        max_storage_mb: Optional[float] = None,
        retention_days: Optional[int] = None,
        min_disk_free_gb: Optional[float] = None,
        sharded_subdirs: Optional[bool] = None,
        journal: Optional[JournalStore] = None,
        read_only: bool = False,
    ):
        self.read_only = bool(read_only)
        self.task_name = str(task_name)
        self.storage_dir, self.max_storage_mb, self.retention_days, self.min_disk_free_gb = get_storage_config(
            storage_dir, max_storage_mb, retention_days, min_disk_free_gb
        )
        sharded = (
            sharded_subdirs
            if sharded_subdirs is not None
            else (os.getenv(ENV_SHARD_SUBDIRS, "").lower() in ("1", "true", "yes"))
        )
        self.sharded_subdirs = sharded

        if loop_id is not None:
            if not isinstance(loop_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", loop_id):
                raise ValueError(f"Invalid loop_id {loop_id!r}: must match ^[A-Za-z0-9_-]{{1,64}}$")
            self.loop_id = loop_id
            if journal is not None:
                self.journal: JournalStore = journal
                self.db_path = getattr(journal, "db_path", "")
            else:
                if self.read_only:
                    self.db_path = resolve_journal_path(self.storage_dir, self.loop_id, sharded_subdirs=sharded, create_dirs=False)
                    self.journal = EventJournal(self.db_path, read_only=True)
                else:
                    os.makedirs(self.storage_dir, mode=0o700, exist_ok=True)
                    self.db_path = resolve_journal_path(self.storage_dir, self.loop_id, sharded_subdirs=sharded)
                    self.journal = EventJournal(self.db_path)
        else:
            if self.read_only:
                raise ValueError("read_only=True requires an explicit loop_id or existing journal")
            if journal is not None:
                self.loop_id = f"loop_{uuid.uuid4().hex}"
                self.journal = journal
                self.db_path = getattr(journal, "db_path", "")
            else:
                os.makedirs(self.storage_dir, mode=0o700, exist_ok=True)
                created_journal = None
                for _ in range(8):
                    cand_id = f"loop_{uuid.uuid4().hex}"
                    cand_path = resolve_journal_path(self.storage_dir, cand_id, sharded_subdirs=sharded)
                    try:
                        created_journal = EventJournal(cand_path, exclusive_create=True)
                        self.loop_id = cand_id
                        self.db_path = cand_path
                        break
                    except FileExistsError:
                        continue
                if created_journal is None:
                    raise RuntimeError("Failed to allocate unique loop_id atomically")
                self.journal = created_journal

        self.context: Dict[str, Any] = copy.deepcopy(initial_context) if initial_context else {}
        self.step_idx: int = 0
        self.completed_steps: int = 0
        self.state: LoopState = LoopState.PENDING
        self.total_cost_usd: float = 0.0
        self.duplicate_tool_calls_prevented: int = 0
        self.crash_recoveries: int = 0
        self.created_at_ts: float = time.time()
        self.active_duration_s: float = 0.0
        self.paused_duration_s: float = 0.0
        self._current_step_name: str = ""
        self._active_step_running: bool = False
        self._persisted_step_idx: int = 0
        self._replay_cursor: Optional[int] = None
        self._replaying_completed_step: bool = False
        self._rehydrated_steps: Dict[int, Dict[str, Any]] = {}
        self._state_version: int = 0
        self._owner_token: str = f"{os.getpid()}:{uuid.uuid4().hex[:12]}"
        self._mem_tx_depth: int = 0

        self._rehydrate_or_init()

    def _snapshot_in_memory(self) -> Tuple[Any, ...]:
        return (
            self.state,
            self.task_name,
            self.step_idx,
            self.completed_steps,
            self.total_cost_usd,
            self.duplicate_tool_calls_prevented,
            self.crash_recoveries,
            self.created_at_ts,
            self.active_duration_s,
            self.paused_duration_s,
            self._current_step_name,
            self._active_step_running,
            self._persisted_step_idx,
            self._replay_cursor,
            self._replaying_completed_step,
            self._state_version,
            copy.deepcopy(self.context),
        )

    def _restore_in_memory(self, snap: Tuple[Any, ...]) -> None:
        (
            self.state,
            self.task_name,
            self.step_idx,
            self.completed_steps,
            self.total_cost_usd,
            self.duplicate_tool_calls_prevented,
            self.crash_recoveries,
            self.created_at_ts,
            self.active_duration_s,
            self.paused_duration_s,
            self._current_step_name,
            self._active_step_running,
            self._persisted_step_idx,
            self._replay_cursor,
            self._replaying_completed_step,
            self._state_version,
            self.context,
        ) = snap

    @contextlib.contextmanager
    def _atomic_ctx(self):
        if self.read_only:
            raise RuntimeError(f"Loop [{self.loop_id}] is opened read-only; mutations are disallowed")
        atomic_fn = getattr(self.journal, "atomic", None)
        db_ctx = atomic_fn() if callable(atomic_fn) else contextlib.nullcontext()
        is_outer = self._mem_tx_depth == 0
        snap = self._snapshot_in_memory() if is_outer else None
        self._mem_tx_depth += 1
        try:
            with db_ctx:
                yield
        except BaseException:
            if is_outer and snap is not None:
                self._restore_in_memory(snap)
            raise
        finally:
            self._mem_tx_depth -= 1

    def _rehydrate_step_history(self) -> Optional[Dict[str, Any]]:
        """Scans STEP_START, STEP_COMPLETE, and LOOP_INIT events to support deterministic replay & fallback."""
        init_ctx: Optional[Dict[str, Any]] = None
        steps: Dict[int, Dict[str, Any]] = {}
        if isinstance(self.journal, EventJournal):
            sql = (
                "SELECT event_type, step_idx, payload_json FROM events "
                "WHERE event_type IN ('LOOP_INIT', 'STEP_START', 'STEP_COMPLETE') ORDER BY event_id ASC;"
            )
            if self.journal._in_current_thread_tx():
                rows = self.journal._get_connection().execute(sql).fetchall()
            else:
                with self.journal._read_lock:
                    rows = self.journal._get_read_connection().execute(sql).fetchall()
            for r in rows:
                etype = r["event_type"]
                sidx = int(r["step_idx"])
                try:
                    pl = json.loads(r["payload_json"])
                except Exception:
                    pl = {}
                if etype == EventType.LOOP_INIT.value and isinstance(pl.get("initial_context"), dict):
                    init_ctx = pl["initial_context"]
                elif etype == EventType.STEP_START.value and sidx > 0:
                    steps[sidx] = {"step_name": str(pl.get("step_name") or f"step_{sidx}"), "completed": False}
                elif etype == EventType.STEP_COMPLETE.value and sidx > 0:
                    entry = steps.setdefault(sidx, {"step_name": str(pl.get("step_name") or f"step_{sidx}"), "completed": True})
                    entry["completed"] = True
        else:
            for ev in self.journal.get_events():
                if ev.event_type == EventType.LOOP_INIT.value and isinstance(ev.payload.get("initial_context"), dict):
                    init_ctx = ev.payload["initial_context"]
                elif ev.event_type == EventType.STEP_START.value and ev.step_idx > 0:
                    steps[ev.step_idx] = {
                        "step_name": str(ev.payload.get("step_name") or f"step_{ev.step_idx}"),
                        "completed": False,
                    }
                elif ev.event_type == EventType.STEP_COMPLETE.value and ev.step_idx > 0:
                    entry = steps.setdefault(
                        ev.step_idx,
                        {"step_name": str(ev.payload.get("step_name") or f"step_{ev.step_idx}"), "completed": True},
                    )
                    entry["completed"] = True
        self._rehydrated_steps = steps
        return init_ctx

    def _apply_rehydrated_meta(self, existing_state: str):
        self.state = LoopState(existing_state)
        self.task_name = str(self.journal.get_meta("task_name", self.task_name))
        self.step_idx = int(self.journal.get_meta("current_step_idx", 0))
        self._persisted_step_idx = self.step_idx
        self.total_cost_usd = float(self.journal.get_meta("total_cost_usd", 0.0))
        self.duplicate_tool_calls_prevented = int(self.journal.get_meta("duplicate_tool_calls_prevented", 0))
        self.crash_recoveries = int(self.journal.get_meta("crash_recoveries", 0))
        self.active_duration_s = float(self.journal.get_meta("active_duration_s", 0.0))
        self.paused_duration_s = float(self.journal.get_meta("paused_duration_s", 0.0))
        self.created_at_ts = float(self.journal.get_meta("created_at_ts", self.created_at_ts))
        self._current_step_name = str(self.journal.get_meta("current_step_name", ""))
        self._active_step_running = bool(self.journal.get_meta("active_step_running", False))
        self._state_version = int(self.journal.get_meta("state_version", 1))

        init_ctx = self._rehydrate_step_history()
        committed_count = sum(1 for v in self._rehydrated_steps.values() if v.get("completed"))
        meta_completed = self.journal.get_meta("completed_steps", None)
        if meta_completed is not None:
            self.completed_steps = int(meta_completed)
        else:
            self.completed_steps = committed_count

        checkpoint = self.journal.get_latest_checkpoint()
        if checkpoint:
            _, ckpt_ctx, ckpt_name = checkpoint
            if isinstance(ckpt_ctx, dict):
                self.context.update(ckpt_ctx)
            if not self._current_step_name and ckpt_name:
                self._current_step_name = ckpt_name
        elif init_ctx:
            self.context.update(init_ctx)

        if self._rehydrated_steps and self.state == LoopState.RUNNING:
            self._replay_cursor = 0
        else:
            self._replay_cursor = None

    def _rehydrate_or_init(self):
        """Loads existing state (side-effect-free if read_only) or initializes inside one atomic transaction."""
        if self.read_only:
            existing_state = self.journal.get_meta("state")
            if not existing_state:
                raise ValueError(f"ZeroLoop journal for '{self.loop_id}' has no initialized state")
            self._apply_rehydrated_meta(existing_state)
            return

        t0 = time.perf_counter()
        with self._atomic_ctx():
            existing_state = self.journal.get_meta("state")
            if existing_state:
                self._apply_rehydrated_meta(existing_state)
                if self.state == LoopState.RUNNING:
                    resumed_flag = bool(self.journal.get_meta("resumed_from_pause", False))
                    if resumed_flag:
                        self._state_version += 1
                        self.journal.set_meta("resumed_from_pause", False)
                        self.journal.set_meta("state_version", self._state_version)
                        self.journal.set_meta("owner_token", self._owner_token)
                    else:
                        durable_crashes = int(self.journal.get_meta("crash_recoveries", self.crash_recoveries))
                        self.crash_recoveries = durable_crashes + 1
                        self._state_version += 1
                        self.journal.set_meta("crash_recoveries", self.crash_recoveries)
                        self.journal.set_meta("state_version", self._state_version)
                        self.journal.set_meta("owner_token", self._owner_token)
                        self.journal.record_event(
                            EventType.STATE_TRANSITION,
                            {
                                "action": "CRASH_RECOVERY",
                                "resumed_at_step": self.step_idx,
                                "rehydration_ms": round((time.perf_counter() - t0) * 1000, 3),
                            },
                            step_idx=self.step_idx,
                        )
                elif self.state in (LoopState.PENDING, LoopState.PAUSED):
                    self._bump_version_in_tx()
            else:
                self.state = LoopState.PENDING
                self._state_version = 1
                self.journal.set_meta("loop_id", self.loop_id)
                self.journal.set_meta("task_name", self.task_name)
                self.journal.set_meta("state", self.state.value)
                self.journal.set_meta("current_step_idx", 0)
                self.journal.set_meta("completed_steps", 0)
                self.journal.set_meta("current_step_name", "")
                self.journal.set_meta("active_step_running", False)
                self.journal.set_meta("total_cost_usd", 0.0)
                self.journal.set_meta("duplicate_tool_calls_prevented", 0)
                self.journal.set_meta("crash_recoveries", 0)
                self.journal.set_meta("active_duration_s", 0.0)
                self.journal.set_meta("paused_duration_s", 0.0)
                self.journal.set_meta("created_at_ts", self.created_at_ts)
                self.journal.set_meta("hash_version", CURRENT_HASH_VERSION)
                self.journal.set_meta("state_version", self._state_version)
                self.journal.set_meta("owner_token", self._owner_token)

                self.journal.save_checkpoint(0, self.context, step_name="loop_init")
                self.journal.record_event(
                    EventType.LOOP_INIT,
                    {"loop_id": self.loop_id, "task_name": self.task_name, "initial_context": self.context},
                    step_idx=0,
                )

    @classmethod
    def load(
        cls,
        loop_id: str,
        storage_dir: Optional[str] = None,
        journal: Optional[JournalStore] = None,
        read_only: bool = False,
    ) -> "DurableLoop":
        """Loads an existing loop by loop_id (supports flat and 2-level hex-sharded journals and read_only mode)."""
        if not isinstance(loop_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", loop_id):
            raise ValueError(f"Invalid loop_id {loop_id!r}: must match ^[A-Za-z0-9_-]{{1,64}}$")
        if journal is not None:
            return cls(loop_id=loop_id, storage_dir=storage_dir, journal=journal, read_only=read_only)

        s_dir, _, _, _ = get_storage_config(storage_dir)
        flat_path = resolve_journal_path(s_dir, loop_id, sharded_subdirs=False, create_dirs=False)
        if os.path.exists(flat_path):
            return cls(loop_id=loop_id, storage_dir=s_dir, sharded_subdirs=False, read_only=read_only)

        sharded_path = resolve_journal_path(s_dir, loop_id, sharded_subdirs=True, create_dirs=False)
        if os.path.exists(sharded_path):
            return cls(loop_id=loop_id, storage_dir=s_dir, sharded_subdirs=True, read_only=read_only)

        raise FileNotFoundError(f"ZeroLoop journal not found for loop_id '{loop_id}' in '{s_dir}'")

    def _require_not_read_only(self):
        if self.read_only:
            raise RuntimeError(f"Loop [{self.loop_id}] is opened read-only; mutations are disallowed")

    def _assert_ownership_in_tx(self, *, allow_paused_handover: bool = False) -> None:
        """Verifies optimistic state_version and active owner_token inside a mutating transaction."""
        db_ver = self.journal.get_meta("state_version", None)
        db_owner = self.journal.get_meta("owner_token", None)
        if isinstance(self.journal, EventJournal) or db_ver is not None or db_owner is not None:
            if db_ver is not None and int(db_ver) != self._state_version:
                raise IllegalTransitionError(
                    f"State version conflict for loop [{self.loop_id}]: expected v{self._state_version}, found v{db_ver}"
                )
            if not allow_paused_handover and db_owner is not None and db_owner != self._owner_token:
                raise IllegalTransitionError(
                    f"Execution ownership lost for loop [{self.loop_id}]: active owner is {db_owner!r}"
                )

    def _bump_version_in_tx(self) -> None:
        self._state_version += 1
        self.journal.set_meta("state_version", self._state_version)
        self.journal.set_meta("owner_token", self._owner_token)

    def transition_to(self, new_state: LoopState, reason: str = ""):
        """Transitions state machine after checking _ALLOWED_TRANSITIONS and durable state version."""
        self._require_not_read_only()
        allowed = _ALLOWED_TRANSITIONS.get(self.state, frozenset())
        if new_state not in allowed:
            raise IllegalTransitionError(
                f"Illegal state transition for loop [{self.loop_id}]: {self.state.value} -> {new_state.value}"
            )
        old_state = self.state
        safe_reason = _sanitize_diagnostic(reason, max_chars=256)
        with self._atomic_ctx():
            self._assert_ownership_in_tx()
            db_state = self.journal.get_meta("state")
            if db_state != old_state.value:
                raise IllegalTransitionError(
                    f"Durable state mismatch for loop [{self.loop_id}]: expected {old_state.value}, found {db_state}"
                )
            self.state = new_state
            self.journal.set_meta("state", new_state.value)
            self._bump_version_in_tx()
            self.journal.set_meta("updated_at_ts", time.time())
            self.journal.record_event(
                EventType.STATE_TRANSITION,
                {"from_state": old_state.value, "to_state": new_state.value, "reason": safe_reason},
                step_idx=self.step_idx,
            )

    # -------------------------------------------------------------------------
    # Execution & Stepping (with Deterministic Replay Cursor)
    # -------------------------------------------------------------------------
    def start(self):
        """Starts the execution loop (PENDING -> RUNNING; already RUNNING is a no-op; other states raise)."""
        self._require_not_read_only()
        if self.state == LoopState.RUNNING:
            return
        if self.state != LoopState.PENDING:
            raise IllegalTransitionError(
                f"Cannot start loop [{self.loop_id}] from state {self.state.value}; PENDING required"
            )
        self.transition_to(LoopState.RUNNING, reason="loop_started")

    def _require_running(self):
        self._require_not_read_only()
        if self.state != LoopState.RUNNING:
            raise RuntimeError(f"Loop [{self.loop_id}] is {self.state.value}; resume() or active RUNNING state required")

    def step_start(self, step_name: str = "", inputs: Optional[Dict[str, Any]] = None) -> int:
        """
        Commits STEP_START before step logic executes, or deterministically replays/re-enters
        an existing journaled step when recovering from crash.
        """
        self._require_not_read_only()
        if self.state == LoopState.PENDING:
            self.start()
        self._require_running()

        # Check deterministic replay cursor first
        if self._replay_cursor is not None:
            cand_idx = self._replay_cursor + 1
            hist = self._rehydrated_steps.get(cand_idx)
            if hist is not None and (not step_name or hist["step_name"] == step_name):
                self._replay_cursor = cand_idx
                self.step_idx = cand_idx
                self._current_step_name = hist["step_name"]
                self._replaying_completed_step = bool(hist["completed"])
                self._active_step_running = not self._replaying_completed_step
                return self.step_idx
            self._replay_cursor = None
            self._replaying_completed_step = False

        # Re-enter an interrupted unfinished active step with matching name
        if self._active_step_running and step_name and step_name == self._current_step_name and self.step_idx > 0:
            self._replaying_completed_step = False
            return self.step_idx

        bounded_inputs = inputs or {}
        bounded_canonical_json(bounded_inputs)  # Validate bounds upfront

        with self._atomic_ctx():
            self._assert_ownership_in_tx()
            durable_idx = int(self.journal.get_meta("current_step_idx", self._persisted_step_idx))
            next_idx = max(self.step_idx, self._persisted_step_idx, durable_idx) + 1
            assigned_name = step_name or f"step_{next_idx}"
            self._replaying_completed_step = False
            self.step_idx = next_idx
            self._persisted_step_idx = next_idx
            self._current_step_name = assigned_name
            self._active_step_running = True
            self.journal.set_meta("current_step_idx", next_idx)
            self.journal.set_meta("current_step_name", assigned_name)
            self.journal.set_meta("active_step_running", True)
            self._bump_version_in_tx()
            self.journal.record_event(
                EventType.STEP_START,
                {"step_name": assigned_name, "inputs": bounded_inputs},
                step_idx=next_idx,
            )
        return self.step_idx

    def step_complete(self, outputs: Optional[Dict[str, Any]] = None, cost_usd: float = 0.0):
        """Commits STEP_COMPLETE and creates a deterministic checkpoint (skips duplicate emission during replay)."""
        self._require_running()
        if self._replaying_completed_step:
            if outputs:
                self.context.update(outputs)
            self._replaying_completed_step = False
            self._active_step_running = False
            return

        bounded_outputs = outputs or {}
        bounded_canonical_json(bounded_outputs)  # Validate before mutating in-memory context

        with self._atomic_ctx():
            self._assert_ownership_in_tx()
            if outputs:
                self.context.update(outputs)
            if cost_usd > 0.0:
                self.record_cost(cost_usd)

            durable_completed = int(self.journal.get_meta("completed_steps", self.completed_steps))
            self.completed_steps = durable_completed + 1
            self._active_step_running = False
            self.journal.set_meta("completed_steps", self.completed_steps)
            self.journal.set_meta("active_step_running", False)
            self._bump_version_in_tx()
            self.journal.save_checkpoint(self.step_idx, self.context, step_name=self._current_step_name)
            self.journal.record_event(
                EventType.STEP_COMPLETE,
                {"step_name": self._current_step_name, "outputs": bounded_outputs, "cost_usd": cost_usd},
                step_idx=self.step_idx,
            )

    # -------------------------------------------------------------------------
    # Thought & Tool Dispatch (Atomic Idempotency Claim + Reconciliation)
    # -------------------------------------------------------------------------
    def record_thought(self, thought: str):
        """Records an agent's System-2 thought/reasoning step."""
        self._require_not_read_only()
        if self._replaying_completed_step:
            return
        bounded_canonical_json({"thought": thought})
        with self._atomic_ctx():
            self._assert_ownership_in_tx()
            self.journal.record_event(
                EventType.THOUGHT,
                {"thought": thought},
                step_idx=self.step_idx,
            )

    def record_cost(self, cost_usd: float, model: str = "", route_info: Optional[Dict[str, Any]] = None):
        """Accumulates routed LLM inference cost in journal using durable RMW."""
        self._require_not_read_only()
        if self._replaying_completed_step:
            return
        info = route_info or {}
        bounded_canonical_json(info)
        with self._atomic_ctx():
            self._assert_ownership_in_tx()
            durable_cost = float(self.journal.get_meta("total_cost_usd", self.total_cost_usd))
            self.total_cost_usd = durable_cost + float(cost_usd)
            self.journal.set_meta("total_cost_usd", self.total_cost_usd)
            self._bump_version_in_tx()
            self.journal.record_event(
                EventType.COST_RECORDED,
                {"cost_usd": float(cost_usd), "total_cost_usd": self.total_cost_usd, "model": str(model), "route_info": info},
                step_idx=self.step_idx,
            )

    @staticmethod
    def _invoke_tool_handler(tool_fn: Callable[..., Any], inputs: Any, loop_idemp_token: str) -> Any:
        accepts_idemp_kw = False
        try:
            sig = inspect.signature(tool_fn)
            if "zeroloop_idempotency_key" in sig.parameters:
                accepts_idemp_kw = True
        except (ValueError, TypeError):
            accepts_idemp_kw = False

        if isinstance(inputs, dict):
            call_kw = dict(inputs)
            if accepts_idemp_kw:
                call_kw.setdefault("zeroloop_idempotency_key", loop_idemp_token)
            return tool_fn(**call_kw)
        if isinstance(inputs, (list, tuple)):
            return tool_fn(*inputs, zeroloop_idempotency_key=loop_idemp_token) if accepts_idemp_kw else tool_fn(*inputs)
        if inputs is not None:
            return tool_fn(inputs, zeroloop_idempotency_key=loop_idemp_token) if accepts_idemp_kw else tool_fn(inputs)
        return tool_fn(zeroloop_idempotency_key=loop_idemp_token) if accepts_idemp_kw else tool_fn()

    def execute_tool(
        self,
        tool_name: str,
        tool_fn: Callable[..., Any],
        inputs: Any,
        sanitize_inputs_fn: Optional[Callable[[Any], Any]] = None,
    ) -> Any:
        """
        Atomic Idempotency Gate for Tool Invocation.
        - Validates JSON-replayability & payload limits BEFORE dispatch.
        - Claims invocation atomically prior to running tool_fn so mid-flight crashes yield
          LoopReconciliationRequired instead of silent double side-effects.
        - Returns strictly identical JSON-normalized values on initial run and replay.
        """
        self._require_running()
        sanitized_inputs = sanitize_inputs_fn(inputs) if sanitize_inputs_fn else inputs
        bounded_canonical_json(sanitized_inputs, strict_replay=True)
        idempotency_key = compute_idempotency_key(self.step_idx, tool_name, sanitized_inputs)
        loop_idemp_token = f"{self.loop_id}:{idempotency_key}"

        claim_fn = getattr(self.journal, "claim_idempotent_invocation", None)
        if callable(claim_fn):
            call_id = f"call_{uuid.uuid4().hex[:8]}"
            with self._atomic_ctx():
                self._assert_ownership_in_tx()
                status, existing_output = claim_fn(idempotency_key, tool_name, self.step_idx, sanitized_inputs)
                if status == "COMMITTED":
                    durable_dups = int(self.journal.get_meta("duplicate_tool_calls_prevented", self.duplicate_tool_calls_prevented))
                    self.duplicate_tool_calls_prevented = durable_dups + 1
                    self.journal.set_meta("duplicate_tool_calls_prevented", self.duplicate_tool_calls_prevented)
                    self._bump_version_in_tx()
                    self.journal.record_event(
                        EventType.TOOL_CALL_RESULT,
                        {
                            "tool_name": tool_name,
                            "idempotency_key": idempotency_key,
                            "cached": True,
                            "output": existing_output,
                        },
                        step_idx=self.step_idx,
                    )
                    return existing_output
                if status != "NEW":
                    raise LoopReconciliationRequired(self.loop_id, tool_name, idempotency_key, status)

                self._bump_version_in_tx()
                self.journal.record_event(
                    EventType.TOOL_CALL_START,
                    {
                        "call_id": call_id,
                        "tool_name": tool_name,
                        "idempotency_key": idempotency_key,
                        "idempotency_token": loop_idemp_token,
                        "inputs": sanitized_inputs,
                    },
                    step_idx=self.step_idx,
                )

            try:
                raw_output = self._invoke_tool_handler(tool_fn, inputs, loop_idemp_token)
            except BaseException as exc:
                err_code = type(exc).__name__
                err_summary = _sanitize_diagnostic(exc, max_chars=256)
                with self._atomic_ctx():
                    self._assert_ownership_in_tx()
                    self.journal.mark_idempotent_status(
                        idempotency_key,
                        "INDETERMINATE",
                        {"error_type": err_code, "error": err_summary},
                    )
                    self._bump_version_in_tx()
                    self.journal.record_event(
                        EventType.TOOL_CALL_RESULT,
                        {
                            "call_id": call_id,
                            "tool_name": tool_name,
                            "idempotency_key": idempotency_key,
                            "status": "INDETERMINATE",
                            "error_type": err_code,
                            "error": err_summary,
                            "cached": False,
                        },
                        step_idx=self.step_idx,
                    )
                raise

            try:
                encoded_output = bounded_canonical_json(raw_output, strict_replay=True)
            except (TypeError, ZeroLoopPayloadLimitError) as enc_err:
                err_summary = _sanitize_diagnostic(enc_err, max_chars=256)
                with self._atomic_ctx():
                    self._assert_ownership_in_tx()
                    self.journal.mark_idempotent_status(
                        idempotency_key,
                        "INDETERMINATE",
                        {"error_code": "UNENCODABLE_OUTPUT", "error": err_summary},
                    )
                    self._bump_version_in_tx()
                    self.journal.record_event(
                        EventType.TOOL_CALL_RESULT,
                        {
                            "call_id": call_id,
                            "tool_name": tool_name,
                            "idempotency_key": idempotency_key,
                            "status": "INDETERMINATE",
                            "error_code": "UNENCODABLE_OUTPUT",
                            "error": err_summary,
                            "cached": False,
                        },
                        step_idx=self.step_idx,
                    )
                raise LoopReconciliationRequired(
                    self.loop_id,
                    tool_name,
                    idempotency_key,
                    "INDETERMINATE",
                    f"Completed tool '{tool_name}' returned unencodable/oversized output ({err_summary}); reconcile before retry.",
                ) from None

            normalized_output = json.loads(encoded_output)
            with self._atomic_ctx():
                self._assert_ownership_in_tx()
                self.journal.mark_idempotent_status(
                    idempotency_key, "COMMITTED", normalized_output, strict_replay=True
                )
                self._bump_version_in_tx()
                self.journal.record_event(
                    EventType.TOOL_CALL_RESULT,
                    {
                        "call_id": call_id,
                        "tool_name": tool_name,
                        "idempotency_key": idempotency_key,
                        "cached": False,
                        "output": normalized_output,
                    },
                    step_idx=self.step_idx,
                )
            return normalized_output

        # Fallback path for custom pluggable JournalStore (e.g. PostgresJournalStore)
        cached_output = self.journal.get_idempotent_result(idempotency_key, default=EventJournal._IDEMPOTENCY_MISS)
        if cached_output is not EventJournal._IDEMPOTENCY_MISS:
            with self._atomic_ctx():
                self.duplicate_tool_calls_prevented += 1
                self.journal.set_meta("duplicate_tool_calls_prevented", self.duplicate_tool_calls_prevented)
                self.journal.record_event(
                    EventType.TOOL_CALL_RESULT,
                    {"tool_name": tool_name, "idempotency_key": idempotency_key, "cached": True, "output": cached_output},
                    step_idx=self.step_idx,
                )
            return cached_output

        call_id = f"call_{uuid.uuid4().hex[:8]}"
        self.journal.record_event(
            EventType.TOOL_CALL_START,
            {"call_id": call_id, "tool_name": tool_name, "idempotency_key": idempotency_key, "inputs": sanitized_inputs},
            step_idx=self.step_idx,
        )
        try:
            raw_output = self._invoke_tool_handler(tool_fn, inputs, loop_idemp_token)
        except Exception as e:
            self.journal.record_event(
                EventType.TOOL_CALL_RESULT,
                {"call_id": call_id, "tool_name": tool_name, "idempotency_key": idempotency_key, "error": _sanitize_diagnostic(e), "cached": False},
                step_idx=self.step_idx,
            )
            raise
        encoded_output = bounded_canonical_json(raw_output, strict_replay=True)
        normalized_output = json.loads(encoded_output)
        with self._atomic_ctx():
            self.journal.store_idempotent_result(idempotency_key, tool_name, self.step_idx, sanitized_inputs, normalized_output)
            self.journal.record_event(
                EventType.TOOL_CALL_RESULT,
                {"call_id": call_id, "tool_name": tool_name, "idempotency_key": idempotency_key, "cached": False, "output": normalized_output},
                step_idx=self.step_idx,
            )
        return normalized_output

    def reconcile_tool_call(
        self,
        idempotency_key: str,
        *,
        resolved_output: Any = None,
        retry: bool = False,
    ) -> None:
        """Resolves a CLAIMED or INDETERMINATE tool call either by committing a reconciled output or clearing for retry."""
        self._require_running()
        if not isinstance(self.journal, EventJournal):
            raise RuntimeError("reconcile_tool_call requires an EventJournal store")
        with self._atomic_ctx():
            self._assert_ownership_in_tx()
            rec = self.journal.get_idempotent_record(idempotency_key)
            if not rec:
                raise KeyError(f"Unknown idempotency_key '{idempotency_key}' in loop [{self.loop_id}]")
            if rec[0] == "COMMITTED":
                return
            if retry:
                self.journal.clear_idempotent_claim(idempotency_key)
                self._bump_version_in_tx()
                self.journal.record_event(
                    EventType.TOOL_CALL_RESULT,
                    {"idempotency_key": idempotency_key, "reconciled": "RETRY_CLEARED"},
                    step_idx=self.step_idx,
                )
            else:
                encoded = bounded_canonical_json(resolved_output, strict_replay=True)
                normalized = json.loads(encoded)
                self.journal.mark_idempotent_status(idempotency_key, "COMMITTED", normalized, strict_replay=True)
                self._bump_version_in_tx()
                self.journal.record_event(
                    EventType.TOOL_CALL_RESULT,
                    {"idempotency_key": idempotency_key, "reconciled": "COMMITTED", "output": normalized, "cached": False},
                    step_idx=self.step_idx,
                )

    # -------------------------------------------------------------------------
    # Human-in-the-Loop Async Pause & Resume
    # -------------------------------------------------------------------------
    def pause(self, reason: str = "awaiting_human_approval", checkpoint: Optional[Dict[str, Any]] = None):
        """
        Pauses execution for human review inside one atomic transaction.
        Always persists context checkpoint, closes DB connections, and raises LoopPausedException.
        """
        self._require_running()
        if checkpoint is not None:
            if not isinstance(checkpoint, dict):
                raise TypeError("checkpoint must be a dict or None")
            bounded_canonical_json(checkpoint)
        safe_reason = _sanitize_diagnostic(reason, max_chars=256)
        now_ts = time.time()

        with self._atomic_ctx():
            self._assert_ownership_in_tx()
            if checkpoint:
                self.context.update(checkpoint)
            self.transition_to(LoopState.PAUSED, reason=safe_reason)
            self.journal.set_meta("pause_reason", safe_reason)
            self.journal.set_meta("paused_at_ts", now_ts)
            self.journal.save_checkpoint(self.step_idx, self.context, step_name=self._current_step_name)
            self.journal.record_event(
                EventType.PAUSE_REQUESTED,
                {"reason": safe_reason, "step_idx": self.step_idx, "checkpoint": checkpoint or {}},
                step_idx=self.step_idx,
            )
        self.journal.close()
        raise LoopPausedException(loop_id=self.loop_id, reason=safe_reason, checkpoint=checkpoint)

    def resume(self, approval_payload: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Resumes a PAUSED loop atomically after validating durable PAUSED state and approval payload.
        """
        self._require_not_read_only()
        if self.state != LoopState.PAUSED:
            raise IllegalTransitionError(f"Cannot resume loop [{self.loop_id}] in state {self.state.value}; must be PAUSED")
        if approval_payload is not None:
            if not isinstance(approval_payload, dict):
                raise TypeError("approval_payload must be a dict or None")
            bounded_canonical_json(approval_payload)

        now_ts = time.time()
        with self._atomic_ctx():
            self._assert_ownership_in_tx(allow_paused_handover=True)
            db_state = self.journal.get_meta("state")
            if db_state != LoopState.PAUSED.value:
                raise IllegalTransitionError(
                    f"Durable state mismatch for loop [{self.loop_id}]: expected PAUSED, found {db_state}"
                )
            paused_at_ts = float(self.journal.get_meta("paused_at_ts", now_ts))
            pause_duration = max(0.0, now_ts - paused_at_ts)
            durable_paused = float(self.journal.get_meta("paused_duration_s", self.paused_duration_s))
            self.paused_duration_s = durable_paused + pause_duration
            self.journal.set_meta("paused_duration_s", self.paused_duration_s)
            self.journal.set_meta("resumed_from_pause", True)
            self._bump_version_in_tx()

            if approval_payload:
                self.context.update(approval_payload)
            self.journal.save_checkpoint(self.step_idx, self.context, step_name="resume_approval")
            self.journal.record_event(
                EventType.RESUME_ACK,
                {
                    "step_idx": self.step_idx,
                    "approval_payload": approval_payload or {},
                    "paused_duration_s": round(pause_duration, 2),
                },
                step_idx=self.step_idx,
            )
            self.transition_to(LoopState.RUNNING, reason="resumed_with_approval")
        if self._rehydrated_steps:
            self._replay_cursor = 0
        return self.context

    # -------------------------------------------------------------------------
    # Lifecycle Completion & Failure
    # -------------------------------------------------------------------------
    def complete(self, final_output: Optional[Any] = None) -> LoopReceipt:
        """Marks RUNNING loop completed atomically, verifies full hash chain, and returns LoopReceipt."""
        self._require_running()
        bounded_canonical_json({"final_output": final_output})
        now_ts = time.time()
        total_wall_time = max(0.01, now_ts - self.created_at_ts)
        calc_active = max(0.01, total_wall_time - self.paused_duration_s)

        with self._atomic_ctx():
            self._assert_ownership_in_tx()
            self.active_duration_s = calc_active
            self.transition_to(LoopState.COMPLETED, reason="loop_completed")
            self.journal.set_meta("final_output", final_output)
            self.journal.set_meta("active_duration_s", self.active_duration_s)
            self.journal.record_event(
                EventType.LOOP_COMPLETE,
                {"final_output": final_output, "total_steps": self.completed_steps, "total_cost_usd": self.total_cost_usd},
                step_idx=self.step_idx,
            )

        is_valid, total_events, _ = self.journal.verify_chain()

        receipt = LoopReceipt(
            loop_id=self.loop_id,
            total_steps=self.completed_steps,
            duplicate_tool_calls_prevented=self.duplicate_tool_calls_prevented,
            crash_recoveries=self.crash_recoveries,
            active_duration_s=round(self.active_duration_s, 2),
            paused_duration_s=round(self.paused_duration_s, 2),
            total_cost_usd=round(self.total_cost_usd, 6),
            chain_verified=is_valid,
            total_events=total_events,
            state=self.state.value,
            final_output=final_output,
        )

        self.journal.close()

        last_sweep = _LAST_PRUNE_SWEEP.get(self.storage_dir, 0.0)
        if (time.time() - last_sweep) >= 30.0:
            _LAST_PRUNE_SWEEP[self.storage_dir] = time.time()
            try:
                prune_journals(
                    storage_dir=self.storage_dir,
                    max_storage_mb=self.max_storage_mb,
                    retention_days=self.retention_days,
                    min_disk_free_gb=self.min_disk_free_gb,
                )
            except Exception:
                pass

        return receipt

    def close(self):
        """Flushes and releases journal database connections cleanly."""
        if hasattr(self, "journal") and self.journal:
            self.journal.close()

    def fail(self, error: Union[str, Exception]):
        """Marks PENDING/RUNNING/PAUSED loop failed with bounded sanitized diagnostic summary."""
        self._require_not_read_only()
        err_type = type(error).__name__ if isinstance(error, BaseException) else "Error"
        err_msg = _sanitize_diagnostic(error, max_chars=256)
        with self._atomic_ctx():
            self._assert_ownership_in_tx()
            self.transition_to(LoopState.FAILED, reason=err_type)
            self.journal.set_meta("error_type", err_type)
            self.journal.set_meta("error_message", err_msg)
            self.journal.record_event(
                EventType.LOOP_FAIL,
                {"error_type": err_type, "error": err_msg, "step_idx": self.step_idx},
                step_idx=self.step_idx,
            )


# -----------------------------------------------------------------------------
# Decorator API
# -----------------------------------------------------------------------------
def durable_loop(
    task_name: str = "agent_loop",
    storage_dir: Optional[str] = None,
):
    """
    Decorator turning a standard function into a durable, crash-resilient loop.
    Explicitly rejects generator and async coroutine functions; preserves RUNNING state
    on LoopReconciliationRequired so operators can reconcile indeterminate tool calls.
    """
    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        if inspect.isgeneratorfunction(fn) or inspect.isasyncgenfunction(fn) or inspect.iscoroutinefunction(fn):
            raise TypeError(
                "@durable_loop supports synchronous functions only; pause execution explicitly with loop.pause()"
            )
        sig = inspect.signature(fn)
        accepts_loop = "loop" in sig.parameters or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
        )

        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            loop_id = kwargs.pop("_loop_id", None) or os.getenv("ZEROLOOP_LOOP_ID")
            loop = DurableLoop(loop_id=loop_id, task_name=task_name, storage_dir=storage_dir)
            if accepts_loop:
                kwargs["loop"] = loop
            try:
                res = fn(*args, **kwargs)
                if loop.state == LoopState.RUNNING:
                    loop.complete(final_output=res)
                return res
            except LoopPausedException:
                return None
            except LoopReconciliationRequired:
                raise
            except BaseException as exc:
                if loop.state in (LoopState.PENDING, LoopState.RUNNING, LoopState.PAUSED):
                    try:
                        loop.fail(exc)
                    except Exception:
                        pass
                raise
            finally:
                loop.close()

        return wrapper
    return decorator


# -----------------------------------------------------------------------------
# Ergonomic CLI Operations, Read-Only Inspection, & Stdio MCP Server
# -----------------------------------------------------------------------------
def list_loops(storage_dir: Optional[str] = None) -> List[Dict[str, Any]]:
    """Discovers and parses metadata read-only with schema-typed decoding."""
    s_dir, _, _, _ = get_storage_config(storage_dir)
    if not os.path.exists(s_dir):
        return []

    results = []
    for db_path in _iter_journal_db_paths(s_dir):
        fname = os.path.basename(db_path)
        temp_conn = None
        try:
            db_uri = pathlib.Path(db_path).resolve().as_uri() + "?mode=ro"
            temp_conn = sqlite3.connect(db_uri, uri=True, timeout=2.0)
            temp_conn.execute("PRAGMA query_only=ON;")
            raw_meta = dict(temp_conn.execute("SELECT key, value FROM meta;").fetchall())
            if not raw_meta:
                continue

            loop_id = str(_decode_meta_value("loop_id", raw_meta.get("loop_id"), default=fname[:-3]))
            state = str(_decode_meta_value("state", raw_meta.get("state"), default=LoopState.PENDING.value))
            task_name = str(_decode_meta_value("task_name", raw_meta.get("task_name"), default="unnamed"))
            steps = int(_decode_meta_value("current_step_idx", raw_meta.get("current_step_idx"), default=0) or 0)
            cost = float(_decode_meta_value("total_cost_usd", raw_meta.get("total_cost_usd"), default=0.0) or 0.0)
            active_s = float(_decode_meta_value("active_duration_s", raw_meta.get("active_duration_s"), default=0.0) or 0.0)
            created_ts = float(_decode_meta_value("created_at_ts", raw_meta.get("created_at_ts"), default=0.0) or 0.0)
            created_iso = (
                datetime.datetime.fromtimestamp(created_ts, datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                if created_ts
                else "N/A"
            )
            pause_reason = str(_decode_meta_value("pause_reason", raw_meta.get("pause_reason"), default=""))
            results.append({
                "loop_id": loop_id,
                "state": state,
                "task_name": task_name,
                "steps": steps,
                "cost_usd": cost,
                "active_s": active_s,
                "created_iso": created_iso,
                "pause_reason": pause_reason,
            })
        except Exception:
            pass
        finally:
            if temp_conn is not None:
                try:
                    temp_conn.close()
                except Exception:
                    pass

    return results


def print_list_table(loops: List[Dict[str, Any]]):
    """Renders a visually aligned ASCII table of all tracked loops."""
    if not loops:
        print("📂 No ZeroLoop sessions found in journal storage.")
        return

    print("⚡ ZeroLoop Durable Execution Registry:")
    print("=" * 105)
    print(f"{'LOOP ID':<18} | {'STATE':<11} | {'STEPS':<6} | {'COST ($)':<9} | {'ACTIVE':<8} | {'CREATED (UTC)':<19} | {'TASK / NOTE'}")
    print("-" * 105)

    for l in loops:
        state_badge = {
            "RUNNING": "🔵 RUNNING",
            "PAUSED": "⏸️  PAUSED",
            "COMPLETED": "✅ DONE",
            "FAILED": "❌ FAILED",
            "PENDING": "⚪ PENDING",
        }.get(l["state"], l["state"])

        note = l["task_name"]
        if l["state"] == "PAUSED" and l["pause_reason"]:
            note += f" (Paused: {l['pause_reason']})"

        act_str = f"{float(l['active_s']):.2f}s"
        cost_str = f"${float(l['cost_usd']):.4f}"
        print(f"{l['loop_id']:<18} | {state_badge:<11} | {l['steps']:<6} | {cost_str:<9} | {act_str:<8} | {l['created_iso']:<19} | {note}")
    print("=" * 105)


def inspect_loop(loop_id: str, storage_dir: Optional[str] = None):
    """Read-only inspection of a loop's execution tree and cryptographic journal (zero writes)."""
    loop = DurableLoop.load(loop_id, storage_dir=storage_dir, read_only=True)
    try:
        events = loop.journal.get_events()
        is_valid, total_events, status_msg = loop.journal.verify_chain()

        state_badge = {
            "RUNNING": "🔵 RUNNING",
            "PAUSED": "⏸️  PAUSED (Awaiting Human Approval)",
            "COMPLETED": "✅ COMPLETED",
            "FAILED": "❌ FAILED",
            "PENDING": "⚪ PENDING",
        }.get(loop.state.value, loop.state.value)

        print(f"\n🔍 ZeroLoop Inspection Graph: [{loop.loop_id}]")
        print("=" * 80)
        print(f"• Task Name:       {loop.task_name}")
        print(f"• State:           {state_badge}")
        print(f"• Total Steps:     {loop.step_idx} ({loop.completed_steps} completed)")
        print(f"• Duplicates Sunk: {loop.duplicate_tool_calls_prevented} duplicate calls prevented")
        print(f"• Crash Recoveries:{loop.crash_recoveries}")
        print(f"• Total Cost:      ${loop.total_cost_usd:.4f}")
        print(f"• Journal Chain:   {'✅ ' + status_msg if is_valid else '❌ ' + status_msg} ({total_events} events)")
        print("-" * 80)
        print("🌲 Execution Event Ledger (Chronological DAG):")

        for ev in events:
            ts = ev.timestamp_iso.split("T")[1][:8] if "T" in ev.timestamp_iso else ev.timestamp_iso[:8]
            if ev.event_type == EventType.STEP_START.value:
                p_summary = f"Step '{ev.payload.get('step_name')}'"
            elif ev.event_type == EventType.THOUGHT.value:
                thought = str(ev.payload.get("thought", ""))
                p_summary = f'"{thought[:60]}..."' if len(thought) > 60 else f'"{thought}"'
            elif ev.event_type == EventType.TOOL_CALL_START.value:
                ik = str(ev.payload.get("idempotency_key", ""))
                p_summary = f"Dispatching '{ev.payload.get('tool_name')}' [Idemp: {ik[:8]}...]"
            elif ev.event_type == EventType.TOOL_CALL_RESULT.value:
                cached_flag = " [CACHE REPLAY]" if ev.payload.get("cached") else ""
                if ev.payload.get("status") == "INDETERMINATE":
                    p_summary = f"Result '{ev.payload.get('tool_name')}' [INDETERMINATE: {ev.payload.get('error_type', '')}]"
                else:
                    out = str(ev.payload.get("output", ""))
                    out_trunc = out[:50] + "..." if len(out) > 50 else out
                    p_summary = f"Result '{ev.payload.get('tool_name')}'{cached_flag} -> {out_trunc}"
            elif ev.event_type == EventType.PAUSE_REQUESTED.value:
                p_summary = f"Paused: reason='{ev.payload.get('reason')}'"
            elif ev.event_type == EventType.RESUME_ACK.value:
                ap = ev.payload.get("approval_payload") or {}
                p_summary = f"Resumed (approval keys={len(ap) if isinstance(ap, dict) else 0})"
            elif ev.event_type == EventType.LOOP_COMPLETE.value:
                p_summary = f"Finished! completed_steps={ev.payload.get('total_steps')}"
            elif ev.event_type == EventType.COST_RECORDED.value:
                p_summary = f"+${float(ev.payload.get('cost_usd') or 0.0):.4f} via {ev.payload.get('model') or 'LLM'}"
            else:
                p_summary = json.dumps(ev.payload)[:65]

            print(f"  [{ts}] #{ev.event_id:<3} Step {ev.step_idx:<2} | {ev.event_type:<18} | {_sanitize_diagnostic(p_summary, 120)}")

        print("=" * 80 + "\n")
    finally:
        loop.close()


def print_claude_desktop_config(storage_dir: Optional[str] = None):
    """Emits valid pure-JSON MCP client configuration bound to the effective storage config."""
    s_dir, max_mb, ret_days, min_free_gb = get_storage_config(storage_dir)
    script_path = os.path.abspath(__file__)
    config = {
        "mcpServers": {
            "zeroloop": {
                "command": sys.executable,
                "args": [script_path, "--serve-mcp", "--storage-dir", s_dir],
                "env": {
                    ENV_STORAGE_DIR: s_dir,
                    ENV_MAX_STORAGE_MB: str(max_mb),
                    ENV_RETENTION_DAYS: str(ret_days),
                    ENV_MIN_DISK_FREE_GB: str(min_free_gb),
                },
            }
        }
    }
    print(json.dumps(config, indent=2))


def serve_mcp_stdio(storage_dir: Optional[str] = None):
    """Minimal JSON-RPC 2.0 stdio MCP server exposing ZeroLoop inspection & maintenance tools."""
    s_dir, _, _, _ = get_storage_config(storage_dir)
    tools_list = [
        {
            "name": "zeroloop_list",
            "description": "List ZeroLoop durable journals in configured storage directory.",
            "inputSchema": {"type": "object", "properties": {"storage_dir": {"type": "string"}}},
        },
        {
            "name": "zeroloop_inspect",
            "description": "Read-only summary and event count of a ZeroLoop journal.",
            "inputSchema": {
                "type": "object",
                "properties": {"loop_id": {"type": "string"}, "storage_dir": {"type": "string"}},
                "required": ["loop_id"],
            },
        },
        {
            "name": "zeroloop_verify",
            "description": "Read-only cryptographic SHA-256 chain verification of a ZeroLoop journal.",
            "inputSchema": {
                "type": "object",
                "properties": {"loop_id": {"type": "string"}, "storage_dir": {"type": "string"}},
                "required": ["loop_id"],
            },
        },
        {
            "name": "zeroloop_prune",
            "description": "Prune completed/failed journals respecting storage ceilings (never active/paused).",
            "inputSchema": {"type": "object", "properties": {"storage_dir": {"type": "string"}}},
        },
    ]

    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        req_id = None
        try:
            req = json.loads(line)
            if not isinstance(req, dict):
                continue
            req_id = req.get("id")
            method = req.get("method", "")
            params = req.get("params") if isinstance(req.get("params"), dict) else {}

            if method == "notifications/initialized":
                continue

            if method == "initialize":
                result = {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "zeroloop", "version": "0.1.0"},
                }
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                result = {"tools": tools_list}
            elif method == "tools/call":
                tname = params.get("name", "")
                targs = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
                eff_dir = targs.get("storage_dir") or s_dir
                if tname == "zeroloop_list":
                    payload = {"storage_dir": eff_dir, "loops": list_loops(storage_dir=eff_dir)}
                elif tname == "zeroloop_inspect":
                    lid = targs["loop_id"]
                    lp = DurableLoop.load(lid, storage_dir=eff_dir, read_only=True)
                    try:
                        valid, cnt, msg = lp.journal.verify_chain()
                        payload = {
                            "loop_id": lp.loop_id,
                            "state": lp.state.value,
                            "task_name": lp.task_name,
                            "step_idx": lp.step_idx,
                            "completed_steps": lp.completed_steps,
                            "crash_recoveries": lp.crash_recoveries,
                            "duplicate_tool_calls_prevented": lp.duplicate_tool_calls_prevented,
                            "chain_verified": valid,
                            "total_events": cnt,
                            "chain_status": msg,
                        }
                    finally:
                        lp.close()
                elif tname == "zeroloop_verify":
                    lid = targs["loop_id"]
                    lp = DurableLoop.load(lid, storage_dir=eff_dir, read_only=True)
                    try:
                        valid, cnt, msg = lp.journal.verify_chain()
                        payload = {"loop_id": lp.loop_id, "valid": valid, "count": cnt, "message": msg}
                    finally:
                        lp.close()
                elif tname == "zeroloop_prune":
                    payload = prune_journals(storage_dir=eff_dir)
                else:
                    resp = {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Unknown tool '{tname}'"}}
                    sys.stdout.write(json.dumps(resp) + "\n")
                    sys.stdout.flush()
                    continue
                result = {"content": [{"type": "text", "text": json.dumps(payload)}]}
            else:
                if req_id is None:
                    continue
                resp = {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}
                sys.stdout.write(json.dumps(resp) + "\n")
                sys.stdout.flush()
                continue

            if req_id is not None:
                resp = {"jsonrpc": "2.0", "id": req_id, "result": result}
                sys.stdout.write(json.dumps(resp) + "\n")
                sys.stdout.flush()
        except Exception as exc:
            if req_id is not None:
                resp = {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32603, "message": _sanitize_diagnostic(exc, 200)},
                }
                sys.stdout.write(json.dumps(resp) + "\n")
                sys.stdout.flush()


# -----------------------------------------------------------------------------
# Main CLI Entrypoint
# -----------------------------------------------------------------------------
def _print_missing_loop_error(loop_id: str, storage_dir: Optional[str]):
    s_dir, _, _, _ = get_storage_config(storage_dir)
    print(
        f"Error: ZeroLoop journal '{loop_id}' not found in '{s_dir}'. "
        f"Run: python3 zeroloop-py/zeroloop.py --list --storage-dir \"{s_dir}\"",
        file=sys.stderr,
    )


def main():
    if sys.platform == "win32" or getattr(sys.stdout, "encoding", None) != "utf-8":
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
            sys.stderr.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    parser = argparse.ArgumentParser(
        description="ZeroLoop: Ultra-lean, zero-dependency, event-sourced durable agent state machine."
    )
    parser.add_argument("--list", "-l", action="store_true", help="List all active, paused, and completed loops")
    parser.add_argument("--inspect", "-i", type=str, metavar="LOOP_ID", help="Read-only inspection of loop DAG and events")
    parser.add_argument("--resume", "-r", type=str, metavar="LOOP_ID", help="Resume a PAUSED loop with an approval payload")
    parser.add_argument("--approval", type=str, default=None, help="JSON object approval payload for resuming a PAUSED loop")
    parser.add_argument("--verify", "-v", type=str, metavar="LOOP_ID", help="Read-only cryptographic audit of event journal")
    parser.add_argument("--prune", action="store_true", help="Trigger FIFO storage pruning against configured MB ceilings")
    parser.add_argument("--print-config", action="store_true", help="Print MCP client configuration JSON")
    parser.add_argument("--serve-mcp", action="store_true", help="Start stdio JSON-RPC 2.0 MCP server")
    parser.add_argument("--storage-dir", type=str, default=None, help="Custom journal storage directory")

    args = parser.parse_args()

    if args.serve_mcp:
        serve_mcp_stdio(storage_dir=args.storage_dir)
        sys.exit(0)

    if args.list:
        loops = list_loops(storage_dir=args.storage_dir)
        print_list_table(loops)
        sys.exit(0)

    if args.inspect:
        try:
            inspect_loop(args.inspect, storage_dir=args.storage_dir)
            sys.exit(0)
        except FileNotFoundError:
            _print_missing_loop_error(args.inspect, args.storage_dir)
            sys.exit(1)
        except Exception as e:
            print(f"❌ Error inspecting journal: {_sanitize_diagnostic(e)}", file=sys.stderr)
            sys.exit(1)

    if args.verify:
        try:
            loop = DurableLoop.load(args.verify, storage_dir=args.storage_dir, read_only=True)
            try:
                valid, count, msg = loop.journal.verify_chain()
            finally:
                loop.close()
            if valid:
                print(f"✅ Cryptographic Integrity VERIFIED: {count}/{count} events strictly chained.")
                sys.exit(0)
            else:
                print(f"❌ Cryptographic Integrity COMPROMISED: {msg}")
                sys.exit(1)
        except FileNotFoundError:
            _print_missing_loop_error(args.verify, args.storage_dir)
            sys.exit(1)
        except Exception as e:
            print(f"❌ Error verifying journal: {_sanitize_diagnostic(e)}", file=sys.stderr)
            sys.exit(1)

    if args.resume:
        # Validate --approval payload BEFORE opening or mutating any DB
        if args.approval is not None:
            try:
                approval_payload = json.loads(args.approval)
            except json.JSONDecodeError as je:
                print(f"Error: Invalid JSON in --approval payload: {je}", file=sys.stderr)
                sys.exit(2)
            if not isinstance(approval_payload, dict):
                print("Error: --approval must decode to a JSON object (e.g. '{\"approved\": true}').", file=sys.stderr)
                sys.exit(2)
            try:
                bounded_canonical_json(approval_payload)
            except ZeroLoopPayloadLimitError as le:
                print(f"Error: --approval payload rejected: {le}", file=sys.stderr)
                sys.exit(2)
        else:
            approval_payload = {"approved": True}

        # Check read-only precondition FIRST so non-PAUSED loops never write recovery events
        try:
            ro_loop = DurableLoop.load(args.resume, storage_dir=args.storage_dir, read_only=True)
            try:
                ro_state = ro_loop.state
            finally:
                ro_loop.close()
            if ro_state != LoopState.PAUSED:
                print(
                    f"❌ Error: Cannot resume loop [{args.resume}] in state {ro_state.value}; must be PAUSED.",
                    file=sys.stderr,
                )
                sys.exit(1)

            loop = DurableLoop.load(args.resume, storage_dir=args.storage_dir)
            try:
                loop.resume(approval_payload=approval_payload)
                final_state = loop.state.value
            finally:
                loop.close()
            print(f"✅ Loop [{args.resume}] resumed (PAUSED -> {final_state}, approval_keys={len(approval_payload)}).")
            sys.exit(0)
        except FileNotFoundError:
            _print_missing_loop_error(args.resume, args.storage_dir)
            sys.exit(1)
        except Exception as e:
            print(f"❌ Error resuming loop: {_sanitize_diagnostic(e)}", file=sys.stderr)
            sys.exit(1)

    if args.prune:
        result = prune_journals(storage_dir=args.storage_dir)
        print(
            f"🧹 Storage Pruning Report: {result['pruned_count']} journals pruned, "
            f"{result['reclaimed_mb']} MB reclaimed. {result['remaining_journals']} journals remaining."
        )
        sys.exit(0)

    if args.print_config:
        print_claude_desktop_config(storage_dir=args.storage_dir)
        sys.exit(0)

    parser.print_help()


if __name__ == "__main__":
    main()
