# ZeroLoop Technical Specification: Formal Architecture & Invariants

**Version:** 0.1.0  
**Status:** Enforced by Unit, Conformance, and Hardening Test Suites  
**Authors:** ZeroLoop Core Engineering Team  

---

## 1. Abstract

ZeroLoop is an event-sourced, deterministic durable execution state machine built on pure Python stdlib SQLite WAL storage (with a companion Rust crate in `zeroloop-rs/`). It provides atomic state transitions, tamper-evident SHA-256 hash chaining, atomic tool-execution claiming (`CLAIMED` -> `COMMITTED` / `INDETERMINATE`), deterministic step replay cursors, and side-effect-free read-only journal inspection.

---

## 2. Mathematical Formalization, State Machine, & Method Guards

### 2.1 State Space $\mathcal{S}$
$$\mathcal{S} = \{ \text{PENDING}, \text{RUNNING}, \text{PAUSED}, \text{COMPLETED}, \text{FAILED} \}$$

### 2.2 Enforced State Transition Function $\delta(s, s')$
`DurableLoop.transition_to(new_state, reason)` strictly enforces `_ALLOWED_TRANSITIONS` inside an atomic write transaction and raises `IllegalTransitionError(RuntimeError)` for any unlisted pair:

$$\text{PENDING} \to \{ \text{RUNNING}, \text{FAILED} \}$$
$$\text{RUNNING} \to \{ \text{PAUSED}, \text{COMPLETED}, \text{FAILED} \}$$
$$\text{PAUSED} \to \{ \text{RUNNING}, \text{FAILED} \}$$
$$\text{COMPLETED} \to \emptyset \qquad \text{FAILED} \to \emptyset$$

### 2.3 Public Method Guards & Behavior
| Method | Precondition | Failure / No-op Behavior |
|---|---|---|
| `DurableLoop.load(..., read_only=True)` | Journal exists with `meta` and `events` tables | Opens `?mode=ro` (`query_only=ON`), skips `CRASH_RECOVERY`, refuses all writes (`RuntimeError`). |
| `start()` | `PENDING` (or `RUNNING` no-op) | Transitions `PENDING -> RUNNING`. No-op if `RUNNING`. Raises `IllegalTransitionError` otherwise. |
| `step_start(step_name, inputs)` | `PENDING` (auto-starts) or `RUNNING` | Validates input bounds (`MAX_PAYLOAD_BYTES = 1 MiB`, depth `<= 32`, items `<= 10,000`). Reuses journaled `step_idx` when matching replay cursor or interrupted unfinished step. |
| `step_complete(outputs, cost_usd)` | `RUNNING` | Skips duplicate emit when replaying a previously completed step; otherwise increments `completed_steps`, saves checkpoint (rolling last `50`), and logs `STEP_COMPLETE`. |
| `execute_tool(...)` | `RUNNING`, strict JSON-replayable inputs | Raises `TypeError` / `ZeroLoopPayloadLimitError` before dispatch. Claims row atomically (`CLAIMED`). Replays ONLY `COMMITTED` rows; raises `LoopReconciliationRequired` on `CLAIMED` or `INDETERMINATE`. |
| `pause(reason, checkpoint)` | `RUNNING` | Atomically saves `checkpoint` (or current `context`), transitions `RUNNING -> PAUSED`, closes DB, raises `LoopPausedException`. |
| `resume(approval_payload)` | `PAUSED` (verified inside write tx), `dict` or `None` | Verifies durable `PAUSED` state in tx, raises `IllegalTransitionError` / `TypeError` otherwise; transitions `PAUSED -> RUNNING`. |
| `complete(final_output)` | `RUNNING` | Transitions `RUNNING -> COMPLETED`, runs unbounded `verify_chain()`, closes DB, runs throttled locked `prune_journals()`. |
| `fail(error)` | `PENDING`, `RUNNING`, or `PAUSED` | Transitions to `FAILED` storing bounded sanitized `error_type` & `error_summary`. Raises `IllegalTransitionError` from `COMPLETED`/`FAILED`. |

---

## 3. Cryptographic Event Chaining (Tamper-Evident Ledger)

### 3.1 Genesis Constant & Hash Versions
$$H_0 = 0^{64} = \text{"0000000000000000000000000000000000000000000000000000000000000000"}$$

Fresh `DurableLoop` journals set `meta["hash_version"] = 2`. Legacy journals without `hash_version` verify under `v1`.

### 3.2 Exact Hash Preimages & Reproducible Vectors

1. **Event Chain Hash (`v2`, default on new journals):**
   Colon-delimited UTF-8 preimage encoded with decimal integers and canonical JSON (`json.dumps(..., sort_keys=True, separators=(",", ":"), allow_nan=False)`):
   ```text
   v2:{prev_event_hash}:{event_id}:{event_uuid}:{event_type}:{step_idx}:{payload_json}:{timestamp_ns}:{timestamp_iso}
   ```
   Reproducible test vector (`sha256` lowercase hex):
   - Preimage:
     `v2:0000000000000000000000000000000000000000000000000000000000000000:1:ev_00000000000000000000000000000001:LOOP_INIT:0:{"loop_id":"demo_1","task_name":"audit"}:1795700000000000000:2026-11-26T13:33:20+00:00`
   - Digest:
     `28794170386e516deecbea803b0ec302ce855d0c5078269e9cfb91deac6dbf0c`

2. **Legacy Event Chain Hash (`v1`):**
   ```text
   {prev_event_hash}:{event_id}:{event_type}:{step_idx}:{payload_json}:{timestamp_ns}
   ```
   Reproducible test vector:
   - Preimage:
     `0000000000000000000000000000000000000000000000000000000000000000:1:LOOP_INIT:0:{"loop_id":"demo_1","task_name":"audit"}:1795700000000000000`
   - Digest:
     `1633a2762274132675739f381049ab748789d05fc814f80ebac6ba065d00c885`

3. **`EventJournal.verify_chain()` Signature & Guarantees:**
   - Returns `(valid: bool, count_or_event_id: int, message: str)`.
   - On an empty journal: `(True, 0, "EMPTY_JOURNAL")`.
   - On intact journal: `(True, N, "VERIFIED")` after streaming **all $N$ rows unbounded** in ascending `event_id` order, checking `prev_event_hash == expected_prev`, recomputing the v1/v2 SHA-256 digest over `(event_id, event_uuid, event_type, step_idx, payload_json, timestamp_ns, timestamp_iso)`, and in v2 verifying `timestamp_iso == _format_ns_iso(timestamp_ns)`.
   - On failure: `(False, offending_event_id, reason)`.

---

## 4. Atomic Idempotency Gate & Payload Bounds

### 4.1 Token Derivation & Reproducible Vector
Preimage: `{step_idx}:{tool_name}:{bounded_canonical_json(sanitized_inputs, strict_replay=True)}`
- Example Preimage: `1:stripe_charge:{"amount":450.0,"customer":"cust_456"}`
- SHA-256 Key: `f14a4317f1640fc8b7b807fd560b3cb2bd229939f4fed549e4e23e5078a3fa34`

When invoking `tool_fn`, if `zeroloop_idempotency_key` appears in `inspect.signature(tool_fn).parameters`, ZeroLoop passes `f"{loop_id}:{idempotency_key}"` so downstream APIs can enforce server-side deduplication.

### 4.2 Claim / Commit / Reconciliation Protocol
1. **Committed Cache Replay Only**: Cache hits occur strictly for `status == 'COMMITTED'`, returning the exact JSON-normalized value (`json.loads(canonical_json(output))`) returned by the initial call.
2. **At-Most-Once Pre-Claim**: `claim_idempotent_invocation()` inserts `status = 'CLAIMED'` atomically *before* invoking `tool_fn`. If the process crashes before commit or `tool_fn` raises an exception (recorded as `INDETERMINATE`) or returns unencodable data, subsequent runs raise `LoopReconciliationRequired` until `loop.reconcile_tool_call(key, resolved_output=... | retry=True)` resolves it.
3. **Bounds**: Payloads exceeding `MAX_PAYLOAD_BYTES = 1_048_576`, `MAX_JSON_DEPTH = 32`, `MAX_COLLECTION_ITEMS = 10_000`, or non-finite floats raise `ZeroLoopPayloadLimitError` before dispatch/hashing. `get_events()` enforces `MAX_READ_BYTES = 32 MiB`.

---

## 5. SQLite WAL Concurrency, Typed Metadata, & Locked Pruning

```sql
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;
PRAGMA foreign_keys=ON;
```

* **Transaction Rollback Guarantee**: `EventJournal.atomic()` catches `BaseException` and rolls back uncommitted transactions (discarding wedged connections). `DurableLoop._atomic_ctx()` also snapshots and restores all in-memory fields and `context` upon rollback. `close()` rolls back uncommitted work rather than committing incomplete transactions.
* **Schema-Typed Metadata**: Identifiers and strings (`loop_id`, `task_name`, `state`, etc.) are JSON-encoded on write and schema-decoded as strings on read, preventing values like `"null"` or `"1234"` from changing type.
* **Cross-Process Locked Pruning**: `prune_journals()` acquires non-blocking per-journal `flock` locks, verifies unchanged `(st_ino, st_dev)` and terminal state (`COMPLETED` or `FAILED`), removes `.db`/`.db-wal`/`.db-shm`, and always returns the 5-key dictionary `{"pruned_count", "reclaimed_bytes", "reclaimed_mb", "total_journals", "remaining_journals"}`.
