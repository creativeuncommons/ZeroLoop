# ZeroLoop Usage Manual & Developer Guide

> **v2.0 Gate G4 Addition (`audit_outbox_v2.py`):** Same-DB transactional security audit outbox (`AuditOutboxV2`) with separated immutable hash-chained metadata (`audit_chain_events`) and salted erasable payloads (`audit_erasable_payloads` + reserved idempotent `ERASURE_TOMBSTONE`), `BYOKGuard` enforced symmetrically on writes and reads, single-statement MVCC `verify_chain()`, exact-schema domain-tagged checkpoint anchors, atomic lease claims (`FOR UPDATE SKIP LOCKED` on PG), `requeue_outbox()` audited recovery, and `outbox_state_counts()`.

## 1. Architecture Overview & Guarantees

ZeroLoop provides SQLite WAL event-sourcing for autonomous agents with **zero third-party Python dependencies**:
* **Unbounded Tamper-Evident Ledger**: Append-only event journal chained with v2 SHA-256 digests (`verify_chain()` audits every row unbounded).
* **Deterministic Step Replay & Crash Recovery**: Interrupted `RUNNING` loops rehydrate context from checkpoints (with `LOOP_INIT` fallback) and replay completed step sequences safely via `DurableLoop.load(loop_id)`.
* **Atomic Idempotency Claiming**: Claims each tool invocation before execution (`CLAIMED` -> `COMMITTED` / `INDETERMINATE`), passes `zeroloop_idempotency_key` to compatible handlers, and raises `LoopReconciliationRequired` if an interrupted effect needs explicit reconciliation.
* **Pure Stdlib**: Uses `sqlite3`, `json`, `hashlib`, `uuid`, `time`, `fcntl` (POSIX), `dataclasses`, `enum`.

## 2. Quickstart & Environment Variables

Run directly from repository root (with `PYTHONPATH=zeroloop-py` for scripts importing `zeroloop`). By default ZeroLoop stores journals in a writable workspace-local directory:

```bash
export ZEROLOOP_STORAGE_DIR=".zeroloop/journals"
export ZEROLOOP_MAX_STORAGE_MB="250.0"
export ZEROLOOP_RETENTION_DAYS="7"
export ZEROLOOP_MIN_DISK_FREE_GB="5.0"
```

> **Production Deployment Note:** For system services, point `ZEROLOOP_STORAGE_DIR` to a dedicated directory owned and writable by the service account (e.g. `/var/log/zeroloop/journals` with `chmod 700`).

---

## 3. Core Python Patterns

### Pattern A: Standard Agent Loop
```python
from zeroloop import DurableLoop

loop = DurableLoop(loop_id="agent_session_101", task_name="research_market")
loop.start()

# Step 1
loop.step_start("gather_sources", inputs={"topic": "quantum_computing"})
loop.record_thought("Searching arXiv and recent preprints...")
loop.step_complete(outputs={"articles": 15})

# Step 2
loop.step_start("summarize_findings")
summary = loop.execute_tool(
    tool_name="summarizer",
    tool_fn=lambda count: f"Synthesized {count} papers into key takeaways.",
    inputs={"count": 15},
)
loop.step_complete(outputs={"summary": summary})

receipt = loop.complete(final_output="Research completed successfully.")
print(receipt.render())
```

### Pattern B: Decorator Syntax (`@durable_loop`)
`@durable_loop` supports deterministic crash-and-rerun execution across standard functions (generator functions are rejected at decoration time with `TypeError`; `loop` is injected only when declared in the signature):

```python
from zeroloop import durable_loop, DurableLoop

@durable_loop(task_name="autonomous_coder")
def run_coding_agent(repo_url: str, issue_id: str, loop: DurableLoop = None):
    loop.step_start("clone_repo", {"url": repo_url})
    loop.step_complete({"cloned": True})

    loop.step_start("fix_bug", {"issue": issue_id})
    loop.step_complete({"fixed": True})

    return "PR opened: #42"

result = run_coding_agent("https://github.com/example/repo", "issue_10")
```

### Pattern C: Human-in-the-Loop Pause & Separate-Process Resume

Process 1 pauses and exits cleanly:
```python
from zeroloop import DurableLoop, LoopPausedException

def run_wire_worker(storage_dir: str = ".zeroloop/journals"):
    loop = DurableLoop(loop_id="wire_transfer_55", storage_dir=storage_dir)
    loop.start()

    loop.step_start("verify_balance")
    loop.step_complete({"balance": 50000})

    loop.step_start("request_wire_authorization")
    try:
        loop.pause(
            reason="manager_approval_required",
            checkpoint={"target_amount": 25000, "currency": "USD"},
        )
    except LoopPausedException:
        print("Paused cleanly. Worker released.")
        return

run_wire_worker()
```

Later, in Process 2 against the same `storage_dir`, resume with approval metadata and pass `zeroloop_idempotency_key` to an idempotent transfer destination (reconciling via `reconcile_tool_call` if an outage leaves status `INDETERMINATE`):
```python
from zeroloop import DurableLoop

def wire_api(amt: float, approver: str, zeroloop_idempotency_key: str) -> dict:
    # Downstream destination deduplicates on zeroloop_idempotency_key
    return {"status": "SUCCESS", "tx": "0xABC", "idempotency_key": zeroloop_idempotency_key[:12]}

resumed_loop = DurableLoop.load("wire_transfer_55", storage_dir=".zeroloop/journals")
resumed_loop.resume(approval_payload={"approved": True, "reviewer": "alice_ops", "ticket": "APR-55"})

resumed_loop.step_start("execute_transfer")
transfer_res = resumed_loop.execute_tool(
    "wire_api",
    wire_api,
    {"amt": 25000, "approver": "alice_ops"},
)
resumed_loop.step_complete({"transfer": transfer_res})
receipt = resumed_loop.complete("Transfer finalized")
print(receipt.render())
```

---

## 4. CLI Command Reference (Run from Repository Root)

Note: Pass consistent `--storage-dir <DIR>` (default `.zeroloop/journals`) across commands.

```bash
# 1. List all loops (read-only)
python3 zeroloop-py/zeroloop.py --list --storage-dir .zeroloop/journals

# 2. Inspect a loop's DAG & events (read-only: zero writes, crash_recoveries preserved)
python3 zeroloop-py/zeroloop.py --inspect agent_session_101 --storage-dir .zeroloop/journals

# 3. Verify cryptographic integrity across ALL events (read-only: exits 1 on tamper)
python3 zeroloop-py/zeroloop.py --verify agent_session_101 --storage-dir .zeroloop/journals

# 4. Resume a PAUSED loop (validates PAUSED state & JSON object --approval; never logs secret values)
python3 zeroloop-py/zeroloop.py --resume wire_transfer_55 --storage-dir .zeroloop/journals --approval '{"approved": true, "ticket": "CHG-88"}'

# 5. Prune COMPLETED/FAILED loops (always returns 5-field report and exits 0 even on fresh/absent dir)
python3 zeroloop-py/zeroloop.py --prune --storage-dir .zeroloop/journals

# 6. Emit pure JSON MCP client config (points to zeroloop.py --serve-mcp with resolved storage config)
python3 zeroloop-py/zeroloop.py --print-config --storage-dir .zeroloop/journals > mcp_zeroloop.json

# 7. Launch JSON-RPC 2.0 stdio MCP server
python3 zeroloop-py/zeroloop.py --serve-mcp --storage-dir .zeroloop/journals
```

---

## 5. Explicit Integration Bridges

ZeroLoop itself stores raw inputs/outputs unless explicitly transformed via a bridge or sanitizer:

### ZeroMCP Bridge
```python
from bridges.zeromcp_bridge import ZeroMCPSupervisor

supervisor = ZeroMCPSupervisor(loop)
output = supervisor.dispatch(
    tool_name="database_migrate",
    tool_fn=my_db_migration_fn,
    params={"version": "v2.1.0"},
)
```

### HyperGate Bridge
```python
from bridges.hypergate_bridge import ZeroLoopHyperGateInterceptor

interceptor = ZeroLoopHyperGateInterceptor(loop, router=my_hypergate_router)
response = interceptor.route_and_execute_llm(
    prompt="Explain quantum entanglement",
    max_cost_limit_usd=0.05,
)
```

### ZeroLeak Bridge (Privacy Scrubbing at Journal Boundary)
```python
from bridges.zeroleak_bridge import ZeroLoopSanitizer

sanitizer = ZeroLoopSanitizer()
safe_context = sanitizer.sanitize_dict(raw_context)
```

### AgentTrace Bridge
```python
from bridges.agenttrace_bridge import ZeroLoopTracePublisher

publisher = ZeroLoopTracePublisher()
span = publisher.start_loop_span(loop)
publisher.finish_loop_span(span, receipt)
```
