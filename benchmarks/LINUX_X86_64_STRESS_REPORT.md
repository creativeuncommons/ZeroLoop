# ZeroLoop Standalone Stress, SIGKILL Chaos & Security Report

> Generated automatically by `benchmarks/stress_and_security.py` at `2026-12-04T00:22:23.646394+00:00`

## Host & Provenance
- **Git Commit:** `workspace` | **Platform:** `Linux-6.6.159+-x86_64-with-glibc2.39` (`x86_64`, `12` CPUs)
- **Python:** `3.13.16` | **Peak RSS:** `32.05 MB` | **Elapsed:** `4.749 s`

## 1. SIGKILL Chaos & Multi-Process Durability
- **Real OS `SIGKILL` Chaos (`12` worker kills):** recovered=`12/12`, SHA-256 chains verified=`12/12`, external ledger duplicates=`0`, idempotency hits=`36` in `2.255 s`
- **Multi-Process Shared WAL Contention:** `2000/2000` events across `8` processes (`chain_ok=True`, `0.394 s`)
- **2-Level Hex Subdir Sharding:** `100/100` loops indexed in `1.909 s`

## 2. Security Vulnerability & Exploit Matrix
- **Summary:** `10` checks | `10` blocked | `0` failures

| ID | Category | Attack Vector | Result | Latency | Details |
| :--- | :--- | :--- | :---: | :---: | :--- |
| `ZL-SEC-01` | TamperDetection | `Modify stored payload_json` | **BLOCKED_BY_DEFAULT** | 30.018 ms | verify_chain -> ok=False, msg=Tampered event payload at event 2 |
| `ZL-SEC-02` | TamperDetection | `Delete middle event row` | **BLOCKED_BY_DEFAULT** | 26.547 ms | verify_chain -> ok=False, msg=Broken link at event 3: expected prev_hash 4b9fa1a0682974cb11aa33 |
| `ZL-SEC-03` | TamperDetection | `Modify prev_event_hash link` | **BLOCKED_BY_DEFAULT** | 28.109 ms | verify_chain -> ok=False, msg=Broken link at event 3: expected prev_hash 62010bd003d87a6b2aa158 |
| `ZL-SEC-04` | TamperDetection | `Modify event_hash directly` | **BLOCKED_BY_DEFAULT** | 26.811 ms | verify_chain -> ok=False, msg=Tampered event payload at event 1 |
| `ZL-SEC-05` | PathTraversal | `DurableLoop(loop_id='../../evil')` | **BLOCKED_BY_DEFAULT** | 0.046 ms | Invalid loop_id '../../evil': must match ^[A-Za-z0-9_-]{1,64}$ |
| `ZL-SEC-06` | PathTraversal | `resolve_journal_path('../../evil')` | **BLOCKED_BY_DEFAULT** | 0.006 ms | Invalid loop_id '../../evil': must match ^[A-Za-z0-9_-]{1,64}$ |
| `ZL-SEC-07` | SQLInjection | `SQL injection string in step_name/payload` | **BLOCKED_BY_DEFAULT** | 18.665 ms | chain_verified=True, events=6 |
| `ZL-SEC-08` | PayloadBombDoS | `45-level nested dict` | **BLOCKED_BY_DEFAULT** | 0.057 ms | ZeroLoopPayloadLimitError: ZeroLoop payload exceeds max nesting depth (32) |
| `ZL-SEC-09` | JSONIntegrity | `Non-finite NaN rejected` | **BLOCKED_BY_DEFAULT** | 0.007 ms | ZeroLoopPayloadLimitError: Non-finite float (NaN/Inf) is not allowed in ZeroLoop payloads |
| `ZL-SEC-10` | PayloadBombDoS | `Oversized payload > MAX_PAYLOAD_BYTES rejected` | **BLOCKED_BY_DEFAULT** | 4.932 ms | ZeroLoop payload exceeds max size (1048576 bytes) |
