# ZeroLoop Standalone Stress, SIGKILL Chaos & Security Report

> Generated automatically by `benchmarks/stress_and_security.py` at `2026-12-27T16:14:21.575805+00:00`

## Host & Provenance
- **Git Commit:** `workspace` | **Platform:** `Linux-6.6.159+-x86_64-with-glibc2.39` (`x86_64`, `2` CPUs)
- **Python:** `3.13.18` | **Peak RSS:** `28.34 MB` | **Elapsed:** `5.486 s`

## 1. SIGKILL Chaos & Multi-Process Durability
- **Real OS `SIGKILL` Chaos (`12` worker kills):** recovered=`12/12`, SHA-256 chains verified=`12/12`, external ledger duplicates=`0`, idempotency hits=`36` in `2.35 s`
- **Multi-Process Shared WAL Contention:** `2000/2000` events across `8` processes (`chain_ok=True`, `0.923 s`)
- **2-Level Hex Subdir Sharding:** `100/100` loops indexed in `1.98 s`

## 2. Security Vulnerability & Exploit Matrix
- **Summary:** `10` checks | `10` blocked | `0` failures

| ID | Category | Attack Vector | Result | Latency | Details |
| :--- | :--- | :--- | :---: | :---: | :--- |
| `ZL-SEC-01` | TamperDetection | `Modify stored payload_json` | **BLOCKED_BY_DEFAULT** | 29.035 ms | verify_chain -> ok=False, msg=Tampered event payload at event 2 |
| `ZL-SEC-02` | TamperDetection | `Delete middle event row` | **BLOCKED_BY_DEFAULT** | 25.746 ms | verify_chain -> ok=False, msg=Broken link at event 3: expected prev_hash c98c263be1b15bf3ac06f4 |
| `ZL-SEC-03` | TamperDetection | `Modify prev_event_hash link` | **BLOCKED_BY_DEFAULT** | 46.981 ms | verify_chain -> ok=False, msg=Broken link at event 3: expected prev_hash 8f771d8431e40b5c5934ed |
| `ZL-SEC-04` | TamperDetection | `Modify event_hash directly` | **BLOCKED_BY_DEFAULT** | 31.246 ms | verify_chain -> ok=False, msg=Tampered event payload at event 1 |
| `ZL-SEC-05` | PathTraversal | `DurableLoop(loop_id='../../evil')` | **BLOCKED_BY_DEFAULT** | 0.045 ms | Invalid loop_id '../../evil': must match ^[A-Za-z0-9_-]{1,64}$ |
| `ZL-SEC-06` | PathTraversal | `resolve_journal_path('../../evil')` | **BLOCKED_BY_DEFAULT** | 0.008 ms | Invalid loop_id '../../evil': must match ^[A-Za-z0-9_-]{1,64}$ |
| `ZL-SEC-07` | SQLInjection | `SQL injection string in step_name/payload` | **BLOCKED_BY_DEFAULT** | 16.552 ms | chain_verified=True, events=6 |
| `ZL-SEC-08` | PayloadBombDoS | `45-level nested dict` | **BLOCKED_BY_DEFAULT** | 0.089 ms | ZeroLoopPayloadLimitError: ZeroLoop payload exceeds max nesting depth (32) |
| `ZL-SEC-09` | JSONIntegrity | `Non-finite NaN rejected` | **BLOCKED_BY_DEFAULT** | 0.009 ms | ZeroLoopPayloadLimitError: Non-finite float (NaN/Inf) is not allowed in ZeroLoop payloads |
| `ZL-SEC-10` | PayloadBombDoS | `Oversized payload > MAX_PAYLOAD_BYTES rejected` | **BLOCKED_BY_DEFAULT** | 8.824 ms | ZeroLoop payload exceeds max size (1048576 bytes) |
