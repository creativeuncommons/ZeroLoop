# ZeroLoop Standalone Stress, SIGKILL Chaos & Security Report

> Generated automatically by `benchmarks/stress_and_security.py` at `2026-12-03T18:32:33.875958+00:00`

## Host & Provenance
- **Git Commit:** `3a83f25` | **Platform:** `macOS-27.0.1-arm64-arm-64bit` (`arm64`, `12` CPUs)
- **Python:** `3.12.2` | **Peak RSS:** `34.41 MB` | **Elapsed:** `2.152 s`

## 1. SIGKILL Chaos & Multi-Process Durability
- **Real OS `SIGKILL` Chaos (`12` worker kills):** recovered=`12/12`, SHA-256 chains verified=`12/12`, external ledger duplicates=`0`, idempotency hits=`36` in `1.423 s`
- **Multi-Process Shared WAL Contention:** `2000/2000` events across `8` processes (`chain_ok=True`, `0.306 s`)
- **2-Level Hex Subdir Sharding:** `100/100` loops indexed in `0.323 s`

## 2. Security Vulnerability & Exploit Matrix
- **Summary:** `10` checks | `10` blocked | `0` failures

| ID | Category | Attack Vector | Result | Latency | Details |
| :--- | :--- | :--- | :---: | :---: | :--- |
| `ZL-SEC-01` | TamperDetection | `Modify stored payload_json` | **BLOCKED_BY_DEFAULT** | 5.455 ms | verify_chain -> ok=False, msg=Tampered event payload at event 2 |
| `ZL-SEC-02` | TamperDetection | `Delete middle event row` | **BLOCKED_BY_DEFAULT** | 5.262 ms | verify_chain -> ok=False, msg=Broken link at event 3: expected prev_hash b7af5d7f066c7a61fde39e |
| `ZL-SEC-03` | TamperDetection | `Modify prev_event_hash link` | **BLOCKED_BY_DEFAULT** | 4.343 ms | verify_chain -> ok=False, msg=Broken link at event 3: expected prev_hash fb35bca303101e932d0778 |
| `ZL-SEC-04` | TamperDetection | `Modify event_hash directly` | **BLOCKED_BY_DEFAULT** | 4.661 ms | verify_chain -> ok=False, msg=Tampered event payload at event 1 |
| `ZL-SEC-05` | PathTraversal | `DurableLoop(loop_id='../../evil')` | **BLOCKED_BY_DEFAULT** | 0.018 ms | Invalid loop_id '../../evil': must match ^[A-Za-z0-9_-]{1,64}$ |
| `ZL-SEC-06` | PathTraversal | `resolve_journal_path('../../evil')` | **BLOCKED_BY_DEFAULT** | 0.003 ms | Invalid loop_id '../../evil': must match ^[A-Za-z0-9_-]{1,64}$ |
| `ZL-SEC-07` | SQLInjection | `SQL injection string in step_name/payload` | **BLOCKED_BY_DEFAULT** | 3.55 ms | chain_verified=True, events=6 |
| `ZL-SEC-08` | PayloadBombDoS | `45-level nested dict` | **BLOCKED_BY_DEFAULT** | 0.025 ms | ZeroLoopPayloadLimitError: ZeroLoop payload exceeds max nesting depth (32) |
| `ZL-SEC-09` | JSONIntegrity | `Non-finite NaN rejected` | **BLOCKED_BY_DEFAULT** | 0.003 ms | ZeroLoopPayloadLimitError: Non-finite float (NaN/Inf) is not allowed in ZeroLoop payloads |
| `ZL-SEC-10` | PayloadBombDoS | `Oversized payload > MAX_PAYLOAD_BYTES rejected` | **BLOCKED_BY_DEFAULT** | 2.068 ms | ZeroLoop payload exceeds max size (1048576 bytes) |
