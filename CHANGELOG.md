# Changelog

All notable changes to **ZeroLoop** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [0.1.0] - 2026-11-11

### Added
- **Core Engine**: Pure Python standard library implementation (`sqlite3`, `json`, `hashlib`, `uuid`, `time`, `dataclasses`, `enum`, `fcntl`).
- **Companion Rust Core (`zeroloop-rs`)**: Zero-bloat Rust crate (`rusqlite` bundled, `serde`, `serde_json`, `sha2`, `uuid`, `chrono`) supporting SQLite WAL format parity, read-only inspect/verify, strict transitions, and `--serve-mcp`.
- **SQLite WAL Event Journal**: Append-only transactional logging (`BEGIN IMMEDIATE`, `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`, `BaseException` rollback safety).
- **Deterministic Crash Recovery & Replay Cursor**: Read-only snapshot mode (`read_only=True`) and deterministic step replay cursor with checkpoint context recovery.
- **Tamper-Evident Hash Chaining**: Unbounded streaming SHA-256 verification (`v2` including UUID and ISO timestamp consistency + legacy `v1` support).
- **Atomic Idempotency Claiming & Reconciliation**: Claims tool calls pre-execution (`CLAIMED` -> `COMMITTED` / `INDETERMINATE`), forwards `zeroloop_idempotency_key`, and enforces `LoopReconciliationRequired` on interrupted calls.
- **Human-in-the-Loop Async Pauses**: Transaction-safe `loop.pause()` and `loop.resume()` with strict `_ALLOWED_TRANSITIONS` enforcement (`IllegalTransitionError`).
- **Storage Ceilings & Locked Pruning**: Cross-process flocked FIFO pruning preserving `PENDING`, `RUNNING`, and `PAUSED` journals.
- **CLI & MCP Support**: `--list`, `--inspect`, `--resume`, `--verify`, `--prune`, pure-JSON `--print-config`, and stdio JSON-RPC 2.0 `--serve-mcp`.
- **Integration Bridges**: Explicit bridges for ZeroMCP, HyperGate, ZeroLeak, and AgentTrace.
- **Standalone Packaging Layout**: Clean standalone package structure with Python and Rust dual-core parity.
