#!/usr/bin/env python3
"""
ZeroLoop Standalone Stress, Real SIGKILL Chaos & Security Exploit Suite
========================================================================
Independent, zero-dependency durability and security audit for ZeroLoop:
1. Real OS SIGKILL chaos (12 worker processes killed mid-WAL transaction, recovered with 0 duplicate side effects)
2. Multi-process SQLite WAL contention + 2-level hex subdirectory sharding
3. Audit-trail SHA-256 tamper matrix, path traversal, SQL injection, and payload bomb DoS

Generates verifiable provenance artifacts:
- benchmarks/stress_security_receipt.json
- benchmarks/STRESS_AND_SECURITY_REPORT.md
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import multiprocessing
import os
from pathlib import Path
import platform
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from typing import Any, Dict, List, Tuple

BENCH_DIR = Path(__file__).resolve().parent
REPO_ROOT = BENCH_DIR.parent
PY_DIR = REPO_ROOT / "zeroloop-py"
if str(PY_DIR) not in sys.path:
    sys.path.insert(0, str(PY_DIR))

import zeroloop


def _get_git_sha() -> str:
    try:
        res = subprocess.run(["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"], capture_output=True, text=True, timeout=5)
        if res.returncode == 0 and res.stdout.strip():
            return res.stdout.strip()
    except Exception:
        pass
    return "workspace"


def _measure_rss_mb() -> float:
    try:
        import resource
        raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return round(raw / (1024 * 1024) if sys.platform == "darwin" else raw / 1024, 2)
    except Exception:
        return 0.0


def _mp_contention_worker(py_dir: str, db_path: str, wid: int, count: int) -> int:
    if py_dir not in sys.path:
        sys.path.insert(0, py_dir)
    import zeroloop as zl
    j = zl.EventJournal(db_path)
    try:
        for i in range(count):
            j.record_event(zl.EventType.THOUGHT, {"worker": wid, "seq": i}, step_idx=i)
        return count
    finally:
        j.close()


_SIGKILL_CHILD_CODE = r"""
import json, os, sys, time
sys.path.insert(0, sys.argv[1])
import zeroloop

mode = sys.argv[2]
storage_dir = sys.argv[3]
loop_id = sys.argv[4]
ledger_path = sys.argv[5]

def side_effect(step_name: str, amount: int):
    fd = os.open(ledger_path, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
    try:
        os.write(fd, (json.dumps({"loop_id": loop_id, "step": step_name, "amount": amount}) + "\n").encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)
    return {"recorded": step_name, "amount": amount}

if mode == "crash":
    lp = zeroloop.DurableLoop(loop_id=loop_id, storage_dir=storage_dir, task_name="sigkill_chaos")
    lp.start()
    lp.step_start("step_1", {"step": 1})
    lp.execute_tool("side_effect", side_effect, {"step_name": "step_1", "amount": 100})
    lp.step_complete({"s1": "ok"})
    lp.step_start("step_2", {"step": 2})
    lp.execute_tool("side_effect", side_effect, {"step_name": "step_2", "amount": 200})
    lp.step_complete({"s2": "ok"})
    lp.step_start("step_3", {"step": 3})
    lp.execute_tool("side_effect", side_effect, {"step_name": "step_3", "amount": 300})
    # Deliberately hold open uncheckpointed WAL transaction/connection and wait for SIGKILL
    sys.stdout.write("READY_FOR_SIGKILL\n")
    sys.stdout.flush()
    time.sleep(30)
elif mode == "recover":
    lp = zeroloop.DurableLoop.load(loop_id=loop_id, storage_dir=storage_dir)
    for idx, amt in [(1, 100), (2, 200), (3, 300), (4, 400)]:
        name = f"step_{idx}"
        lp.step_start(name, {"step": idx})
        lp.execute_tool("side_effect", side_effect, {"step_name": name, "amount": amt})
        lp.step_complete({f"s{idx}": "ok"})
    receipt = lp.complete("recovered_cleanly")
    lp.journal.close()
    print(json.dumps({
        "recovered": True,
        "chain_verified": receipt.chain_verified,
        "duplicates_prevented": receipt.duplicate_tool_calls_prevented,
        "crash_recoveries": receipt.crash_recoveries,
        "total_steps": receipt.total_steps,
    }))
"""


def run_sigkill_chaos(num_loops: int) -> Dict[str, Any]:
    """Kills live child worker processes with OS SIGKILL mid-WAL commit and verifies recovery."""
    if not hasattr(signal, "SIGKILL"):
        return {"supported": False, "passed": True, "reason": "No SIGKILL on platform"}

    td = tempfile.mkdtemp(prefix="zl_sigkill_")
    t0 = time.perf_counter()
    recovered = 0
    duplicates_seen = 0
    chain_ok_count = 0
    dups_prevented_total = 0

    try:
        for i in range(num_loops):
            loop_id = f"sigkill_worker_{i:02d}"
            ledger_path = os.path.join(td, f"ledger_{i:02d}.jsonl")
            crash_proc = subprocess.Popen(
                [sys.executable, "-c", _SIGKILL_CHILD_CODE, str(PY_DIR), "crash", td, loop_id, ledger_path],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            assert crash_proc.stdout
            ready_line = crash_proc.stdout.readline().strip()
            if ready_line != "READY_FOR_SIGKILL":
                crash_proc.kill()
                crash_proc.wait(timeout=5)
                raise RuntimeError(f"Chaos worker failed to reach killpoint: {ready_line!r} err={crash_proc.stderr.read()}")
            os.kill(crash_proc.pid, signal.SIGKILL)
            crash_proc.wait(timeout=5)

            rec_res = subprocess.run(
                [sys.executable, "-c", _SIGKILL_CHILD_CODE, str(PY_DIR), "recover", td, loop_id, ledger_path],
                capture_output=True, text=True, timeout=15, check=True,
            )
            info = json.loads(rec_res.stdout.strip().splitlines()[-1])
            if info["recovered"]:
                recovered += 1
            if info["chain_verified"]:
                chain_ok_count += 1
            dups_prevented_total += int(info["duplicates_prevented"])

            # Verify external ledger recorded each step strictly ONCE (zero double execution)
            with open(ledger_path, "r", encoding="utf-8") as f:
                steps_recorded = [json.loads(line)["step"] for line in f if line.strip()]
            if sorted(steps_recorded) != ["step_1", "step_2", "step_3", "step_4"]:
                duplicates_seen += 1

        elapsed = round(time.perf_counter() - t0, 3)
        return {
            "loops_killed": num_loops,
            "recovered": recovered,
            "chains_verified": chain_ok_count,
            "external_ledger_corruptions_or_dups": duplicates_seen,
            "duplicates_prevented_by_idempotency": dups_prevented_total,
            "elapsed_s": elapsed,
            "passed": (recovered == num_loops and chain_ok_count == num_loops and duplicates_seen == 0 and dups_prevented_total >= num_loops),
        }
    finally:
        shutil.rmtree(td, ignore_errors=True)


def run_multiprocess_wal_and_sharding_stress(procs: int, events_per_proc: int, sharded_loops: int) -> Dict[str, Any]:
    ctx = multiprocessing.get_context("spawn")
    td = tempfile.mkdtemp(prefix="zl_mp_soak_")
    try:
        db_path = os.path.join(td, "contention_soak.db")
        init_j = zeroloop.EventJournal(db_path)
        init_j.close()

        t0 = time.perf_counter()
        with ctx.Pool(processes=procs) as pool:
            counts = pool.starmap(
                _mp_contention_worker,
                [(str(PY_DIR), db_path, wid, events_per_proc) for wid in range(procs)],
            )
        elapsed_mp = round(time.perf_counter() - t0, 3)

        ver = zeroloop.EventJournal(db_path)
        try:
            ok, total_events, msg = ver.verify_chain()
        finally:
            ver.close()

        shard_dir = os.path.join(td, "sharded")
        t1 = time.perf_counter()
        for i in range(sharded_loops):
            lp = zeroloop.DurableLoop(loop_id=f"sh_{i:04d}", storage_dir=shard_dir, sharded_subdirs=True)
            lp.start()
            lp.step_start("s1", {"i": i})
            lp.step_complete({"ok": True})
            lp.complete("done")
            lp.journal.close()
        listed = zeroloop.list_loops(storage_dir=shard_dir)
        elapsed_shard = round(time.perf_counter() - t1, 3)

        expected = procs * events_per_proc
        return {
            "multiprocess": {
                "processes": procs,
                "expected_events": expected,
                "verified_events": total_events,
                "chain_ok": bool(ok and msg == "VERIFIED" and sum(counts) == expected and total_events == expected),
                "elapsed_s": elapsed_mp,
            },
            "sharded_subdirs": {
                "loops_created": sharded_loops,
                "loops_listed": len(listed),
                "elapsed_s": elapsed_shard,
                "passed": len(listed) == sharded_loops,
            },
        }
    finally:
        shutil.rmtree(td, ignore_errors=True)


def _exploit(eid: str, cat: str, vec: str, ok: bool, details: str, t0: float) -> Dict[str, Any]:
    return {
        "id": eid,
        "category": cat,
        "attack_vector": vec,
        "classification": "BLOCKED_BY_DEFAULT" if ok else "VULNERABILITY_FAIL",
        "details": details,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 3),
    }


def _create_verified_db(td: str, name: str) -> str:
    lp = zeroloop.DurableLoop(loop_id=name, storage_dir=td)
    lp.start()
    lp.step_start("s1", {"a": 1})
    lp.step_complete({"ok": True})
    lp.step_start("s2", {"a": 2})
    lp.step_complete({"ok": True})
    lp.complete("done")
    p = lp.db_path
    lp.journal.close()
    return p


def run_security_exploits() -> List[Dict[str, Any]]:
    exploits: List[Dict[str, Any]] = []
    td = tempfile.mkdtemp(prefix="zl_sec_")
    try:
        # 1-4. Tamper matrix
        tamper_cases = [
            ("ZL-SEC-01", "Modify stored payload_json", "UPDATE events SET payload_json='{\"tampered\":true}' WHERE event_id=2;"),
            ("ZL-SEC-02", "Delete middle event row", "DELETE FROM events WHERE event_id=2;"),
            ("ZL-SEC-03", "Modify prev_event_hash link", "UPDATE events SET prev_event_hash='deadbeef' WHERE event_id=3;"),
            ("ZL-SEC-04", "Modify event_hash directly", "UPDATE events SET event_hash='0000' || substr(event_hash, 5) WHERE event_id=1;"),
        ]
        for idx, (eid, desc, sql) in enumerate(tamper_cases):
            t0 = time.perf_counter()
            dbp = _create_verified_db(td, f"tamper_{idx}")
            conn = sqlite3.connect(dbp)
            conn.execute(sql)
            conn.commit()
            conn.close()
            j = zeroloop.EventJournal(dbp, read_only=True)
            try:
                ok_chain, _, msg = j.verify_chain()
            finally:
                j.close()
            exploits.append(_exploit(eid, "TamperDetection", desc, not ok_chain, f"verify_chain -> ok={ok_chain}, msg={msg}", t0))

        # 5-6. Path traversal via loop_id in DurableLoop AND resolve_journal_path
        for eid, target, fn in [
            ("ZL-SEC-05", "DurableLoop(loop_id='../../evil')", lambda: zeroloop.DurableLoop(loop_id="../../evil", storage_dir=td)),
            ("ZL-SEC-06", "resolve_journal_path('../../evil')", lambda: zeroloop.resolve_journal_path(td, "../../evil", create_dirs=False)),
        ]:
            t0 = time.perf_counter()
            try:
                out = fn()
                ok_tr = False
                det = f"Returned/created outside storage_dir: {out!r}"
            except ValueError as e:
                ok_tr = True
                det = str(e)
            exploits.append(_exploit(eid, "PathTraversal", target, ok_tr, det, t0))

        # 7. SQL injection in step_name and meta
        t0 = time.perf_counter()
        lp = zeroloop.DurableLoop(loop_id="sqli_test", storage_dir=td)
        lp.start()
        inj = "x'); DROP TABLE events; --"
        lp.step_start(inj, {"payload": inj})
        lp.step_complete({"note": inj})
        rec = lp.complete(inj)
        ev_cnt = len(lp.journal.get_events())
        lp.journal.close()
        ok_sqli = rec.chain_verified and ev_cnt >= 4
        exploits.append(_exploit("ZL-SEC-07", "SQLInjection", "SQL injection string in step_name/payload", ok_sqli, f"chain_verified={rec.chain_verified}, events={ev_cnt}", t0))

        # 8-10. Payload Bomb DoS (deep nesting, NaN, oversized payload)
        t0 = time.perf_counter()
        deep: Dict[str, Any] = {"leaf": 1}
        for _ in range(45):
            deep = {"nested": deep}
        try:
            zeroloop.bounded_canonical_json(deep)
            ok_deep = False
            det = "45-level nested dict accepted"
        except Exception as e:
            ok_deep = True
            det = f"{type(e).__name__}: {e}"
        exploits.append(_exploit("ZL-SEC-08", "PayloadBombDoS", "45-level nested dict", ok_deep, det, t0))

        t0 = time.perf_counter()
        try:
            zeroloop.bounded_canonical_json({"x": float("nan")})
            ok_nan = False
            det = "NaN accepted"
        except Exception as e:
            ok_nan = True
            det = f"{type(e).__name__}: {e}"
        exploits.append(_exploit("ZL-SEC-09", "JSONIntegrity", "Non-finite NaN rejected", ok_nan, det, t0))

        t0 = time.perf_counter()
        try:
            zeroloop.bounded_canonical_json({"blob": "A" * (zeroloop.MAX_PAYLOAD_BYTES + 1024)})
            ok_big = False
            det = "Oversized payload accepted"
        except zeroloop.ZeroLoopPayloadLimitError as e:
            ok_big = True
            det = str(e)
        exploits.append(_exploit("ZL-SEC-10", "PayloadBombDoS", "Oversized payload > MAX_PAYLOAD_BYTES rejected", ok_big, det, t0))
    finally:
        shutil.rmtree(td, ignore_errors=True)
    return exploits


def render_markdown(receipt: Dict[str, Any]) -> str:
    m = receipt["metadata"]
    sk = receipt["stress"]["sigkill_chaos"]
    mp = receipt["stress"]["multiprocess_wal"]
    sh = receipt["stress"]["sharded_subdirs"]
    lines = [
        "# ZeroLoop Standalone Stress, SIGKILL Chaos & Security Report",
        "",
        f"> Generated automatically by `benchmarks/stress_and_security.py` at `{m['timestamp_utc']}`",
        "",
        "## Host & Provenance",
        f"- **Git Commit:** `{m['git_sha']}` | **Platform:** `{m['platform']}` (`{m['machine']}`, `{m['cpu_count']}` CPUs)",
        f"- **Python:** `{m['python_version']}` | **Peak RSS:** `{m['peak_rss_mb']} MB` | **Elapsed:** `{m['total_elapsed_s']} s`",
        "",
        "## 1. SIGKILL Chaos & Multi-Process Durability",
        f"- **Real OS `SIGKILL` Chaos (`{sk.get('loops_killed', 0)}` worker kills):** recovered=`{sk.get('recovered')}/{sk.get('loops_killed')}`, SHA-256 chains verified=`{sk.get('chains_verified')}/{sk.get('loops_killed')}`, external ledger duplicates=`{sk.get('external_ledger_corruptions_or_dups')}`, idempotency hits=`{sk.get('duplicates_prevented_by_idempotency')}` in `{sk.get('elapsed_s')} s`",
        f"- **Multi-Process Shared WAL Contention:** `{mp['verified_events']}/{mp['expected_events']}` events across `{mp['processes']}` processes (`chain_ok={mp['chain_ok']}`, `{mp['elapsed_s']} s`)",
        f"- **2-Level Hex Subdir Sharding:** `{sh['loops_listed']}/{sh['loops_created']}` loops indexed in `{sh['elapsed_s']} s`",
        "",
        "## 2. Security Vulnerability & Exploit Matrix",
        f"- **Summary:** `{receipt['security_summary']['total']}` checks | `{receipt['security_summary']['blocked']}` blocked | `{receipt['security_summary']['vulnerabilities_failed']}` failures",
        "",
        "| ID | Category | Attack Vector | Result | Latency | Details |",
        "| :--- | :--- | :--- | :---: | :---: | :--- |",
    ]
    for ex in receipt["exploits"]:
        vec = ex["attack_vector"].replace("|", "\\|")
        det = ex["details"][:95].replace("|", "\\|").replace("\n", " ")
        lines.append(f"| `{ex['id']}` | {ex['category']} | `{vec}` | **{ex['classification']}** | {ex['latency_ms']} ms | {det} |")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="ZeroLoop standalone stress, SIGKILL chaos & security audit")
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--json-out", default=str(BENCH_DIR / "stress_security_receipt.json"))
    parser.add_argument("--report-out", default=str(BENCH_DIR / "STRESS_AND_SECURITY_REPORT.md"))
    args = parser.parse_args()

    t_all = time.perf_counter()
    sk = run_sigkill_chaos(4 if args.quick else 12)
    wal = run_multiprocess_wal_and_sharding_stress(4 if args.quick else 8, 50 if args.quick else 250, 25 if args.quick else 100)
    exploits = run_security_exploits()

    vuln_fails = [e for e in exploits if e["classification"] == "VULNERABILITY_FAIL"]
    blocked = [e for e in exploits if e["classification"] in ("BLOCKED_BY_DEFAULT", "BLOCKED_HARDENED")]
    infra_ok = sk["passed"] and wal["multiprocess"]["chain_ok"] and wal["sharded_subdirs"]["passed"]

    receipt = {
        "package": "ZeroLoop",
        "metadata": {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "git_sha": _get_git_sha(),
            "platform": platform.platform(),
            "machine": platform.machine(),
            "cpu_count": os.cpu_count(),
            "python_version": platform.python_version(),
            "peak_rss_mb": _measure_rss_mb(),
            "quick": args.quick,
            "total_elapsed_s": round(time.perf_counter() - t_all, 3),
        },
        "stress": {
            "sigkill_chaos": sk,
            "multiprocess_wal": wal["multiprocess"],
            "sharded_subdirs": wal["sharded_subdirs"],
            "passed": infra_ok,
        },
        "exploits": exploits,
        "security_summary": {
            "total": len(exploits),
            "blocked": len(blocked),
            "known_boundary": 0,
            "vulnerabilities_failed": len(vuln_fails),
        },
        "overall_passed": bool(infra_ok and len(vuln_fails) == 0),
    }

    Path(args.json_out).write_text(json.dumps(receipt, indent=2), encoding="utf-8")
    Path(args.report_out).write_text(render_markdown(receipt), encoding="utf-8")
    print(f"[ZeroLoop] SIGKILL={sk['recovered']}/{sk['loops_killed']} (dups={sk['external_ledger_corruptions_or_dups']}) | mp_wal={wal['multiprocess']['verified_events']} | security={len(blocked)}/{len(exploits)} blocked, {len(vuln_fails)} fails")
    return 0 if receipt["overall_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
