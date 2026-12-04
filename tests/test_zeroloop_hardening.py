#!/usr/bin/env python3
"""
ZeroLoop Security, Durability, Replay, CLI, & Contract Hardening Suite
======================================================================
Covers every Round-1 P1 blocker across code, docs, UX, and benchmarks.
"""

import importlib.machinery
import importlib.util
import io
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
ZEROLOOP_PY_DIR = PROJECT_ROOT / "zeroloop-py"
ZEROLOOP_CLI = ZEROLOOP_PY_DIR / "zeroloop.py"
ZEROLOOP_CHECK = PROJECT_ROOT / "scripts" / "zeroloop-check"

if str(ZEROLOOP_PY_DIR) not in sys.path:
    sys.path.insert(0, str(ZEROLOOP_PY_DIR))

from zeroloop import (  # noqa: E402
    DurableLoop,
    EventJournal,
    EventType,
    IllegalTransitionError,
    LoopPausedException,
    LoopReconciliationRequired,
    LoopState,
    ZeroLoopPayloadLimitError,
    durable_loop,
    list_loops,
    prune_journals,
)


class _SimulatedCrashError(BaseException):
    """Subclasses BaseException (like KeyboardInterrupt/SystemExit) to test rollback robustness."""


class TestZeroLoopHardening(unittest.TestCase):
    def setUp(self):
        self.test_dir = tempfile.mkdtemp(prefix="zeroloop_hard_")

    def tearDown(self):
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_durable_loop_replay_cursor_and_decorator_contracts(self):
        with self.assertRaises(TypeError):
            @durable_loop("bad_gen", storage_dir=self.test_dir)
            def _gen():
                yield 1

        @durable_loop("no_loop_kw", storage_dir=self.test_dir)
        def _plain_fn(x: int) -> int:
            return x + 5

        self.assertEqual(_plain_fn(7), 12)

        calls = {"charge": 0, "should_crash": True}

        @durable_loop("order_flow", storage_dir=self.test_dir)
        def _run_order(order_id: str, loop: DurableLoop):
            loop.step_start("validate", {"order_id": order_id})
            loop.step_complete({"validated": True})

            loop.step_start("charge")
            res = loop.execute_tool(
                "pay",
                lambda oid: calls.__setitem__("charge", calls["charge"] + 1) or {"ok": True, "oid": oid},
                {"oid": order_id},
            )
            if calls["should_crash"]:
                raise RuntimeError("mid_step_crash")
            loop.step_complete({"pay": res})

            loop.step_start("finalize")
            loop.step_complete({"done": True})
            return "COMPLETED_OK"

        # Wait: failure marks loop FAILED via decorator; simulate raw RUNNING crash instead cleanly:
        loop_id = "det_replay_01"
        raw_calls = {"count": 0}

        def _worker(crashed: bool):
            lp = DurableLoop(loop_id=loop_id, storage_dir=self.test_dir, task_name="det")
            try:
                lp.step_start("validate")
                lp.step_complete({"v": 1})

                lp.step_start("charge")
                out = lp.execute_tool(
                    "charge_card",
                    lambda amt: (raw_calls.__setitem__("count", raw_calls["count"] + 1) or {"amt": amt}),
                    {"amt": 99},
                )
                if crashed:
                    # Simulate abrupt process exit before step_complete
                    return "CRASHED"
                lp.step_complete({"charge": out})

                lp.step_start("notify")
                lp.step_complete({"notified": True})
                return lp.complete("ALL_OK")
            finally:
                lp.close()

        self.assertEqual(_worker(True), "CRASHED")
        self.assertEqual(raw_calls["count"], 1)

        receipt = _worker(False)
        self.assertEqual(raw_calls["count"], 1)
        self.assertEqual(receipt.total_steps, 3)
        self.assertEqual(receipt.crash_recoveries, 1)
        self.assertGreaterEqual(receipt.duplicate_tool_calls_prevented, 1)
        self.assertTrue(receipt.chain_verified)

    def test_atomic_claim_indeterminate_reconcile_and_idemp_key_forwarding(self):
        lp = DurableLoop(loop_id="reconcile_01", storage_dir=self.test_dir)
        lp.start()
        lp.step_start("transfer")

        seen_keys = []

        def _flaky_transfer(amount: float, zeroloop_idempotency_key: str):
            seen_keys.append(zeroloop_idempotency_key)
            raise RuntimeError("network_timeout_after_send")

        with self.assertRaises(RuntimeError):
            lp.execute_tool("wire", _flaky_transfer, {"amount": 250.0})
        self.assertEqual(len(seen_keys), 1)
        self.assertTrue(seen_keys[0].startswith("reconcile_01:"))

        # Subsequent blind retry MUST block with LoopReconciliationRequired!
        with self.assertRaises(LoopReconciliationRequired) as ctx:
            lp.execute_tool("wire", _flaky_transfer, {"amount": 250.0})
        self.assertEqual(ctx.exception.status, "INDETERMINATE")

        # Operator verifies downstream status & reconciles
        lp.reconcile_tool_call(ctx.exception.idempotency_key, resolved_output={"tx": "tx_reconciled", "amount": 250.0})
        replayed = lp.execute_tool("wire", _flaky_transfer, {"amount": 250.0})
        self.assertEqual(replayed, {"tx": "tx_reconciled", "amount": 250.0})
        self.assertEqual(len(seen_keys), 1)

        # Unsupported non-JSON output yields INDETERMINATE + LoopReconciliationRequired
        lp.step_start("bad_out")
        with self.assertRaises(LoopReconciliationRequired):
            lp.execute_tool("obj_tool", lambda: object(), None)
        with self.assertRaises(TypeError):
            lp.execute_tool("bad_in", lambda x: x, object())
        lp.close()

    def test_step0_checkpoint_loop_init_fallback_and_pause_preserves_context(self):
        lp = DurableLoop(loop_id="ctx_init_01", storage_dir=self.test_dir, initial_context={"tenant": "acme"})
        lp.close()

        # Rehydrate at step 0 without checkpoint overwrite; verify tenant preserved
        ro = DurableLoop.load("ctx_init_01", storage_dir=self.test_dir, read_only=True)
        self.assertEqual(ro.context.get("tenant"), "acme")
        ro.close()

        # Legacy DB with no step_checkpoints row falls back to LOOP_INIT
        conn = sqlite3.connect(lp.db_path)
        conn.execute("DELETE FROM step_checkpoints;")
        conn.commit()
        conn.close()
        ro2 = DurableLoop.load("ctx_init_01", storage_dir=self.test_dir, read_only=True)
        self.assertEqual(ro2.context.get("tenant"), "acme")
        ro2.close()

        # pause(checkpoint=None) still persists context before closing
        lp2 = DurableLoop(loop_id="pause_ctx_02", storage_dir=self.test_dir, initial_context={"origin": "web"})
        lp2.start()
        lp2.step_start("s1")
        lp2.step_complete({"k1": "v1"})
        with self.assertRaises(LoopPausedException):
            lp2.pause(reason="awaiting_signoff", checkpoint=None)

        lp2_re = DurableLoop.load("pause_ctx_02", storage_dir=self.test_dir, read_only=True)
        self.assertEqual(lp2_re.state, LoopState.PAUSED)
        self.assertEqual(lp2_re.context.get("origin"), "web")
        self.assertEqual(lp2_re.context.get("k1"), "v1")
        lp2_re.close()

    def test_strict_transitions_and_base_exception_rollback(self):
        lp = DurableLoop(loop_id="trans_rb_01", storage_dir=self.test_dir)
        with self.assertRaises(IllegalTransitionError):
            lp.transition_to(LoopState.COMPLETED, "skip_running")
        with self.assertRaises(IllegalTransitionError):
            lp.resume()

        lp.start()
        with self.assertRaises(IllegalTransitionError):
            lp.transition_to(LoopState.PENDING, "backwards")

        # BaseException inside outermost atomic block must rollback BOTH DB and in-memory state
        lp.step_start("step_ok")
        lp.step_complete({"kept": 1})
        before_events = len(lp.journal.get_events())
        with self.assertRaises(_SimulatedCrashError):
            with lp._atomic_ctx():
                lp.context["dirty"] = True
                lp.step_start("rolled_back_step")
                raise _SimulatedCrashError("ctrl_c")
        self.assertNotIn("dirty", lp.context)
        self.assertEqual(lp.step_idx, 1)
        self.assertEqual(len(lp.journal.get_events()), before_events)

        # Terminal states forbid all outgoing transitions
        lp.complete("done")
        re_done = DurableLoop.load("trans_rb_01", storage_dir=self.test_dir)
        with self.assertRaises(IllegalTransitionError):
            re_done.start()
        with self.assertRaises(IllegalTransitionError):
            re_done.fail("cannot_fail_after_complete")
        re_done.close()

    def test_read_only_inspect_verify_and_counter_preservation(self):
        lp = DurableLoop(loop_id="ro_preserve_01", storage_dir=self.test_dir)
        lp.start()
        lp.step_start("work")
        lp.step_complete({"v": 42})
        ev_id_before, hash_before = lp.journal.get_latest_event_hash()
        lp.close()

        for _ in range(3):
            ins = subprocess.run(
                [sys.executable, str(ZEROLOOP_CLI), "--inspect", "ro_preserve_01", "--storage-dir", self.test_dir],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            self.assertEqual(ins.returncode, 0)
            ver = subprocess.run(
                [sys.executable, str(ZEROLOOP_CLI), "--verify", "ro_preserve_01", "--storage-dir", self.test_dir],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            self.assertEqual(ver.returncode, 0)

        ro = DurableLoop.load("ro_preserve_01", storage_dir=self.test_dir, read_only=True)
        ev_id_after, hash_after = ro.journal.get_latest_event_hash()
        self.assertEqual(ro.crash_recoveries, 0)
        self.assertEqual(ev_id_before, ev_id_after)
        self.assertEqual(hash_before, hash_after)
        with self.assertRaises(RuntimeError):
            ro.step_start("forbidden")
        ro.close()

    def test_unbounded_1250_events_and_tail_timestamp_tamper(self):
        lp = DurableLoop(loop_id="unbounded_1250", storage_dir=self.test_dir)
        lp.start()
        for i in range(1250):
            lp.record_thought(f"msg_{i}")
        db_p = lp.db_path
        lp.close()

        ro = DurableLoop.load("unbounded_1250", storage_dir=self.test_dir, read_only=True)
        evs = ro.journal.get_events()
        self.assertEqual(len(evs), 1252)
        ro.close()

        # Verify intact via CLI
        ok_res = subprocess.run(
            [sys.executable, str(ZEROLOOP_CLI), "--verify", "unbounded_1250", "--storage-dir", self.test_dir],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(ok_res.returncode, 0)

        # Tamper timestamp_iso past event #1,100 (at #1,200)
        conn = sqlite3.connect(db_p)
        orig_iso = conn.execute("SELECT timestamp_iso FROM events WHERE event_id=1200;").fetchone()[0]
        conn.execute("UPDATE events SET timestamp_iso='2099-01-01T00:00:00+00:00' WHERE event_id=1200;")
        conn.commit()
        conn.close()

        bad_ts = subprocess.run(
            [sys.executable, str(ZEROLOOP_CLI), "--verify", "unbounded_1250", "--storage-dir", self.test_dir],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(bad_ts.returncode, 1)

        # Restore iso, tamper payload at #1,200
        conn = sqlite3.connect(db_p)
        conn.execute("UPDATE events SET timestamp_iso=? WHERE event_id=1200;", (orig_iso,))
        conn.execute("UPDATE events SET payload_json='{\"thought\":\"HACKED\"}' WHERE event_id=1200;")
        conn.commit()
        conn.close()

        bad_pl = subprocess.run(
            [sys.executable, str(ZEROLOOP_CLI), "--verify", "unbounded_1250", "--storage-dir", self.test_dir],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(bad_pl.returncode, 1)

    def test_limits_typed_meta_and_prune_missing_dir(self):
        lp = DurableLoop(loop_id="limits_01", storage_dir=self.test_dir)
        lp.start()
        with self.assertRaises(ZeroLoopPayloadLimitError):
            lp.record_thought("A" * (1_048_576 + 10))
        deep = "leaf"
        for _ in range(35):
            deep = [deep]
        with self.assertRaises(ZeroLoopPayloadLimitError):
            lp.step_start("deep", inputs={"x": deep})
        lp.close()

        # String-typed meta for "null", "12345", "true"
        sloop = DurableLoop(loop_id="null", storage_dir=self.test_dir, task_name="true")
        sloop.close()
        loaded = DurableLoop.load("null", storage_dir=self.test_dir, read_only=True)
        self.assertEqual(loaded.loop_id, "null")
        self.assertEqual(loaded.task_name, "true")
        loaded.close()
        listed = list_loops(storage_dir=self.test_dir)
        null_rows = [r for r in listed if r["loop_id"] == "null"]
        self.assertEqual(len(null_rows), 1)
        self.assertIsInstance(null_rows[0]["loop_id"], str)
        self.assertEqual(null_rows[0]["task_name"], "true")

        # Prune missing dir returns all 5 keys and exits 0 in CLI
        absent = os.path.join(self.test_dir, "does_not_exist")
        rep = prune_journals(storage_dir=absent)
        self.assertEqual(
            rep,
            {"pruned_count": 0, "reclaimed_bytes": 0, "reclaimed_mb": 0.0, "total_journals": 0, "remaining_journals": 0},
        )
        cli_prune = subprocess.run(
            [sys.executable, str(ZEROLOOP_CLI), "--prune", "--storage-dir", absent],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(cli_prune.returncode, 0)
        self.assertIn("0 journals pruned", cli_prune.stdout)

    def test_print_config_pure_json_mcp_stdio_and_cli_errors(self):
        # Create one loop so zeroloop_list has output
        lp = DurableLoop(loop_id="mcp_demo_01", storage_dir=self.test_dir)
        lp.start()
        lp.step_start("await")
        with self.assertRaises(LoopPausedException):
            lp.pause("gate")

        cfg_res = subprocess.run(
            [sys.executable, str(ZEROLOOP_CLI), "--print-config", "--storage-dir", self.test_dir],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(cfg_res.returncode, 0)
        cfg = json.loads(cfg_res.stdout)  # Must be strict valid pure JSON
        srv = cfg["mcpServers"]["zeroloop"]
        self.assertEqual(srv["env"]["ZEROLOOP_STORAGE_DIR"], os.path.abspath(self.test_dir))

        # Spawn EXACT command + args from --print-config and run live JSON-RPC handshake
        proc = subprocess.Popen(
            [srv["command"]] + srv["args"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            reqs = "\n".join([
                json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}}),
                json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}),
                json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
                json.dumps({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "zeroloop_inspect", "arguments": {"loop_id": "mcp_demo_01"}}}),
            ]) + "\n"
            out, err = proc.communicate(input=reqs, timeout=10)
            self.assertEqual(proc.returncode, 0, err)
            lines = [json.loads(line) for line in out.strip().splitlines() if line.strip()]
            self.assertEqual(len(lines), 3)
            self.assertEqual(lines[0]["result"]["serverInfo"]["name"], "zeroloop")
            tool_names = [t["name"] for t in lines[1]["result"]["tools"]]
            self.assertIn("zeroloop_verify", tool_names)
            insp_payload = json.loads(lines[2]["result"]["content"][0]["text"])
            self.assertEqual(insp_payload["loop_id"], "mcp_demo_01")
            self.assertTrue(insp_payload["chain_verified"])
        finally:
            if proc.poll() is None:
                proc.kill()

        # Missing loop error prints --list hint to stderr and exits 1
        miss = subprocess.run(
            [sys.executable, str(ZEROLOOP_CLI), "--inspect", "no_such_loop", "--storage-dir", self.test_dir],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(miss.returncode, 1)
        self.assertIn("--list", miss.stderr)
        self.assertIn(os.path.abspath(self.test_dir), miss.stderr)

        # Invalid --approval exits 2 without modifying PAUSED loop
        bad_json = subprocess.run(
            [sys.executable, str(ZEROLOOP_CLI), "--resume", "mcp_demo_01", "--approval", "{bad", "--storage-dir", self.test_dir],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(bad_json.returncode, 2)
        bad_type = subprocess.run(
            [sys.executable, str(ZEROLOOP_CLI), "--resume", "mcp_demo_01", "--approval", "[1,2]", "--storage-dir", self.test_dir],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(bad_type.returncode, 2)

        # Valid --resume hides raw approval payload values on stdout
        ok_resume = subprocess.run(
            [
                sys.executable,
                str(ZEROLOOP_CLI),
                "--resume",
                "mcp_demo_01",
                "--approval",
                '{"approved": true, "secret_note": "PRIVATE_TOKEN_XYZ"}',
                "--storage-dir",
                self.test_dir,
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(ok_resume.returncode, 0)
        self.assertNotIn("PRIVATE_TOKEN_XYZ", ok_resume.stdout)

        # Re-resuming RUNNING loop via CLI must fail with exit 1 WITHOUT bumping crash_recoveries!
        bad_res = subprocess.run(
            [sys.executable, str(ZEROLOOP_CLI), "--resume", "mcp_demo_01", "--storage-dir", self.test_dir],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(bad_res.returncode, 1)
        ro_chk = DurableLoop.load("mcp_demo_01", storage_dir=self.test_dir, read_only=True)
        self.assertEqual(ro_chk.crash_recoveries, 0)
        ro_chk.close()

    def test_docs_repo_root_commands_and_checker_summary(self):
        # Verify repo-root CLI invocation works verbatim with cwd=PROJECT_ROOT
        help_res = subprocess.run(
            [sys.executable, "zeroloop-py/zeroloop.py", "--list", "--storage-dir", self.test_dir],
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(help_res.returncode, 0)

        # Execute README Basic Durable Loop Python snippet cleanly in isolated storage_dir
        readme_text = (PROJECT_ROOT / "README.md").read_text(encoding="utf-8")
        py_blocks = re.findall(r"```python\n(.*?)```", readme_text, flags=re.DOTALL)
        quickstart_code = [b for b in py_blocks if "agent_order_9a8f" in b][0]
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ZEROLOOP_PY_DIR)
        env["ZEROLOOP_STORAGE_DIR"] = self.test_dir
        qs_res = subprocess.run(
            [sys.executable, "-c", quickstart_code],
            cwd=str(PROJECT_ROOT),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(qs_res.returncode, 0, qs_res.stderr)
        self.assertIn("VERIFIED", qs_res.stdout)

        # Checker --summary without infinite recursion
        if os.environ.get("ZEROLOOP_CHECK_ACTIVE") == "1":
            loader = importlib.machinery.SourceFileLoader("zeroloop_check_mod", str(ZEROLOOP_CHECK))
            spec = importlib.util.spec_from_loader("zeroloop_check_mod", loader)
            mod = importlib.util.module_from_spec(spec)
            loader.exec_module(mod)
            buf = io.StringIO()
            with redirect_stdout(buf):
                self.assertTrue(mod.audit_dependencies(summary=True))
                self.assertTrue(mod.audit_rust_crate(summary=True))
                self.assertTrue(mod.audit_security_and_tamper(summary=True))
            self.assertEqual(buf.getvalue().strip(), "")
        else:
            sum_res = subprocess.run(
                [sys.executable, str(ZEROLOOP_CHECK), "--summary"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=30,
            )
            self.assertEqual(sum_res.returncode, 0)
            self.assertIn("Status:                   PASSED", sum_res.stdout)

    def test_ownership_fencing_decorator_reconciliation_and_cross_runtime_iso(self):
        from zeroloop import (
            EventJournal,
            EventType,
            IllegalTransitionError,
            LoopReconciliationRequired,
            LoopState,
            durable_loop,
        )

        # 1. Stale writer fencing via state_version + owner_token
        lp1 = DurableLoop(loop_id="fence_01", storage_dir=self.test_dir)
        lp1.start()
        lp1.step_start("s1")
        lp1.record_cost(0.25)

        lp2 = DurableLoop.load("fence_01", storage_dir=self.test_dir)
        with self.assertRaises(IllegalTransitionError):
            lp1.step_start("stale_step")
        with self.assertRaises(IllegalTransitionError):
            lp1.record_cost(99.0)
        with self.assertRaises(IllegalTransitionError):
            lp1.complete("stale")

        lp2.step_start("s2")
        lp2.step_complete({"ok": True}, cost_usd=0.75)
        rec = lp2.complete("done")
        self.assertAlmostEqual(rec.total_cost_usd, 1.0, places=4)
        self.assertEqual(rec.total_steps, 1)
        lp1.close()

        # 2. @durable_loop preserves RUNNING on LoopReconciliationRequired & rejects async def
        with self.assertRaises(TypeError):
            @durable_loop(task_name="async_bad", storage_dir=self.test_dir)
            async def bad_async_fn(loop):
                return "nope"

        rec_pre = DurableLoop(loop_id="rec_dec_01", storage_dir=self.test_dir)
        rec_pre.start()
        rec_pre.step_start("pay")
        with self.assertRaises(RuntimeError):
            rec_pre.execute_tool("pay_once", lambda id: (_ for _ in ()).throw(RuntimeError("net_blip")), {"id": 1})
        rec_pre.close()

        @durable_loop(task_name="reconcile_dec", storage_dir=self.test_dir)
        def flaky_agent(loop):
            loop.step_start("pay")
            return loop.execute_tool("pay_once", lambda id: {"paid": True}, {"id": 1})

        with self.assertRaises(LoopReconciliationRequired):
            flaky_agent(_loop_id="rec_dec_01")
        ro = DurableLoop.load("rec_dec_01", storage_dir=self.test_dir, read_only=True)
        self.assertEqual(ro.state, LoopState.RUNNING)
        ro.close()

        # 3. Resume handover clears resumed_from_pause without false crash_recoveries bump
        lp_hitl = DurableLoop(loop_id="handover_01", storage_dir=self.test_dir)
        lp_hitl.start()
        lp_hitl.step_start("wait")
        try:
            lp_hitl.pause("review")
        except Exception:
            pass
        cli_lp = DurableLoop.load("handover_01", storage_dir=self.test_dir)
        cli_lp.resume({"ok": True})
        cli_lp.close()
        worker_lp = DurableLoop.load("handover_01", storage_dir=self.test_dir)
        self.assertEqual(worker_lp.crash_recoveries, 0)
        self.assertEqual(worker_lp._replay_cursor, 0)
        worker_lp.close()

        # 4. Cross-runtime RFC3339 Z / 9-digit nanosecond timestamp_iso verification parity
        ej = EventJournal(os.path.join(self.test_dir, "iso_parity.db"))
        with ej.atomic() as conn:
            conn.execute("INSERT OR REPLACE INTO meta(key,value) VALUES ('hash_version','2');")
        ev = ej.record_event(EventType.THOUGHT, {"thought": "hi"}, step_idx=1)
        ej.close()
        # Verify both original microsecond and Rust-style Z / 9-digit fractional re-hash validate
        import hashlib, sqlite3
        dbp = os.path.join(self.test_dir, "iso_parity.db")
        conn = sqlite3.connect(dbp)
        row = conn.execute("SELECT event_id,event_uuid,timestamp_ns,event_type,step_idx,payload_json,prev_event_hash FROM events WHERE event_id=?", (ev.event_id,)).fetchone()
        sub_ns = row[2] % 1_000_000_000
        sec = row[2] // 1_000_000_000
        import datetime as _dt
        dt = _dt.datetime.fromtimestamp(sec, _dt.timezone.utc).replace(microsecond=sub_ns // 1_000)
        ns_iso_9 = dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{sub_ns:09d}Z"
        pre = f"v2:{row[6]}:{row[0]}:{row[1]}:{row[3]}:{row[4]}:{row[5]}:{row[2]}:{ns_iso_9}"
        new_h = hashlib.sha256(pre.encode("utf-8")).hexdigest()
        conn.execute("UPDATE events SET timestamp_iso=?, event_hash=? WHERE event_id=?", (ns_iso_9, new_h, row[0]))
        conn.commit()
        conn.close()
        ej_ro = EventJournal(dbp, read_only=True)
        valid, _, msg = ej_ro.verify_chain()
        ej_ro.close()
        self.assertTrue(valid, msg)

        # 5. Reloaded PENDING and PAUSED handles claim ownership cleanly for step_start/fail while fencing stale handles
        pend_a = DurableLoop(loop_id="pend_reload_01", storage_dir=self.test_dir)
        pend_a.close()
        pend_b = DurableLoop.load("pend_reload_01", storage_dir=self.test_dir)
        self.assertEqual(pend_b.step_start("s1"), 1)
        self.assertEqual(pend_b.state, LoopState.RUNNING)
        pend_b.close()

        pend_c = DurableLoop(loop_id="pend_fail_01", storage_dir=self.test_dir)
        pend_d = DurableLoop.load("pend_fail_01", storage_dir=self.test_dir)
        with self.assertRaises(IllegalTransitionError):
            pend_c.start()
        pend_d.fail("cancelled")
        self.assertEqual(pend_d.state, LoopState.FAILED)
        pend_c.close()
        pend_d.close()

        paused_e = DurableLoop(loop_id="paused_fail_01", storage_dir=self.test_dir)
        paused_e.start()
        try:
            paused_e.pause("wait")
        except Exception:
            pass
        paused_f = DurableLoop.load("paused_fail_01", storage_dir=self.test_dir)
        paused_f.fail("operator_abort")
        self.assertEqual(paused_f.state, LoopState.FAILED)
        paused_f.close()

    def test_resolve_journal_path_blocks_traversal(self):
        from zeroloop import resolve_journal_path
        for bad in ("../../evil", "/etc/passwd", "a/b", "loop\x00x"):
            with self.assertRaises(ValueError):
                resolve_journal_path(self.test_dir, bad, create_dirs=False)


if __name__ == "__main__":
    unittest.main()
