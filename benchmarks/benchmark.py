#!/usr/bin/env python3
"""
ZeroLoop Micro-Benchmark Suite
==============================
Reproducible performance, latency, memory (RSS), and throughput benchmarks
measuring deterministic loop transitions, cryptographic hash chaining,
tool idempotency checks, and unbounded crash-recovery verification.

Zero external dependencies (pure Python standard library).
"""

import os
import sys
import time
import shutil
import tempfile
import platform
import statistics
from typing import Dict, Any, List

try:
    import resource
except ImportError:
    resource = None

BENCHMARK_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(BENCHMARK_DIR)
PY_DIR = os.path.join(PROJECT_ROOT, "zeroloop-py")

if PY_DIR not in sys.path:
    sys.path.insert(0, PY_DIR)

from zeroloop import DurableLoop, compute_idempotency_key, LoopState


def get_current_rss_kb() -> int:
    """Returns current process peak Resident Set Size (RSS) in KB."""
    if resource is None:
        return 0
    usage = resource.getrusage(resource.RUSAGE_SELF)
    if sys.platform == "darwin":
        return int(usage.ru_maxrss / 1024)
    return int(usage.ru_maxrss)


def _percentiles(values: List[float]):
    s = sorted(values)
    n = len(s)
    return (
        statistics.median(s),
        s[min(n - 1, int(n * 0.90))],
        s[min(n - 1, int(n * 0.99))],
    )


def run_benchmarks(iterations: int = 2000):
    iterations = max(2, int(iterations))
    steps_count = iterations // 2
    env_label = f"{platform.system()} {platform.machine()} | Python {platform.python_version()}"
    print("============================================================")
    print(f"🔄 ZeroLoop Micro-Benchmark Suite ({iterations:,} iterations)")
    print(f"🖥️  Environment: {env_label}")
    print("============================================================\n")

    initial_rss = get_current_rss_kb()
    print(f"📊 Baseline Process Memory (Peak RSS): {initial_rss:,} KB (~{initial_rss / 1024:.2f} MB)")

    temp_storage = tempfile.mkdtemp(prefix="zeroloop_bench_")

    try:
        # 1. Benchmark: Idempotency Key & Canonical Hashing
        sample_params = {
            "query": "SELECT * FROM telemetry WHERE status = 'FAILED' LIMIT 50",
            "database": "production_cluster_east",
            "timeout_seconds": 30,
            "retry_policy": {"max_retries": 3, "backoff": 1.5},
        }
        hash_latencies_us: List[float] = []
        for i in range(iterations):
            t0 = time.perf_counter()
            compute_idempotency_key(i, "database_query_tool", sample_params)
            hash_latencies_us.append((time.perf_counter() - t0) * 1_000_000)

        # 2. Benchmark: Journal Append & Cryptographic Hash Chaining
        loop = DurableLoop(loop_id="bench_loop_01", storage_dir=temp_storage, task_name="benchmarking")
        loop.start()

        append_latencies_us: List[float] = []
        for i in range(iterations):
            t0 = time.perf_counter()
            loop.record_thought(f"Step {i}: validating state invariants and bounds.")
            append_latencies_us.append((time.perf_counter() - t0) * 1_000_000)

        # 3. Benchmark: Full Step Lifecycle (Start -> Tool -> Complete with cost_usd)
        step_latencies_us: List[float] = []
        math_tool = lambda **kw: {"result": kw.get("expr")}
        for i in range(steps_count):
            t0 = time.perf_counter()
            loop.step_start(f"step_{i}", inputs={"counter": i})
            loop.execute_tool("eval_math", math_tool, {"expr": i * 2})
            loop.step_complete(outputs={"result": i * 2}, cost_usd=0.0001)
            step_latencies_us.append((time.perf_counter() - t0) * 1_000_000)

        loop.close()

        # Expected event count: LOOP_INIT (1) + START (1) + THOUGHT (iterations) + 5 * steps_count
        # (STEP_START + TOOL_CALL_START + TOOL_CALL_RESULT + COST_RECORDED + STEP_COMPLETE)
        expected_events = 2 + iterations + 5 * steps_count

        # 4. Benchmark: Unbounded Full-Chain Integrity Verification & Rehydration (20 runs)
        recovery_ms_samples: List[float] = []
        rehydrate_only_ms_samples: List[float] = []
        verified_events = 0
        final_events_len = 0
        final_state = None
        for r_idx in range(20):
            t0_r = time.perf_counter()
            rec = DurableLoop.load(loop_id="bench_loop_01", storage_dir=temp_storage, read_only=True)
            t1_rehydrate = time.perf_counter()
            is_valid, cnt, msg = rec.journal.verify_chain()
            t2_ver = time.perf_counter()
            if r_idx == 0:
                events = rec.journal.get_events(limit=None)
                final_events_len = len(events)
            rec.close()
            assert is_valid, f"Chain verification failed: {msg}"
            assert cnt == expected_events, f"Expected {expected_events} events, verified {cnt}"
            assert final_events_len == expected_events, f"Expected {expected_events} fetched events, got {final_events_len}"
            verified_events = cnt
            final_state = rec.state
            rehydrate_only_ms_samples.append((t1_rehydrate - t0_r) * 1000.0)
            recovery_ms_samples.append((t2_ver - t0_r) * 1000.0)

        hash_p50, hash_p90, hash_p99 = _percentiles(hash_latencies_us)
        hash_ops = 1_000_000 / hash_p50 if hash_p50 > 0 else 0

        append_p50, append_p90, append_p99 = _percentiles(append_latencies_us)
        append_ops = 1_000_000 / append_p50 if append_p50 > 0 else 0

        step_p50, step_p90, step_p99 = _percentiles(step_latencies_us)
        step_ops = 1_000_000 / step_p50 if step_p50 > 0 else 0

        rehyd_p50 = statistics.median(rehydrate_only_ms_samples)
        ver_p50, ver_p90, ver_p99 = _percentiles(recovery_ms_samples)
        ver_ops = 1000.0 / ver_p50 if ver_p50 > 0 else 0

        final_rss = get_current_rss_kb()

        print("------------------------------------------------------------")
        print("📈 Benchmark Results Summary")
        print("------------------------------------------------------------")
        print("Component: Idempotency Key & Canonical Hashing")
        print(f"  p50: {hash_p50:.2f} µs | p90: {hash_p90:.2f} µs | p99: {hash_p99:.2f} µs | {hash_ops:,.0f} ops/sec")
        print()
        print("Component: Cryptographic Journal Append (SHA-256 v2)")
        print(f"  p50: {append_p50:.2f} µs | p90: {append_p90:.2f} µs | p99: {append_p99:.2f} µs | {append_ops:,.0f} events/sec")
        print()
        print("Component: Complete Step Lifecycle (Start + Tool Call + Complete)")
        print(f"  p50: {step_p50:.2f} µs | p90: {step_p90:.2f} µs | p99: {step_p99:.2f} µs | {step_ops:,.0f} steps/sec")
        print()
        print(f"Component: Unbounded Rehydration + Full Chain Verification ({verified_events:,} events)")
        print(f"  Rehydrate-only p50: {rehyd_p50:.2f} ms | Rehydrate+Verify p50: {ver_p50:.2f} ms | p90: {ver_p90:.2f} ms | p99: {ver_p99:.2f} ms")
        print(f"  Throughput: {ver_ops:,.0f} full verifications/sec | Replay Status: {'✅ VALID' if final_state == LoopState.RUNNING else '❌ INVALID'}")
        print()
        print(f"🧠 Final Peak Memory (RSS): {final_rss:,} KB (~{final_rss / 1024:.2f} MB, Delta: +{final_rss - initial_rss:,} KB)")
        print("============================================================\n")

        print(f"📋 Markdown Summary Table ({env_label}):")
        print("| Operation | p50 Latency | p90 Latency | p99 Latency | Throughput |")
        print("| :--- | :---: | :---: | :---: | :---: |")
        print(f"| **Canonical Idempotency Hashing** | **{hash_p50:.1f} µs** | {hash_p90:.1f} µs | {hash_p99:.1f} µs | **~{hash_ops:,.0f} ops/sec** |")
        print(f"| **Cryptographic Journal Append (v2)** | **{append_p50:.1f} µs** | {append_p90:.1f} µs | {append_p99:.1f} µs | **~{append_ops:,.0f} events/sec** |")
        print(f"| **Complete Step Lifecycle** | **{step_p50:.1f} µs** | {step_p90:.1f} µs | {step_p99:.1f} µs | **~{step_ops:,.0f} steps/sec** |")
        print(f"| **Rehydration ({verified_events:,} events, read-only)** | **{rehyd_p50:.2f} ms** | — | — | **~{1000.0/rehyd_p50:,.0f} loads/sec** |")
        print(f"| **Full Rehydration + Chain Verification ({verified_events:,} events)** | **{ver_p50:.2f} ms** | {ver_p90:.2f} ms | {ver_p99:.2f} ms | **~{ver_ops:,.0f} audits/sec** |")

    finally:
        shutil.rmtree(temp_storage, ignore_errors=True)


if __name__ == "__main__":
    run_benchmarks()
