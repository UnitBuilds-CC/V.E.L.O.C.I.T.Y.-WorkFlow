"""
Targeted Head-to-Head: Velocity vs Temporal
Uses reduced counts for heavy Temporal workloads to get complete results.
"""

import time
import json
import sys
import statistics
from dataclasses import dataclass, asdict
from typing import List, Optional
from datetime import datetime
import concurrent.futures

import requests

VELOCITY_URL = "http://localhost:7246"
TEMPORAL_URL = "http://localhost:8090"

@dataclass
class WorkloadResult:
    name: str
    engine: str
    total_ops: int
    success_ops: int
    failed_ops: int
    ops_per_sec: float
    p50_us: float
    p99_us: float
    mean_us: float
    min_us: float
    max_us: float
    error_rate_pct: float
    wall_time_s: float

@dataclass
class WorkloadDef:
    name: str
    description: str
    endpoint: str
    body: Optional[dict]
    count: int
    concurrency: int
    is_payload: bool = False

WORKLOADS = [
    WorkloadDef("simple_workflow", "Start -> 10 durable steps -> complete",
                "/bench/simple_workflow", None, 20, 5),
    WorkloadDef("multi_step_50", "Start -> 50 durable steps -> complete",
                "/bench/multi_step", {"steps": 50}, 10, 2),
    WorkloadDef("signal_storm_20", "Start -> 20 signals -> 20 steps -> complete",
                "/bench/signal_storm", {"num_signals": 20}, 5, 1),
    WorkloadDef("activity_scheduling", "Schedule 50 activities",
                "/bench/activity_scheduling", None, 10, 2),
    WorkloadDef("stateful_ops", "Write + read stateful operations",
                "/bench/stateful", None, 5, 1),
    WorkloadDef("payload_1kb", "1KB payload roundtrip through workflow",
                "/bench/payload", None, 20, 5, is_payload=True),
    WorkloadDef("concurrent_10", "10 concurrent activities",
                "/bench/concurrent", None, 10, 2),
    WorkloadDef("durable_promise", "Durable promise workflow",
                "/bench/durable_promise", None, 10, 2),
]


def run_workload(engine_name, base_url, wl):
    latencies = []
    success = 0
    fail = 0
    session = requests.Session()
    session.headers.update({"Content-Type": "application/json"})

    wall_start = time.time()

    for batch_start in range(0, wl.count, wl.concurrency):
        batch_end = min(batch_start + wl.concurrency, wl.count)
        batch_size = batch_end - batch_start
        futures = []

        with concurrent.futures.ThreadPoolExecutor(max_workers=batch_size) as executor:
            for _ in range(batch_size):
                t0 = time.perf_counter()
                if wl.body:
                    fut = executor.submit(session.post, f"{base_url}{wl.endpoint}",
                                         json=wl.body, timeout=600)
                elif wl.is_payload:
                    fut = executor.submit(session.post, f"{base_url}{wl.endpoint}",
                                         data="x" * 1024, timeout=600)
                else:
                    fut = executor.submit(session.post, f"{base_url}{wl.endpoint}",
                                         timeout=600)
                futures.append((fut, t0))

            for fut, t0 in futures:
                try:
                    resp = fut.result()
                    elapsed_us = (time.perf_counter() - t0) * 1_000_000
                    if resp.status_code == 200:
                        success += 1
                        latencies.append(elapsed_us)
                    else:
                        fail += 1
                        print(f"    [{engine_name}] HTTP {resp.status_code}: {resp.text[:100]}")
                except Exception as e:
                    fail += 1
                    print(f"    [{engine_name}] Error: {e}")

    wall_time = time.time() - wall_start

    if not latencies:
        return WorkloadResult(wl.name, engine_name, wl.count, 0, wl.count,
                            0, 0, 0, 0, 0, 0, 100.0, wall_time)

    latencies.sort()
    n = len(latencies)
    return WorkloadResult(
        wl.name, engine_name, wl.count, success, fail,
        success / wall_time if wall_time > 0 else 0,
        latencies[n * 50 // 100],
        latencies[min(n * 99 // 100, n - 1)],
        statistics.mean(latencies),
        latencies[0], latencies[-1],
        fail / (success + fail) * 100 if (success + fail) > 0 else 0,
        wall_time,
    )


def main():
    print("=" * 70)
    print("  HEAD-TO-HEAD: Velocity Server vs Temporal (Targeted)")
    print("=" * 70)

    # Health checks
    for name, url in [("Velocity", VELOCITY_URL), ("Temporal", TEMPORAL_URL)]:
        r = requests.get(f"{url}/health", timeout=5)
        print(f"  {name}: {r.json()['status']} ({r.json()['persistence']})")

    # Warmup
    print("\nWarmup...")
    for i in range(3):
        requests.post(f"{VELOCITY_URL}/bench/simple_workflow", timeout=30)
    for i in range(2):
        requests.post(f"{TEMPORAL_URL}/bench/simple_workflow", timeout=120)
    print("  Done")

    # Run benchmarks
    v_results = []
    t_results = []

    for wl in WORKLOADS:
        print(f"\n--- {wl.name} ({wl.description}) ---")
        print(f"  Count={wl.count}, Concurrency={wl.concurrency}")

        print(f"  Velocity...", end="", flush=True)
        vr = run_workload("Velocity", VELOCITY_URL, wl)
        print(f" {vr.ops_per_sec:.1f} ops/s, p50={vr.p50_us/1000:.1f}ms, p99={vr.p99_us/1000:.1f}ms, ok={vr.success_ops}/{vr.total_ops}")
        v_results.append(vr)

        print(f"  Temporal...", end="", flush=True)
        tr = run_workload("Temporal", TEMPORAL_URL, wl)
        if tr.success_ops > 0:
            print(f" {tr.ops_per_sec:.1f} ops/s, p50={tr.p50_us/1000:.1f}ms, p99={tr.p99_us/1000:.1f}ms, ok={tr.success_ops}/{tr.total_ops}")
            ratio = vr.ops_per_sec / tr.ops_per_sec if tr.ops_per_sec > 0 else float('inf')
            print(f"  => Velocity is {ratio:.1f}x faster")
        else:
            print(f" FAILED ({tr.failed_ops} errors in {tr.wall_time_s:.1f}s)")
            print(f"  => Velocity wins (Temporal could not complete)")
        t_results.append(tr)

    # Build report
    print("\n" + "=" * 70)
    print("  RESULTS SUMMARY")
    print("=" * 70)
    print(f"\n{'Workload':<25} {'Velocity ops/s':>14} {'Temporal ops/s':>14} {'Ratio':>8} {'V p50':>10} {'T p50':>10}")
    print("-" * 85)

    for vr, tr in zip(v_results, t_results):
        ratio_str = f"{vr.ops_per_sec/tr.ops_per_sec:.1f}x" if tr.ops_per_sec > 0 else "inf"
        v_p50 = f"{vr.p50_us/1000:.0f}ms" if vr.p50_us > 1000 else f"{vr.p50_us:.0f}us"
        t_p50 = f"{tr.p50_us/1000:.0f}ms" if tr.p50_us > 1000 else f"{tr.p50_us:.0f}us"
        print(f"{vr.name:<25} {vr.ops_per_sec:>14.1f} {tr.ops_per_sec:>14.1f} {ratio_str:>8} {v_p50:>10} {t_p50:>10}")

    # Averages (only for workloads where both succeeded)
    both_ok = [(vr, tr) for vr, tr in zip(v_results, t_results) if vr.success_ops > 0 and tr.success_ops > 0]
    if both_ok:
        v_avg = statistics.mean([vr.ops_per_sec for vr, _ in both_ok])
        t_avg = statistics.mean([tr.ops_per_sec for _, tr in both_ok])
        vp50_avg = statistics.mean([vr.p50_us for vr, _ in both_ok])
        tp50_avg = statistics.mean([tr.p50_us for _, tr in both_ok])
        print("-" * 85)
        print(f"{'AVERAGE (both ok)':<25} {v_avg:>14.1f} {t_avg:>14.1f} {v_avg/t_avg:>7.1f}x {vp50_avg/1000:>9.0f}ms {tp50_avg/1000:>9.0f}ms")
        print(f"\n  Velocity total success: {sum(v.success_ops for v in v_results)}/{sum(v.total_ops for v in v_results)}")
        print(f"  Temporal total success:  {sum(t.success_ops for t in t_results)}/{sum(t.total_ops for t in t_results)}")

    # Save JSON
    json_data = {
        "timestamp": datetime.now().isoformat(),
        "velocity": [asdict(r) for r in v_results],
        "temporal": [asdict(r) for r in t_results],
    }
    with open("head_to_head_targeted.json", "w") as f:
        json.dump(json_data, f, indent=2)
    print(f"\nJSON saved to head_to_head_targeted.json")


if __name__ == "__main__":
    main()
