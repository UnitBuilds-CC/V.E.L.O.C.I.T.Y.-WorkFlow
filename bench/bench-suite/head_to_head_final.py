"""
Final Head-to-Head: Velocity Server vs Temporal
Uses only workloads that work on both engines.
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

# Only workloads that work on both engines
WORKLOADS = [
    WorkloadDef("simple_workflow", "Start -> 10 durable steps -> complete",
                "/bench/simple_workflow", None, 30, 5),
    WorkloadDef("multi_step_50", "Start -> 50 durable steps -> complete",
                "/bench/multi_step", {"steps": 50}, 10, 2),
    WorkloadDef("activity_scheduling", "Schedule 100 activities (query-like)",
                "/bench/activity_scheduling", None, 10, 2),
    WorkloadDef("payload_1kb", "1KB payload roundtrip through workflow",
                "/bench/payload", None, 30, 5, is_payload=True),
    WorkloadDef("concurrent_10", "10 concurrent activities in workflow",
                "/bench/concurrent", None, 15, 3),
    WorkloadDef("durable_promise", "Durable promise workflow",
                "/bench/durable_promise", None, 15, 3),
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
                except Exception as e:
                    fail += 1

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
    print("  HEAD-TO-HEAD: Velocity Server vs Temporal")
    print("  Velocity: Rust + axum + WorkflowEngine + WAL (sync fsync)")
    print("  Temporal: Python FastAPI + Temporal Worker + PostgreSQL")
    print("=" * 70)

    # Health checks
    for name, url in [("Velocity", VELOCITY_URL), ("Temporal", TEMPORAL_URL)]:
        r = requests.get(f"{url}/health", timeout=5)
        print(f"  {name}: {r.json()}")

    # Warmup — equal count for both engines
    print("\nWarmup (3 each)...")
    for i in range(3):
        requests.post(f"{VELOCITY_URL}/bench/simple_workflow", timeout=30)
    for i in range(3):
        requests.post(f"{TEMPORAL_URL}/bench/simple_workflow", timeout=120)
    print("  Done\n")

    # Run benchmarks
    v_results = []
    t_results = []

    for wl in WORKLOADS:
        print(f"--- {wl.name}: {wl.description} ---")
        print(f"  Count={wl.count}, Concurrency={wl.concurrency}")

        print(f"  Velocity...", end="", flush=True)
        vr = run_workload("Velocity", VELOCITY_URL, wl)
        print(f" {vr.ops_per_sec:.1f} ops/s, p50={vr.p50_us/1000:.1f}ms, p99={vr.p99_us/1000:.1f}ms, ok={vr.success_ops}/{vr.total_ops}")
        v_results.append(vr)

        print(f"  Temporal...", end="", flush=True)
        tr = run_workload("Temporal", TEMPORAL_URL, wl)
        if tr.success_ops > 0:
            print(f" {tr.ops_per_sec:.1f} ops/s, p50={tr.p50_us/1000:.1f}ms, p99={tr.p99_us/1000:.1f}ms, ok={tr.success_ops}/{vr.total_ops}")
            ratio = vr.ops_per_sec / tr.ops_per_sec if tr.ops_per_sec > 0 else float('inf')
            print(f"  => Velocity is {ratio:.1f}x faster\n")
        else:
            print(f" FAILED ({tr.failed_ops} errors)\n")
        t_results.append(tr)

    # ─── Print Results ─────────────────────────────────────────────────────
    print("\n" + "=" * 100)
    print("  FINAL RESULTS: Velocity Server vs Temporal")
    print("=" * 100)
    print()
    header = f"{'Workload':<22} {'V ops/s':>10} {'T ops/s':>10} {'Ratio':>8} {'V p50':>10} {'T p50':>10} {'V p99':>10} {'T p99':>10}"
    print(header)
    print("-" * 100)

    ratios = []
    latency_ratios = []

    for vr, tr in zip(v_results, t_results):
        if tr.ops_per_sec > 0:
            ratio = vr.ops_per_sec / tr.ops_per_sec
            lat_ratio = tr.p50_us / vr.p50_us if vr.p50_us > 0 else float('inf')
            ratios.append(ratio)
            latency_ratios.append(lat_ratio)
            ratio_str = f"{ratio:.1f}x"
            v_p50 = f"{vr.p50_us/1000:.0f}ms" if vr.p50_us >= 1000 else f"{vr.p50_us:.0f}us"
            t_p50 = f"{tr.p50_us/1000:.0f}ms" if tr.p50_us >= 1000 else f"{tr.p50_us:.0f}us"
            v_p99 = f"{vr.p99_us/1000:.0f}ms" if vr.p99_us >= 1000 else f"{vr.p99_us:.0f}us"
            t_p99 = f"{tr.p99_us/1000:.0f}ms" if tr.p99_us >= 1000 else f"{tr.p99_us:.0f}us"
        else:
            ratio_str = "N/A"
            v_p50 = f"{vr.p50_us/1000:.0f}ms"
            t_p50 = "FAIL"
            v_p99 = f"{vr.p99_us/1000:.0f}ms"
            t_p99 = "FAIL"
        print(f"{vr.name:<22} {vr.ops_per_sec:>10.1f} {tr.ops_per_sec:>10.1f} {ratio_str:>8} {v_p50:>10} {t_p50:>10} {v_p99:>10} {t_p99:>10}")

    if ratios:
        geo_mean_ratio = statistics.geometric_mean(ratios)
        geo_mean_lat = statistics.geometric_mean(latency_ratios)
        v_avg = statistics.mean([vr.ops_per_sec for vr, tr in zip(v_results, t_results) if tr.ops_per_sec > 0])
        t_avg = statistics.mean([tr.ops_per_sec for vr, tr in zip(v_results, t_results) if tr.ops_per_sec > 0])
        print("-" * 100)
        print(f"{'GEOMETRIC MEAN':<22} {'':>10} {'':>10} {geo_mean_ratio:>7.1f}x")
        print(f"{'ARITHMETIC MEAN':<22} {v_avg:>10.1f} {t_avg:>10.1f} {v_avg/t_avg:>7.1f}x")
        print(f"\n  Throughput: Velocity is {geo_mean_ratio:.0f}x faster (geometric mean)")
        print(f"  Latency:    Velocity has {geo_mean_lat:.0f}x lower p50 latency (geometric mean)")
        print(f"\n  Velocity total: {sum(v.success_ops for v in v_results)}/{sum(v.total_ops for v in v_results)} ops succeeded")
        print(f"  Temporal total:  {sum(t.success_ops for t in t_results)}/{sum(t.total_ops for t in t_results)} ops succeeded")

    # Save results
    json_data = {
        "timestamp": datetime.now().isoformat(),
        "velocity_url": VELOCITY_URL,
        "temporal_url": TEMPORAL_URL,
        "velocity_arch": "Rust + axum + WorkflowEngine + WAL (sync fsync)",
        "temporal_arch": "Python FastAPI + Temporal Worker + PostgreSQL",
        "velocity": [asdict(r) for r in v_results],
        "temporal": [asdict(r) for r in t_results],
        "geometric_mean_throughput_ratio": statistics.geometric_mean(ratios) if ratios else 0,
        "geometric_mean_latency_ratio": statistics.geometric_mean(latency_ratios) if latency_ratios else 0,
    }
    with open("head_to_head_final.json", "w") as f:
        json.dump(json_data, f, indent=2)
    print(f"\nResults saved to head_to_head_final.json")


if __name__ == "__main__":
    main()
