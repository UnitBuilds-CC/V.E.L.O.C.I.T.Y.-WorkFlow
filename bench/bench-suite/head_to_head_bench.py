"""
Head-to-Head Benchmark: Velocity Server vs Temporal

Runs equivalent workloads against both engines and produces a comparison report.
Both engines run with real persistence (Velocity: WAL, Temporal: PostgreSQL).

Usage:
    python head_to_head_bench.py [--quick | --standard | --stress]
"""

import time
import json
import sys
import statistics
import argparse
from dataclasses import dataclass, field, asdict
from typing import List, Optional
from datetime import datetime

import requests

# ─── Configuration ────────────────────────────────────────────────────────────

VELOCITY_URL = "http://localhost:7246"
TEMPORAL_URL = "http://localhost:8090"

# Workload profiles
PROFILES = {
    "quick": {"count_mult": 0.2, "warmup": 2, "desc": "Quick validation"},
    "standard": {"count_mult": 1.0, "warmup": 5, "desc": "Standard benchmark"},
    "stress": {"count_mult": 3.0, "warmup": 10, "desc": "Stress test"},
}

# ─── Data Types ───────────────────────────────────────────────────────────────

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
    p999_us: float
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
    method: str = "POST"
    body: Optional[dict] = None
    count: int = 50
    concurrency: int = 1

# ─── Workload Definitions ─────────────────────────────────────────────────────

def get_workloads(count_mult: float) -> List[WorkloadDef]:
    return [
        WorkloadDef(
            name="simple_workflow",
            description="Start → 10 durable steps → complete",
            endpoint="/bench/simple_workflow",
            count=max(1, int(50 * count_mult)),
            concurrency=5,
        ),
        WorkloadDef(
            name="multi_step_100",
            description="Start → 100 durable steps → complete",
            endpoint="/bench/multi_step",
            body={"steps": 100},
            count=max(1, int(20 * count_mult)),
            concurrency=2,
        ),
        WorkloadDef(
            name="signal_storm_50",
            description="Start → 50 signals → 50 steps → complete",
            endpoint="/bench/signal_storm",
            body={"num_signals": 50},
            count=max(1, int(20 * count_mult)),
            concurrency=2,
        ),
        WorkloadDef(
            name="activity_scheduling",
            description="Schedule 100 activities (query-like)",
            endpoint="/bench/activity_scheduling",
            count=max(1, int(20 * count_mult)),
            concurrency=2,
        ),
        WorkloadDef(
            name="stateful_ops",
            description="Write + read stateful operations",
            endpoint="/bench/stateful",
            count=max(1, int(30 * count_mult)),
            concurrency=3,
        ),
        WorkloadDef(
            name="payload_1kb",
            description="1KB payload roundtrip through workflow",
            endpoint="/bench/payload",
            count=max(1, int(50 * count_mult)),
            concurrency=5,
        ),
        WorkloadDef(
            name="concurrent_10",
            description="10 concurrent activities in workflow",
            endpoint="/bench/concurrent",
            count=max(1, int(30 * count_mult)),
            concurrency=3,
        ),
        WorkloadDef(
            name="durable_promise",
            description="Durable promise with attributes",
            endpoint="/bench/durable_promise",
            count=max(1, int(30 * count_mult)),
            concurrency=3,
        ),
    ]

# ─── Benchmark Engine ─────────────────────────────────────────────────────────

def run_workload(engine_name: str, base_url: str, workload: WorkloadDef) -> WorkloadResult:
    """Run a workload against an engine and collect latency samples."""
    latencies: List[float] = []
    success = 0
    fail = 0

    session = requests.Session()
    session.headers.update({"Content-Type": "application/json"})
    adapter = requests.adapters.HTTPAdapter(
        pool_connections=workload.concurrency * 2,
        pool_maxsize=workload.concurrency * 2,
    )
    session.mount("http://", adapter)

    wall_start = time.time()

    for batch_start in range(0, workload.count, workload.concurrency):
        batch_end = min(batch_start + workload.concurrency, workload.count)
        batch_size = batch_end - batch_start

        # Fire batch concurrently using threads
        import concurrent.futures
        futures = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=batch_size) as executor:
            for _ in range(batch_size):
                t0 = time.perf_counter()
                if workload.body:
                    fut = executor.submit(
                        session.post,
                        f"{base_url}{workload.endpoint}",
                        json=workload.body,
                        timeout=360,
                    )
                elif workload.name == "payload_1kb":
                    payload = "x" * 1024
                    fut = executor.submit(
                        session.post,
                        f"{base_url}{workload.endpoint}",
                        data=payload,
                        timeout=360,
                    )
                else:
                    fut = executor.submit(
                        session.post,
                        f"{base_url}{workload.endpoint}",
                        timeout=360,
                    )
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
                except Exception:
                    fail += 1

    wall_time = time.time() - wall_start

    if not latencies:
        return WorkloadResult(
            name=workload.name, engine=engine_name,
            total_ops=workload.count, success_ops=0, failed_ops=workload.count,
            ops_per_sec=0, p50_us=0, p99_us=0, p999_us=0,
            mean_us=0, min_us=0, max_us=0,
            error_rate_pct=100.0, wall_time_s=wall_time,
        )

    latencies.sort()
    n = len(latencies)

    return WorkloadResult(
        name=workload.name,
        engine=engine_name,
        total_ops=workload.count,
        success_ops=success,
        failed_ops=fail,
        ops_per_sec=success / wall_time if wall_time > 0 else 0,
        p50_us=latencies[n * 50 // 100],
        p99_us=latencies[min(n * 99 // 100, n - 1)],
        p999_us=latencies[min(n * 999 // 1000, n - 1)],
        mean_us=statistics.mean(latencies),
        min_us=latencies[0],
        max_us=latencies[-1],
        error_rate_pct=fail / (success + fail) * 100 if (success + fail) > 0 else 0,
        wall_time_s=wall_time,
    )


def warmup(engine_name: str, base_url: str, count: int = 3):
    """Warm up the engine with a few requests."""
    print(f"  Warming up {engine_name} ({count} requests)...")
    for i in range(count):
        try:
            r = requests.post(f"{base_url}/bench/simple_workflow", timeout=120)
            if r.status_code == 200:
                print(f"    Warmup {i+1}/{count}: OK")
            else:
                print(f"    Warmup {i+1}/{count}: FAIL ({r.status_code})")
        except Exception as e:
            print(f"    Warmup {i+1}/{count}: ERROR ({e})")


# ─── Report Generation ────────────────────────────────────────────────────────

def format_comparison_table(velocity_results: List[WorkloadResult],
                            temporal_results: List[WorkloadResult]) -> str:
    """Format a markdown comparison table."""
    lines = []
    lines.append("# Velocity Server vs Temporal — Head-to-Head Benchmark")
    lines.append("")
    lines.append(f"**Date:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    lines.append(f"**Velocity:** {VELOCITY_URL} (Rust + axum + WorkflowEngine + WAL)")
    lines.append(f"**Temporal:** {TEMPORAL_URL} (FastAPI + Temporal Worker + PostgreSQL)")
    lines.append("")

    # Summary table
    lines.append("## Summary")
    lines.append("")
    lines.append("| Workload | Velocity ops/s | Temporal ops/s | Velocity Ratio | Velocity p50 | Temporal p50 | Latency Ratio |")
    lines.append("|----------|---------------|----------------|----------------|--------------|--------------|---------------|")

    for vr, tr in zip(velocity_results, temporal_results):
        if tr.ops_per_sec > 0:
            throughput_ratio = vr.ops_per_sec / tr.ops_per_sec
        else:
            throughput_ratio = float('inf')
        if vr.p50_us > 0:
            latency_ratio = tr.p50_us / vr.p50_us
        else:
            latency_ratio = float('inf')

        lines.append(
            f"| {vr.name} | {vr.ops_per_sec:.1f} | {tr.ops_per_sec:.1f} | "
            f"{throughput_ratio:.1f}x | {vr.p50_us:.0f}µs | {tr.p50_us:.0f}µs | "
            f"{latency_ratio:.0f}x |"
        )

    lines.append("")

    # Detailed per-workload comparison
    lines.append("## Detailed Results")
    lines.append("")

    for vr, tr in zip(velocity_results, temporal_results):
        lines.append(f"### {vr.name}")
        lines.append(f"*{vr.description if hasattr(vr, 'description') else ''}*")
        lines.append("")
        lines.append("| Metric | Velocity | Temporal |")
        lines.append("|--------|----------|----------|")
        lines.append(f"| ops/sec | {vr.ops_per_sec:.1f} | {tr.ops_per_sec:.1f} |")
        lines.append(f"| p50 latency | {vr.p50_us:.0f}µs | {tr.p50_us:.0f}µs |")
        lines.append(f"| p99 latency | {vr.p99_us:.0f}µs | {tr.p99_us:.0f}µs |")
        lines.append(f"| p999 latency | {vr.p999_us:.0f}µs | {tr.p999_us:.0f}µs |")
        lines.append(f"| mean latency | {vr.mean_us:.0f}µs | {tr.mean_us:.0f}µs |")
        lines.append(f"| min latency | {vr.min_us:.0f}µs | {tr.min_us:.0f}µs |")
        lines.append(f"| max latency | {vr.max_us:.0f}µs | {tr.max_us:.0f}µs |")
        lines.append(f"| success/fail | {vr.success_ops}/{vr.failed_ops} | {tr.success_ops}/{tr.failed_ops} |")
        lines.append(f"| wall time | {vr.wall_time_s:.2f}s | {tr.wall_time_s:.2f}s |")
        lines.append("")

    # Overall summary
    v_avg_ops = statistics.mean([r.ops_per_sec for r in velocity_results]) if velocity_results else 0
    t_avg_ops = statistics.mean([r.ops_per_sec for r in temporal_results]) if temporal_results else 0
    v_avg_p50 = statistics.mean([r.p50_us for r in velocity_results]) if velocity_results else 0
    t_avg_p50 = statistics.mean([r.p50_us for r in temporal_results]) if temporal_results else 0

    lines.append("## Overall")
    lines.append("")
    lines.append(f"| Metric | Velocity | Temporal | Ratio |")
    lines.append(f"|--------|----------|----------|-------|")
    lines.append(f"| Avg ops/sec | {v_avg_ops:.1f} | {t_avg_ops:.1f} | {v_avg_ops/t_avg_ops:.1f}x |" if t_avg_ops > 0 else f"| Avg ops/sec | {v_avg_ops:.1f} | {t_avg_ops:.1f} | ∞ |")
    lines.append(f"| Avg p50 latency | {v_avg_p50:.0f}µs | {t_avg_p50:.0f}µs | {t_avg_p50/v_avg_p50:.0f}x |" if v_avg_p50 > 0 else "")
    lines.append("")

    return "\n".join(lines)


# ─── Main ─────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Head-to-head: Velocity vs Temporal")
    parser.add_argument("--profile", choices=["quick", "standard", "stress"], default="quick")
    parser.add_argument("--output", type=str, default=None, help="Output file path")
    args = parser.parse_args()

    profile = PROFILES[args.profile]
    workloads = get_workloads(profile["count_mult"])

    print("=" * 70)
    print("  HEAD-TO-HEAD BENCHMARK: Velocity Server vs Temporal")
    print(f"  Profile: {args.profile} ({profile['desc']})")
    print(f"  Workloads: {len(workloads)}")
    print(f"  Velocity: {VELOCITY_URL}")
    print(f"  Temporal: {TEMPORAL_URL}")
    print("=" * 70)
    print()

    # Health checks
    print("Checking engine health...")
    try:
        r = requests.get(f"{VELOCITY_URL}/health", timeout=5)
        print(f"  Velocity: {r.json()}")
    except Exception as e:
        print(f"  Velocity: FAILED — {e}")
        sys.exit(1)

    try:
        r = requests.get(f"{TEMPORAL_URL}/health", timeout=5)
        print(f"  Temporal: {r.json()}")
    except Exception as e:
        print(f"  Temporal: FAILED — {e}")
        sys.exit(1)

    print()

    # Warmup
    warmup("Velocity", VELOCITY_URL, profile["warmup"])
    warmup("Temporal", TEMPORAL_URL, min(profile["warmup"], 3))  # Less warmup for Temporal (it's slow)
    print()

    # Run benchmarks
    velocity_results: List[WorkloadResult] = []
    temporal_results: List[WorkloadResult] = []

    for wl in workloads:
        print(f"--- {wl.name}: {wl.description} ---")
        print(f"  Count={wl.count}, Concurrency={wl.concurrency}")

        # Velocity
        print(f"  Running Velocity...", end="", flush=True)
        vr = run_workload("Velocity", VELOCITY_URL, wl)
        print(f" {vr.ops_per_sec:.1f} ops/s, p50={vr.p50_us:.0f}µs, p99={vr.p99_us:.0f}µs, errors={vr.failed_ops}")
        velocity_results.append(vr)

        # Temporal
        print(f"  Running Temporal...", end="", flush=True)
        tr = run_workload("Temporal", TEMPORAL_URL, wl)
        print(f" {tr.ops_per_sec:.1f} ops/s, p50={tr.p50_us:.0f}µs, p99={tr.p99_us:.0f}µs, errors={tr.failed_ops}")
        temporal_results.append(tr)

        # Ratio
        if tr.ops_per_sec > 0:
            ratio = vr.ops_per_sec / tr.ops_per_sec
            print(f"  → Velocity is {ratio:.1f}x faster")
        else:
            print(f"  → Temporal produced no results")
        print()

    # Generate report
    report = format_comparison_table(velocity_results, temporal_results)
    print("\n" + report)

    # Save results
    output_path = args.output or f"head_to_head_results_{args.profile}.md"
    with open(output_path, "w") as f:
        f.write(report)
    print(f"\nResults saved to {output_path}")

    # Also save JSON for programmatic access
    json_path = output_path.replace(".md", ".json")
    json_data = {
        "timestamp": datetime.now().isoformat(),
        "profile": args.profile,
        "velocity_url": VELOCITY_URL,
        "temporal_url": TEMPORAL_URL,
        "velocity_results": [asdict(r) for r in velocity_results],
        "temporal_results": [asdict(r) for r in temporal_results],
    }
    with open(json_path, "w") as f:
        json.dump(json_data, f, indent=2)
    print(f"JSON results saved to {json_path}")


if __name__ == "__main__":
    main()
