#!/usr/bin/env python3
"""
Comprehensive Durable Execution Benchmark
==========================================
Runs fair head-to-head comparisons with full durability enabled:

  1. Velocity Server (WAL fsync)     vs  Temporal (PG-backed)
  2. Velocity Classic (WAL fsync)    vs  Restate (durable journal)
  3. Velocity Embedded (PG dual)     vs  DBOS (PG)

Collects:
  - Throughput (ops/s)
  - Latency percentiles (p50, p99, p999, mean, min, max)
  - Memory usage (RSS via docker stats — per-container and per-stack)
  - Peak memory during benchmark
  - Storage footprint (WAL size, PG DB size, container layer)
  - Error rate

All engines run with FULL durability:
  - Velocity: sync_steps=0 (fsync every step)
  - Temporal: PostgreSQL persistence
  - DBOS: PostgreSQL journal
  - Restate: durable journal (built-in)

Usage:
  python run_comprehensive_bench.py [--iterations 50] [--warmup 5]
  python run_comprehensive_bench.py --pair velocity_temporal
  python run_comprehensive_bench.py --skip-build
"""

import asyncio
import aiohttp
import time
import json
import sys
import os
import argparse
import platform
import subprocess
import statistics
import threading
from dataclasses import dataclass, field, asdict
from typing import Optional, Dict, List, Any
from datetime import datetime, timezone

# ─── Comparison Pairs ────────────────────────────────────────────────────────

COMPARISON_PAIRS = {
    "velocity_temporal": {
        "label": "Velocity Server vs Temporal",
        "services": {
            "Velocity Server": {
                "url": "http://localhost:7234",
                "containers": ["bench-velocity-runtime"],
                "health_path": "/health",
                "is_restate": False,
            },
            "Temporal": {
                "url": "http://localhost:8083",
                "containers": ["bench-temporal-server", "bench-temporal-service"],
                "health_path": "/health",
                "is_restate": False,
            },
        },
    },
    "velocity_restate": {
        "label": "Velocity Classic vs Restate",
        "services": {
            "Velocity Classic": {
                "url": "http://localhost:18083",
                "containers": ["bench-velocity-classic"],
                "health_path": "/health",
                "is_restate": False,
            },
            "Restate": {
                "url": "http://localhost:8082",
                "containers": ["bench-restate-server", "bench-restate-service"],
                "health_path": None,  # Restate health is on admin API
                "health_url_override": "http://localhost:9082/health",
                "is_restate": True,
            },
        },
    },
    "velocity_dbos": {
        "label": "Velocity Embedded vs DBOS",
        "services": {
            "Velocity Embedded": {
                "url": "http://localhost:18082",
                "containers": ["bench-velocity-embedded"],
                "health_path": "/health",
                "is_restate": False,
            },
            "DBOS": {
                "url": "http://localhost:8081",
                "containers": ["bench-dbos-service"],
                "health_path": "/health",
                "is_restate": False,
            },
        },
    },
}

# ─── Workload Definitions ────────────────────────────────────────────────────

@dataclass
class Workload:
    name: str
    description: str
    path: str
    payload: dict
    ops: int  # number of operations per timed run

WORKLOADS = [
    Workload("simple_workflow", "10 durable steps with SHA-256 compute", "/bench/simple_workflow", {}, 50),
    Workload("cold_start", "Single durable operation", "/bench/cold_start", {}, 50),
    Workload("echo", "Payload roundtrip (no durable state)", "/bench/echo", {"data": "x" * 256}, 50),
    Workload("multi_step", "100 sequential durable steps", "/bench/multi_step", {"steps": 100}, 20),
    Workload("signal_storm", "50 signal processing steps", "/bench/signal_storm", {"num_signals": 50}, 20),
    Workload("durable_promise", "Set + get durable value", "/bench/durable_promise", {}, 50),
    Workload("concurrent", "10 concurrent durable operations", "/bench/concurrent", {"id": 0}, 30),
]

# Restate URL mappings (keyed virtual objects)
RESTATE_URL_MAP = {
    "simple_workflow": lambda i: f"/bench/sw_{i}/simple",
    "cold_start":      lambda i: f"/bench/cs_{i}/coldStart",
    "echo":            lambda i: f"/bench/e_{i}/echo",
    "multi_step":      lambda i: f"/bench/ms_{i}/multiStep",
    "signal_storm":    lambda i: f"/bench/ss_{i}/signalStorm",
    "durable_promise": lambda i: f"/bench/dp_{i}/durablePromise",
    "concurrent":      lambda i: f"/concurrent_bench/c_{i}/execute",
}


# ─── Memory Tracking ─────────────────────────────────────────────────────────

def get_docker_container_memory(container_name: str) -> Optional[float]:
    """Get current memory usage (RSS) of a Docker container in MB via docker stats."""
    try:
        result = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", container_name],
            capture_output=True, text=True, timeout=10,
        )
        if result.returncode != 0:
            return None
        output = result.stdout.strip()
        if not output or "N/A" in output:
            return None
        # Parse "123.4MiB / 2GiB" format
        parts = output.split("/")
        mem_str = parts[0].strip()
        if mem_str.endswith("MiB"):
            return float(mem_str.replace("MiB", "").strip())
        elif mem_str.endswith("GiB"):
            return float(mem_str.replace("GiB", "").strip()) * 1024
        elif mem_str.endswith("KiB"):
            return float(mem_str.replace("KiB", "").strip()) / 1024
        elif mem_str.endswith("B"):
            return float(mem_str.replace("B", "").strip()) / (1024 * 1024)
        return None
    except Exception:
        return None


def get_stack_memory(container_names: List[str]) -> Dict[str, float]:
    """Get memory for each container and total stack memory."""
    per_container = {}
    total = 0.0
    for name in container_names:
        mem = get_docker_container_memory(name)
        if mem is not None:
            per_container[name] = round(mem, 1)
            total += mem
        else:
            per_container[name] = -1
    return {"per_container_mb": per_container, "total_mb": round(total, 1)}


class MemorySampler:
    """Background thread that samples container memory every N seconds."""

    def __init__(self, container_names: List[str], interval_s: float = 2.0):
        self.container_names = container_names
        self.interval_s = interval_s
        self.samples: List[Dict[str, float]] = []
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self):
        self._thread = threading.Thread(target=self._sample_loop, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)

    def _sample_loop(self):
        while not self._stop.is_set():
            sample = {}
            for name in self.container_names:
                mem = get_docker_container_memory(name)
                if mem is not None:
                    sample[name] = mem
            if sample:
                self.samples.append(sample)
            self._stop.wait(self.interval_s)

    @property
    def peak_per_container(self) -> Dict[str, float]:
        peaks = {}
        for name in self.container_names:
            vals = [s.get(name, 0) for s in self.samples if name in s]
            peaks[name] = round(max(vals), 1) if vals else -1
        return peaks

    @property
    def peak_total(self) -> float:
        if not self.samples:
            return -1
        totals = [sum(s.values()) for s in self.samples]
        return round(max(totals), 1)

    @property
    def avg_total(self) -> float:
        if not self.samples:
            return -1
        totals = [sum(s.values()) for s in self.samples]
        return round(statistics.mean(totals), 1)


# ─── Storage Footprint ───────────────────────────────────────────────────────

def measure_storage_footprint() -> Dict[str, Any]:
    """Measure storage footprint for all engines via docker exec and inspect."""
    footprint = {}

    def docker_exec(container: str, cmd: str) -> Optional[str]:
        try:
            result = subprocess.run(
                ["docker", "exec", container, "sh", "-c", cmd],
                capture_output=True, text=True, timeout=10,
            )
            return result.stdout.strip() if result.returncode == 0 else None
        except Exception:
            return None

    # Velocity WAL sizes
    for name, container in [("velocity_classic", "bench-velocity-classic"),
                             ("velocity_server", "bench-velocity-runtime")]:
        wal_size = docker_exec(container, "stat -c%s /tmp/*.wal 2>/dev/null || echo 0")
        try:
            footprint[f"{name}_wal_mb"] = round(int(wal_size) / (1024 * 1024), 3) if wal_size and wal_size != "0" else 0
        except (ValueError, TypeError):
            footprint[f"{name}_wal_mb"] = 0

    # PostgreSQL sizes (DBOS, Temporal, Velocity Embedded)
    pg_checks = [
        ("dbos", "bench-dbos-postgres", "dbos_bench", "dbos"),
        ("temporal", "bench-temporal-postgres", "temporal", "temporal"),
        ("velocity_embedded", "bench-velocity-postgres", "velocity", "velocity"),
    ]
    for label, container, db, user in pg_checks:
        size = docker_exec(container,
            f"psql -U {user} -d {db} -t -c \"SELECT pg_database_size('{db}')\" 2>/dev/null")
        try:
            footprint[f"{label}_pg_bytes"] = int(size.strip()) if size else 0
            footprint[f"{label}_pg_mb"] = round(int(size.strip()) / (1024 * 1024), 3) if size else 0
        except (ValueError, TypeError):
            footprint[f"{label}_pg_bytes"] = 0
            footprint[f"{label}_pg_mb"] = 0

    # Restate data directory
    restate_size = docker_exec("bench-restate-server", "du -sm /restate_data 2>/dev/null || echo 0")
    try:
        footprint["restate_data_mb"] = round(float(restate_size), 1) if restate_size else 0
    except (ValueError, TypeError):
        footprint["restate_data_mb"] = 0

    # Container writable layer sizes
    all_containers = [
        "bench-velocity-classic", "bench-velocity-runtime", "bench-velocity-embedded",
        "bench-temporal-server", "bench-temporal-service",
        "bench-dbos-service", "bench-restate-server", "bench-restate-service",
    ]
    for container in all_containers:
        try:
            result = subprocess.run(
                ["docker", "inspect", "--format", "{{.SizeRw}}", container],
                capture_output=True, text=True, timeout=5,
            )
            if result.returncode == 0 and result.stdout.strip():
                size_bytes = int(result.stdout.strip())
                footprint[f"{container}_layer_mb"] = round(size_bytes / (1024 * 1024), 1)
        except Exception:
            pass

    return footprint


# ─── Benchmark Result ────────────────────────────────────────────────────────

@dataclass
class BenchResult:
    service: str
    workload: str
    iterations: int
    success: int
    failed: int
    elapsed_s: float
    latencies_ms: List[float] = field(default_factory=list)
    memory_samples: Dict[str, Any] = field(default_factory=dict)

    @property
    def ops_per_sec(self) -> float:
        return self.success / self.elapsed_s if self.elapsed_s > 0 else 0

    @property
    def p50_ms(self) -> float:
        if not self.latencies_ms: return 0
        return statistics.median(self.latencies_ms)

    @property
    def p99_ms(self) -> float:
        if not self.latencies_ms: return 0
        s = sorted(self.latencies_ms)
        return s[min(int(len(s) * 0.99), len(s) - 1)]

    @property
    def p999_ms(self) -> float:
        if not self.latencies_ms: return 0
        s = sorted(self.latencies_ms)
        return s[min(int(len(s) * 0.999), len(s) - 1)]

    @property
    def mean_ms(self) -> float:
        return statistics.mean(self.latencies_ms) if self.latencies_ms else 0

    @property
    def min_ms(self) -> float:
        return min(self.latencies_ms) if self.latencies_ms else 0

    @property
    def max_ms(self) -> float:
        return max(self.latencies_ms) if self.latencies_ms else 0

    @property
    def error_rate(self) -> float:
        total = self.success + self.failed
        return (self.failed / total * 100) if total > 0 else 0


# ─── Benchmark Runner ────────────────────────────────────────────────────────

async def wait_for_healthy(session: aiohttp.ClientSession, svc_config: dict, timeout_s: int = 180) -> bool:
    """Wait for a service to become healthy."""
    if svc_config.get("health_url_override"):
        health_url = svc_config["health_url_override"]
    else:
        health_url = svc_config["url"] + (svc_config.get("health_path") or "/health")

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            async with session.get(health_url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            pass
        await asyncio.sleep(3)
    return False


async def run_workload(
    session: aiohttp.ClientSession,
    svc_name: str,
    svc_config: dict,
    workload: Workload,
    iterations: int,
    memory_sampler: Optional[MemorySampler] = None,
) -> BenchResult:
    """Run a single workload against a single service."""
    latencies = []
    success = 0
    failed = 0

    start_wall = time.perf_counter()

    for i in range(iterations):
        if svc_config.get("is_restate"):
            path = RESTATE_URL_MAP[workload.name](i)
            url = svc_config["url"] + path
        else:
            url = svc_config["url"] + workload.path

        t0 = time.perf_counter()
        try:
            async with session.post(url, json=workload.payload,
                                     timeout=aiohttp.ClientTimeout(total=60)) as resp:
                elapsed_ms = (time.perf_counter() - t0) * 1000
                latencies.append(elapsed_ms)
                if 200 <= resp.status < 300:
                    success += 1
                else:
                    failed += 1
        except Exception:
            elapsed_ms = (time.perf_counter() - t0) * 1000
            latencies.append(elapsed_ms)
            failed += 1

    elapsed_s = time.perf_counter() - start_wall

    mem_data = {}
    if memory_sampler:
        mem_data = {
            "peak_per_container_mb": memory_sampler.peak_per_container,
            "peak_total_mb": memory_sampler.peak_total,
            "avg_total_mb": memory_sampler.avg_total,
        }

    return BenchResult(
        service=svc_name,
        workload=workload.name,
        iterations=iterations,
        success=success,
        failed=failed,
        elapsed_s=elapsed_s,
        latencies_ms=latencies,
        memory_samples=mem_data,
    )


# ─── Docker Compose Management ───────────────────────────────────────────────

def docker_compose_up(build: bool = True):
    """Start all benchmark services."""
    compose_file = os.path.join(os.path.dirname(__file__), "docker-compose.yml")
    cmd = ["docker", "compose", "-f", compose_file, "up", "-d"]
    if build:
        cmd.append("--build")
    print(f"  Starting services: {' '.join(cmd)}")
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    if result.returncode != 0:
        print(f"  ERROR: {result.stderr}")
        return False
    print("  All services started.")
    return True


def docker_compose_down():
    """Stop all benchmark services."""
    compose_file = os.path.join(os.path.dirname(__file__), "docker-compose.yml")
    subprocess.run(["docker", "compose", "-f", compose_file, "down", "-v"],
                    capture_output=True, timeout=60)


# ─── Report Generation ───────────────────────────────────────────────────────

def generate_report(all_results: List[BenchResult], storage: Dict, pair_labels: Dict) -> str:
    """Generate a Markdown benchmark report."""
    lines = []
    lines.append("# Durable Execution Benchmark Results")
    lines.append("")
    lines.append(f"**Date**: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}")
    lines.append(f"**Platform**: {platform.platform()}")
    lines.append(f"**Resource limits**: 2 CPU / 2GB RAM per container")
    lines.append("")
    lines.append("## Durability Configuration")
    lines.append("")
    lines.append("| Engine | Persistence | Sync Mode |")
    lines.append("|--------|-------------|-----------|")
    lines.append("| Velocity Server | WAL | fsync per step (sync_steps=0) |")
    lines.append("| Velocity Classic | WAL | fsync per step (sync_steps=0) |")
    lines.append("| Velocity Embedded | PostgreSQL | Synchronous commit |")
    lines.append("| Temporal | PostgreSQL | Synchronous commit |")
    lines.append("| DBOS | PostgreSQL | Synchronous commit |")
    lines.append("| Restate | Durable journal | Built-in fsync |")
    lines.append("")

    # Group results by comparison pair
    for pair_key, pair_label in pair_labels.items():
        pair_results = [r for r in all_results
                        if r.service in COMPARISON_PAIRS[pair_key]["services"]]
        if not pair_results:
            continue

        lines.append(f"## {pair_label}")
        lines.append("")

        # Memory section
        lines.append("### Memory Usage (Stack Total)")
        lines.append("")
        lines.append("| Workload | Service | Peak RSS (MB) | Avg RSS (MB) |")
        lines.append("|----------|---------|---------------|--------------|")
        for wl in WORKLOADS:
            wl_results = [r for r in pair_results if r.workload == wl.name]
            for r in sorted(wl_results, key=lambda x: (0 if "Velocity" in x.service else 1)):
                peak = r.memory_samples.get("peak_total_mb", -1)
                avg = r.memory_samples.get("avg_total_mb", -1)
                peak_str = f"{peak:.0f}" if peak > 0 else "N/A"
                avg_str = f"{avg:.0f}" if avg > 0 else "N/A"
                lines.append(f"| {wl.name} | {r.service} | {peak_str} | {avg_str} |")
        lines.append("")

        # Performance section
        lines.append("### Performance")
        lines.append("")
        lines.append("| Workload | Service | ops/s | p50 (ms) | p99 (ms) | p999 (ms) | mean (ms) | min (ms) | max (ms) | ok | err% |")
        lines.append("|----------|---------|-------|----------|----------|-----------|-----------|----------|----------|-----|------|")
        for wl in WORKLOADS:
            wl_results = [r for r in pair_results if r.workload == wl.name]
            for r in sorted(wl_results, key=lambda x: (0 if "Velocity" in x.service else 1)):
                lines.append(
                    f"| {wl.name} | {r.service} | {r.ops_per_sec:.1f} | "
                    f"{r.p50_ms:.1f} | {r.p99_ms:.1f} | {r.p999_ms:.1f} | "
                    f"{r.mean_ms:.1f} | {r.min_ms:.1f} | {r.max_ms:.1f} | "
                    f"{r.success}/{r.iterations} | {r.error_rate:.0f}% |"
                )
        lines.append("")

        # Speedup ratio
        lines.append("### Velocity Advantage (ratio)")
        lines.append("")
        lines.append("| Workload | Throughput | p50 Latency |")
        lines.append("|----------|------------|-------------|")
        for wl in WORKLOADS:
            wl_results = [r for r in pair_results if r.workload == wl.name]
            v = next((r for r in wl_results if "Velocity" in r.service), None)
            c = next((r for r in wl_results if "Velocity" not in r.service), None)
            if v and c and v.ops_per_sec > 0 and c.ops_per_sec > 0:
                tput_ratio = v.ops_per_sec / c.ops_per_sec
                lat_ratio = c.p50_ms / v.p50_ms if v.p50_ms > 0 else float('inf')
                lines.append(f"| {wl.name} | {tput_ratio:.1f}x | {lat_ratio:.1f}x |")
        lines.append("")

    # Storage footprint
    lines.append("## Storage Footprint")
    lines.append("")
    lines.append("| Metric | Size |")
    lines.append("|--------|------|")
    for key, val in sorted(storage.items()):
        if isinstance(val, float):
            lines.append(f"| {key} | {val:.1f} MB |")
        elif isinstance(val, int):
            lines.append(f"| {key} | {val} |")
    lines.append("")

    return "\n".join(lines)


# ─── Main ─────────────────────────────────────────────────────────────────────

async def main():
    parser = argparse.ArgumentParser(description="Comprehensive Durable Execution Benchmark")
    parser.add_argument("--iterations", type=int, default=0,
                        help="Override iterations per workload (0 = use workload defaults)")
    parser.add_argument("--warmup", type=int, default=5, help="Warmup iterations per workload")
    parser.add_argument("--pair", type=str, default=None,
                        help="Run only this pair: velocity_temporal, velocity_restate, velocity_dbos")
    parser.add_argument("--workload", type=str, default=None, help="Run only this workload")
    parser.add_argument("--skip-build", action="store_true", help="Skip docker compose build")
    parser.add_argument("--skip-start", action="store_true", help="Skip docker compose up")
    parser.add_argument("--output", type=str, default=None, help="Output JSON path")
    parser.add_argument("--report", type=str, default=None, help="Output Markdown report path")
    parser.add_argument("--memory-interval", type=float, default=2.0,
                        help="Memory sampling interval in seconds")
    args = parser.parse_args()

    bench_dir = os.path.dirname(os.path.abspath(__file__))
    default_output = os.path.join(bench_dir, "bench_results", "comprehensive_bench.json")
    default_report = os.path.join(bench_dir, "bench_results", "comprehensive_bench.md")
    output_path = args.output or default_output
    report_path = args.report or default_report

    # Select pairs to run
    if args.pair:
        if args.pair not in COMPARISON_PAIRS:
            print(f"Unknown pair: {args.pair}. Available: {', '.join(COMPARISON_PAIRS.keys())}")
            sys.exit(1)
        pairs = {args.pair: COMPARISON_PAIRS[args.pair]}
    else:
        pairs = COMPARISON_PAIRS

    # Select workloads
    workloads = WORKLOADS
    if args.workload:
        workloads = [w for w in WORKLOADS if w.name == args.workload]
        if not workloads:
            print(f"Unknown workload: {args.workload}")
            sys.exit(1)

    print("=" * 80)
    print("  COMPREHENSIVE DURABLE EXECUTION BENCHMARK")
    print("=" * 80)
    print(f"\n  Pairs: {', '.join(pairs.keys())}")
    print(f"  Workloads: {len(workloads)}")
    print(f"  Warmup: {args.warmup} iterations")
    print(f"  Memory sampling: every {args.memory_interval}s")
    print()

    # ── Start Docker services ────────────────────────────────────────────────
    if not args.skip_start:
        print("─── Starting Docker Services ──────────────────────────────────────────")
        if not docker_compose_up(build=not args.skip_build):
            print("ERROR: Failed to start Docker services")
            sys.exit(1)
        print()

    # ── Health checks ────────────────────────────────────────────────────────
    print("─── Health Checks ───────────────────────────────────────────────────")
    healthy_services = {}  # pair_key -> {svc_name: svc_config}

    async with aiohttp.ClientSession() as session:
        for pair_key, pair_config in pairs.items():
            print(f"\n  [{pair_config['label']}]")
            healthy_services[pair_key] = {}
            for svc_name, svc_config in pair_config["services"].items():
                sys.stdout.write(f"    {svc_name:<22} ... ")
                sys.stdout.flush()
                ok = await wait_for_healthy(session, svc_config, timeout_s=180)
                if ok:
                    print("OK")
                    healthy_services[pair_key][svc_name] = svc_config
                else:
                    print("TIMEOUT")

    total_healthy = sum(len(v) for v in healthy_services.values())
    total_expected = sum(len(p["services"]) for p in pairs.values())
    print(f"\n  {total_healthy}/{total_expected} services healthy.\n")

    if total_healthy == 0:
        print("ERROR: No services are healthy. Aborting.")
        sys.exit(1)

    # ── Run benchmarks ───────────────────────────────────────────────────────
    all_results: List[BenchResult] = []
    pair_labels = {}

    for pair_key, pair_config in pairs.items():
        pair_labels[pair_key] = pair_config["label"]
        pair_services = healthy_services.get(pair_key, {})
        if not pair_services:
            print(f"  [{pair_config['label']}] No healthy services — skipping.")
            continue

        print(f"\n{'='*80}")
        print(f"  {pair_config['label']}")
        print(f"{'='*80}")

        # Collect all container names for this pair
        all_containers = []
        for svc_config in pair_config["services"].values():
            all_containers.extend(svc_config.get("containers", []))

        for wl in workloads:
            iters = args.iterations if args.iterations > 0 else wl.ops
            print(f"\n  ── {wl.name} ({iters} ops) ──")
            print(f"     {wl.description}")

            for svc_name, svc_config in pair_services.items():
                # Warmup
                if args.warmup > 0:
                    sys.stdout.write(f"    {svc_name:<22} warmup ... ")
                    sys.stdout.flush()
                    async with aiohttp.ClientSession() as warmup_sess:
                        warmup_result = await run_workload(
                            warmup_sess, svc_name, svc_config, wl, args.warmup)
                    print(f"{warmup_result.success}/{args.warmup} ok")

                # Start memory sampling
                sampler = MemorySampler(all_containers, interval_s=args.memory_interval)
                sampler.start()

                # Take explicit pre-benchmark memory reading
                pre_mem = get_stack_memory(all_containers)

                # Timed benchmark
                sys.stdout.write(f"    {svc_name:<22} bench  ... ")
                sys.stdout.flush()

                async with aiohttp.ClientSession() as sess:
                    result = await run_workload(sess, svc_name, svc_config, wl, iters, sampler)

                # Take explicit post-benchmark memory reading
                post_mem = get_stack_memory(all_containers)

                sampler.stop()

                # Merge explicit readings into memory_samples
                if not result.memory_samples:
                    result.memory_samples = {}
                result.memory_samples["pre_bench_mb"] = pre_mem
                result.memory_samples["post_bench_mb"] = post_mem
                # Use peak from sampler or post-benchmark total
                peak_total = result.memory_samples.get("peak_total_mb", -1)
                if peak_total <= 0 and post_mem.get("total_mb", 0) > 0:
                    result.memory_samples["peak_total_mb"] = post_mem["total_mb"]

                all_results.append(result)

                peak = result.memory_samples.get("peak_total_mb", -1)
                peak_str = f"  peak_mem={peak:.0f}MB" if peak > 0 else ""
                print(f"{result.success}/{iters} ok  "
                      f"{result.ops_per_sec:>8.1f} ops/s  "
                      f"p50={result.p50_ms:>8.1f}ms  "
                      f"p99={result.p99_ms:>8.1f}ms  "
                      f"err={result.error_rate:.0f}%"
                      f"{peak_str}")

    # ── Storage footprint ────────────────────────────────────────────────────
    print(f"\n─── Storage Footprint ─────────────────────────────────────────────")
    storage = measure_storage_footprint()
    for key, val in sorted(storage.items()):
        if isinstance(val, float):
            print(f"    {key}: {val:.1f} MB")
        elif isinstance(val, int) and val > 0:
            print(f"    {key}: {val}")
    print()

    # ── Summary ──────────────────────────────────────────────────────────────
    print("\n" + "=" * 80)
    print("  RESULTS SUMMARY")
    print("=" * 80)

    for pair_key, pair_label in pair_labels.items():
        pair_results = [r for r in all_results if r.service in COMPARISON_PAIRS[pair_key]["services"]]
        if not pair_results:
            continue

        print(f"\n  ── {pair_label} ──")
        print(f"  {'Workload':<22} {'Service':<22} {'ops/s':>8} {'p50':>8} {'p99':>8} {'p999':>8} {'peak_MB':>9} {'ok':>6} {'err%':>6}")
        print(f"  {'-'*22} {'-'*22} {'-'*8} {'-'*8} {'-'*8} {'-'*8} {'-'*9} {'-'*6} {'-'*6}")

        for wl in workloads:
            wl_results = [r for r in pair_results if r.workload == wl.name]
            for r in sorted(wl_results, key=lambda x: (0 if "Velocity" in x.service else 1)):
                peak = r.memory_samples.get("peak_total_mb", -1)
                peak_str = f"{peak:.0f}" if peak > 0 else "N/A"
                print(f"  {wl.name:<22} {r.service:<22} {r.ops_per_sec:>8.1f} "
                      f"{r.p50_ms:>8.1f} {r.p99_ms:>8.1f} {r.p999_ms:>8.1f} "
                      f"{peak_str:>9} {r.success:>6} {r.error_rate:>5.0f}%")

        # Velocity advantage
        print(f"\n  Velocity Advantage:")
        for wl in workloads:
            wl_results = [r for r in pair_results if r.workload == wl.name]
            v = next((r for r in wl_results if "Velocity" in r.service), None)
            c = next((r for r in wl_results if "Velocity" not in r.service), None)
            if v and c and v.ops_per_sec > 0 and c.ops_per_sec > 0:
                tput = v.ops_per_sec / c.ops_per_sec
                lat = c.p50_ms / v.p50_ms if v.p50_ms > 0 else float('inf')
                print(f"    {wl.name:<22} throughput: {tput:.1f}x  latency: {lat:.1f}x")

    # ── Save results ─────────────────────────────────────────────────────────
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    output = {
        "benchmark": "Comprehensive Durable Execution",
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "platform": platform.platform(),
        "resource_limits": {"cpu": "2.0", "memory": "2GiB"},
        "durability": {
            "velocity": "WAL fsync per step (sync_steps=0)",
            "temporal": "PostgreSQL synchronous commit",
            "dbos": "PostgreSQL synchronous commit",
            "restate": "Durable journal with fsync",
        },
        "results": [
            {
                "service": r.service,
                "workload": r.workload,
                "iterations": r.iterations,
                "success": r.success,
                "failed": r.failed,
                "elapsed_s": round(r.elapsed_s, 3),
                "ops_per_sec": round(r.ops_per_sec, 2),
                "p50_ms": round(r.p50_ms, 3),
                "p99_ms": round(r.p99_ms, 3),
                "p999_ms": round(r.p999_ms, 3),
                "mean_ms": round(r.mean_ms, 3),
                "min_ms": round(r.min_ms, 3),
                "max_ms": round(r.max_ms, 3),
                "error_rate": round(r.error_rate, 2),
                "memory": r.memory_samples,
            }
            for r in all_results
        ],
        "storage_footprint": storage,
    }

    with open(output_path, "w") as f:
        json.dump(output, f, indent=2)
    print(f"\n  JSON results: {output_path}")

    # Generate Markdown report
    report = generate_report(all_results, storage, pair_labels)
    with open(report_path, "w") as f:
        f.write(report)
    print(f"  Markdown report: {report_path}")
    print()


if __name__ == "__main__":
    asyncio.run(main())
