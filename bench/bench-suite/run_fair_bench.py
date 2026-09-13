#!/usr/bin/env python3
"""
Fair Comparison Benchmark — All 6 Engines
==========================================
Velocity variants vs industry counterparts:
  1. Velocity Classic (WAL)       vs  Restate (durable journal)
  2. Velocity Server (WAL)        vs  Temporal (PG + server)
  3. Velocity Embedded (PG)       vs  DBOS (PG)

All services get identical resource limits (2 CPU, 2GB RAM).
All expose the same workload semantics via HTTP.

Usage:
  python run_fair_bench.py [--iterations 100] [--workload simple_workflow]
"""

import asyncio
import aiohttp
import time
import json
import sys
import os
import argparse
from dataclasses import dataclass, field
from typing import Optional

# ─── Service Definitions ─────────────────────────────────────────────────────

@dataclass
class Service:
    name: str
    base_url: str
    counterpart: str
    flavor: str
    # Restate uses keyed virtual objects with different URL pattern
    is_restate: bool = False

SERVICES = [
    # Velocity variants
    Service("Velocity Classic",  "http://velocity-classic:8083",  "Restate",  "Binary/WAL"),
    Service("Velocity Server",   "http://velocity-server:7234",   "Temporal", "Server/WAL"),
    Service("Velocity Embedded", "http://velocity-embedded:18082", "DBOS",    "Embedded/PG"),
    # Industry counterparts
    Service("DBOS",              "http://dbos-service:8080",      "Velocity Embedded", "PG/FastAPI"),
    Service("Restate",           "http://restate-server:8080",    "Velocity Classic",  "Journal/Node", is_restate=True),
    Service("Temporal",          "http://temporal-service:8080",  "Velocity Server",   "Temporal/Py"),
]

# ─── Workload Definitions ────────────────────────────────────────────────────

@dataclass
class Workload:
    name: str
    description: str
    # For non-Restate services
    path: str
    payload: dict
    # For Restate (keyed virtual objects)
    restate_path_fn: Optional[str] = None  # pattern with {i} and {key}

WORKLOADS = [
    Workload(
        "simple_workflow",
        "10 durable steps with SHA-256 compute",
        "/bench/simple_workflow",
        {},
    ),
    Workload(
        "cold_start",
        "Single durable operation",
        "/bench/cold_start",
        {},
    ),
    Workload(
        "echo",
        "Payload roundtrip (no durable state)",
        "/bench/echo",
        {"data": "x" * 256},
    ),
    Workload(
        "multi_step",
        "100 sequential durable steps",
        "/bench/multi_step",
        {"steps": 100},
    ),
    Workload(
        "signal_storm",
        "50 signal processing steps",
        "/bench/signal_storm",
        {"num_signals": 50},
    ),
]

# Restate URL mappings (keyed virtual objects)
RESTATE_URL_MAP = {
    "simple_workflow": lambda i: f"/bench/sw_{i}/simple",
    "cold_start":      lambda i: f"/bench/cs_{i}/coldStart",
    "echo":            lambda i: f"/bench/e_{i}/echo",
    "multi_step":      lambda i: f"/bench/ms_{i}/multiStep",
    "signal_storm":    lambda i: f"/bench/ss_{i}/signalStorm",
}


# ─── Benchmark Runner ────────────────────────────────────────────────────────

@dataclass
class BenchResult:
    service: str
    workload: str
    iterations: int
    success: int
    failed: int
    elapsed_s: float
    latencies_ms: list = field(default_factory=list)

    @property
    def ops_per_sec(self) -> float:
        return self.success / self.elapsed_s if self.elapsed_s > 0 else 0

    @property
    def p50_ms(self) -> float:
        if not self.latencies_ms: return 0
        s = sorted(self.latencies_ms)
        return s[len(s) // 2]

    @property
    def p99_ms(self) -> float:
        if not self.latencies_ms: return 0
        s = sorted(self.latencies_ms)
        return s[int(len(s) * 0.99)]

    @property
    def error_rate(self) -> float:
        total = self.success + self.failed
        return (self.failed / total * 100) if total > 0 else 0


async def run_workload_bench(
    session: aiohttp.ClientSession,
    service: Service,
    workload: Workload,
    iterations: int,
) -> BenchResult:
    """Run a single workload against a single service."""
    latencies = []
    success = 0
    failed = 0

    start_wall = time.perf_counter()

    for i in range(iterations):
        if service.is_restate:
            path = RESTATE_URL_MAP[workload.name](i)
            url = service.base_url + path
        else:
            url = service.base_url + workload.path

        t0 = time.perf_counter()
        try:
            async with session.post(url, json=workload.payload, timeout=aiohttp.ClientTimeout(total=30)) as resp:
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

    return BenchResult(
        service=service.name,
        workload=workload.name,
        iterations=iterations,
        success=success,
        failed=failed,
        elapsed_s=elapsed_s,
        latencies_ms=latencies,
    )


async def wait_for_healthy(session: aiohttp.ClientSession, service: Service, timeout_s: int = 120) -> bool:
    """Wait for a service to become healthy."""
    # Restate doesn't expose /health on ingress — check the server admin API instead
    if service.is_restate:
        health_url = "http://restate-server:9070/health"
    else:
        health_url = service.base_url + "/health"
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            async with session.get(health_url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            pass
        await asyncio.sleep(2)
    return False


# ─── Main ─────────────────────────────────────────────────────────────────────

async def main():
    parser = argparse.ArgumentParser(description="Fair Comparison Benchmark")
    parser.add_argument("--iterations", type=int, default=50, help="Iterations per workload per service")
    parser.add_argument("--workload", type=str, default=None, help="Run only this workload")
    parser.add_argument("--output", type=str, default="/tmp/bench_results.json", help="Output JSON path")
    args = parser.parse_args()

    workloads = WORKLOADS
    if args.workload:
        workloads = [w for w in WORKLOADS if w.name == args.workload]
        if not workloads:
            print(f"Unknown workload: {args.workload}")
            sys.exit(1)

    print("=" * 80)
    print("  FAIR COMPARISON BENCHMARK — Velocity vs Industry Counterparts")
    print("=" * 80)
    print(f"\n  Iterations per workload: {args.iterations}")
    print(f"  Workloads: {', '.join(w.name for w in workloads)}")
    print(f"  Services: {', '.join(s.name for s in SERVICES)}")
    print()

    # ── Health checks ────────────────────────────────────────────────────────
    print("─── Health Checks ───────────────────────────────────────────────────")
    async with aiohttp.ClientSession() as session:
        healthy_services = []
        for svc in SERVICES:
            ok = await wait_for_healthy(session, svc, timeout_s=120)
            status = "OK" if ok else "TIMEOUT"
            print(f"  [{status:>7}] {svc.name:<20} ({svc.flavor}) → {svc.base_url}")
            if ok:
                healthy_services.append(svc)

        if not healthy_services:
            print("\nERROR: No services are healthy. Aborting.")
            sys.exit(1)

        print(f"\n  {len(healthy_services)}/{len(SERVICES)} services healthy.\n")

        # ── Run benchmarks ───────────────────────────────────────────────────
        all_results: list[BenchResult] = []

        for wl in workloads:
            print(f"─── Workload: {wl.name} ─────────────────────────────────────────────")
            print(f"    {wl.description}")
            print()

            for svc in healthy_services:
                sys.stdout.write(f"  {svc.name:<20} ... ")
                sys.stdout.flush()

                result = await run_workload_bench(session, svc, wl, args.iterations)
                all_results.append(result)

                print(f"{result.success}/{result.iterations} ok  "
                      f"{result.ops_per_sec:>8.1f} ops/s  "
                      f"p50={result.p50_ms:>8.1f}ms  "
                      f"p99={result.p99_ms:>8.1f}ms  "
                      f"err={result.error_rate:.0f}%")

            print()

    # ── Summary Table ────────────────────────────────────────────────────────
    print("\n" + "=" * 80)
    print("  RESULTS SUMMARY")
    print("=" * 80)

    # Group by workload
    for wl in workloads:
        wl_results = [r for r in all_results if r.workload == wl.name]
        if not wl_results:
            continue

        print(f"\n  ── {wl.name} ──")
        print(f"  {'Service':<22} {'Counterpart':<18} {'ops/s':>10} {'p50(ms)':>10} {'p99(ms)':>10} {'ok':>6} {'err%':>6}")
        print(f"  {'-'*22} {'-'*18} {'-'*10} {'-'*10} {'-'*10} {'-'*6} {'-'*6}")

        # Sort: Velocity first, then counterpart
        for r in sorted(wl_results, key=lambda x: (0 if x.service.startswith("Velocity") else 1, -x.ops_per_sec)):
            svc = next(s for s in SERVICES if s.name == r.service)
            print(f"  {r.service:<22} {svc.counterpart:<18} {r.ops_per_sec:>10.1f} {r.p50_ms:>10.1f} {r.p99_ms:>10.1f} {r.success:>6} {r.error_rate:>5.0f}%")

    # ── Save JSON ────────────────────────────────────────────────────────────
    output = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "iterations": args.iterations,
        "results": [
            {
                "service": r.service,
                "workload": r.workload,
                "iterations": r.iterations,
                "success": r.success,
                "failed": r.failed,
                "elapsed_s": round(r.elapsed_s, 3),
                "ops_per_sec": round(r.ops_per_sec, 1),
                "p50_ms": round(r.p50_ms, 2),
                "p99_ms": round(r.p99_ms, 2),
                "error_rate": round(r.error_rate, 1),
            }
            for r in all_results
        ],
    }

    os.makedirs(os.path.dirname(args.output) or ".", exist_ok=True)
    with open(args.output, "w") as f:
        json.dump(output, f, indent=2)

    print(f"\n  Results saved to {args.output}")
    print()


if __name__ == "__main__":
    asyncio.run(main())
