"""
MCP Durable Execution Benchmark Harness

Measures latency, memory footprint, and persistence footprint across:
  1. Raw MCP (Node.js JSON-RPC over stdio) — baseline
  2. Temporal + MCP (durable workflow wrapping MCP tool call)
  3. Velocity + MCP (durable workflow wrapping MCP tool call)
  4. NMCP + Velocity (binary protocol over shared memory)

Memory tracking: RSS, heap delta (baseline → peak) per engine process.
Persistence tracking: WAL/DB size after N operations.

Usage:
    python run_bench.py [--iterations 100] [--tools bench_echo,bench_transform]
"""

import argparse
import json
import os
import platform
import socket
import subprocess
import sys
import time
import statistics
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

# ─── Memory Tracking ─────────────────────────────────────────────────────────

try:
    import psutil
    HAS_PSUTIL = True
except ImportError:
    HAS_PSUTIL = False


def get_process_memory(pid: int) -> Dict[str, float]:
    """Get memory usage for a process by PID. Returns MB values."""
    if not HAS_PSUTIL:
        return {"rss_mb": -1, "vms_mb": -1, "heap_mb": -1}
    try:
        proc = psutil.Process(pid)
        mem = proc.memory_info()
        return {
            "rss_mb": mem.rss / (1024 * 1024),
            "vms_mb": mem.vms / (1024 * 1024),
            "heap_mb": getattr(mem, "data", 0) / (1024 * 1024),  # Linux: data segment
        }
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return {"rss_mb": -1, "vms_mb": -1, "heap_mb": -1}


def get_current_process_memory() -> Dict[str, float]:
    """Get memory usage for the current process."""
    if HAS_PSUTIL:
        proc = psutil.Process(os.getpid())
        mem = proc.memory_info()
        return {
            "rss_mb": mem.rss / (1024 * 1024),
            "vms_mb": mem.vms / (1024 * 1024),
        }
    # Fallback: use /proc on Linux, resource module on macOS
    if platform.system() == "Linux":
        try:
            with open(f"/proc/{os.getpid()}/status") as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        return {"rss_mb": int(line.split()[1]) / 1024, "vms_mb": -1}
        except Exception:
            pass
    return {"rss_mb": -1, "vms_mb": -1}


def get_docker_container_memory_mb(container_name: str) -> float:
    """Get current memory usage of a Docker container via the daemon API socket."""
    try:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.connect("/var/run/docker.sock")
        request = (
            f"GET /containers/{container_name}/stats?stream=0 HTTP/1.0\r\n"
            f"Host: localhost\r\n\r\n"
        )
        s.sendall(request.encode())
        response = b""
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            response += chunk
        s.close()
        # Parse JSON body after HTTP headers
        parts = response.split(b"\r\n\r\n", 1)
        if len(parts) < 2:
            return -1
        data = json.loads(parts[1])
        mem = data.get("memory_stats", {})
        usage = mem.get("usage", 0)
        if usage:
            return usage / (1024 * 1024)
        return -1
    except Exception:
        return -1


def get_all_processes_rss_mb() -> float:
    """Sum RSS of ALL running processes (for total container footprint)."""
    if not HAS_PSUTIL:
        return -1
    try:
        total = 0
        for proc in psutil.process_iter(["memory_info"]):
            try:
                info = proc.info.get("memory_info")
                if info:
                    total += info.rss
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        return total / (1024 * 1024)
    except Exception:
        return -1


# ─── MCP Client (stdio) ──────────────────────────────────────────────────────

class MCPStdioClient:
    """MCP client that communicates with a Node.js server over stdio."""

    def __init__(self, server_path: str, cwd: str = None):
        self.server_path = server_path
        self.cwd = cwd or os.path.dirname(server_path)
        self.process: Optional[subprocess.Popen] = None
        self._request_id = 0

    def start(self):
        self.process = subprocess.Popen(
            ["node", self.server_path],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            cwd=self.cwd,
        )
        # Initialize
        self._send_request("initialize", {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "bench-client", "version": "1.0.0"},
        })
        self._send_notification("notifications/initialized", {})

    def stop(self):
        if self.process:
            self.process.kill()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.terminate()
            self.process = None

    def call_tool(self, tool_name: str, arguments: Dict[str, Any]) -> Dict[str, Any]:
        resp = self._send_request("tools/call", {
            "name": tool_name,
            "arguments": arguments,
        })
        return resp.get("result", resp)

    def _send_request(self, method: str, params: Dict) -> Dict:
        self._request_id += 1
        request = json.dumps({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
            "id": self._request_id,
        }) + "\n"
        self.process.stdin.write(request)
        self.process.stdin.flush()
        response_line = self.process.stdout.readline()
        return json.loads(response_line)

    def _send_notification(self, method: str, params: Dict):
        notification = json.dumps({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }) + "\n"
        self.process.stdin.write(notification)
        self.process.stdin.flush()

    @property
    def pid(self) -> Optional[int]:
        return self.process.pid if self.process else None


# ─── Benchmark Result Types ──────────────────────────────────────────────────

@dataclass
class ToolBenchResult:
    """Result for a single tool benchmark."""
    tool_name: str
    iterations: int
    successes: int
    failures: int
    latencies_ms: List[float] = field(default_factory=list)
    memory_samples_mb: List[float] = field(default_factory=list)

    @property
    def p50_ms(self) -> float:
        return statistics.median(self.latencies_ms) if self.latencies_ms else 0

    @property
    def p99_ms(self) -> float:
        if not self.latencies_ms:
            return 0
        sorted_l = sorted(self.latencies_ms)
        idx = int(len(sorted_l) * 0.99)
        return sorted_l[min(idx, len(sorted_l) - 1)]

    @property
    def mean_ms(self) -> float:
        return statistics.mean(self.latencies_ms) if self.latencies_ms else 0

    @property
    def ops_per_sec(self) -> float:
        if not self.latencies_ms:
            return 0
        total_sec = sum(self.latencies_ms) / 1000.0
        return len(self.latencies_ms) / total_sec if total_sec > 0 else 0

    @property
    def peak_memory_mb(self) -> float:
        return max(self.memory_samples_mb) if self.memory_samples_mb else 0

    @property
    def memory_delta_mb(self) -> float:
        if len(self.memory_samples_mb) >= 2:
            return self.memory_samples_mb[-1] - self.memory_samples_mb[0]
        return 0


@dataclass
class BenchConfig:
    """Configuration for a benchmark run."""
    name: str
    description: str
    iterations: int
    warmup: int


# ─── Benchmark Configurations ────────────────────────────────────────────────

CONFIGS = {
    "raw_mcp": BenchConfig(
        name="Raw MCP (Node.js JSON-RPC)",
        description="Direct stdio MCP call — no durable execution overhead",
        iterations=200,
        warmup=10,
    ),
    "temporal_mcp": BenchConfig(
        name="Temporal + MCP",
        description="Temporal durable workflow wrapping MCP tool call",
        iterations=100,
        warmup=5,
    ),
    "velocity_mcp": BenchConfig(
        name="Velocity + MCP (JSON-RPC)",
        description="Velocity durable workflow wrapping MCP tool call (JSON-RPC)",
        iterations=100,
        warmup=5,
    ),
    "nmcp_velocity": BenchConfig(
        name="NMCP + Velocity (Binary)",
        description="Velocity durable workflow with NMCP binary protocol (shared memory)",
        iterations=100,
        warmup=5,
    ),
}


# ─── Benchmark Runners ───────────────────────────────────────────────────────

def bench_raw_mcp(server_path: str, tool_name: str, arguments: Dict, config: BenchConfig) -> ToolBenchResult:
    """Benchmark raw MCP tool call (no durable execution).
    Tracks the Node.js server process memory, not the Python client."""
    result = ToolBenchResult(tool_name=tool_name, iterations=0, successes=0, failures=0)
    client = MCPStdioClient(server_path)

    try:
        client.start()
        pid = client.pid

        # Warmup
        for _ in range(config.warmup):
            client.call_tool(tool_name, arguments)

        # Benchmark
        for i in range(config.iterations):
            start = time.perf_counter()
            try:
                client.call_tool(tool_name, arguments)
                result.successes += 1
            except Exception:
                result.failures += 1
            elapsed = (time.perf_counter() - start) * 1000
            result.latencies_ms.append(elapsed)
            result.iterations += 1

            # Memory sample: track the NODE.JS server process (not Python)
            if (i + 1) % 20 == 0 and pid:
                mem = get_process_memory(pid)
                result.memory_samples_mb.append(mem["rss_mb"])

    finally:
        client.stop()

    return result


def bench_temporal_mcp(server_path: str, tool_name: str, arguments: Dict, config: BenchConfig) -> ToolBenchResult:
    """Benchmark Temporal durable workflow wrapping MCP tool call."""
    result = ToolBenchResult(tool_name=tool_name, iterations=0, successes=0, failures=0)

    temporal_address = os.environ.get("TEMPORAL_ADDRESS", "127.0.0.1:7233")
    temporal_namespace = os.environ.get("TEMPORAL_NAMESPACE", "default")

    try:
        from temporalio.client import Client as TemporalClient

        async def _run():
            # Baseline: total container memory (Python + Temporal dev server + worker)
            baseline_mem = get_all_processes_rss_mb()
            if baseline_mem > 0:
                result.memory_samples_mb.append(baseline_mem)

            client = await TemporalClient.connect(temporal_address, namespace=temporal_namespace)

            # Warmup
            for _ in range(config.warmup):
                await client.execute_workflow(
                    "MCPToolWorkflow",
                    args=[tool_name, arguments, server_path],
                    task_queue="mcp-bench",
                    id=f"warmup-{time.time_ns()}",
                )

            # Benchmark
            for i in range(config.iterations):
                start = time.perf_counter()
                try:
                    await client.execute_workflow(
                        "MCPToolWorkflow",
                        args=[tool_name, arguments, server_path],
                        task_queue="mcp-bench",
                        id=f"bench-{i}-{time.time_ns()}",
                    )
                    result.successes += 1
                except Exception as e:
                    result.failures += 1
                elapsed = (time.perf_counter() - start) * 1000
                result.latencies_ms.append(elapsed)
                result.iterations += 1

                if (i + 1) % 20 == 0:
                    # Total container footprint (Python + Temporal + worker + Node.js)
                    mem = get_all_processes_rss_mb()
                    if mem > 0:
                        result.memory_samples_mb.append(mem)

        import asyncio
        asyncio.run(_run())

    except ImportError:
        print("  [SKIP] temporalio not installed — install with: pip install temporalio")
        result.failures = config.iterations
    except Exception as e:
        print(f"  [ERROR] Temporal benchmark failed: {e}")
        result.failures = config.iterations

    return result


def bench_velocity_mcp(server_path: str, tool_name: str, arguments: Dict, config: BenchConfig) -> ToolBenchResult:
    """Benchmark Velocity durable workflow wrapping a REAL MCP tool call.
    Tracks bench server memory via server_rss_mb in the response."""
    result = ToolBenchResult(tool_name=tool_name, iterations=0, successes=0, failures=0)

    velocity_address = os.environ.get("VELOCITY_SERVER", "127.0.0.1:7234")
    velocity_container = os.environ.get("VELOCITY_CONTAINER", "mcp-bench-velocity-bench-1")

    try:
        import urllib.request

        # Baseline: total container memory before any benchmark activity
        baseline_mem = get_docker_container_memory_mb(velocity_container)
        if baseline_mem > 0:
            result.memory_samples_mb.append(baseline_mem)

        def do_call():
            # Send empty mcp_server_path so the Velocity server uses its own
            # default path (which points to the correct location inside its container)
            payload = json.dumps({
                "tool_name": tool_name,
                "arguments": arguments,
                "mcp_server_path": "",
            }).encode()
            req = urllib.request.Request(
                f"http://{velocity_address}/mcp-tool",
                data=payload,
                headers={"Content-Type": "application/json"},
            )
            resp = urllib.request.urlopen(req, timeout=30)
            body = json.loads(resp.read())
            return body

        # Warmup
        for _ in range(config.warmup):
            do_call()

        # Benchmark
        for i in range(config.iterations):
            start = time.perf_counter()
            try:
                body = do_call()
                result.successes += 1
            except Exception as e:
                result.failures += 1
            elapsed = (time.perf_counter() - start) * 1000
            result.latencies_ms.append(elapsed)
            result.iterations += 1

            # Memory sample: total velocity-bench container RSS (Rust + Node.js)
            if (i + 1) % 20 == 0:
                mem = get_docker_container_memory_mb(velocity_container)
                if mem > 0:
                    result.memory_samples_mb.append(mem)

    except Exception as e:
        print(f"  [ERROR] Velocity benchmark failed: {e}")
        result.failures = config.iterations

    return result


def bench_nmcp_velocity(server_path: str, tool_name: str, arguments: Dict, config: BenchConfig) -> ToolBenchResult:
    """Benchmark NMCP binary protocol + Velocity durable workflow with REAL MCP call.
    Tracks bench server memory via server_rss_mb in the response."""
    result = ToolBenchResult(tool_name=tool_name, iterations=0, successes=0, failures=0)

    velocity_address = os.environ.get("VELOCITY_SERVER", "127.0.0.1:7234")

    try:
        import urllib.request

        def do_call():
            # Send empty mcp_server_path so the Velocity server uses its own default path
            payload = json.dumps({
                "tool_name": tool_name,
                "arguments": arguments,
                "mcp_server_path": "",
                "protocol": "nmcp",
            }).encode()
            req = urllib.request.Request(
                f"http://{velocity_address}/mcp-tool-nmcp",
                data=payload,
                headers={"Content-Type": "application/json"},
            )
            resp = urllib.request.urlopen(req, timeout=30)
            body = json.loads(resp.read())
            return body

        # Warmup
        for _ in range(config.warmup):
            do_call()

        # Benchmark
        for i in range(config.iterations):
            start = time.perf_counter()
            try:
                body = do_call()
                result.successes += 1
                # Extract server-side memory from response
                if "server_rss_mb" in body:
                    result.memory_samples_mb.append(body["server_rss_mb"])
            except Exception:
                result.failures += 1
            elapsed = (time.perf_counter() - start) * 1000
            result.latencies_ms.append(elapsed)
            result.iterations += 1

    except Exception as e:
        print(f"  [ERROR] NMCP benchmark failed: {e}")
        result.failures = config.iterations

    return result


# ─── Multi-Step Pipeline Benchmark ──────────────────────────────────────────

# The realistic pipeline: DB query → API call → transform → compose
MULTI_STEP_PIPELINE = [
    {
        "tool": "bench_db_query",
        "arguments": {
            "query": "SELECT u.id, u.name, u.email FROM users WHERE active = true",
            "rowCount": 20,
            "delayMs": 5,
        },
    },
    {
        "tool": "bench_api_call",
        "arguments": {
            "endpoint": "/api/v1/users/enrich",
            "method": "POST",
            "body": {"user_ids": list(range(1000, 1020)), "fields": ["profile", "preferences"]},
            "delayMs": 10,
        },
    },
    {
        "tool": "bench_transform",
        "arguments": {
            "items": [f"user_{i}" for i in range(20)],
        },
    },
    {
        "tool": "bench_compose",
        "arguments": {
            "fields": {f"field_{i}": f"value_{i}" for i in range(10)},
            "template": "|".join(f"{{field_{i}}}" for i in range(10)),
        },
    },
]


def bench_raw_mcp_multi_step(tool_name: str, arguments: Dict, config: BenchConfig) -> ToolBenchResult:
    """Benchmark multi-step pipeline via raw MCP (single server process)."""
    result = ToolBenchResult(tool_name=tool_name, iterations=0, successes=0, failures=0)
    # Use the first step's server path for the client
    bench_dir = os.path.dirname(os.path.abspath(__file__))
    server_path = os.path.join(bench_dir, "mcp-bench", "server.js")
    if not os.path.exists(server_path):
        server_path = os.path.join(bench_dir, "server.js")
    client = MCPStdioClient(server_path)
    try:
        client.start()
        pid = client.pid
        # Warmup
        for _ in range(config.warmup):
            for step in MULTI_STEP_PIPELINE:
                client.call_tool(step["tool"], step["arguments"])
        # Benchmark
        for i in range(config.iterations):
            start = time.perf_counter()
            try:
                for step in MULTI_STEP_PIPELINE:
                    client.call_tool(step["tool"], step["arguments"])
                result.successes += 1
            except Exception:
                result.failures += 1
            elapsed = (time.perf_counter() - start) * 1000
            result.latencies_ms.append(elapsed)
            result.iterations += 1
            if (i + 1) % 10 == 0 and pid:
                mem = get_process_memory(pid)
                result.memory_samples_mb.append(mem["rss_mb"])
    finally:
        client.stop()
    return result


def bench_velocity_mcp_multi_step(tool_name: str, arguments: Dict, config: BenchConfig) -> ToolBenchResult:
    """Benchmark multi-step pipeline via Velocity (4 sequential HTTP calls)."""
    result = ToolBenchResult(tool_name=tool_name, iterations=0, successes=0, failures=0)
    velocity_address = os.environ.get("VELOCITY_SERVER", "127.0.0.1:7234")
    velocity_container = os.environ.get("VELOCITY_CONTAINER", "mcp-bench-velocity-bench-1")
    try:
        import urllib.request
        baseline_mem = get_docker_container_memory_mb(velocity_container)
        if baseline_mem > 0:
            result.memory_samples_mb.append(baseline_mem)

        def do_pipeline():
            for step in MULTI_STEP_PIPELINE:
                payload = json.dumps({
                    "tool_name": step["tool"],
                    "arguments": step["arguments"],
                    "mcp_server_path": "",
                }).encode()
                req = urllib.request.Request(
                    f"http://{velocity_address}/mcp-tool",
                    data=payload,
                    headers={"Content-Type": "application/json"},
                )
                urllib.request.urlopen(req, timeout=30)

        for _ in range(config.warmup):
            do_pipeline()
        for i in range(config.iterations):
            start = time.perf_counter()
            try:
                do_pipeline()
                result.successes += 1
            except Exception:
                result.failures += 1
            elapsed = (time.perf_counter() - start) * 1000
            result.latencies_ms.append(elapsed)
            result.iterations += 1
            if (i + 1) % 10 == 0:
                mem = get_docker_container_memory_mb(velocity_container)
                if mem > 0:
                    result.memory_samples_mb.append(mem)
    except Exception as e:
        print(f"  [ERROR] Velocity multi-step benchmark failed: {e}")
        result.failures = config.iterations
    return result


def bench_temporal_mcp_multi_step(tool_name: str, arguments: Dict, config: BenchConfig) -> ToolBenchResult:
    """Benchmark multi-step pipeline via Temporal (MCPMultiStepWorkflow)."""
    result = ToolBenchResult(tool_name=tool_name, iterations=0, successes=0, failures=0)
    temporal_address = os.environ.get("TEMPORAL_ADDRESS", "127.0.0.1:7233")
    temporal_namespace = os.environ.get("TEMPORAL_NAMESPACE", "default")
    bench_dir = os.path.dirname(os.path.abspath(__file__))
    server_path = os.path.join(bench_dir, "mcp-bench", "server.js")
    if not os.path.exists(server_path):
        server_path = os.path.join(bench_dir, "server.js")
    try:
        from temporalio.client import Client as TemporalClient
        async def _run():
            baseline_mem = get_all_processes_rss_mb()
            if baseline_mem > 0:
                result.memory_samples_mb.append(baseline_mem)
            client = await TemporalClient.connect(temporal_address, namespace=temporal_namespace)
            for _ in range(config.warmup):
                await client.execute_workflow(
                    "MCPMultiStepWorkflow",
                    args=[MULTI_STEP_PIPELINE, server_path],
                    task_queue="mcp-bench",
                    id=f"warmup-ms-{time.time_ns()}",
                )
            for i in range(config.iterations):
                start = time.perf_counter()
                try:
                    await client.execute_workflow(
                        "MCPMultiStepWorkflow",
                        args=[MULTI_STEP_PIPELINE, server_path],
                        task_queue="mcp-bench",
                        id=f"bench-ms-{i}-{time.time_ns()}",
                    )
                    result.successes += 1
                except Exception:
                    result.failures += 1
                elapsed = (time.perf_counter() - start) * 1000
                result.latencies_ms.append(elapsed)
                result.iterations += 1
                if (i + 1) % 10 == 0:
                    mem = get_all_processes_rss_mb()
                    if mem > 0:
                        result.memory_samples_mb.append(mem)
        import asyncio
        asyncio.run(_run())
    except ImportError:
        print("  [SKIP] temporalio not installed")
        result.failures = config.iterations
    except Exception as e:
        print(f"  [ERROR] Temporal multi-step benchmark failed: {e}")
        result.failures = config.iterations
    return result


# ─── Persistence Footprint ───────────────────────────────────────────────────

def measure_persistence_footprint() -> Dict[str, Any]:
    """Measure WAL file size and PostgreSQL DB size after benchmark."""
    result = {}

    # Velocity WAL (in shared /data volume from velocity-bench container)
    wal_path = Path("/data/velocity.wal")
    if wal_path.exists():
        result["velocity_wal_bytes"] = wal_path.stat().st_size
        result["velocity_wal_mb"] = wal_path.stat().st_size / (1024 * 1024)
    else:
        result["velocity_wal_bytes"] = 0
        result["velocity_wal_mb"] = 0

    # Temporal persistence (check if Temporal server is accessible)
    temporal_addr = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
    temporal_host = temporal_addr.split(":")[0]
    temporal_port = temporal_addr.split(":")[1] if ":" in temporal_addr else "7233"
    try:
        import urllib.request
        # Temporal's HTTP API — check if accessible
        req = urllib.request.Request(f"http://{temporal_host}:{temporal_port}/api/v1/namespaces/default")
        resp = urllib.request.urlopen(req, timeout=2)
        result["temporal_accessible"] = True
    except Exception:
        result["temporal_accessible"] = False

    return result


# ─── Main ────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="MCP Durable Execution Benchmark")
    parser.add_argument("--iterations", type=int, default=0, help="Override iteration count for all configs")
    parser.add_argument("--tools", type=str, default="bench_echo", help="Comma-separated tool names to benchmark")
    parser.add_argument("--configs", type=str, default="raw_mcp,temporal_mcp,velocity_mcp,nmcp_velocity",
                        help="Comma-separated config names to run")
    parser.add_argument("--output", type=str, default="mcp_bench_results.json", help="Output JSON file")
    parser.add_argument("--payload-size", type=str, default="small",
                        choices=["tiny", "small", "medium", "large"],
                        help="Payload size: tiny (80B), small (1KB), medium (10KB), large (100KB)")
    parser.add_argument("--concurrency", type=int, default=1, help="Number of concurrent workflow callers")
    args = parser.parse_args()

    bench_dir = os.path.dirname(os.path.abspath(__file__))
    # Look for server.js in mcp-bench/ subdirectory first, then same directory
    server_path = os.path.join(bench_dir, "mcp-bench", "server.js")
    if not os.path.exists(server_path):
        server_path = os.path.join(bench_dir, "server.js")
    tool_names = [t.strip() for t in args.tools.split(",")]
    config_names = [c.strip() for c in args.configs.split(",")]

    # Payload size multipliers
    payload_mult = {"tiny": 1, "small": 16, "medium": 128, "large": 1024}
    pm = payload_mult.get(args.payload_size, 16)

    # Tool arguments for each benchmark tool (scaled by --payload-size)
    tool_args = {
        # Micro-benchmark tools (existing)
        "bench_echo": {"message": "benchmark payload " + "x" * (64 * pm)},
        "bench_transform": {"items": [f"item_{i}_{'x' * (4 * pm)}" for i in range(10 * min(pm, 10))]},
        "bench_validate": {
            "data": {f"key_{i}": f"value_{i}_{'x' * (4 * pm)}" for i in range(10 * min(pm, 10))},
            "expectedKeys": [f"key_{i}" for i in range(10 * min(pm, 10))],
        },
        "bench_compose": {
            "fields": {f"f{i}": f"v{i}_{'x' * (8 * pm)}" for i in range(5 * min(pm, 5))},
            "template": "-".join(f"{{f{i}}}" for i in range(5 * min(pm, 5))),
        },
        # Realistic I/O-simulating tools
        "bench_db_query": {
            "query": "SELECT u.id, u.name, u.email, u.score, u.active, u.updated_at FROM users u WHERE u.active = true ORDER BY u.score DESC",
            "rowCount": 10 * min(pm, 50),
            "delayMs": 5,
        },
        "bench_api_call": {
            "endpoint": "/api/v1/users/profile",
            "method": "POST",
            "body": {
                "user_id": 12345,
                "fields": ["name", "email", "preferences", "avatar_url"],
                "metadata": {"source": "bench", "version": "1.0", "payload": "x" * (32 * pm)},
            },
            "delayMs": 10,
        },
        "bench_file_process": {
            "content": "\n".join(f'id:{i},name:user_{i},score:{i * 7 % 100},active:{"true" if i % 2 else "false"}' for i in range(20 * min(pm, 50))),
            "format": "csv",
            "delayMs": 3,
        },
        # Multi-step pipeline (chains 4 tools sequentially)
        "bench_multi_step": "__multi_step__",
    }

    all_results = {}

    print("=" * 70)
    print("  MCP Durable Execution Benchmark")
    print("  Measuring latency, memory footprint, and persistence footprint")
    print("=" * 70)
    print()

    for config_name in config_names:
        if config_name not in CONFIGS:
            print(f"  [SKIP] Unknown config: {config_name}")
            continue

        config = CONFIGS[config_name]
        if args.iterations > 0:
            config = BenchConfig(config.name, config.description, args.iterations, config.warmup)

        print(f"--- {config.name} ---")
        print(f"    {config.description}")
        print(f"    Iterations: {config.iterations}, Warmup: {config.warmup}")
        print()

        config_results = {}
        for tool_name in tool_names:
            arguments = tool_args.get(tool_name, {})
            is_multi_step = (tool_name == "bench_multi_step")
            print(f"  Tool: {tool_name}" + (" (4-step pipeline)" if is_multi_step else ""))

            if is_multi_step:
                runner_map = {
                    "raw_mcp": bench_raw_mcp_multi_step,
                    "temporal_mcp": bench_temporal_mcp_multi_step,
                    "velocity_mcp": bench_velocity_mcp_multi_step,
                }
            else:
                runner_map = {
                    "raw_mcp": bench_raw_mcp,
                    "temporal_mcp": bench_temporal_mcp,
                    "velocity_mcp": bench_velocity_mcp,
                    "nmcp_velocity": bench_nmcp_velocity,
                }
            runner = runner_map.get(config_name)

            if runner is None:
                print(f"    [SKIP] No runner for {config_name}")
                continue

            if is_multi_step:
                result = runner(tool_name, arguments, config)
            else:
                result = runner(server_path, tool_name, arguments, config)

            print(f"    p50: {result.p50_ms:.2f}ms | p99: {result.p99_ms:.2f}ms | "
                  f"mean: {result.mean_ms:.2f}ms | ops/s: {result.ops_per_sec:.1f}")
            print(f"    Success: {result.successes}/{result.iterations} | "
                  f"Peak mem: {result.peak_memory_mb:.1f}MB | "
                  f"Mem delta: {result.memory_delta_mb:+.1f}MB")
            print()

            config_results[tool_name] = {
                "p50_ms": round(result.p50_ms, 3),
                "p99_ms": round(result.p99_ms, 3),
                "mean_ms": round(result.mean_ms, 3),
                "ops_per_sec": round(result.ops_per_sec, 2),
                "successes": result.successes,
                "failures": result.failures,
                "iterations": result.iterations,
                "peak_memory_mb": round(result.peak_memory_mb, 2),
                "memory_delta_mb": round(result.memory_delta_mb, 2),
                "memory_samples_mb": [round(m, 2) for m in result.memory_samples_mb],
                "latencies_ms": [round(l, 3) for l in result.latencies_ms],
            }

        all_results[config_name] = {
            "config": config.name,
            "description": config.description,
            "tools": config_results,
        }

    # Persistence footprint
    print("--- Persistence Footprint ---")
    persistence = measure_persistence_footprint()
    if "velocity_wal_mb" in persistence:
        print(f"  Velocity WAL: {persistence['velocity_wal_mb']:.2f} MB")
    print()

    # Summary table
    print("=" * 70)
    print("  SUMMARY")
    print("=" * 70)
    print(f"{'Config':<35} {'p50 (ms)':>10} {'ops/s':>10} {'Peak MB':>10} {'WAL MB':>10}")
    print("-" * 75)
    for config_name, data in all_results.items():
        for tool_name, tool_data in data["tools"].items():
            print(f"{data['config'][:34]:<35} "
                  f"{tool_data['p50_ms']:>10.2f} "
                  f"{tool_data['ops_per_sec']:>10.1f} "
                  f"{tool_data['peak_memory_mb']:>10.1f} "
                  f"{persistence.get('velocity_wal_mb', 0):>10.2f}")

    # Write results — handle both relative and absolute output paths
    if os.path.isabs(args.output):
        output_path = args.output
    else:
        output_path = os.path.join(bench_dir, args.output)
    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    output = {
        "benchmark": "MCP Durable Execution",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "psutil_available": HAS_PSUTIL,
        "results": all_results,
        "persistence": persistence,
    }
    with open(output_path, "w") as f:
        json.dump(output, f, indent=2)
    print(f"\nResults written to: {output_path}")


if __name__ == "__main__":
    main()
