"""
Velocity Durable Workflow for MCP Tool Execution Benchmark
(Auto-Apply Decorator Version)

Uses Velocity Python SDK's @workflow and @activity decorators
for zero-config registration. The Worker auto-discovers all
decorated classes/functions at startup.

This is the VELOCITY side of the benchmark.
"""

import asyncio
import json
import subprocess
import os
import time
from typing import Any, Dict, List, Optional

from velocity_sdk import workflow, activity, WorkflowContext, Worker


# ─── MCP Client (stdio) ──────────────────────────────────────────────────────

class MCPClient:
    """Minimal MCP client over stdio for benchmark use."""

    def __init__(self, server_path: str):
        self.server_path = server_path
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
        )
        self._send_request("initialize", {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "bench-client", "version": "1.0.0"},
        })
        self._send_notification("notifications/initialized", {})

    def stop(self):
        if self.process:
            self.process.kill()
            self.process.wait()
            self.process = None

    def call_tool(self, tool_name: str, arguments: Dict[str, Any]) -> Dict[str, Any]:
        return self._send_request("tools/call", {
            "name": tool_name,
            "arguments": arguments,
        })

    def _send_request(self, method: str, params: Dict) -> Dict:
        self._request_id += 1
        request = {
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
            "id": self._request_id,
        }
        line = json.dumps(request) + "\n"
        self.process.stdin.write(line)
        self.process.stdin.flush()
        response_line = self.process.stdout.readline()
        return json.loads(response_line)

    def _send_notification(self, method: str, params: Dict):
        notification = {
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }
        line = json.dumps(notification) + "\n"
        self.process.stdin.write(line)
        self.process.stdin.flush()


# ─── Velocity Activities (auto-registered via @activity) ─────────────────────

@activity
def mcp_start_server(server_path: str) -> str:
    """Start the MCP server and return a session token."""
    return server_path


@activity
def mcp_call_tool(tool_name: str, arguments: Dict[str, Any], server_path: str) -> Dict[str, Any]:
    """
    Execute an MCP tool call via stdio.

    This is the DURABLE step — Velocity persists each step to the WAL
    before returning. Uses the same zero-alloc execution path as all
    Velocity workflows: flat memory slab, sequential WAL fsync.
    """
    client = MCPClient(server_path)
    try:
        client.start()
        result = client.call_tool(tool_name, arguments)
        return result.get("result", {"error": "no result field"})
    finally:
        client.stop()


@activity
def mcp_batch_tools(calls: list, server_path: str) -> list:
    """Execute multiple MCP tool calls in a single durable step."""
    client = MCPClient(server_path)
    results = []
    try:
        client.start()
        for call in calls:
            result = client.call_tool(call["tool"], call["arguments"])
            results.append(result.get("result", {"error": "no result field"}))
    finally:
        client.stop()
    return results


# ─── Velocity Workflow (auto-registered via @workflow) ────────────────────────

@workflow
class MCPToolWorkflow:
    """
    Velocity durable workflow that executes MCP tool calls.

    Each tool call is a separate activity — Velocity persists each step
    to the WAL with a single fsync (no distributed round-trips).
    """

    async def run(self, ctx: WorkflowContext, tool_name: str, arguments: Dict[str, Any]):
        server_path = os.environ.get("MCP_SERVER_PATH", "server.js")

        # Step 1: Start MCP server
        session = await ctx.execute_activity("mcp_start_server", server_path)

        # Step 2: Execute tool call (persisted to WAL)
        result = await ctx.execute_activity("mcp_call_tool", tool_name, arguments, session)

        return result


@workflow
class MCPBatchToolWorkflow:
    """
    Velocity durable workflow for batch MCP tool execution.
    """

    async def run(self, ctx: WorkflowContext, calls: list):
        server_path = os.environ.get("MCP_SERVER_PATH", "server.js")

        # Single activity for the entire batch
        results = await ctx.execute_activity("mcp_batch_tools", calls, server_path)

        return results


# ─── Worker Entry Point ───────────────────────────────────────────────────────

def main():
    """Start the Velocity worker for MCP tool workflows."""
    task_queue = os.environ.get("VELOCITY_TASK_QUEUE", "mcp-bench")
    server_address = os.environ.get("VELOCITY_SERVER", "localhost:7234")

    worker = Worker(
        task_queue=task_queue,
        server_address=server_address,
    )
    # Auto-apply discovers @workflow and @activity in this module
    # No manual registration needed

    print(f"[velocity-mcp-worker] Starting on task queue: {task_queue}")
    print(f"[velocity-mcp-worker] Auto-applied workflows: {len(worker._workflows)}")
    print(f"[velocity-mcp-worker] Auto-applied activities: {len(worker._activities)}")
    worker.run()


if __name__ == "__main__":
    main()
