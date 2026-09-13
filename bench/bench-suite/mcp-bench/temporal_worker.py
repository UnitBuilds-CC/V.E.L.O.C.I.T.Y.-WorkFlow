"""
Temporal Durable Workflow for MCP Tool Execution Benchmark

Wraps MCP tool calls as Temporal activities within a durable workflow.
The workflow orchestrates:
  1. Start MCP server subprocess
  2. Send JSON-RPC initialize
  3. Execute tool call (the durable step)
  4. Return result

This is the TEMPORAL side of the benchmark. The Velocity equivalent
is auto-generated from this file using the migration tool.
"""

import asyncio
import json
import subprocess
import sys
import time
import os
from datetime import timedelta
from typing import Any, Dict, Optional

from temporalio import workflow, activity
from temporalio.client import Client, WorkflowHandle
from temporalio.worker import Worker

# ─── MCP Client (stdio) ──────────────────────────────────────────────────────

class MCPClient:
    """Minimal MCP client over stdio for benchmark use."""

    def __init__(self, server_path: str):
        self.server_path = server_path
        self.process: Optional[subprocess.Popen] = None
        self._request_id = 0

    def start(self):
        """Spawn the MCP server subprocess."""
        self.process = subprocess.Popen(
            ["node", self.server_path],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        # Send initialize
        self._send_request("initialize", {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "bench-client", "version": "1.0.0"},
        })
        # Send initialized notification
        self._send_notification("notifications/initialized", {})

    def stop(self):
        """Kill the MCP server process."""
        if self.process:
            self.process.kill()
            self.process.wait()
            self.process = None

    def call_tool(self, tool_name: str, arguments: Dict[str, Any]) -> Dict[str, Any]:
        """Call an MCP tool and return the result."""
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
        # Read response line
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


# ─── Temporal Activities ─────────────────────────────────────────────────────

@activity.defn
async def mcp_start_server(server_path: str) -> str:
    """Activity: Start the MCP server and return a session token."""
    # In a real implementation, this would store the process handle.
    # For benchmark purposes, we return the server path as the token.
    # The actual process lifecycle is managed by the workflow.
    return server_path


@activity.defn
async def mcp_call_tool(tool_name: str, arguments: Dict[str, Any], server_path: str) -> Dict[str, Any]:
    """
    Activity: Call an MCP tool via stdio and return the result.

    This is the DURABLE step — Temporal persists the activity result
    so it survives crashes. Each invocation spawns a fresh MCP server
    process (since we can't persist subprocess handles).
    """
    client = MCPClient(server_path)
    try:
        client.start()
        result = client.call_tool(tool_name, arguments)
        return result.get("result", {"error": "no result field"})
    finally:
        client.stop()


@activity.defn
async def mcp_batch_tools(calls: list, server_path: str) -> list:
    """
    Activity: Execute multiple MCP tool calls in a single durable step.
    Uses a single MCP server process for all calls (reduces spawn overhead).
    """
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


# ─── Temporal Workflow ────────────────────────────────────────────────────────

@workflow.defn
class MCPToolWorkflow:
    """
    Temporal durable workflow that executes MCP tool calls.

    Each tool call is a separate activity — Temporal persists each result
    so the workflow can resume from the last completed step after a crash.
    """

    @workflow.run
    async def run(self, tool_name: str, arguments: Dict[str, Any], server_path: str = "server.js") -> Dict[str, Any]:
        # Step 1: Start MCP server (activity for durability)
        session = await workflow.execute_activity(
            mcp_start_server,
            server_path,
            start_to_close_timeout=timedelta(seconds=10),
        )

        # Step 2: Execute the tool call (activity for durability)
        result = await workflow.execute_activity(
            mcp_call_tool,
            args=[tool_name, arguments, session],
            start_to_close_timeout=timedelta(seconds=30),
        )

        return result


@workflow.defn
class MCPMultiStepWorkflow:
    """
    Temporal durable workflow that executes a realistic multi-step pipeline:
      1. Query database (bench_db_query)
      2. Call external API (bench_api_call)
      3. Process/transform results (bench_transform)
      4. Compose final response (bench_compose)
    Each step is a separate durable activity.
    """

    @workflow.run
    async def run(
        self,
        steps: list,
        server_path: str = "server.js",
    ) -> list:
        results = []
        for step in steps:
            result = await workflow.execute_activity(
                mcp_call_tool,
                args=[step["tool"], step["arguments"], server_path],
                start_to_close_timeout=timedelta(seconds=30),
            )
            results.append(result)
        return results


@workflow.defn
class MCPBatchToolWorkflow:
    """
    Temporal durable workflow that executes multiple MCP tool calls
    in a single batch (all within one durable workflow).
    """

    @workflow.run
    async def run(self, calls: list) -> list:
        server_path = "server.js"

        # Single activity for the entire batch
        results = await workflow.execute_activity(
            mcp_batch_tools,
            args=[calls, server_path],
            start_to_close_timeout=timedelta(seconds=60),
        )

        return results


# ─── Worker Entry Point ───────────────────────────────────────────────────────

async def main():
    """Start the Temporal worker for MCP tool workflows."""
    client = await Client.connect(
        os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"),
        namespace=os.environ.get("TEMPORAL_NAMESPACE", "default"),
    )

    worker = Worker(
        client,
        task_queue=os.environ.get("TEMPORAL_TASK_QUEUE", "mcp-bench"),
        workflows=[MCPToolWorkflow, MCPMultiStepWorkflow, MCPBatchToolWorkflow],
        activities=[mcp_start_server, mcp_call_tool, mcp_batch_tools],
    )

    print(f"[temporal-mcp-worker] Starting on task queue: {worker.task_queue}")
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
