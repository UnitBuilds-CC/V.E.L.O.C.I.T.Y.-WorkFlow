"""
Python SDK wire test against the real velocity-workflow-server binary.

Spawns the Rust server with its gRPC endpoint enabled, then drives it purely
over the network with `velocity_sdk.VelocityClient`:

    RegisterNamespace → StartWorkflowExecution → PollWorkflowTaskQueue →
    RespondWorkflowTaskCompleted (CompleteWorkflow command) →
    DescribeWorkflowExecution → GetWorkflowExecutionHistory →
    QueryWorkflow (worker-answered) → UpdateWorkflowExecution

Run with:  python -m pytest tests/test_grpc_wire.py -v
Requires:  cargo build -p velocity-workflow-server (debug profile, `velocity-server` binary)
"""

import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from velocity_sdk import VelocityClient, WorkflowStatus  # noqa: E402
from velocity_sdk.velocity.v1 import workflow_service_pb2 as pb2  # noqa: E402
from velocity_sdk.velocity.v1 import common_pb2  # noqa: E402

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
SERVER_BIN = os.path.join(REPO_ROOT, "target", "debug", "velocity-server.exe")


def pick_port() -> int:
    """Pick a free TCP port on localhost."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def complete_command(result: bytes):
    """Build a CompleteWorkflow command."""
    return pb2.Command(
        complete_workflow=pb2.CompleteWorkflowCommandAttributes(
            result=common_pb2.Payload(data=result)
        )
    )


class TestGrpcWire(unittest.TestCase):
    """End-to-end wire tests: Python SDK ↔ real Rust gRPC server."""

    server: subprocess.Popen = None
    tmpdir: str = None
    port: int = 0

    @classmethod
    def setUpClass(cls):
        if not os.path.exists(SERVER_BIN):
            raise unittest.SkipTest(
                f"server binary not found at {SERVER_BIN}; "
                "run `cargo build -p velocity-workflow-server` first"
            )
        cls.tmpdir = tempfile.mkdtemp(prefix="velocity-py-wire-")
        cls.port = pick_port()
        cls.server = subprocess.Popen(
            [
                SERVER_BIN,
                "--grpc-port", str(cls.port),
                "--vctp-port", "0",
                "--ip", "127.0.0.1",
                "--wal-path", os.path.join(cls.tmpdir, "test.wal"),
                "--health-bind", "127.0.0.1:0",
                "--http-bench-port", "0",
            ],
            cwd=cls.tmpdir,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    @classmethod
    def tearDownClass(cls):
        if cls.server is not None:
            cls.server.terminate()
            try:
                cls.server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                cls.server.kill()

    def connect(self) -> VelocityClient:
        """Connect, retrying until the server is accepting connections."""
        client = VelocityClient(f"127.0.0.1:{self.port}")
        deadline = time.monotonic() + 20
        last_err = None
        while time.monotonic() < deadline:
            try:
                client.register_namespace("default")
                return client
            except Exception as e:  # noqa: BLE001 — retry until server is up
                last_err = e
                time.sleep(0.1)
        self.fail(f"could not connect to gRPC server: {last_err}")

    def test_workflow_complete_round_trip(self):
        """Start → poll → complete via command → describe/history confirm."""
        client = self.connect()
        try:
            handle = client.start_workflow(
                workflow_id="py-wire-1",
                workflow_type_id=1,
                task_queue="py-wire-q",
                total_steps=2,
            )
            self.assertNotEqual(handle.workflow_key, 0)

            # Act as the worker: poll the initial task and complete the workflow.
            task = client.poll_workflow_task_queue("py-wire-q", timeout_ms=10000)
            self.assertIsNotNone(task, "expected a workflow task")
            self.assertEqual(task["workflow_id"], "py-wire-1")
            self.assertTrue(
                client.respond_workflow_task_completed(
                    task["task_token"], commands=[complete_command(b"py-done")]
                )
            )

            status = client.wait_for_completion("py-wire-1", timeout_secs=10)
            self.assertEqual(status, WorkflowStatus.COMPLETED)

            history = client.get_history("py-wire-1")
            self.assertIn("WorkflowStarted", history)
            self.assertIn("WorkflowCompleted", history)
        finally:
            client.close()

    def test_query_delivered_to_worker_and_answered(self):
        """QueryWorkflow is delivered via pending_queries and answered by the worker."""
        client = self.connect()
        try:
            client.start_workflow(
                workflow_id="py-wire-2",
                workflow_type_id=2,
                task_queue="py-wire-q2",
                total_steps=2,
            )

            # Drain the initial workflow task so the workflow stays running.
            task = client.poll_workflow_task_queue("py-wire-q2", timeout_ms=10000)
            self.assertIsNotNone(task)
            client.respond_workflow_task_completed(task["task_token"], commands=[])

            # Query from a thread (the call blocks until the worker answers).
            answer = {}

            def do_query():
                try:
                    answer["result"] = client.query_workflow("py-wire-2", 99, b"42")
                except Exception as e:  # noqa: BLE001
                    answer["error"] = e

            qthread = threading.Thread(target=do_query)
            qthread.start()

            # The query re-drives the workflow; the next task carries it.
            task = client.poll_workflow_task_queue("py-wire-q2", timeout_ms=10000)
            self.assertIsNotNone(task, "expected a re-drive task carrying the query")
            self.assertEqual(len(task["pending_queries"]), 1)
            q = task["pending_queries"][0]
            self.assertEqual(q["query_name_id"], 99)
            self.assertEqual(q["args"], b"42")

            client.respond_workflow_task_completed(
                task["task_token"],
                commands=[],
                query_results={q["query_id"]: b"py-answer"},
            )
            qthread.join(timeout=10)
            self.assertEqual(answer.get("result"), b"py-answer")

            # The workflow must still be running after the query.
            self.assertEqual(client.get_status("py-wire-2"), WorkflowStatus.RUNNING)
        finally:
            client.close()

    def test_update_dispatched_to_running_workflow(self):
        """UpdateWorkflowExecution is accepted and lands in history as UpdateReceived."""
        client = self.connect()
        try:
            client.start_workflow(
                workflow_id="py-wire-3",
                workflow_type_id=3,
                task_queue="py-wire-q3",
                total_steps=2,
            )

            # Drain the initial workflow task.
            task = client.poll_workflow_task_queue("py-wire-q3", timeout_ms=10000)
            self.assertIsNotNone(task)
            client.respond_workflow_task_completed(task["task_token"], commands=[])

            update_id = client.update_workflow("py-wire-3", "my-update", b"args")
            self.assertTrue(update_id)

            # The update re-drives the workflow; the next task's history shows it.
            task = client.poll_workflow_task_queue("py-wire-q3", timeout_ms=10000)
            self.assertIsNotNone(task, "expected a re-drive task after the update")
            event_types = [e.event_type for e in task["history"].events]
            self.assertIn("UpdateReceived", event_types)
            client.respond_workflow_task_completed(task["task_token"], commands=[])
        finally:
            client.close()


if __name__ == "__main__":
    unittest.main()
