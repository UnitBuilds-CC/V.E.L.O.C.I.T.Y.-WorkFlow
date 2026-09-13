"""
VELOCITY-WorkFlow Python SDK

Cross-language worker SDK that connects to the VELOCITY-WorkFlow gRPC server.
Proves the architecture is portable beyond Rust — any language with gRPC
support can interact with the workflow engine.

Wire protocol: `velocity.v1.WorkflowService` (generated stubs live in
`velocity_sdk/velocity/v1/`). Regenerate with:

    python -m grpc_tools.protoc -I shared/proto \
        --python_out=sdk/python --grpc_python_out=sdk/python \
        shared/proto/velocity/v1/common.proto \
        shared/proto/velocity/v1/messages.proto \
        shared/proto/velocity/v1/workflow_service.proto

Usage:
    from velocity_sdk import VelocityClient

    client = VelocityClient("localhost:7234")
    client.register_namespace("default")
    handle = client.start_workflow("order-1", workflow_type_id=1, task_queue="main")
    client.signal_workflow(handle.workflow_id, signal_name_id=42)
    status = client.describe_workflow(handle.workflow_id)
"""

import grpc
import os
from dataclasses import dataclass
from typing import Optional
from enum import IntEnum


class WorkflowStatus(IntEnum):
    """Workflow execution status (matches WorkflowExecutionStatus proto enum)."""
    UNSPECIFIED = 0
    RUNNING = 1
    COMPLETED = 2
    FAILED = 3
    CANCELED = 4
    TERMINATED = 5
    CONTINUED_AS_NEW = 6
    TIMED_OUT = 7


@dataclass
class WorkflowHandle:
    """Handle to a running workflow."""
    workflow_id: str
    workflow_key: int
    run_id: str


@dataclass
class WorkflowDescription:
    """Description of a workflow's current state."""
    workflow_id: str
    status: WorkflowStatus


def task_queue_hash(name: str) -> int:
    """FNV-1a 64-bit hash — the canonical task-queue hash used by client and
    worker so both address the same engine-side queue."""
    h = 0xCBF29CE484222325
    for b in name.encode("utf-8"):
        h ^= b
        h = (h * 0x00000100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


class _Proto:
    """Aggregate facade over the three generated pb2 modules.

    Shared messages live in different proto files (common/messages/service),
    so this lets callers use a single namespace regardless of where a
    message was generated.
    """

    def __init__(self):
        from .velocity.v1 import common_pb2, messages_pb2, workflow_service_pb2
        self._mods = (workflow_service_pb2, messages_pb2, common_pb2)

    def __getattr__(self, name):
        for mod in self._mods:
            if hasattr(mod, name):
                return getattr(mod, name)
        raise AttributeError(name)


_PROTO = None


class VelocityClient:
    """
    gRPC client for the VELOCITY-WorkFlow server.

    Provides a Pythonic API for workflow lifecycle management:
    - Start/describe/terminate workflows
    - Signal, query and update running workflows
    - Poll and complete workflow/activity tasks (worker side)
    - Manage namespaces
    """

    def __init__(self, target: str, jwt_token: Optional[str] = None,
                 namespace: str = "default", tls: bool = False,
                 root_certificates: Optional[bytes] = None):
        """
        Connect to a VELOCITY-WorkFlow gRPC server.

        Args:
            target: gRPC server address (e.g., "localhost:7234")
            jwt_token: Optional JWT bearer token for authentication
            namespace: Namespace this client operates on
            tls: Enable TLS for secure connections. Required when connecting
                 to a remote server to prevent credential leakage in plaintext.
            root_certificates: Optional PEM-encoded root CA certificates for TLS
                               verification. If None, the system default CAs are used.
        """
        self._target = target
        self._namespace = namespace
        self._identity = f"velocity-sdk-python-{os.getpid()}"

        # Build channel credentials — use TLS for remote connections
        if tls:
            credentials = grpc.ssl_channel_credentials(root_certificates=root_certificates)
            self._channel = grpc.secure_channel(target, credentials)
        else:
            self._channel = grpc.insecure_channel(target)

        # Build metadata for auth
        self._metadata = []
        if jwt_token:
            self._metadata.append(("authorization", f"Bearer {jwt_token}"))

        # Lazy stub
        self._stub = None

    def _get_stub(self):
        """Lazy-initialize the gRPC stub."""
        if self._stub is None:
            try:
                from .velocity.v1 import workflow_service_pb2_grpc
                self._stub = workflow_service_pb2_grpc.WorkflowServiceStub(self._channel)
            except ImportError:
                raise ImportError(
                    "Generated gRPC stubs not found. Regenerate them from "
                    "shared/proto with python -m grpc_tools.protoc (see module docstring)."
                )
        return self._stub

    @staticmethod
    def _pb2():
        global _PROTO
        if _PROTO is None:
            _PROTO = _Proto()
        return _PROTO

    def _execution(self, pb2, workflow_id: str):
        return pb2.WorkflowExecution(workflow_id=workflow_id, run_id="")

    # ─── Namespace Management ────────────────────────────────────────────────

    def register_namespace(self, name: str, description: str = "") -> int:
        """Register a namespace (idempotent on the server for the same name)."""
        stub = self._get_stub()
        pb2 = self._pb2()
        resp = stub.RegisterNamespace(
            pb2.RegisterNamespaceRequest(namespace=name, description=description),
            metadata=self._metadata,
        )
        return resp.namespace_id

    # ─── Workflow Lifecycle ──────────────────────────────────────────────────

    def start_workflow(
        self,
        workflow_id: str,
        workflow_type_id: int = 1,
        task_queue: str = "default",
        total_steps: int = 4,
        input_data: Optional[bytes] = None,
    ) -> WorkflowHandle:
        """
        Start a new workflow execution.

        Args:
            workflow_id: External (string) workflow ID
            workflow_type_id: Workflow type identifier
            task_queue: Task queue name workers poll
            total_steps: Number of execution steps for the workflow slab
            input_data: Optional input payload

        Returns:
            WorkflowHandle with workflow_id, workflow_key, run_id
        """
        stub = self._get_stub()
        pb2 = self._pb2()

        request = pb2.StartWorkflowExecutionRequest(
            namespace=self._namespace,
            workflow_execution=self._execution(pb2, workflow_id),
            workflow_type=pb2.WorkflowType(
                name=str(workflow_type_id),
                type_id=workflow_type_id,
            ),
            task_queue=pb2.TaskQueue(
                name=task_queue,
                hash=task_queue_hash(task_queue),
                kind=0,
            ),
            input=pb2.Payload(data=input_data) if input_data else None,
            identity=self._identity,
            total_steps=total_steps,
        )
        resp = stub.StartWorkflowExecution(request, metadata=self._metadata)
        return WorkflowHandle(
            workflow_id=workflow_id,
            workflow_key=resp.workflow_key,
            run_id=resp.workflow_execution.run_id if resp.workflow_execution else "",
        )

    def describe_workflow(self, workflow_id: str) -> WorkflowDescription:
        """Get the current state of a workflow."""
        stub = self._get_stub()
        pb2 = self._pb2()

        resp = stub.DescribeWorkflowExecution(
            pb2.DescribeWorkflowExecutionRequest(
                namespace=self._namespace,
                workflow_execution=self._execution(pb2, workflow_id),
            ),
            metadata=self._metadata,
        )
        status = WorkflowStatus(resp.execution_info.status) if resp.execution_info \
            else WorkflowStatus.UNSPECIFIED
        return WorkflowDescription(workflow_id=workflow_id, status=status)

    def get_status(self, workflow_id: str) -> WorkflowStatus:
        """Convenience: fetch just the status of a workflow."""
        return self.describe_workflow(workflow_id).status

    def get_history(self, workflow_id: str) -> list:
        """Fetch the event history for a workflow (list of event type names)."""
        stub = self._get_stub()
        pb2 = self._pb2()

        resp = stub.GetWorkflowExecutionHistory(
            pb2.GetWorkflowExecutionHistoryRequest(
                namespace=self._namespace,
                workflow_execution=self._execution(pb2, workflow_id),
            ),
            metadata=self._metadata,
        )
        events = resp.history.events if resp.history else []
        return [e.event_type for e in events]

    def signal_workflow(
        self,
        workflow_id: str,
        signal_name_id: int,
        payload: bytes = b"",
    ) -> None:
        """Send a signal to a running workflow."""
        stub = self._get_stub()
        pb2 = self._pb2()

        stub.SignalWorkflowExecution(
            pb2.SignalWorkflowExecutionRequest(
                namespace=self._namespace,
                workflow_execution=self._execution(pb2, workflow_id),
                signal_name="",
                signal_name_id=signal_name_id,
                input=pb2.Payload(data=payload) if payload else None,
                identity=self._identity,
            ),
            metadata=self._metadata,
        )

    def query_workflow(
        self,
        workflow_id: str,
        query_name_id: int,
        args: bytes = b"",
    ) -> bytes:
        """
        Run a query against a workflow's worker and wait for the answer.

        The server delivers the query in the workflow's next task; the
        worker's registered query handler answers it. Blocks up to the
        server-side query deadline and returns the raw result bytes.
        """
        stub = self._get_stub()
        pb2 = self._pb2()

        resp = stub.QueryWorkflow(
            pb2.QueryWorkflowRequest(
                namespace=self._namespace,
                workflow_execution=self._execution(pb2, workflow_id),
                query=pb2.Query(
                    query_type="",
                    query_name_id=query_name_id,
                    query_args=pb2.Payload(data=args) if args else None,
                ),
            ),
            metadata=self._metadata,
        )
        return resp.query_result.data if resp.query_result else b""

    def update_workflow(
        self,
        workflow_id: str,
        update_name: str,
        args: bytes = b"",
    ) -> str:
        """
        Deliver an update to a running workflow.

        The update is buffered on the workflow and a workflow task is
        scheduled so the worker observes it. Returns the accepted update ID.
        """
        stub = self._get_stub()
        pb2 = self._pb2()

        resp = stub.UpdateWorkflowExecution(
            pb2.UpdateWorkflowExecutionRequest(
                namespace=self._namespace,
                workflow_execution=self._execution(pb2, workflow_id),
                update_id=f"update-{workflow_id}",
                update_name=update_name,
                args=pb2.Payload(data=args) if args else None,
                identity=self._identity,
                wait_policy=1,  # accepted
            ),
            metadata=self._metadata,
        )
        return resp.update_id

    def wait_for_completion(self, workflow_id: str, timeout_secs: float = 15.0) -> WorkflowStatus:
        """Block until the workflow reaches a terminal status or timeout."""
        import time
        deadline = time.monotonic() + timeout_secs
        while True:
            status = self.get_status(workflow_id)
            if status not in (WorkflowStatus.RUNNING, WorkflowStatus.UNSPECIFIED):
                return status
            if time.monotonic() >= deadline:
                raise TimeoutError(f"workflow {workflow_id} did not complete in {timeout_secs}s")
            time.sleep(0.025)

    # ─── Worker Poll/Respond Methods ──────────────────────────────────────────

    def poll_workflow_task_queue(
        self,
        task_queue: str,
        namespace: Optional[str] = None,
        identity: str = "",
        build_id: str = "1.0",
        timeout_ms: int = 10000,
    ) -> Optional[dict]:
        """
        Long-poll for a workflow task from the server.

        Returns None if no task is available within the timeout.
        Returns a dict with task_token, workflow_key, workflow_type,
        step_index, attempt, history and pending_queries on success.
        """
        stub = self._get_stub()
        pb2 = self._pb2()

        request = pb2.PollWorkflowTaskQueueRequest(
            namespace=namespace or self._namespace,
            task_queue=pb2.TaskQueue(name=task_queue, hash=task_queue_hash(task_queue)),
            identity=identity or self._identity,
            build_id=build_id,
            long_poll_timeout_ms=timeout_ms,
        )
        response = stub.PollWorkflowTaskQueue(request, metadata=self._metadata)

        # Empty response means no task available
        if response.task_token == 0:
            return None

        return {
            "task_token": response.task_token,
            "workflow_key": response.workflow_key,
            "workflow_id": response.workflow_execution.workflow_id if response.workflow_execution else "",
            "run_id": response.workflow_execution.run_id if response.workflow_execution else "",
            "workflow_type": response.workflow_type.name if response.workflow_type else "",
            "step_index": response.step_index,
            "attempt": response.attempt,
            "history": response.history,
            "pending_queries": [
                {
                    "query_id": q.query_id,
                    "query_name_id": q.query_name_id,
                    "args": q.query_args.data if q.query_args else b"",
                }
                for q in response.pending_queries
            ],
        }

    def respond_workflow_task_completed(
        self,
        task_token: int,
        commands: list = None,
        identity: str = "",
        namespace: Optional[str] = None,
        query_results: dict = None,
    ) -> bool:
        """Report successful completion of a workflow task.

        query_results maps str(query_id) → bytes answered by query handlers.
        """
        stub = self._get_stub()
        pb2 = self._pb2()

        qr = {}
        if query_results:
            for qid, result in query_results.items():
                qr[str(qid)] = pb2.Payload(data=result)

        request = pb2.RespondWorkflowTaskCompletedRequest(
            task_token=task_token,
            identity=identity or self._identity,
            commands=commands or [],
            namespace=namespace or self._namespace,
            query_results=qr,
        )
        stub.RespondWorkflowTaskCompleted(request, metadata=self._metadata)
        return True

    def poll_activity_task_queue(
        self,
        task_queue: str,
        namespace: Optional[str] = None,
        identity: str = "",
        build_id: str = "1.0",
        timeout_ms: int = 10000,
    ) -> Optional[dict]:
        """
        Long-poll for an activity task from the server.

        Returns None if no task is available within the timeout.
        Returns a dict with task_token, activity_type, input, workflow_key,
        step_index, and attempt on success.
        """
        stub = self._get_stub()
        pb2 = self._pb2()

        request = pb2.PollActivityTaskQueueRequest(
            namespace=namespace or self._namespace,
            task_queue=pb2.TaskQueue(name=task_queue, hash=task_queue_hash(task_queue)),
            identity=identity or self._identity,
            build_id=build_id,
            long_poll_timeout_ms=timeout_ms,
        )
        response = stub.PollActivityTaskQueue(request, metadata=self._metadata)

        if response.task_token == 0:
            return None

        return {
            "task_token": response.task_token,
            "workflow_key": response.workflow_key,
            "activity_type": response.activity_type.name if response.activity_type else "",
            "input": response.input.data if response.input else b"",
            "step_index": response.step_index,
            "attempt": response.attempt,
        }

    def respond_activity_task_completed(
        self,
        task_token: int,
        result: bytes = b"",
        identity: str = "",
        namespace: Optional[str] = None,
        workflow_key: int = 0,
        step_index: int = 0,
    ) -> bool:
        """Report successful completion of an activity task."""
        stub = self._get_stub()
        pb2 = self._pb2()

        request = pb2.RespondActivityTaskCompletedRequest(
            task_token=task_token,
            result=pb2.Payload(data=result),
            identity=identity or self._identity,
            namespace=namespace or self._namespace,
            workflow_key=workflow_key,
            step_index=step_index,
        )
        stub.RespondActivityTaskCompleted(request, metadata=self._metadata)
        return True

    def respond_activity_task_failed(
        self,
        task_token: int,
        failure: bytes = b"",
        identity: str = "",
        namespace: Optional[str] = None,
        workflow_key: int = 0,
        step_index: int = 0,
    ) -> bool:
        """Report failure of an activity task."""
        stub = self._get_stub()
        pb2 = self._pb2()

        request = pb2.RespondActivityTaskFailedRequest(
            task_token=task_token,
            failure=pb2.Payload(data=failure),
            identity=identity or self._identity,
            namespace=namespace or self._namespace,
            workflow_key=workflow_key,
            step_index=step_index,
        )
        stub.RespondActivityTaskFailed(request, metadata=self._metadata)
        return True

    def close(self):
        """Close the gRPC channel."""
        self._channel.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
