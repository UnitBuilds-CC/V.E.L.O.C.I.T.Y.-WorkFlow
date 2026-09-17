# Getting Started with VELOCITY-WorkFlow

> Your first durable workflow in under five minutes.

---

## Table of Contents

1. [What is VELOCITY-WorkFlow?](#what-is-velocity-workflow)
2. [Three Flavors](#three-flavors)
3. [Prerequisites](#prerequisites)
4. [Installation](#installation)
5. [Quick Start: Your First Workflow](#quick-start-your-first-workflow)
6. [Running a Worker](#running-a-worker)
7. [Sending Signals and Queries](#sending-signals-and-queries)
8. [Next Steps](#next-steps)

---

## What is VELOCITY-WorkFlow?

VELOCITY-WorkFlow is a hardware-native, zero-allocation durable execution engine. It provides the same programming model as Temporal — workflows, activities, signals, queries, task queues — but replaces the event-sourcing replay architecture with an O(1) slab pointer-cast model built on `#![no_std]` Rust, memory-mapped slabs, and Merkle-verified state.

**Key benefits over traditional workflow engines:**

| Feature | Traditional Engines | VELOCITY-WorkFlow |
|---------|-------------------|-------------------|
| Crash recovery | O(N) event replay | O(1) pointer cast (< 0.001 ms) |
| Memory allocation | Managed heap + GC | Zero-allocation slab allocator |
| State verification | Trust database admin | SHA-256 Merkle root per slab |
| Infrastructure | 4+ services + database | Single binary or embedded |
| Transport | gRPC/HTTP2 | VCTP zero-copy UDP + shared memory |
| Encryption | External KMS | AES-256-GCM with key rotation |

---

## Three Flavors

VELOCITY-WorkFlow ships in three flavors. Choose the one that matches your use case:

| Flavor | Protocol | Best For | Quick Start |
|--------|----------|----------|-------------|
| **Velocity Server** | VCTP (UDP) + WAL | Temporal migration; maximum performance | `make run` |
| **Velocity Binary** | HTTP/JSON + NMCP/shmem+WS | Restate migration; lightweight; no external DB | `make run` |
| **Velocity Embedded** | HTTP + Postgres | DBOS migration; embedded durability | `make run-embedded` |

All flavors start on `localhost:7233` (HTTP) and `localhost:7234` (gRPC). For Embedded, start PostgreSQL first:

```bash
docker run -d --name velocity-pg -p 5432:5432 -e POSTGRES_PASSWORD=velocity postgres:16
make run-embedded
```

---

## Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| **Rust** | 1.82+ (stable) | Build the core engine |
| **.NET SDK** | 10.0-preview | Build the server |
| **Your language SDK** | See below | Write workflows |
| **Docker** (optional) | 24+ | Containerized deployment |

### Supported SDK Languages

- **Python** 3.10+
- **TypeScript** / Node.js 18+
- **Go** 1.21+
- **Java** 17+
- **Rust** 1.82+
- **PHP** 8.1+
- **Ruby** 3.1+

---

## Installation

### 1. Build the Server

```bash
git clone https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow.git
cd VELOCITY-WorkFlow

# Build everything (Rust core + server)
make install

# Start the dev server (HTTP :7233, gRPC :7234)
make run

# Or build just the Rust engine core (for embedded/serverless)
make build
```

The server starts on `localhost:7233` (HTTP API) and `localhost:7234` (VCTP/UDP when enabled).

### 2. Install Your Language SDK

**Python:**
```bash
pip install velocity-workflow
```

**Go:**
```bash
go get github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go
```

**TypeScript:**
```bash
npm install @velocity-workflow/sdk
```

**Java:**
```groovy
implementation 'io.github.unitbuilds-cc:velocity-sdk-java:1.0.0'
```

> **Building SDKs from source:** Use `make sdk-all` to build all SDKs, or individually:
> `make sdk-python`, `make sdk-go`, `make sdk-ts`, `make sdk-java`

### 3. Docker (Alternative)

```bash
# Build Docker images (uses docker/build.sh)
make docker

# Start the full stack
make docker-run

# Verify the server is running
curl http://localhost:7233/health
```

---

## Quick Start: Your First Workflow

### Step 1: Define a Workflow (Python)

```python
from velocity import workflow, signal, query

@workflow()
class GreetingWorkflow:
    def __init__(self, name: str):
        self.name = name
        self.status = "initialized"

    async def run(self) -> str:
        self.status = "generating"
        greeting = await self.generate_greeting()
        self.status = "notifying"
        await self.send_notification(greeting)
        self.status = "completed"
        return greeting

    async def generate_greeting(self) -> str:
        return f"Hello, {self.name}! Welcome to VELOCITY-WorkFlow."

    async def send_notification(self, message: str) -> None:
        print(f"[notification] {message}")

    @signal
    def confirm_payment(self, amount: float) -> None:
        print(f"Payment confirmed: ${amount}")

    @query
    def get_status(self) -> str:
        return self.status
```

### Step 2: Start a Worker

```python
from velocity import Worker

worker = Worker("localhost:7234")
worker.register(GreetingWorkflow, task_queue="greetings")
worker.start()
print("Worker is polling for tasks...")
```

### Step 3: Start a Workflow Execution

```python
from velocity import Client

client = Client("localhost:7234")
handle = client.start_workflow(
    GreetingWorkflow,
    args=["World"],
    task_queue="greetings",
)
result = handle.result()
print(f"Result: {result}")
# Output: Result: Hello, World! Welcome to VELOCITY-WorkFlow.
```

### TypeScript Equivalent

```typescript
import { Durable, VelocityClient } from '@velocity-workflow/sdk';

@Durable()
export async function greetingWorkflow(name: string): Promise<string> {
  const greeting = await generateGreeting(name);
  await sendNotification(greeting);
  return greeting;
}

async function generateGreeting(name: string): Promise<string> {
  return `Hello, ${name}! Welcome to VELOCITY-WorkFlow.`;
}

async function sendNotification(message: string): Promise<void> {
  console.log(`[notification] ${message}`);
}

// Start a worker and execute
const client = new VelocityClient('localhost:7234');
const worker = await client.createWorker({
  taskQueue: 'greetings',
  workflows: [greetingWorkflow],
});
await worker.start();

const handle = await client.startWorkflow('greetingWorkflow', {
  taskQueue: 'greetings',
  args: ['World'],
});
console.log(`Result: ${await handle.result()}`);
```

---

## Running a Worker

See the `examples/simple_worker` file in your SDK directory for a complete working example.

```bash
# Python
python shared/sdk/python/examples/simple_worker.py

# Go
cd shared/sdk/go && go run examples/simple_worker.go

# TypeScript
cd shared/sdk/typescript && npx ts-node examples/simple-worker.ts

# Java
cd shared/sdk/java && ./gradlew run -PmainClass=io.velocity.examples.SimpleWorker
```

---

## Sending Signals and Queries

### Signals (External Events)

Signals inject external events into a running workflow. Define them with the `@signal` decorator:

```python
# On the workflow class
@workflow()
class OrderWorkflow:
    def __init__(self):
        self.paid = False

    async def run(self) -> str:
        await self.wait_for_payment()  # blocks until signal received
        return "order-fulfilled"

    @signal
    def confirm_payment(self, amount: float) -> None:
        self.paid = True
        print(f"Payment confirmed: ${amount}")

# From the client
handle = client.start_workflow(OrderWorkflow, task_queue="orders")
handle.signal("confirm_payment", 99.99)
```

### Queries (Read-Only State)

Queries read workflow state without modifying it. Define them with the `@query` decorator:

```python
# On the workflow class
@query
def get_status(self) -> str:
    return self.status

# From the client
status = handle.query("get_status")
print(f"Current state: {status}")
```

---

## Next Steps

Now that you have a running workflow, explore the deeper topics:

| Topic | Description |
|-------|-------------|
| [User Guide](user_guide.md) | Complete guide: concepts, patterns, SDKs, testing, production |
| [Architecture Guide](architecture.md) | Deep dive into the slab engine, WAL, and replication |
| [SDK Guide](sdk_guide.md) | Language-specific SDK documentation for all 7 languages |
| [Deployment Guide](deployment.md) | Docker, Kubernetes, and production deployment |
| [Migration Guide](migration_from_temporal.md) | Migrate from Temporal to VELOCITY-WorkFlow |
| [API Reference](api_reference.md) | Full gRPC API and SDK method reference |
| [Troubleshooting](troubleshooting.md) | Common issues, debugging, and FAQ |

### Example Gallery

Each SDK ships with ready-to-run examples in `shared/sdk/{lang}/examples/`:

- `basic_workflow` — Start, signal, query, and complete a workflow using `@workflow` decorators
- `simple_worker` — Worker registration, polling, and task execution
- `order_workflow` — Full order processing with `@signal` and `@query` handlers
- `saga_pattern` — Distributed transaction with compensating actions
- `child_workflow` — Parent-child workflow orchestration
- `cron_schedule` — Recurring workflow execution
