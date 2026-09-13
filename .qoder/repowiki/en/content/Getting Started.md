# Getting Started

<cite>
**Referenced Files in This Document**
- [README.md](file://README.md)
- [getting_started.md](file://docs/getting_started.md)
- [deployment.md](file://docs/deployment.md)
- [setup_dev_server.md](file://docs/setup_dev_server.md)
- [troubleshooting.md](file://docs/troubleshooting.md)
- [docker-compose.yml](file://docker-compose.yml)
- [hello-world.ts](file://server/sdk-typescript/examples/hello-world.ts)
- [simple_worker.py](file://sdk/python/examples/simple_worker.py)
</cite>

## Table of Contents
1. [Introduction](#introduction)
2. [Project Structure](#project-structure)
3. [Core Components](#core-components)
4. [Architecture Overview](#architecture-overview)
5. [Detailed Component Analysis](#detailed-component-analysis)
6. [Dependency Analysis](#dependency-analysis)
7. [Performance Considerations](#performance-considerations)
8. [Troubleshooting Guide](#troubleshooting-guide)
9. [Conclusion](#conclusion)
10. [Appendices](#appendices)

## Introduction
This guide helps you set up and run your first Velocity workflow quickly. It explains the three deployment flavors, installation methods (Docker, Helm, npm, pip, Maven, Go, Cargo, pre-built binaries), a development server with an in-memory engine, quick start examples for all seven SDKs, and a docker-compose-based development environment. It also covers common setup issues and troubleshooting steps.

## Project Structure
Velocity provides a single Rust core engine wrapped by different server flavors and language SDKs. For local development, the dev server offers HTTP and gRPC endpoints without external dependencies. Production deployments can use Docker or Kubernetes via Helm. The repository includes example workers and clients to get started immediately.

```mermaid
graph TB
A["Language SDKs<br/>TypeScript, Python, Go, Java, Rust, PHP, Ruby"] --> B["Dev/Production Server<br/>HTTP + gRPC"]
B --> C["Workflow Engine<br/>WAL + Slab Storage"]
C --> D["Persistence<br/>.slab files / WAL / Postgres (Embedded)"]
```

**Diagram sources**
- [README.md:27-74](file://README.md#L27-L74)
- [getting_started.md:37-91](file://docs/getting_started.md#L37-L91)
- [setup_dev_server.md:24-40](file://docs/setup_dev_server.md#L24-L40)

**Section sources**
- [README.md:27-74](file://README.md#L27-L74)
- [getting_started.md:37-91](file://docs/getting_started.md#L37-L91)

## Core Components
- Three deployment flavors:
  - Server (VCTP/WAL): Temporal-compatible gRPC path; best for performance and migration from Temporal.
  - Binary (NMCP/shmem+WS, HTTP REST): Lightweight, no external DB required; good for Restate-style workflows.
  - Embedded (PostgreSQL SERIALIZABLE): DBOS-compatible embedded durability using PostgreSQL.
- Dev server: In-memory engine with HTTP API and optional gRPC; ideal for local development.
- SDKs: TypeScript, Python, Go, Java, Rust, PHP, Ruby connect over gRPC or HTTP depending on flavor.

When to choose each:
- Choose Server when you want maximum performance and Temporal compatibility.
- Choose Binary when you prefer lightweight HTTP APIs and minimal dependencies.
- Choose Embedded when you need PostgreSQL-backed durability and DBOS compatibility.

**Section sources**
- [README.md:66-74](file://README.md#L66-L74)
- [getting_started.md:37-91](file://docs/getting_started.md#L37-L91)
- [setup_dev_server.md:24-40](file://docs/setup_dev_server.md#L24-L40)

## Architecture Overview
The architecture centers around a zero-allocation core engine exposed through a server process. Clients use any supported SDK to start workflows, poll tasks, and handle results. The dev server enables rapid iteration without external services.

```mermaid
sequenceDiagram
participant Client as "SDK Client"
participant Server as "Dev/Prod Server"
participant Engine as "Workflow Engine"
participant Store as "Persistence (.slab/WAL/PG)"
Client->>Server : Start workflow (gRPC/HTTP)
Server->>Engine : Enqueue task
Engine->>Store : Persist step (WAL/fsync)
Note over Engine,Store : O(1) recovery via slab + Merkle verification
Server-->>Client : Handle/result
```

**Diagram sources**
- [README.md:27-74](file://README.md#L27-L74)
- [setup_dev_server.md:24-40](file://docs/setup_dev_server.md#L24-L40)

## Detailed Component Analysis

### Development Server (In-Memory Engine)
- Purpose: One-command local development with HTTP API and optional gRPC; no external database required.
- Key capabilities: Deep health checks, Prometheus metrics, AES-256-GCM encryption at rest, request size limits, graceful shutdown.
- Ports: Default HTTP 7233; gRPC enabled via flag.

Quick start:
- Build and run the dev server in release mode.
- Verify health endpoint responds.
- Use HTTP or gRPC to start workflows.

```mermaid
flowchart TD
Start(["Start dev server"]) --> Build["Build velocity-dev-server"]
Build --> Run["Run with default ports"]
Run --> Health{"Health OK?"}
Health --> |Yes| UseAPI["Use HTTP/gRPC to start workflows"]
Health --> |No| Diagnose["Check logs, ports, permissions"]
```

**Diagram sources**
- [setup_dev_server.md:72-109](file://docs/setup_dev_server.md#L72-L109)

**Section sources**
- [setup_dev_server.md:72-109](file://docs/setup_dev_server.md#L72-L109)
- [setup_dev_server.md:213-244](file://docs/setup_dev_server.md#L213-L244)

### Installation Methods
- Docker: Pull and run the official image; exposes HTTP and gRPC ports.
- Helm: Add repo and install chart with replicas and configuration.
- npm: Install TypeScript SDK package.
- pip: Install Python SDK package.
- Maven: Add Java SDK dependency.
- Go: Get Go SDK module.
- Cargo: Install Rust server binary.
- Pre-built binaries: Download from releases for Linux, macOS, Windows (amd64/arm64).

Notes:
- For local development, building the dev server is often fastest.
- For production, use Docker or Helm with persistence and monitoring configured.

**Section sources**
- [README.md:101-144](file://README.md#L101-L144)
- [deployment.md:37-147](file://docs/deployment.md#L37-L147)

### Quick Start Examples (All Seven SDKs)
Below are concise references to create and execute a basic workflow in each SDK. Replace connection details with your server address.

- TypeScript:
  - Create a client pointing to the server.
  - Start a workflow with id, type, queue, and input.
  - Await result.
  - Example reference: [hello-world.ts:38-61](file://server/sdk-typescript/examples/hello-world.ts#L38-L61)

- Python:
  - Create a client with host/port.
  - Start a workflow with options including id, type, queue, and input.
  - Wait for completion and print result.
  - Example reference: [simple_worker.py:77-122](file://sdk/python/examples/simple_worker.py#L77-L122)

- Go:
  - Initialize client with host port.
  - Execute workflow with options and input.
  - Handle result and error.

- Java:
  - Configure client with server address.
  - Execute workflow with options and input.
  - Retrieve result.

- Rust:
  - Initialize client.
  - Start workflow with key and input.
  - Complete steps and retrieve result.

- PHP:
  - Instantiate client with server address.
  - Start workflow with parameters.
  - Poll for completion.

- Ruby:
  - Create client with server address.
  - Start workflow with parameters.
  - Retrieve result.

For concrete code patterns, see the SDK quick reference and examples linked below.

**Section sources**
- [sdk_quick_reference.md:7-68](file://docs/sdk_quick_reference.md#L7-L68)
- [hello-world.ts:38-61](file://server/sdk-typescript/examples/hello-world.ts#L38-L61)
- [simple_worker.py:77-122](file://sdk/python/examples/simple_worker.py#L77-L122)

### Development Environment with docker-compose
- The provided compose file runs a full stack: server, PostgreSQL, Prometheus, Grafana, CLI, and web UI.
- Services expose HTTP and gRPC ports; health checks ensure readiness.
- To start locally:
  - Build and bring up services.
  - Verify server health endpoint.
  - Use the web UI or CLI to manage workflows.

```mermaid
graph LR
A["Local Machine"] --> B["velocity-server"]
B --> C["postgres"]
B --> D["prometheus"]
B --> E["grafana"]
A --> F["velocity-web"]
A --> G["velocity-cli"]
```

**Diagram sources**
- [docker-compose.yml:20-245](file://docker-compose.yml#L20-L245)

**Section sources**
- [docker-compose.yml:20-245](file://docker-compose.yml#L20-L245)

## Dependency Analysis
- SDKs depend on the server’s HTTP/gRPC endpoints.
- The server depends on the workflow engine for task scheduling, timers, and persistence.
- Persistence may be in-memory (dev), WAL/.slab (Server/Binary), or PostgreSQL (Embedded).
- Optional observability components (Prometheus/Grafana) consume metrics endpoints.

```mermaid
graph TB
TS["TypeScript SDK"] --> Srv["Server"]
PY["Python SDK"] --> Srv
GO["Go SDK"] --> Srv
JA["Java SDK"] --> Srv
RS["Rust SDK"] --> Srv
PH["PHP SDK"] --> Srv
RB["Ruby SDK"] --> Srv
Srv --> Eng["Workflow Engine"]
Eng --> Pers["Persistence (.slab/WAL/PG)"]
```

**Diagram sources**
- [README.md:187-224](file://README.md#L187-L224)
- [docker-compose.yml:20-245](file://docker-compose.yml#L20-L245)

**Section sources**
- [README.md:187-224](file://README.md#L187-L224)

## Performance Considerations
- Dev server uses in-memory storage; suitable for local iteration.
- Production Server/Binary enforce strict fsync per operation and use slab files with Merkle verification for fast recovery.
- Embedded flavor uses PostgreSQL SERIALIZABLE transactions for durability.
- Monitor metrics (/metrics) and health (/health) to tune throughput and latency.

[No sources needed since this section provides general guidance]

## Troubleshooting Guide
Common issues and resolutions:
- Server won’t start:
  - Port conflicts: change port or stop conflicting process.
  - Missing native library: build the Rust core.
  - Data directory not writable: fix permissions.
  - Corrupted slab: remove corrupted .slab files and restart.
- Worker cannot connect:
  - Verify server health endpoint.
  - Confirm correct port and TLS settings.
  - Check firewall and Docker port mappings.
- Workflow stuck running:
  - Ensure worker is registered on the correct queue.
  - Verify workflow type name matches exactly.
  - Check total steps vs actual steps.
- Signal not received:
  - Check signal name and handler registration.
  - Ensure workflow is still running.
- High memory usage:
  - Configure retention policies.
  - Monitor slab arena size and WAL rotation.
- Slow task dispatch:
  - Scale out workers.
  - Optimize handlers to avoid blocking I/O.
  - Increase max workflows if hitting limits.
- WAL fsync errors:
  - Check disk space and health.
  - Verify permissions and mount status.
  - Do not disable strict fsync in production.

Debugging techniques:
- Enable debug logging.
- Inspect slab state and verify Merkle roots.
- Use OpenTelemetry tracing.
- Dump and inspect WAL entries.

**Section sources**
- [troubleshooting.md:15-145](file://docs/troubleshooting.md#L15-L145)
- [troubleshooting.md:148-231](file://docs/troubleshooting.md#L148-L231)

## Conclusion
You now have the essentials to install Velocity, choose the right flavor, start the dev server, write and run your first workflow across multiple SDKs, and operate a local docker-compose environment. Use the troubleshooting guide to resolve common issues and consult the deployment docs for production hardening.

[No sources needed since this section summarizes without analyzing specific files]

## Appendices

### Flavor Selection Cheat Sheet
- Server: Best for Temporal migrations and maximum gRPC performance.
- Binary: Best for lightweight HTTP workflows and minimal dependencies.
- Embedded: Best for DBOS migrations and PostgreSQL-backed durability.

**Section sources**
- [getting_started.md:37-91](file://docs/getting_started.md#L37-L91)
- [deployment.md:24-34](file://docs/deployment.md#L24-L34)

### First Workflow Checklist
- Start the dev server or production server.
- Install your SDK.
- Define a simple workflow and activity.
- Start a worker on a task queue.
- Start a workflow from a client and await the result.

**Section sources**
- [getting_started.md:169-245](file://docs/getting_started.md#L169-L245)
- [hello-world.ts:38-61](file://server/sdk-typescript/examples/hello-world.ts#L38-L61)
- [simple_worker.py:77-122](file://sdk/python/examples/simple_worker.py#L77-L122)