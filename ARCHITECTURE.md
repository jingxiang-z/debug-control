# SRE Plane MVP architecture

This is the proposed design for the [V2 requirements](docs/requirements/v2.md). The [V1 design](docs/design/v1.md) describes the original Debug Control architecture.

```text
Linux GPU host                          Management cluster
┌──────────────────────────────┐        ┌──────────────────────────┐
│ Agent                        │        │ Control plane            │
│  Periodic timer ─┐           │        │                          │
│  Refresh request ┴► Evaluator│◄──────►│ Dispatcher and API       │◄── CLI
│      NVIDIA Go library       │  gRPC  │ Machine and DiagnosticRun│
│  Typed diagnostics and logs  │        │ PostgreSQL audit records │
└──────────────────────────────┘        └──────────────────────────┘
```

1. The [agent](docs/design/agent.md) runs NVIDIA Health Validation in process, independently of the outbound gRPC connection.
2. The [health model](docs/design/health-model.md) separates the NVIDIA verdict, freshness, coverage and connectivity.
3. The [control plane](docs/design/control-plane.md) publishes current state and serves inventory queries without contacting each host.
4. The [diagnostics workflow](docs/design/diagnostics.md) routes GPU and host inspection, approved log streams and invasive DCGM tests to separate typed handlers. Only health refresh reuses the periodic evaluator.

Active tests return findings to the caller independently of Machine health. The [access model](docs/design/access-control.md) defines Viewer, Operator and Admin permissions. NVIDIA owns check logic and severity aggregation. SRE Plane owns scheduling, transport, freshness, access control and presentation. The operator owns remediation.
