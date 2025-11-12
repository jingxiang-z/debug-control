# Debug Control

Debug Control is a unified, secure control plane for diagnosing and troubleshooting production systems across diverse infrastructure—bare-metal servers, virtual machines, and Kubernetes clusters. It provides a consistent, permission-based interface to execute diagnostics and stream logs from any target, accelerating incident response and eliminating the need to switch between disparate tools.

## About The Project

Modern production environments span multiple clusters, regions, and infrastructure types. During incidents, engineers waste critical time switching between jump hosts, `kubeconfig` contexts, and different host-level access mechanisms—each with its own authentication model and audit trail.

Debug Control solves this by unifying access control, command execution, and observability behind a single, consistent workflow powered by centralized policy enforcement.

### Key Features

-   **Unified Access**: A single CLI (`debugctl`) to securely access any registered machine, whether it's on Kubernetes, a VM, or bare metal.
-   **Secure Execution**: Run allow-listed diagnostic commands (`ps`, `dmesg`, `netstat`) without direct SSH access or shell injection risks.
-   **Real-Time Log Streaming**: Stream logs from files or `journald` in real-time with `tail`, `follow`, and `since` capabilities.
-   **Policy as Code**: Centrally manage and enforce access policies and resource limits (e.g., timeouts, output size) using Kubernetes CRDs.
-   **Zero-Trust Security**: All communication is secured with mutual TLS (mTLS), and agents initiate all connections outbound. No inbound ports are required on target machines.
-   **Immutable Audit Trail**: Every action (command execution, log retrieval, policy change) is recorded in an immutable audit log stored in PostgreSQL.

## Architecture

The system consists of three core components: the **Control Plane** (a Kubernetes-native service), the **Agent** (`debugd`) running on each target machine, and the **CLI** (`debugctl`) used by operators.

```
                        ┌───────────────────────────────────────────┐
                        │        Management Kubernetes Cluster      │
                        │───────────────────────────────────────────│
   SRE Workstation      │  ┌─────────────────────────────────────┐  │
┌───────────────────┐   │  │  Control Plane API (gRPC/HTTP)      │  │
│  debugctl (CLI)   │───┼──┤  - RBAC (k8s)                       │  │
└───────────────────┘   │  │  - Request Validation (Policy CRD)  │  │
                        │  └──────────────┬──────────────────────┘  │
                        │                 │                         │
                        │  ┌──────────────▼──────────────────────┐  │
                        │  │   Controller / Dispatcher           │  │
                        │  └──────────────┬──────────────────────┘  │
                        │                 │ (mTLS, outbound-only)   │
                        │  ┌──────────────▼──────────────────────┐  │
                        │  │         CRDs + PostgreSQL           │  │
                        │  └─────────────────────────────────────┘  │
                        └───────────────────────────────────────────┘
                                           ▲
                                           │ (mTLS)
                                           │
     ┌───────────────────────┐    ┌───────────────────────┐    ┌───────────────────────┐
     │   K8s Node (DaemonSet)│    │       VM (systemd)    │    │   Bare-metal (systemd)│
     │  ┌──────────────────┐ │    │  ┌──────────────────┐ │    │  ┌──────────────────┐ │
     │  │   Agent (debugd) │ │    │  │   Agent (debugd) │ │    │  │   Agent (debugd) │ │
     │  └──────────────────┘ │    │  └──────────────────┘ │    │  └──────────────────┘ │
     └───────────────────────┘    └───────────────────────┘    └───────────────────────┘
```

For more details, see the complete [Technical Design](DESIGN.md) and [Requirements](REQUIREMENT.md).

## Getting Started

*(This section is a placeholder and will be updated as the project matures.)*

### Prerequisites

-   Go 1.24.9
-   `protoc` (Protocol Buffer compiler)
-   A running Kubernetes cluster for the Control Plane
-   A PostgreSQL database

### Installation

1.  **Deploy the Control Plane**:
    ```bash
    # Placeholder for Helm or Kustomize instructions
    helm install debugcontrol ./deploy/helm

    # Or run the binary directly while developing:
    ./debugcontrol -kubeconfig ~/.kube/config -default-policy default-policy \
      -audit-dsn postgres://postgres@localhost:5432/debugcontrol?sslmode=disable
    ```

2.  **Install the Agent (`debugd`)**:
    -   **On Kubernetes**: Deploy the agent as a DaemonSet.
    -   **On VMs/Bare-Metal**: Install and run the `debugd` binary as a `systemd` service.

3.  **Install the CLI (`debugctl`)**:
    Download the latest `debugctl` binary from the releases page and place it in your `PATH`.

## Usage Examples

The `debugctl` CLI is the primary way for users to interact with the system.

#### List available machines
```bash
# List all machines
debugctl machines list

# List machines matching a label selector
debugctl machines list --selector=env=prod,region=us-west
```

#### Execute a remote command
```bash
# Execute 'dmesg' on a target machine
debugctl exec --machine=db-host-01 -- dmesg

# Execute 'ps aux' with a 30-second timeout
debugctl exec --machine=web-server-03 --timeout=30s -- ps aux
```

#### Retrieve logs
```bash
# Tail the last 100 lines of a log file
debugctl logs /var/log/app.log --machine=app-vm-02 --tail=100

# Stream logs from journald in real-time
debugctl logs --journal-unit=nginx.service --machine=web-01 --follow
```

#### Query the audit log
```bash
# List all recent audit events
debugctl audit list

# Filter events by user or machine
debugctl audit list --actor=sre-jane --machine=db-host-01
```

## Project Structure

The repository is organized as a standard Go project.

| Path                  | Description                                                                 |
| --------------------- | --------------------------------------------------------------------------- |
| `cmd/`                | Main application entry points for the three binaries.                       |
| `cmd/debugcontrol`    | The Control Plane backend service.                                          |
| `cmd/debugd`          | The Agent daemon that runs on target machines.                              |
| `cmd/debugctl`        | The CLI tool for operators and SREs.                                        |
| `internal/`           | All private application logic for the agent and server.                     |
| `pkg/`                | Public, shareable libraries (e.g., generated Protobuf Go code).             |
| `proto/`              | The Protobuf source files (`.proto`) that define the gRPC API contracts.    |
| `db/migrations/`      | SQL migration scripts for the PostgreSQL audit database.                    |
| `deploy/`             | Deployment artifacts (e.g., Helm charts, systemd units).                    |
| `k8s/`                | Kubernetes manifests, including CRDs for `Machine` and `Policy`.            |

## Contributing

Contributions are welcome! Please feel free to open an issue or submit a pull request.

*(A more formal contributing guide will be added later.)*

## License

Distributed under the Apache 2.0 License. See `LICENSE` for more information.
