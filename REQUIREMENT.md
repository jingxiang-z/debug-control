# Debug Control Requirement

## Introduction

### Overview

Debug Control is a unified, secure control plane for diagnosing and troubleshooting production systems across diverse infrastructure—bare-metal servers, virtual machines, and Kubernetes clusters. It accelerates incident response by providing Site Reliability Engineers (SREs) with a consistent, permission-based interface to execute diagnostics and stream logs from any target, eliminating the need to switch between tools or access methods.

Modern production environments span multiple clusters, regions, and infrastructure types. During incidents, SREs waste critical time switching between jump hosts, kubeconfig contexts, and different host-level access mechanisms—each with its own authentication model, tooling, and audit trail. This fragmentation lengthens mean time to resolution (MTTR), introduces operational risk, and creates compliance gaps. Debug Control eliminates these friction points by unifying access control, command execution, and observability behind a single workflow powered by consistent policy enforcement.

### Goals & Non-Goals

#### Goals

- Provide a centralized, role-aware interface to discover, select, and debug target machines.
- Enable secure remote execution of common Linux diagnostic commands.
- Deliver low-latency, real-time log streaming and on-demand log retrieval.
- Unify authentication, authorization (RBAC), and audit logging across all targets.
- Integrate seamlessly with multi-cluster Kubernetes, VM/cloud providers, and on-premises bare-metal infrastructure.

#### Non-Goals

- Configuration management or orchestration platforms (not a replacement for Ansible, Terraform, or Argo).
- Metrics and telemetry collection systems (not a replacement for Prometheus or Grafana).
- Heavy-duty log aggregation and analysis platforms (not a replacement for Splunk or Elasticsearch).

### Target Users

- **On-call SREs and Incident Responders:** Require fast, reliable access to production systems during outages to gather diagnostic signals and resolve issues quickly.
- **Platform Engineers:** Build and maintain paved-road integrations, define access policies, and ensure audit compliance across the infrastructure.
- **Security and Compliance Teams:** Need centralized audit trails and policy enforcement to meet regulatory requirements and maintain security posture.

## Assumptions

- **Privileges:** The agent runs as a dedicated, non-privileged user (e.g., `debugd`). Access to specific diagnostic commands and log files is granted via `sudoers` configuration, allowing administrators to enforce least privilege. For example, the `debugd` user might be granted passwordless `sudo` access to run `/bin/ps` but not `/bin/rm`.
- **Network Connectivity:** All targets (bare-metal servers, VMs, Kubernetes nodes) have outbound network access to the management cluster control plane. No inbound connectivity is required.
- **Authentication & Identity:** The management cluster is integrated with an enterprise identity provider (OIDC/SAML), enabling RBAC to leverage Kubernetes' native authentication model.
- **Agent Deployment:** Organizations deploy agents on VMs and bare-metal nodes via systemd, and on Kubernetes clusters via DaemonSet.
- **Data Retention:** Audit logs and session records are retained in-cluster for a minimum period (e.g., 30 days) unless explicitly configured otherwise.
- **Failure Modes:** When the control plane is unavailable, agents deny new requests but continue to record and queue audit logs locally until connectivity is restored.

## Functional Requirements

### Agent Requirements

The agent is a lightweight daemon deployed on each target machine (bare-metal, VM, or Kubernetes node) that executes diagnostic commands and retrieves logs on behalf of authorized users.

#### 1. Command Execution

- **Allow-List Enforcement**: Execute only commands from a curated allow-list (e.g., `ps`, `netstat`, `dmesg`, `top`, `iostat`).
- **Argument Separation**: The command and its arguments MUST be received and executed as a list of strings (e.g., `["ps", "aux"]`) to prevent shell injection vulnerabilities.
- **Non-Interactive Mode**: Execute commands without allocating a pseudo-terminal (PTY) and without shell interpretation.
- **Resource Limits**: Enforce configurable limits on:
  - Execution time (timeout)
  - Output size (stdout/stderr)
- **Streaming Output**: Stream command results (stdout/stderr) back to the control plane in real-time with line buffering.
- **Exit Status**: Capture and report command exit codes and execution metadata.

#### 2. Log Retrieval

- **Multiple Sources**: Support retrieving logs from:
  - File paths (e.g., `/var/log/app.log`)
  - `journald` units (e.g., `nginx.service`)
- **Filtering**: Support common filter operations:
  - `tail`: Last N lines
  - `since`: Logs after a specific timestamp
  - `follow`: Stream logs in real-time
- **Resource Limits**: Enforce limits on:
  - Maximum bytes transferred
  - Maximum streaming duration
  - Rate limiting

#### 3. Policy Enforcement

- **Local Cache**: Maintain a local cache of the current policy revision.
- **Policy Validation**: Validate every incoming request against the cached policy before execution.
- **Policy Synchronization**: Agents poll for policy updates every 60 seconds and deny all requests if policy is >5 minutes old.
- **Fail-Secure**: If policy is unavailable or stale, deny requests and log the denial.

#### 4. Audit Logging

- **Comprehensive Records**: Generate detailed audit records for every action, including:
  - Actor identity (user/service account)
  - Target machine
  - Command or log source
  - Timestamp (start/end)
  - Result (success/failure/timeout)
  - Exit code and bytes transferred
  - Policy revision applied
- **Local Buffering**: Queue audit records locally if the control plane is unreachable.
- **Reliable Delivery**: Retry sending audit records with exponential backoff.

#### 5. Security & Registration

- **Bootstrap Token**: Use a bootstrap token for secure initial registration with the control plane.
- **mTLS Communication**: All communication with the control plane uses mutual TLS:
  - Agent authenticates the control plane via root CA
  - Control plane authenticates the agent via client certificate
  - Outbound-only connection initiated by the agent

#### 6. Health & Heartbeat

- **Heartbeat Mechanism**: Send periodic heartbeat messages to the control plane including:
  - Agent version and uptime
  - Policy revision
  - Health status (ready/degraded)
  - Local audit queue depth
- **Self-Monitoring**: Report degraded status if local resources are constrained.

#### 7. Failure Handling

- **Control Plane Unreachable**: Deny new requests if backend is unavailable or policy is stale (>5 minutes). Queue audit records locally for later delivery.
- **Stale Policy**: Deny all new requests if policy age exceeds 5 minutes.
- **Degraded Status**: Report DEGRADED status after 3 failed heartbeat attempts.

### Backend Requirements

The backend is a Kubernetes-native control plane that provides the API, dispatches requests to agents, and maintains system state.

#### 1. Core Custom Resource Definitions (CRDs)

##### Machine CRD
- **Purpose**: Represents a registered agent/host in the system.
- **Key Fields**:
  - `metadata.name`: Unique machine identifier
  - `metadata.labels`: Arbitrary key-value pairs for filtering (e.g., `env=prod`, `region=us-west`)
  - `spec.bootstrapTokenRef`: Reference to the bootstrap token used for registration
  - `status.phase`: Current state (Pending/Ready/Degraded/Offline)
  - `status.policyRevision`: Active policy revision on the agent
  - `status.lastHeartbeat`: Timestamp of last successful heartbeat
  - `status.agentVersion`: Installed agent version
  - `status.conditions[]`: Detailed status conditions

##### Policy CRD
- **Purpose**: Defines the allow-list of commands and log sources that agents can execute.
- **Key Fields**:
  - `spec.revision`: Semantic version or monotonic revision
  - `spec.allowCommands[]`: List of allowed command names
  - `spec.allowLogPaths[]`: Glob patterns for allowed log file paths
  - `spec.allowJournalUnits[]`: List of allowed journald units
  - `spec.limits`: Resource limits (max execution time, max output size, max log size)
  - `spec.denyAll`: Emergency flag to seal all operations
- **Scope**: Can be global or scoped to machines matching a label selector.

#### 2. API Service

- **Authentication**: Integrate with Kubernetes RBAC; users authenticate via kubeconfig.
- **Authorization**: Enforce RBAC policies:
  - Who can execute commands on which machines
  - Who can retrieve logs from which machines
  - Who can view audit records
- **API Endpoints**:
  - `ListMachines`: List registered machines with filtering by labels
  - `GetMachine`: Get details of a specific machine
  - `Exec`: Execute a command on a target machine (streaming response)
  - `Logs`: Retrieve logs from a target machine (streaming response)
  - `Cancel`: Terminate a running request using graceful escalation:
    1. Send SIGTERM to process group
    2. Wait 5 seconds for graceful shutdown
    3. Send SIGKILL if process still exists
    4. Report cancellation status: "canceled_graceful" or "canceled_forced"
    5. Audit record includes: cancellation_actor, original_actor, time_to_kill
  - `ListAudits`: Query audit records with filtering

#### 3. Request Dispatcher

- **Connection Management**: Maintain a registry of active agent connections.
- **Request Routing**: Route incoming user requests to the appropriate agent based on machine name.
- **Stream Multiplexing**: Multiplex multiple concurrent requests over agent connections.
- **Timeout Management**: Enforce request timeouts and clean up resources.

#### 4. Agent Lifecycle Management

- **Registration**: Handle agent bootstrap process:
  - Validate bootstrap token
  - Issue client certificate
  - Create or update Machine CRD
- **Heartbeat Monitoring**: Track agent liveness and update Machine CRD status.
- **Stale Detection**: Mark machines as Offline if heartbeats are missing.
- **Deregistration**: Support graceful and forced agent removal.

#### 5. Policy Management

- **Policy Distribution**: Serve policy to agents via pull mechanism (agents poll periodically).
- **Versioning**: Maintain policy revision history for audit correlation.

#### 6. Audit Collection & Storage

- **Ingestion**: Expose a secure endpoint to receive audit records from agents.
- **Persistence**: Store audit records in PostgreSQL with integrity guarantees:
  - Database-level constraints preventing UPDATE/DELETE operations on audit tables
  - Application-layer restrictions: only INSERT and SELECT operations permitted
- **Retention**: Retain audit records for a minimum of 30 days with configurable retention period.
- **Query Interface**: Provide an API for querying and filtering audit records with pagination support.

### CLI Requirements

The `debugctl` command-line interface is the primary tool for SREs to interact with Debug Control.

#### 1. Machine Operations

```bash
# List all machines
debugctl list machines

# List machines with labels
debugctl list machines --selector=env=prod,region=us-west

# Get machine details
debugctl get machine db-host-01
```

#### 2. Command Execution

```bash
# Run a command on a specific machine
debugctl run --machine=db-host-01 -- dmesg

# Run with arguments (note the '--' separator)
debugctl run --machine=web-server-03 -- ps aux

# Run with timeout
debugctl run --machine=app-vm-02 --timeout=30s -- netstat -tulpn
```

#### 3. Log Retrieval

```bash
# Tail logs from a file
debugctl logs /var/log/app.log --machine=app-vm-02 --tail=100

# Stream logs in real-time
debugctl logs /var/log/app.log --machine=app-vm-02 --follow

# Get logs from journald
debugctl logs --journal-unit=nginx.service --machine=web-01 --since=1h
```

#### 4. Audit Queries

```bash
# List recent audit records
debugctl audit list

# Filter by actor
debugctl audit list --actor=sre-jane

# Filter by machine
debugctl audit list --machine=db-host-01
```

#### 5. Request Management

```bash
# Cancel a running request
debugctl cancel <request-id>
```

## Non-Functional Requirements

### Security

- **Zero Trust Model**: No implicit trust exists between components; all communication is authenticated and encrypted.
- **Least Privilege**: Agents and users operate with the minimum permissions required for their tasks.
- **Audit Trail**: All operations are recorded in a central audit database with application-level controls that prevent modification or deletion.
- **Policy as Code**: All access policies are declarative and version-controlled for transparency and reproducibility.

### Reliability

- **Agent Resilience**: Agents continue operating when the control plane is temporarily unavailable by using cached policies and queuing audit logs locally.
- **Graceful Degradation**: The system continues to function with reduced capabilities during partial failures rather than failing completely.

### Performance

- **Low Latency**: Command execution and log streaming begin within 1 second under normal operating conditions.
- **Streaming Efficiency**: Large outputs are streamed incrementally to avoid buffering entire results in memory.
- **Scalability**: The system supports:
  - Thousands of registered machines
  - Hundreds of concurrent command executions
  - Millions of audit records

### Observability

- **Structured Logging**: All components emit structured logs to facilitate troubleshooting and analysis.
- **Metrics**: Prometheus-compatible metrics are exposed for monitoring:
  - Active agent connections
  - Request rate and latency
  - Policy denial rate
  - Audit record volume
- **Health Checks**: All components expose liveness and readiness probes for monitoring and orchestration.