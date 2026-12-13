# Debug Control Requirement

## Overview

Debug Control is a unified, secure control plane for diagnosing production systems across bare-metal, VMs, and Kubernetes. It provides SREs with a consistent, role-based interface to execute diagnostics and stream logs from any target, eliminating tool fragmentation and accelerating incident response.

**Problem**: Modern production environments span multiple clusters, regions, and infrastructure types. During incidents, SREs waste critical time switching between jump hosts, kubeconfig contexts, and different host-level access mechanisms—each with its own authentication model, tooling, and audit trail. This fragmentation lengthens MTTR and creates compliance gaps.

**Solution**: Debug Control unifies access control, command execution, and observability behind a single workflow with consistent policy enforcement.

### Goals

- Centralized, role-aware interface to discover and debug target machines
- Secure remote execution of Linux diagnostic commands
- Low-latency, real-time log streaming and retrieval
- Unified authentication, authorization (RBAC), and audit logging
- Multi-cluster Kubernetes, VM, and bare-metal support

### Non-Goals

- Configuration management/orchestration (not Ansible, Terraform, Argo)
- Metrics collection (not Prometheus, Grafana)
- Heavy-duty log aggregation (not Splunk, Elasticsearch)

### Target Users

- **SREs/Incident Responders:** Fast access to production systems during outages
- **Platform Engineers:** Define policies and maintain audit compliance
- **Security/Compliance Teams:** Centralized audit trails and policy enforcement

## Assumptions

- **Privileges:** Agent runs as non-privileged user (`debugd`). Access granted via group membership, file ACLs, or selective sudo.
- **Network:** Targets have outbound access to control plane. No inbound connectivity required.
- **Authentication:** Management cluster integrated with enterprise IdP (OIDC/SAML).
- **Deployment:** Agents deployed via systemd (VMs/bare-metal) or DaemonSet (Kubernetes).
- **Data Retention:** Audit logs retained in-cluster (default: 30 days).
- **Failure Modes:** Disconnected agents deny new requests, queue audit logs locally.

## Functional Requirements

### Agent Requirements

Lightweight daemon on each target machine that executes commands and retrieves logs.

#### 1. Command Execution

- **Trusted Execution**: Execute commands dispatched by control plane (authorization already performed)
- **Direct Execution (No Implicit Shell)**: Commands MUST be executed directly without shell interpretation. The command and arguments are passed as separate parameters to the OS (e.g., `execve()`), not through an intermediary shell.
- **Non-Interactive**: No PTY allocation
- **Resource Limits**: Enforce timeout and output size limits from control plane (already clamped to role maximums)
- **Streaming**: Stream stdout/stderr in real-time with line buffering
- **Exit Status**: Capture and report exit codes and metadata

#### 2. Log Retrieval

- **Sources**: File paths and `journald` units
- **Filtering**: `tail` (last N lines), `since` (timestamp), `follow` (real-time)
- **Limits**: Max bytes, duration, rate limiting

#### 3. Request Validation

- **Trust Control Plane**: Agent trusts that the control plane has already performed authentication and role-based authorization before dispatching requests
- **Parameter Validation**: Perform basic validation to ensure well-formed requests:
  - Validate command is not empty (command array has at least one element)
  - Validate timeout value is positive and within reasonable bounds
  - Validate max output bytes is positive
  - Validate request ID is present
- **No Security Checks**: Agents do NOT perform security checks on command content. The control plane is fully responsible for authorization decisions.
- **No Policy Cache**: Agents do not maintain or enforce policy allow-lists; authorization is centralized at the control plane
- **Fail-Secure**: If the control plane connection is lost, agents reject new incoming requests

#### 4. Audit Logging

- **Comprehensive Records**: Generate detailed audit records for every action, including:
  - Actor identity (user/service account)
  - Actor role (admin/poweruser/developer)
  - Target machine
  - Command or log source
  - Timestamp (start/end)
  - Result (success/failure/timeout)
  - Exit code and bytes transferred
  - Authorization decision (allowed/denied, reason, policy revision)
- **Local Buffering**: Queue audit records locally if the control plane is unreachable
- **Reliable Delivery**: Retry sending audit records with exponential backoff

#### 5. Security & Registration

- **Bootstrap Token**: Use a bootstrap token for secure initial registration with the control plane
- **mTLS Communication**: All communication with the control plane uses mutual TLS:
  - Agent authenticates the control plane via root CA
  - Control plane authenticates the agent via client certificate
  - Outbound-only connection initiated by the agent

#### 6. Health & Heartbeat

- **Heartbeat Mechanism**: Send periodic heartbeat messages to the control plane including:
  - Agent version and uptime
  - Health status (ready/degraded)
  - Local audit queue depth
- **Self-Monitoring**: Report degraded status if local resources are constrained

#### 7. Failure Handling

- **Control Plane Unreachable**: If the connection to the control plane is lost, the agent cannot receive new requests (control plane won't route to disconnected agents). Queue audit records locally for later delivery.
- **Degraded Status**: Report DEGRADED status after 3 failed heartbeat attempts

### Backend Requirements

Kubernetes-native control plane providing API, request dispatch, and state management.

#### 1. Core CRDs

##### Machine CRD
Represents a registered agent/host.
- `metadata.name`: Unique machine identifier
- `metadata.labels`: Filtering labels (e.g., `env=prod`, `region=us-west`)
- `spec.bootstrapTokenRef`: Bootstrap token reference
- `spec.policyRef`: Reference to the Policy CRD that applies to this machine (optional; defaults to cluster-wide policy)
- `status.phase`: Pending/Healthy/Degraded/Unhealthy/Offline
- `status.lastHeartbeat`, `status.agentVersion`, `status.conditions[]`

##### Policy CRD
Role-based authorization rules. Enforced at control plane (not agents).

**Scope**: Multiple Policy CRs can exist. Each machine references a specific policy via `spec.policyRef`, or uses the cluster-wide default if unspecified.

**Fields**:
- `spec.revision`: Policy version for audit correlation
- `spec.roles[]`: Role definitions:
  - `name`: Role identifier (admin/poweruser/developer)
  - `description`: Role purpose
  - `commands.allow[]`, `commands.deny[]`: Command allowlist/denylist (supports "*")
  - `logs.allowPaths[]`: Log file path globs (e.g., "/var/log/**")
  - `logs.allowJournalUnits[]`: Journald units (supports "*")
  - `limits`: `maxExecSec`, `maxExecBytes`, `maxLogBytes`, `maxLogRateBytesPerSec`
- `spec.roleBindings[]`: Identity-to-role mapping:
  - `role`: Role name
  - `subjects[]`: Users/groups (`kind`: "User" or "Group", `name`)
- `spec.defaultRole`: Default role (fail-closed if unspecified)
- `spec.emergencyLockdown`: Boolean flag to immediately deny all requests (emergency circuit breaker)

**Evaluation Flow**:
1. Authenticate user (Kubernetes TokenReview API)
2. Load policy for target machine
3. Resolve role (first matching roleBinding)
4. Check command/log authorization
5. Clamp limits to role maximums
6. Dispatch or return PermissionDenied

**Example Role Definitions**:
- **admin**: Unrestricted access (wildcard commands, all logs, high limits). Intended for cluster administrators and emergency responders.
- **poweruser**: Broad diagnostic access including performance tools (`strace`, `perf`, `tcpdump`), process inspection, network diagnostics, and container tools. Intended for SREs and senior engineers.
- **developer**: Read-only diagnostics only (`ps`, `top`, `cat`, `tail`, `grep`). No access to intrusive tools. Limited to application-specific log paths. Intended for application developers and QA teams.

#### 2. API Service

**Authentication**:
- Kubernetes bearer tokens in gRPC metadata (`authorization: Bearer <token>`)
- Validate via TokenReview API, extract username, UID, groups

**Authorization** (Role-Based via Policy CRD):
- For each request, load the applicable Policy CRD for the target machine
- Resolve the user's role via policy's roleBindings (matching on username or group membership)
- Evaluate if the requested operation (command execution, log access) is allowed for that role
- Clamp resource limits (timeout, max bytes) to role-specific maximums
- Deny requests with PermissionDenied error if:
  - User has no matching role and no defaultRole is defined
  - Command/log path is not in role's allow list
  - Emergency lockdown is enabled
- Record authorization decision (allowed/denied, role, reason) in audit trail

**Kubernetes RBAC** (Administrative):
- Control who can create/update/delete Machine/Policy CRDs and view audit records
- Execution authorization controlled by Policy CRD, not K8s RBAC

**Endpoints**:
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
- `ListAudits`: Query audit records with filtering and pagination

#### 3. Request Dispatcher

- Maintain registry of active agent connections
- Route requests to agents by machine id
- Multiplex concurrent requests over agent connections
- Enforce timeouts and cleanup

#### 4. Agent Lifecycle Management

- **Registration**: Validate bootstrap token, issue client cert, create/update Machine CRD
- **Heartbeat Monitoring**: Track liveness, update Machine CRD status
- **Stale Detection**: Mark offline if heartbeats missing
- **Deregistration**: Graceful and forced removal

#### 5. Policy Management

- Evaluate on every request (no agent-side caching)
- Load policy from Machine's `spec.policyRef` or cluster-wide default
- In-memory caching with TTL to reduce K8s API load
- Policy revision in `spec.revision` for audit correlation
- Hot reload: changes take effect immediately

#### 6. Audit Collection & Storage

- **Ingestion**: Expose a secure endpoint to receive audit records from agents
- **Persistence**: Store audit records in PostgreSQL with integrity guarantees:
  - Database-level constraints preventing UPDATE/DELETE operations on audit tables
  - Application-layer restrictions: only INSERT and SELECT operations permitted
- **Retention**: Retain audit records for a minimum of 30 days with configurable retention period
- **Query Interface**: Provide an API for querying and filtering audit records with pagination support

### CLI Requirements

Primary SRE interface using `debugctl`.

**Authentication**:
- Reads kubeconfig (`~/.kube/config`), sends bearer token in gRPC metadata
- Flags: `--kubeconfig`, `--context`

**Authorization Feedback**:
- Clear denial messages: user's role, denial reason, suggested roles

**Command Parsing**:
- The CLI receives command arguments pre-parsed by the user's shell (bash/zsh/etc.)
- Commands after the `--` separator are passed as-is to the control plane as a list of strings
- The user's shell handles quote parsing, so `sh -c "ps aux | grep nginx"` becomes `["sh", "-c", "ps aux | grep nginx"]`
- Neither the CLI nor control plane perform additional shell parsing or interpretation

**Operations**:

```bash
# List all machines
debugctl list machines
debugctl list machines --selector=env=prod,region=us-west

# Get machine details
debugctl get machine db-host-01

# Execute commands (note the '--' separator)
debugctl exec --machine=db-host-01 -- dmesg
debugctl exec --machine=web-server-03 -- ps aux
debugctl exec --machine=app-vm-02 --timeout=30s -- netstat -tulpn

# Execute shell script (if user's role allows 'sh')
debugctl exec --machine=web-01 -- sh -c "ps aux | grep nginx | wc -l"
# User's shell parses this as: ["sh", "-c", "ps aux | grep nginx | wc -l"]

# Tail logs from a file
debugctl logs /var/log/app.log --machine=app-vm-02 --tail=100

# Stream logs in real-time
debugctl logs /var/log/app.log --machine=app-vm-02 --follow

# Get logs from journald
debugctl logs --journal-unit=nginx.service --machine=web-01 --since=1h

# Query audit records
debugctl audit list
debugctl audit list --actor=sre-jane
debugctl audit list --machine=db-host-01

# Cancel a running request
debugctl cancel <request-id>
```

## Non-Functional Requirements

### Security

- **Zero Trust**: All communication authenticated and encrypted
- **RBAC**: Roles (admin/poweruser/developer) with least privilege
- **Control Plane Authorization**: Decisions at control plane (where user identity known)
- **User Accountability**: Operations tied to authenticated user (via TokenReview)
- **Audit Trail**: Immutable records with identity, role, decision, policy revision
- **Policy as Code**: Declarative CRDs, version-controlled
- **Emergency Controls**: `emergencyLockdown` flag in Policy CRD provides circuit breaker to immediately deny all requests during security incidents

### Reliability

- **Agent Resilience**: Queue audit logs locally when disconnected
- **Graceful Degradation**: Reduced capabilities during partial failures
- **Fail-Closed**: Deny by default on auth/policy failures

### Performance

- **Low Latency**: <1s command/log start, <50ms policy evaluation
- **Streaming**: Incremental output (no full buffering)
- **Scalability**: Thousands of machines, hundreds of concurrent requests, millions of audit records

### Observability

- **Structured Logging**: All components emit structured logs
- **Metrics**: Prometheus-compatible (connections, request rate/latency, authz decisions, policy eval latency, audit volume)
- **Health Checks**: Liveness and readiness probes
