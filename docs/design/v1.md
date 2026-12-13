# Debug Control Design

## Introduction

This document describes the technical design for Debug Control v1. Debug Control is a unified, secure control plane for diagnosing and troubleshooting production systems across diverse infrastructure—bare-metal servers, virtual machines, and Kubernetes clusters. It accelerates incident response by providing Site Reliability Engineers (SREs) with a consistent, permission-based interface to execute diagnostics and stream logs from any target, eliminating the need to switch between tools or access methods.

## Assumptions

- **Privileges:** Agents run as a dedicated, non-privileged user (e.g., `debugd`). Access granted via group membership, file ACLs, or selective sudo.
- **Network Connectivity:** Agents initiate outbound-only mTLS connections to the control plane. No inbound connectivity is required to targets.
- **Authentication & Identity:** The management cluster integrates with an enterprise identity provider (OIDC/SAML). User authentication via Kubernetes TokenReview API.
- **Agent Deployment:** Agents run as a DaemonSet on Kubernetes clusters and as a `systemd` service on VMs and bare-metal hosts.
- **Data Retention:** Audit logs retained in-cluster (default: 30 days, configurable).
- **Failure Modes:** Disconnected agents deny new requests and queue audit logs locally.

## Software Architecture

### Architecture Diagram

```
                        ┌───────────────────────────────────────────┐
                        │        Management Kubernetes Cluster      │
                        │───────────────────────────────────────────│
   SRE Workstation      │  ┌─────────────────────────────────────┐  │
┌───────────────────┐   │  │  Control Plane API (gRPC/HTTP)      │  │
│  debugctl (CLI)   │───┼──┤  - Authentication (TokenReview)     │  │
└───────────────────┘   │  │  - Authorization (Policy CRD RBAC)  │  │
                        │  │  - Request Validation               │  │
                        │  └──────────────┬──────────────────────┘  │
                        │                 │                         │
                        │  ┌──────────────▼──────────────────────┐  │
                        │  │   Controller / Dispatcher           │  │
                        │  │   - Routes to Agent connections     │  │
                        │  │   - Tracks heartbeats               │  │
                        │  └──────────────┬──────────────────────┘  │
                        │                 │ (mTLS, outbound-only)   │
                        │  ┌──────────────▼──────────────────────┐  │
                        │  │         CRDs + PostgreSQL           │  │
                        │  │  - Machine (CRD)                    │  │
                        │  │  - Policy (CRD)                     │  │
                        │  │  - Audit Records (PostgreSQL)       │  │
                        │  └─────────────────────────────────────┘  │
                        └───────────────────────────────────────────┘
                                           ▲
                                           │
                mTLS (agent→control plane) │  heartbeats, exec/log streams, audits
                                           │
     ┌───────────────────────┐    ┌───────────────────────┐    ┌───────────────────────┐
     │   K8s Node (DaemonSet)│    │       VM (systemd)    │    │   Bare-metal (systemd)│
     │  ┌──────────────────┐ │    │  ┌──────────────────┐ │    │  ┌──────────────────┐ │
     │  │   Agent          │ │    │  │   Agent          │ │    │  │   Agent          │ │
     │  │  - Exec (no PTY) │ │    │  │  - Exec (no PTY) │ │    │  │  - Exec (no PTY) │ │
     │  │  - Log Tail      │ │    │  │  - Log Tail      │ │    │  │  - Log Tail      │ │
     │  │  - Param Validation│   │  │  - Param Validation│   │  │  - Param Validation│
     │  │  - Audit Capture │ │    │  │  - Audit Capture │ │    │  │  - Audit Capture │ │
     │  └──────────────────┘ │    │  └──────────────────┘ │    │  └──────────────────┘ │
     └───────────────────────┘    └───────────────────────┘    └───────────────────────┘

```

**Component Overview:**

- **debugctl (CLI):** User-facing command-line tool. Authenticates to the management Kubernetes cluster via bearer tokens, lists machines, submits command/log/audit requests, and streams results to the terminal.
- **Control Plane:** Kubernetes-native service that authenticates users (TokenReview API), authorizes requests (Policy CRD role-based evaluation), dispatches authorized requests to agents over mTLS, maintains machine inventory (Machine CRDs), and persists audit records to PostgreSQL.
- **Agent:** Lightweight daemon running on each target (systemd/DaemonSet). Trusts control plane authorization, performs basic parameter validation, executes commands directly (no shell), streams logs (files + journald), captures audit events, and sends heartbeats to update its Machine CRD status.

### Workflow Details

#### Command Execution

1. **Initiate:** SRE runs `debugctl exec --machine=db-01 -- dmesg`.
2. **Authenticate:** Control Plane validates the user's bearer token via Kubernetes TokenReview API, extracting username, UID, and groups.
3. **Authorize:** Control Plane loads the applicable Policy CRD for the target machine (via Machine's `spec.policyRef` or cluster-wide default), resolves the user's role via roleBindings (first match on username/groups), evaluates if the command is allowed for that role, and clamps resource limits to role maximums.
4. **Validate:** The command is checked against the user's role allow-list. A unique request ID is assigned. If denied, return PermissionDenied error with reason.
5. **Dispatch:** Control Plane routes the authorized request over the existing mTLS connection to the target agent, including pre-authorized limits.
6. **Execute:** Agent performs basic parameter validation (non-empty command, positive limits), then executes the command directly via `execve()` without a pseudo-terminal (PTY) or shell interpretation.
7. **Stream Output:** Agent streams line-buffered stdout/stderr back to the Control Plane, which relays it to `debugctl` in real-time.
8. **Audit:** Agent emits an audit event containing actor identity, actor role, target machine, command, exit code, authorization decision (allowed, policy revision), and timestamps. Control Plane persists it to PostgreSQL.
9. **Complete:** Control Plane returns final status (exit code, bytes transferred, execution time) to the CLI.

**Failure Handling:**

- **Authorization denied:** Control Plane returns PermissionDenied with role and reason. Audit record shows denial.
- **Backend unreachable:** Agent queues audit records locally and cannot receive new requests (disconnected from control plane).
- **Network interruption:** Stream resumes with bounded buffering to prevent memory exhaustion.

#### Log Retrieval

1. **Initiate:** SRE runs `debugctl logs /var/log/app.log --tail=200 --machine=app-02`.
2. **Authenticate:** Control Plane validates the user's bearer token via TokenReview API.
3. **Authorize:** Control Plane loads the applicable Policy CRD, resolves the user's role, and checks whether the log source (file path or journald unit) is allowed by the user's role. Clamps resource limits to role maximums.
4. **Dispatch:** Authorized request is sent over the mTLS connection to the target agent with pre-authorized limits.
5. **Collect:** Agent performs basic validation, then retrieves logs from journald or file system, applying filters (`tail`, `since`, `follow`) and enforcing the provided rate and size limits.
6. **Stream:** Agent streams log chunks to the Control Plane, which forwards them to the CLI in real-time.
7. **Audit:** Agent emits an audit event (actor identity, actor role, target, log source, filters applied, bytes transferred, authorization decision). Control Plane persists it to PostgreSQL.
8. **Complete:** Stream ends when the user cancels, timeout is reached, or log source is exhausted. Control Plane returns summary statistics.

#### Request Cancellation

1. **Initiate:** User runs `debugctl cancel <request-id>`.
2. **Dispatch:** Control Plane forwards the cancellation request to the agent handling the active execution or log stream.
3. **Graceful Termination:** Agent sends SIGTERM to the process group and waits 5 seconds for graceful shutdown.
4. **Forced Termination:** If the process is still running after 5 seconds, agent sends SIGKILL to terminate immediately.
5. **Report:** Final status includes a `note` field with either `canceled_graceful` or `canceled_forced`. The audit record includes `cancellation_actor` (who canceled), `original_actor` (who started the request), and `time_to_kill_ms` (milliseconds from cancel to termination).

## Detailed Design

### Interface

#### Common

```
syntax = "proto3";
package debugcontrol.common.v1;

option go_package = "github.com/jingxiang-z/debug-control/pkg/proto/debugcontrol/common/v1;commonv1";

// ===== Shared data stream types =====

enum ExecStream {
  EXEC_STREAM_UNSPECIFIED = 0;
  STDOUT = 1;
  STDERR = 2;
}

message ExecChunk {
  string request_id = 1;
  ExecStream stream = 2;
  bytes  data       = 3;
  uint64 seq        = 4;   // per-(request_id,stream)
}

// Trailer is the terminal event for an exec request_id.
message ExecTrailer {
  string request_id        = 1;

  // Result & provenance
  int32  exit_code         = 2;
  string note              = 3;   // "timeout","canceled","killed_by_cap", etc.
  string policy_rev        = 4;   // enforced revision
  string resolved_path     = 5;   // absolute binary executed

  // Integrity & accounting (hex-encoded SHA-256)
  uint64 bytes_stdout      = 6;
  uint64 bytes_stderr      = 7;
  string sha256_stdout_hex = 8;   // 64-char lowercase hex
  string sha256_stderr_hex = 9;

  bool   truncated_stdout  = 10;
  bool   truncated_stderr  = 11;

  int64  start_unix_ms     = 12;  // agent-side timing
  int64  end_unix_ms       = 13;
}

message LogChunk {
  string request_id = 1;
  bytes  data       = 2;
  uint64 seq        = 3;
}

// Terminal event for a log request_id.
message LogTrailer {
  string request_id   = 1;
  string policy_rev   = 2;
  uint64 bytes_sent   = 3;
  bool   truncated    = 4;
  string ended_reason = 5;   // "eof","canceled","timeout","cap_hit"
  int64  start_unix_ms= 6;
  int64  end_unix_ms  = 7;
}

```

```
syntax = "proto3";
package debugcontrol.common.v1;

option go_package = "github.com/jingxiang-z/debug-control/pkg/proto/debugcontrol/common/v1;commonv1";

// ===== Shared small control types =====

enum CtrlErrorCode {
  CTRL_ERROR_CODE_UNSPECIFIED = 0;
  BAD_REQUEST   = 1;
  UNAUTHORIZED  = 2;
  TRANSIENT     = 3;
  INTERNAL      = 4;
}

message Ack {
  string request_id = 1; // echoes Exec/Log/Cancel request_id
  bool   ok         = 2; // false = NACK
  string reason     = 3; // "POLICY_DENIED" | "STALE_POLICY" | "NOT_FOUND" | ...
}

message CtrlError {
  string request_id = 1; // empty for link-level errors
  CtrlErrorCode code = 2;
  string message    = 3; // human-readable
}

```

#### Debug Control Service

```
syntax = "proto3";
package debugcontrol.agent.v1;

option go_package = "github.com/jingxiang-z/debug-control/pkg/proto/debugcontrol/agent/v1;agentv1";

import "debugcontrol/common/v1/stream.proto";
import "debugcontrol/common/v1/control.proto";

// ======================================
// Agent-facing backend service
// ======================================
service DebugControlService {
  rpc Stream(stream LinkMsg) returns (stream LinkMsg);
}

// Unified envelope for control + data on one stream.
// Direction by convention:
//   Backend -> Agent: exec_req, log_req, cancel_req
//   Agent   -> Backend: ack, status, error, exec_chunk, exec_trailer, log_chunk, log_trailer
message LinkMsg {
  oneof kind {
    // ---- Backend -> Agent (control) ----
    ExecReq           exec_req        = 1;
    LogReq            log_req         = 2;
    CancelReq         cancel_req      = 3;

    // ---- Agent -> Backend (control) ----
    debugcontrol.common.v1.Ack       ack     = 10;
    Status                            status  = 11;
    debugcontrol.common.v1.CtrlError error   = 12;

    // ---- Agent -> Backend (data) ----
    debugcontrol.common.v1.ExecChunk   exec_chunk   = 20; // many per exec
    debugcontrol.common.v1.ExecTrailer exec_trailer = 21; // exactly once per exec
    debugcontrol.common.v1.LogChunk    log_chunk    = 22; // many per logs
    debugcontrol.common.v1.LogTrailer  log_trailer  = 23; // exactly once per logs
  }
}

// -------- Control request messages (backend -> agent) --------
message ExecReq {
  string request_id       = 1;
  string machine_id       = 2;
  string command          = 3;          // canonical name ("dmesg","ps")
  repeated string args    = 4;          // argv (no shell)
  uint32 timeout_sec      = 5;          // agent may clamp tighter by policy
  uint64 max_output_bytes = 6;
}

message LogReq {
  string request_id       = 1;
  string machine_id       = 2;
  oneof source {
    string file_path      = 3;          // absolute path
    string journal_unit   = 4;          // journald unit
  }
  uint32 tail_lines       = 5;
  int64  since_unix_ms    = 6;
  bool   follow           = 7;
  uint32 max_duration_s   = 8;
  uint64 max_bytes        = 9;
  uint64 max_rate_bytes_per_sec = 10;   // rate limit for logs
}

message CancelReq { string request_id = 1; }

// -------- Status (agent -> backend) --------
message Status {
  string machine_id   = 1; // systemd machine-id (32 hex chars)
  string health       = 2; // "READY" | "DEGRADED"
  uint32 uptime_s     = 3;
  uint32 audit_q      = 4; // local flight-recorder backlog
  string note         = 5; // optional
  string agent_version = 6; // reported in heartbeat
}
```

#### Debug API Service

```
syntax = "proto3";
package debugcontrol.api.v1;

option go_package = "github.com/jingxiang-z/debug-control/pkg/proto/debugcontrol/api/v1;apiv1";

import "google/protobuf/timestamp.proto";
import "debugcontrol/common/v1/stream.proto";

// ======================================
// Public CLI-facing backend service
// Consumed by `debugctl`. Server streaming for exec/logs.
// ======================================
service DebugAPIService {
  // Inventory
  rpc ListMachines(ListMachinesReq) returns (ListMachinesRes);
  rpc GetMachine(GetMachineReq) returns (Machine);

  // Exec: server-stream of chunks + final trailer
  rpc Exec(ExecCommandReq) returns (stream ExecEvent);

  // Logs: server-stream of chunks + final trailer
  rpc Logs(LogsReq) returns (stream LogEvent);

  // Cancel running request
  rpc Cancel(CancelReq) returns (CancelRes);

  // Query audit records
  rpc ListAudits(ListAuditsReq) returns (ListAuditsRes);
}

// -------- Inventory --------
message ListMachinesReq {
  string q = 1;                 // free text
  string label_selector = 2;    // "env=prod,region=us-west"
  uint32 page_size = 3;
  string page_token = 4;
}
message ListMachinesRes {
  repeated Machine machines = 1;
  string next_page_token = 2;
}
message GetMachineReq { string name = 1; }
message Machine {
  string name = 1;
  map<string,string> labels = 2;
  string status = 3;                 // "READY" | "DEGRADED" | "OFFLINE"
  uint64 uptime_s = 4;
  google.protobuf.Timestamp last_seen = 5;
  string agent_version = 6;
}

// -------- Exec --------
message ExecCommandReq {
  string request_id = 1;             // optional: client-supplied request identifier
  string machine_id = 2;
  string command    = 3;             // canonical name ("dmesg","ps")
  repeated string args = 4;
  uint32 timeout_sec = 5;
  uint64 max_output_bytes = 6;
}

message ExecEvent {
  oneof kind {
    debugcontrol.common.v1.ExecChunk   chunk   = 1;
    debugcontrol.common.v1.ExecTrailer trailer = 2; // terminal
  }
}

// -------- Logs --------
message LogsReq {
  string request_id = 1;             // optional: client-supplied request identifier
  string machine_id = 2;
  oneof source {
    string file_path = 3;
    string journal_unit = 4;
  }
  uint32 tail_lines = 5;
  int64  since_unix_ms = 6;
  bool   follow = 7;
  uint32 max_duration_s = 8;
  uint64 max_bytes = 9;
}

message LogEvent {
  oneof kind {
    debugcontrol.common.v1.LogChunk   chunk   = 1;
    debugcontrol.common.v1.LogTrailer trailer = 2; // terminal
  }
}

// -------- Cancel --------
message CancelReq { string request_id = 1; }
message CancelRes { bool accepted = 1; string message = 2; }

// -------- Audits --------
message ListAuditsReq {
  uint32 page_size = 1;
  string page_token = 2;
  string actor = 3;
  string machine_id = 4;
  string action = 5;                 // "exec" | "logs"
}
message ListAuditsRes {
  repeated AuditRecord audits = 1;
  string next_page_token = 2;
}
message AuditRecord {
  string id = 1;
  string actor = 2;
  string actor_role = 3;             // admin, poweruser, developer (empty for denied requests before role resolution)
  string machine_id = 4;
  string action = 5;                 // "exec" | "logs"
  string command = 6;                // for exec
  repeated string args = 7;          // for exec
  string source = 8;                 // for logs: file_path | journal_unit
  string policy_rev = 9;
  string result = 10;                // "ok","timeout","canceled","denied","cap_hit", ...
  string denial_reason = 11;         // reason for denial (empty if allowed)
  int32  exit_code = 12;             // exec only
  uint64 bytes = 13;
  google.protobuf.Timestamp start_ts = 14; // agent-side
  google.protobuf.Timestamp end_ts   = 15; // agent-side
  google.protobuf.Timestamp recorded_ts = 16; // backend time
  string request_id = 17;
  string cancellation_actor = 18;    // who issued cancel
  string original_actor     = 19;    // who started the request
  uint32 time_to_kill_ms    = 20;    // time from cancel to termination
}

```

### Control Plane Data Model (CRDs)

#### Machine CRD

Represents a registered agent and its runtime state.

**Key Fields:**
- `metadata.name`: Unique machine identifier
- `metadata.labels`: Key-value pairs for filtering and selection (e.g., `env=prod`, `region=us-west`)
- `spec.bootstrapTokenRef`: Reference to the bootstrap token used during initial registration
- `spec.policyRef`: Reference to the Policy CRD that applies to this machine (optional; defaults to cluster-wide policy)
- `status.phase`: Current lifecycle state—"Pending", "Healthy", "Degraded", "Unhealthy", or "Offline"
- `status.lastHeartbeat`: Timestamp of the last successful heartbeat
- `status.agentVersion`: Installed agent version string
- `status.conditions[]`: Array of detailed status conditions for observability

#### Policy CRD

Defines role-based authorization rules that the control plane enforces. Multiple Policy CRs can exist; each machine references a specific policy via `spec.policyRef`, or uses the cluster-wide default if unspecified.

**Key Fields:**
- `spec.revision`: Policy version for audit correlation
- `spec.roles[]`: Array of role definitions, each containing:
  - `name`: Role identifier (e.g., "admin", "poweruser", "developer")
  - `description`: Human-readable description of the role's purpose
  - `commands.allow[]`: List of allowed command names (supports wildcard "*" for all commands)
  - `commands.deny[]`: List of explicitly denied commands (takes precedence over allow list)
  - `logs.allowPaths[]`: Glob patterns for allowed log file paths (e.g., "/var/log/**", "/app/logs/**")
  - `logs.allowJournalUnits[]`: List of allowed journald units (supports wildcard "*")
  - `limits`: Per-role resource limits:
    - `maxExecSec`: Maximum command execution time in seconds
    - `maxExecBytes`: Maximum command output size in bytes
    - `maxLogBytes`: Maximum log retrieval size in bytes
    - `maxLogRateBytesPerSec`: Maximum log streaming rate
- `spec.roleBindings[]`: Maps Kubernetes identities (users/groups) to roles:
  - `role`: Name of the role to grant
  - `subjects[]`: List of subjects (users or groups) to bind to this role:
    - `kind`: "User" or "Group"
    - `name`: Username (e.g., "alice@company.com") or group name (e.g., "sre-team")
- `spec.defaultRole`: Role assigned to users who don't match any roleBinding (fail-closed: deny if not specified)
- `spec.emergencyLockdown`: Boolean flag to immediately deny all requests (emergency circuit breaker)

**Authorization Evaluation:**
1. Authenticate user (Kubernetes TokenReview API)
2. Load policy for target machine (via Machine's `spec.policyRef` or cluster-wide default)
3. Resolve role (first matching roleBinding based on username or group membership)
4. Check command/log authorization against role's allow/deny lists
5. Clamp resource limits to role's maximum values
6. Dispatch to agent if authorized, or return PermissionDenied error

**Example Roles:**
- **admin**: Unrestricted access (wildcard commands, all logs, high limits) for cluster administrators and emergency responders
- **poweruser**: Broad diagnostic access (`strace`, `perf`, `tcpdump`, network/container tools) for SREs and senior engineers
- **developer**: Read-only diagnostics (`ps`, `top`, `cat`, `tail`, `grep`), application logs only, for developers and QA teams

### Security & Registration

**Bootstrap Process:**
- Agents use a one-time bootstrap token to authenticate their initial registration with the control plane.
- The control plane validates the token, issues a client certificate with an appropriate TTL, and creates or updates the corresponding Machine CRD.

**Mutual TLS (mTLS):**
- All agent-to-control-plane communication uses mutual TLS for authentication and encryption.
- Agents authenticate the control plane using a trusted root CA certificate.
- The control plane authenticates agents using their client certificates.
- All connections are initiated outbound from agents (no inbound ports required on targets).

### Policy Management

**Centralized Enforcement:**
- Authorization is enforced exclusively at the control plane (not at agents).
- Control plane evaluates policy on every incoming request before dispatching to agents.
- Agents trust that the control plane has already performed authorization.

**Policy Loading:**
- For each request, control plane loads the applicable Policy CRD based on the target machine's `spec.policyRef` (or default to cluster-wide policy).
- Control plane may cache parsed policies in memory with appropriate TTL to reduce Kubernetes API load.

**Hot Reload:**
- Policy changes take effect immediately on the next request (no agent restart or policy distribution required).

**Versioning:**
- Policy revision maintained in `spec.revision` field for audit correlation and change tracking.
- The control plane records the policy revision in audit records for compliance and troubleshooting.

### Agent Lifecycle

**Registration:**
- Agent presents bootstrap token to control plane during initial connection.
- Control plane validates the token, issues a client certificate, and creates or updates the Machine CRD.

**Heartbeats:**
- Agents periodically send `Status` messages containing health state, uptime, local audit queue depth, and agent version.
- Control plane updates the corresponding Machine CRD status based on heartbeat data.

**Health Monitoring:**
- Control plane marks machines as "Offline" if heartbeats cease for a configurable duration.
- Agents report "DEGRADED" status after 3 consecutive failed heartbeat attempts or when local resources (disk, memory) are constrained.

**Deregistration:**
- Supports both graceful deregistration (agent-initiated) and forced removal (operator-initiated via Machine CRD deletion).

## Non-Functional Requirements

### Security

- **Zero Trust:** All component-to-component communication is authenticated via mTLS and encrypted end-to-end.
- **Role-Based Access Control:** Users are assigned roles (admin, poweruser, developer) with different permission levels, ensuring least privilege by default.
- **Control Plane Authorization:** Authorization decisions are made at the control plane where user identity is known, not at agents (defense in depth).
- **User Accountability:** Every operation is tied to an authenticated user identity (username and groups) via Kubernetes TokenReview.
- **Immutable Audit Trail:** Audit records are append-only with database-level constraints preventing updates or deletes. All operations recorded with user identity, assigned role, and authorization decision.
- **Policy as Code:** All access policies are declarative Kubernetes CRDs, version-controlled for transparency and reproducibility.
- **Emergency Controls:** `emergencyLockdown` flag in Policy CRD provides circuit breaker to immediately deny all requests during security incidents.

### Reliability

- **Agent Resilience:** When the control plane is temporarily unavailable, agents queue audit logs locally for later delivery. New requests cannot be processed while disconnected (agents cannot receive requests without control plane connectivity).
- **Graceful Degradation:** System maintains reduced functionality during partial failures rather than complete outage.
- **Fail-Closed Authorization:** If authentication or policy evaluation fails, requests are denied by default (no implicit allow).

### Performance

- **Low Latency:** Command execution and log streaming begin within 1 second under normal operating conditions.
- **Authorization Latency:** Policy evaluation adds minimal overhead (<50ms) via in-memory policy caching and efficient role resolution.
- **Streaming Efficiency:** Large outputs are streamed incrementally without buffering entire results in memory.
- **Scalability:** Designed to support thousands of registered machines, hundreds of concurrent operations, millions of audit records, and policy evaluation at high request rates (cached in control plane memory).

### Observability

- **Structured Logging:** All components emit structured logs for troubleshooting and analysis.
- **Metrics:** Prometheus-compatible metrics exposed for monitoring:
  - Active agent connections
  - Request rate and latency (by role, by outcome)
  - Authorization decisions (allowed/denied counts by role and reason)
  - Policy evaluation latency
  - Audit record volume
- **Health Checks:** All components expose liveness and readiness probes for Kubernetes orchestration.

## Implementation Notes

### MVP Scope

This design reflects the v1 MVP with the following scope decisions:

**Included in MVP:**
- Centralized authorization at control plane with role-based access control (Policy CRD with roleBindings)
- User authentication via Kubernetes TokenReview API
- Timeout and output size limits enforced by agents (pre-authorized by control plane)
- PostgreSQL audit storage with database-level immutability constraints
- Request cancellation with graceful termination (SIGTERM → 5s wait → SIGKILL)
- Journald and file-based log retrieval
- Full audit query API (`ListAudits` RPC and `debugctl audit` commands)
- Multiple policies per cluster with per-machine policy references

**Deferred to Post-MVP:**
- CPU and memory resource limits for command execution
- Cryptographic signatures on audit records and cold storage archival
- Automated certificate rotation without downtime
- Multi-tenancy and namespace isolation
- Advanced log filtering and transformation

### Audit Database Schema

The audit system uses PostgreSQL with immutability enforced at both the application and database layers.

```sql
CREATE TABLE audit_records (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  actor VARCHAR(255) NOT NULL,
  actor_role VARCHAR(50),            -- admin, poweruser, developer (NULL for denied requests before role resolution)
  machine VARCHAR(255) NOT NULL,
  action VARCHAR(50) NOT NULL,      -- 'exec' or 'logs'
  command VARCHAR(255),              -- for exec
  args TEXT[],                       -- for exec
  source VARCHAR(512),               -- for logs
  policy_rev VARCHAR(50) NOT NULL,
  result VARCHAR(50) NOT NULL,       -- 'ok', 'timeout', 'canceled_graceful', 'canceled_forced', 'denied', etc.
  denial_reason VARCHAR(255),        -- reason for denial (NULL if allowed)
  exit_code INTEGER,                 -- for exec only
  bytes_transferred BIGINT,
  start_ts TIMESTAMP NOT NULL,
  end_ts TIMESTAMP NOT NULL,
  recorded_ts TIMESTAMP NOT NULL DEFAULT NOW(),
  request_id VARCHAR(255) NOT NULL,
  
  -- Cancellation tracking
  cancellation_actor VARCHAR(255),   -- who issued the cancel (NULL if not canceled)
  original_actor VARCHAR(255),       -- who started the request (for canceled operations)
  time_to_kill_ms INTEGER,           -- milliseconds from cancel to termination
  
  -- Prevent modifications
  CONSTRAINT no_updates CHECK (recorded_ts = recorded_ts)
);

-- Indexes for common query patterns
CREATE INDEX idx_audit_actor ON audit_records(actor, recorded_ts DESC);
CREATE INDEX idx_audit_machine ON audit_records(machine, recorded_ts DESC);
CREATE INDEX idx_audit_recorded ON audit_records(recorded_ts DESC);
CREATE INDEX idx_audit_request ON audit_records(request_id);

-- Trigger to prevent updates/deletes
CREATE OR REPLACE FUNCTION prevent_audit_modification()
RETURNS TRIGGER AS $$
BEGIN
  RAISE EXCEPTION 'Audit records are immutable';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER audit_no_update
  BEFORE UPDATE ON audit_records
  FOR EACH ROW EXECUTE FUNCTION prevent_audit_modification();

CREATE TRIGGER audit_no_delete
  BEFORE DELETE ON audit_records
  FOR EACH ROW EXECUTE FUNCTION prevent_audit_modification();
```

### Component Deployment

**Control Plane:**
- Deployed as a Kubernetes Deployment with 2-3 replicas for high availability
- Exposes gRPC API via a Kubernetes Service (LoadBalancer or NodePort)
- Requires access to PostgreSQL database and Kubernetes API server

**PostgreSQL:**
- Can use managed services (AWS RDS, Google Cloud SQL, Azure Database) for production
- Alternatively, deploy in-cluster with persistent volumes and regular backups
- Recommended: Enable point-in-time recovery for audit data

**Agent:**
- **Kubernetes:** Deployed as a DaemonSet to run on every node
- **VMs/Bare-metal:** Deployed as a systemd service with automatic restart on failure
- Requires outbound network access to control plane endpoint

**CLI (`debugctl`):**
- Distributed as a statically-linked binary for Linux, macOS, and Windows
- Requires valid kubeconfig with appropriate RBAC permissions
- Can be installed via package managers or direct download

### Technology Stack

**Language:**
- Go for all components (backend, agent, CLI)
- Excellent systems programming capabilities, strong gRPC ecosystem, easy cross-compilation

**Core Libraries:**
- **gRPC & Protobuf:** `google.golang.org/grpc` with `protoc-gen-go` for code generation
- **Kubernetes Client:** `k8s.io/client-go` for CRD management and RBAC integration
- **Database:** `github.com/lib/pq` or `github.com/jackc/pgx` for PostgreSQL
- **TLS/mTLS:** `crypto/tls` from standard library
- **CLI Framework:** `github.com/spf13/cobra` for command structure and flag parsing

**Infrastructure:**
- **Certificate Management:** Kubernetes Secrets or cert-manager for automated certificate lifecycle
- **Observability:** Prometheus client library (`github.com/prometheus/client_golang`)
- **Logging:** Structured logging with `go.uber.org/zap` or `github.com/sirupsen/logrus`

### Security Considerations

**Command Injection Prevention:**
- Commands are executed using `exec.Command()` with arguments passed as separate strings, never through a shell
- No shell interpretation (`/bin/sh -c`) is used
- Arguments cannot contain shell metacharacters or command separators

**Path Traversal Prevention:**
- Log file paths are validated against allow-list glob patterns before access
- Symbolic links are either blocked or resolved and checked against policy
- Absolute paths only; relative paths are rejected

**Privilege Escalation Prevention:**
- Agent runs as a dedicated non-root user with minimal privileges
- Only specific commands are allowed via sudoers configuration
- No wildcard sudo permissions granted

**Audit Integrity:**
- Audit records are immutable at both application and database layers
- Database triggers prevent UPDATE and DELETE operations
- Agent-side timestamps prevent tampering with execution timing

**Network Security:**
- All communication uses mTLS with certificate-based authentication
- Agents initiate outbound connections only (no inbound ports on targets)
- Control plane validates all agent certificates against a trusted CA

**Authorization:**
- Control plane performs authorization before dispatching to agents
- Agents trust control plane decisions and perform only basic parameter validation
- Policy revisions are tracked in audit records for compliance
- Emergency `emergencyLockdown` flag immediately denies all requests at control plane
- Fail-closed: users without role assignments are denied by default
