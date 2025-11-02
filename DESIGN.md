# Debug Control Design

## Introduction

This document describes the technical design for Debug Control v1. Debug Control is a unified, secure control plane for diagnosing and troubleshooting production systems across diverse infrastructure—bare-metal servers, virtual machines, and Kubernetes clusters. It accelerates incident response by providing Site Reliability Engineers (SREs) with a consistent, permission-based interface to execute diagnostics and stream logs from any target, eliminating the need to switch between tools or access methods.

## Assumptions

- **Privileges:** Agents run as a dedicated, non-privileged user (e.g., `debugd`). Access to specific diagnostic commands and log files is granted via `sudoers` configuration, enforcing least privilege (e.g., allow `/bin/ps`, deny `/bin/rm`).
- **Network Connectivity:** Agents initiate outbound-only mTLS connections to the control plane. No inbound connectivity is required to targets.
- **Authentication & Identity:** The management cluster integrates with an enterprise identity provider (OIDC/SAML). The system leverages Kubernetes' native authentication and RBAC.
- **Agent Deployment:** Agents run as a DaemonSet on Kubernetes clusters and as a `systemd` service on VMs and bare-metal hosts.
- **Data Retention:** Audit logs and session records are retained in-cluster for at least 30 days (configurable).
- **Failure Modes:** When the control plane is unavailable or policy is stale, agents deny new requests and queue audit logs locally for later delivery.

## Software Architecture

### Architecture Diagram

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
     │  │  - Policy Cache  │ │    │  │  - Policy Cache  │ │    │  │  - Policy Cache  │ │
     │  │  - Audit Capture │ │    │  │  - Audit Capture │ │    │  │  - Audit Capture │ │
     │  └──────────────────┘ │    │  └──────────────────┘ │    │  └──────────────────┘ │
     └───────────────────────┘    └───────────────────────┘    └───────────────────────┘

```

**Component Overview:**

- **debugctl (CLI):** User-facing command-line tool. Authenticates to the management Kubernetes cluster, lists machines, submits command/log/audit requests, and streams results to the terminal.
- **Control Plane:** Kubernetes-native service that validates requests (RBAC + Policy CRDs), dispatches them to agents over mTLS, maintains machine inventory (Machine CRDs), and persists audit records to PostgreSQL.
- **Agent:** Lightweight daemon running on each target (systemd/DaemonSet). Enforces policies locally (pulled every 60s), executes allow-listed commands, streams logs (files + journald), captures audit events, and sends heartbeats to update its Machine CRD status.

### Workflow Details

#### Command Execution

1. **Initiate:** SRE runs `debugctl run 'dmesg' --machine=db-01`.
2. **Authenticate & Authorize:** Control Plane authenticates the user via Kubernetes RBAC and loads the applicable Policy CRD.
3. **Validate:** The command is checked against the policy allow-list and resource limits. A unique request ID is assigned.
4. **Dispatch:** Control Plane routes the request over the existing mTLS connection to the target agent.
5. **Enforce & Execute:** Agent validates the policy revision, applies resource and output caps, and executes the command without a pseudo-terminal (PTY).
6. **Stream Output:** Agent streams line-buffered stdout/stderr back to the Control Plane, which relays it to `debugctl` in real-time.
7. **Audit:** Agent emits an audit event containing actor identity, target machine, command, exit code, and timestamps. Control Plane persists it to PostgreSQL.
8. **Complete:** Control Plane returns final status (exit code, bytes transferred, execution time) to the CLI.

**Failure Handling:**

- **Policy miss/stale:** Agent denies the request and creates an audit record with denial reason.
- **Backend unreachable:** Agent queues audit records locally and denies new requests until connectivity is restored.
- **Network interruption:** Stream resumes with bounded buffering to prevent memory exhaustion.

#### Log Retrieval

1. **Initiate:** SRE runs `debugctl logs /var/log/app.log --tail=200 --machine=app-02`.
2. **Authenticate & Authorize:** Control Plane verifies RBAC permissions and checks whether the log source is allowed by the Policy CRD.
3. **Dispatch:** Request is sent over the mTLS connection to the target agent.
4. **Collect:** Agent retrieves logs from journald or file system, applying filters (`tail`, `since`, `follow`) and enforcing rate and size limits.
5. **Stream:** Agent streams log chunks to the Control Plane, which forwards them to the CLI in real-time.
6. **Audit:** Agent emits an audit event (actor, target, log source, filters applied, bytes transferred). Control Plane persists it to PostgreSQL.
7. **Complete:** Stream ends when the user cancels, timeout is reached, or log source is exhausted. Control Plane returns summary statistics.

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
//   Backend -> Agent: exec_req, log_req, cancel_req, policy_update
//   Agent   -> Backend: ack, status, error, exec_chunk, exec_trailer, log_chunk, log_trailer
message LinkMsg {
  oneof kind {
    // ---- Backend -> Agent (control) ----
    ExecReq           exec_req        = 1;
    LogReq            log_req         = 2;
    CancelReq         cancel_req      = 3;
    PolicyUpdate      policy_update   = 4;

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
  string policy_rev   = 2; // current policy revision ("" if none, "v0" if sealed)
  string policy_state = 3; // "SEALED" | "SYNCING" | "UNSEALED" | "ERROR"
  string health       = 4; // "READY" | "DEGRADED" | "STALE"
  uint32 uptime_s     = 5;
  uint32 audit_q      = 6; // local flight-recorder backlog
  string note         = 7; // optional
  string agent_version = 8; // reported in heartbeat
}

// -------- Policy distribution (backend pushes) --------
message PolicyUpdate {
  string revision                     = 1;
  repeated string allow_commands      = 2;
  repeated string allow_log_globs     = 3;
  repeated string allow_journal_units = 4;

  // Agent-enforced caps (agent may apply stricter local defaults)
  uint32 max_exec_sec   = 5;
  uint64 max_exec_bytes = 6;
  uint64 max_log_bytes  = 7;

  bool   deny_all       = 8;  // emergency re-seal
  uint64 max_log_rate_bytes_per_sec = 9; // rate limiting for logs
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
  string status = 3;                 // "READY" | "DEGRADED" | "STALE" | "UNSEALED" | ...
  string policy_rev = 4;
  uint64 uptime_s = 5;
  google.protobuf.Timestamp last_seen = 6;
  string agent_version = 7;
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
  string machine_id = 3;
  string action = 4;                 // "exec" | "logs"
  string command = 5;                // for exec
  repeated string args = 6;          // for exec
  string source = 7;                 // for logs: file_path | journal_unit
  string policy_rev = 8;
  string result = 9;                 // "ok","timeout","canceled","denied","cap_hit", ...
  int32  exit_code = 10;             // exec only
  uint64 bytes = 11;
  google.protobuf.Timestamp start_ts = 12; // agent-side
  google.protobuf.Timestamp end_ts   = 13; // agent-side
  google.protobuf.Timestamp recorded_ts = 14; // backend time
  string request_id = 15;
  string cancellation_actor = 16;     // who issued cancel
  string original_actor     = 17;     // who started the request
  uint32 time_to_kill_ms    = 18;     // time from cancel to termination
}

```

### Control Plane Data Model (CRDs)

#### Machine CRD

Represents a registered agent and its runtime state.

**Key Fields:**
- `metadata.name`: Unique machine identifier
- `metadata.labels`: Key-value pairs for filtering and selection (e.g., `env=prod`, `region=us-west`)
- `spec.bootstrapTokenRef`: Reference to the bootstrap token used during initial registration
- `status.phase`: Current lifecycle state—"Pending", "Ready", "Degraded", or "Offline"
- `status.policyRevision`: Policy revision currently enforced by the agent
- `status.lastHeartbeat`: Timestamp of the last successful heartbeat
- `status.agentVersion`: Installed agent version string
- `status.conditions[]`: Array of detailed status conditions for observability

#### Policy CRD

Defines the allow-lists and resource limits that agents enforce locally.

**Key Fields:**
- `spec.revision`: Semantic version or monotonic revision identifier
- `spec.allowCommands[]`: List of allowed command names (e.g., `["ps", "dmesg", "netstat"]`)
- `spec.allowLogPaths[]`: Glob patterns for allowed log file paths (e.g., `["/var/log/*.log"]`)
- `spec.allowJournalUnits[]`: List of allowed journald units (e.g., `["nginx.service", "kubelet.service"]`)
- `spec.limits`: Resource limits including max execution time, max output size, max log size, and optional log rate limit
- `spec.denyAll`: Emergency seal flag to immediately deny all operations

**Scope:** Can be applied globally or scoped to specific machines using label selectors.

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

**Distribution:**
- Agents receive policy updates via push through the bidirectional `Stream` connection.
- On initial connection, agents report their current policy revision in the first `Status` message.
- Control plane immediately pushes the latest policy if the agent's revision is stale or missing.
- When policies change (Policy CRD updated), control plane pushes updates to all connected agents.
- Agents cache the current policy revision locally for fast validation.

**Validation:**
- Agents validate every incoming request against the cached policy before execution.
- If policy is missing or older than 5 minutes (stale), agents fail-closed and deny all new requests.

**Versioning:**
- The control plane maintains a history of policy revisions for audit correlation and rollback capabilities.

### Agent Lifecycle

**Registration:**
- Agent presents bootstrap token to control plane during initial connection.
- Control plane validates the token, issues a client certificate, and creates or updates the Machine CRD.

**Heartbeats:**
- Agents periodically send `Status` messages containing health state, policy revision, uptime, local audit queue depth, and agent version.
- Control plane updates the corresponding Machine CRD status based on heartbeat data.
- Control plane uses status messages to detect stale policy and push updates as needed.

**Health Monitoring:**
- Control plane marks machines as "Offline" if heartbeats cease for a configurable duration.
- Agents report "DEGRADED" status after 3 consecutive failed heartbeat attempts or when local resources (disk, memory) are constrained.

**Deregistration:**
- Supports both graceful deregistration (agent-initiated) and forced removal (operator-initiated via Machine CRD deletion).

## Non-Functional Requirements

### Security

- **Zero Trust:** All component-to-component communication is authenticated via mTLS and encrypted end-to-end.
- **Least Privilege:** Agents run as non-privileged users with granular sudoers rules. Users are subject to Kubernetes RBAC.
- **Immutable Audit Trail:** Audit records are append-only with database-level constraints preventing updates or deletes.
- **Policy as Code:** All access policies are declarative, version-controlled, and auditable.

### Reliability

- **Agent Resilience:** Agents continue operating with cached policies when the control plane is temporarily unavailable, queuing audit records locally for later delivery.
- **Graceful Degradation:** System maintains reduced functionality during partial failures rather than complete outage.

### Performance

- **Low Latency:** Command execution and log streaming begin within 1 second under normal operating conditions.
- **Streaming Efficiency:** Large outputs are streamed incrementally without buffering entire results in memory.
- **Scalability:** Designed to support thousands of registered machines, hundreds of concurrent operations, and millions of audit records.

### Observability

- **Structured Logging:** All components emit structured logs for troubleshooting and analysis.
- **Metrics:** Prometheus-compatible metrics exposed for monitoring active connections, request rates, latency, policy denials, and audit volume.
- **Health Checks:** All components expose liveness and readiness probes for Kubernetes orchestration.

## Implementation Notes

### MVP Scope

This design reflects the v1 MVP with the following scope decisions:

**Included in MVP:**
- Push-based policy distribution via bidirectional stream (sync-on-connect with immediate updates)
- Timeout and output size limits enforced by agents
- PostgreSQL audit storage with database-level immutability constraints
- Request cancellation with graceful termination (SIGTERM → 5s wait → SIGKILL)
- Journald and file-based log retrieval
- Full audit query API (`ListAudits` RPC and `debugctl audit` commands)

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
  machine VARCHAR(255) NOT NULL,
  action VARCHAR(50) NOT NULL,      -- 'exec' or 'logs'
  command VARCHAR(255),              -- for exec
  args TEXT[],                       -- for exec
  source VARCHAR(512),               -- for logs
  policy_rev VARCHAR(50) NOT NULL,
  result VARCHAR(50) NOT NULL,       -- 'ok', 'timeout', 'canceled_graceful', 'canceled_forced', 'denied', etc.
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

**Policy Enforcement:**
- Agents fail-closed when policy is stale (>5 minutes old)
- Policy revisions are tracked in audit records for compliance
- Emergency `denyAll` flag immediately stops all operations

