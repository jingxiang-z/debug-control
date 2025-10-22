# Debug Control Design

## Introduction

This is the design document for the v1 requirement of the Debug Control. Debug Control provides a single, secure control plane for diagnosing and troubleshooting distributed production systems across heterogeneous environments (bare‑metal, VMs, and Kubernetes clusters). It streamlines incident response by giving Site Reliability Engineers (SREs) a consistent, permissioned interface to run diagnostics and stream real‑time logs from any target without context‑switching.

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
                        │  │               CRDs                  │  │
                        │  │  - Machine                          │  │
                        │  │  - Policy                           │  │
                        │  │  - AuditRecord                      │  │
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

- **debugctl (CLI):** User interface for SREs. Authenticates to the management Kubernetes cluster, lists machines, submits command/log requests, and streams results.
- **Control Plane:** Kubernetes-native service. Validates requests (RBAC + Policy CRDs), dispatches to agents over outbound mTLS, maintains inventory (`Machine` CRDs), and persists immutable audits (`AuditRecord` CRDs).
- **Agent:** Runs on each machine (systemd/DaemonSet). Enforces policies locally, executes allow-listed commands, streams logs, captures audits, and heartbeats back to update its `Machine` CRD.

### Sequence Diagram

```
SRE(debugctl)     Control Plane API      Dispatcher            Agent           CRDs
     |                   |                   |                  |               |
1. run 'dmesg'           |                   |                  |               |
     |---- request ----->| RBAC check        |                  |               |
     |                   | Policy lookup ----|----------------->|               |
     |                   | create envelope   | route over mTLS  |               |
     |                   |------------------>|----------------->|               |
     |                   |                   |     exec         |               |
     |                   |<==== stream ======|<=================|               |
     |<=== stream =======|                   |                  |               |
     |                   |  audit receive  -------------------->|   AuditRecord |
     |                   |  persist (CRD)                       |<--------------|
     |<-- final status --|                   |                  |               |

```

#### Command Execution

1. **Initiate:** SRE runs `debugctl run 'dmesg' --machine=db-01`.
2. **AuthZ:** Control Plane authenticates the user (RBAC) and loads the relevant `Policy` CRD.
3. **Validate:** Command is checked against the allow-list and limits; request is stamped with an ID.
4. **Dispatch:** Control Plane routes the request over the existing mTLS connection to the target Agent.
5. **Enforce & Execute:** Agent validates policy revision, applies resource/output caps, executes the command (no PTY).
6. **Stream:** Agent streams line-buffered output back; Control Plane relays it to `debugctl`.
7. **Audit:** Agent emits an audit event (actor, target, command, exit); Control Plane persists an `AuditRecord` CRD.
8. **Complete:** Control Plane returns final status (exit code, bytes) to the CLI.

*Failure paths:*

- Policy miss/stale → Agent denies and audits.
- Backend unreachable → Agent queues audit locally; request denied.
- Network blip → Stream resumes; bounded buffering.

#### Log Retrieval

1. **Initiate:** SRE runs `debugctl logs /var/log/app.log --tail=200 --machine=app-02`.
2. **AuthZ:** Control Plane verifies RBAC and `Policy` (log source allowed?).
3. **Dispatch:** Request is sent over mTLS to the Agent.
4. **Collect:** Agent tails from journald/file with filters (`tail`, `since`), enforces rate/size caps.
5. **Stream:** Agent streams log frames; Control Plane forwards to CLI with backpressure.
6. **Audit:** Agent sends an audit event (actor, target, source, filter); Control Plane stores `AuditRecord`.
7. **End:** User stops stream or timeout hits; Control Plane closes the session and reports summary.

## Detailed Design

### Interface

#### Common

```
syntax = "proto3";
package debugcontrol.common.v1;

option go_package = "github.com/yourorg/debug-control/pkg/proto/debugcontrol/common/v1;commonv1";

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

option go_package = "github.com/yourorg/debug-control/pkg/proto/debugcontrol/common/v1;commonv1";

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

message Ping { string nonce = 1; }
message Pong { string nonce = 1; }

```

#### Debug Control Service

```
syntax = "proto3";
package debugcontrol.agent.v1;

option go_package = "github.com/yourorg/debug-control/pkg/proto/debugcontrol/agent/v1;agentv1";

import "debugcontrol/common/v1/stream.proto";
import "debugcontrol/common/v1/control.proto";

// ======================================
// Agent-facing backend service
// ======================================
service DebugControlService {
  rpc Stream(stream LinkMsg) returns (stream LinkMsg);
  rpc GetPolicy(PolicyGetReq) returns (PolicySnapshot);
}

// Unified envelope for control + data on one stream.
// Direction by convention:
//   Backend -> Agent: exec_req, log_req, cancel_req, policy_inv, ping
//   Agent   -> Backend: ack, status, error, pong, exec_chunk, exec_trailer, log_chunk, log_trailer
message LinkMsg {
  oneof kind {
    // ---- Backend -> Agent (control) ----
    ExecReq           exec_req        = 1;
    LogReq            log_req         = 2;
    CancelRequest     cancel_req      = 3;
    PolicyInvalidate  policy_inv      = 4;
    debugcontrol.common.v1.Ping ping  = 5;

    // ---- Agent -> Backend (control) ----
    debugcontrol.common.v1.Ack       ack     = 10;
    Status                            status  = 11;
    debugcontrol.common.v1.CtrlError error   = 12;
    debugcontrol.common.v1.Pong      pong    = 13;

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
  string machine          = 2;
  string command          = 3;          // canonical name ("dmesg","ps")
  repeated string args    = 4;          // argv (no shell)
  uint32 timeout_sec      = 5;          // agent may clamp tighter by policy
  uint64 max_output_bytes = 6;
}

message LogReq {
  string request_id       = 1;
  string machine          = 2;
  oneof source {
    string file_path      = 3;          // absolute path
    string journal_unit   = 4;          // journald unit
  }
  uint32 tail_lines       = 5;
  int64  since_unix_ms    = 6;
  bool   follow           = 7;
  uint32 max_duration_s   = 8;
  uint64 max_bytes        = 9;
}

message CancelRequest { string request_id = 1; }
message PolicyInvalidate { string new_revision = 1; }

// -------- Status (agent -> backend) --------
message Status {
  string machine      = 1; // Machine CRD name
  string policy_rev   = 2; // "v0" if sealed
  string policy_state = 3; // "SEALED" | "SYNCING" | "UNSEALED" | "ERROR"
  string health       = 4; // "READY" | "DEGRADED" | "STALE"
  uint32 uptime_s     = 5;
  uint32 audit_q      = 6; // local flight-recorder backlog
  string note         = 7; // optional
}

// -------- Policy fetch (agent pulls) --------
message PolicyGetReq { string have_rev = 1; } // "" or "v0" if sealed

message PolicySnapshot {
  string revision                 = 1;
  repeated string allow_commands      = 2;
  repeated string allow_log_globs     = 3;
  repeated string allow_journal_units = 4;

  // Agent-enforced caps (agent may apply stricter local defaults)
  uint32 max_exec_sec   = 5;
  uint64 max_exec_bytes = 6;
  uint64 max_log_bytes  = 7;

  bool   deny_all       = 8;  // emergency re-seal
  bytes  signature      = 15; // detached signature over canonicalized snapshot
}
```

#### Debug API Service

```
syntax = "proto3";
package debugcontrol.api.v1;

option go_package = "github.com/yourorg/debug-control/pkg/proto/debugcontrol/api/v1;apiv1";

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

  // Best-effort cancel
  rpc Cancel(CancelReq) returns (CancelRes);

  // Optional: recent audits for UX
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
}

// -------- Exec --------
message ExecCommandReq {
  string request_id = 1;             // optional: client-supplied idempotency key
  string machine    = 2;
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
  string request_id = 1;             // optional idempotency key
  string machine    = 2;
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

// -------- Audits (optional; minimal shape) --------
message ListAuditsReq {
  uint32 page_size = 1;
  string page_token = 2;
  string actor = 3;
  string machine = 4;
  string action = 5;                 // "exec" | "logs"
}
message ListAuditsRes {
  repeated AuditRecord audits = 1;
  string next_page_token = 2;
}
message AuditRecord {
  string id = 1;
  string actor = 2;
  string machine = 3;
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
}

```

