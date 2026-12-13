# Typed active diagnostics

The [MVP requirements](../requirements/v2.md#typed-active-diagnostics) distinguish the trigger from the impact. An operator can request a fresh observation without starting an invasive test.

## Built-in catalog

Each operation has a versioned protobuf contract. CLI commands below omit the target machine. The server authorizes each operation before dispatch. The agent validates parameters again. Live inspections are bounded unary calls. Only invasive tests create a DiagnosticRun.

| CLI | Proposed RPC | Returned fields |
| --- | --- | --- |
| `diagnose gpu` | `InspectGPUs` | UUID, model, memory use, health indicators and active GPU process IDs per device |
| `diagnose cpu` | `GetCPUInfo` | CPU model and logical CPU count |
| `diagnose memory` | `GetMemoryInfo` | Total and available host memory in bytes |
| `diagnose processes` | `ListProcesses` | PID, process name and resident memory in bytes, with an optional PID filter and bounded row limit |
| `logs kernel`, `logs nvidia` | `StreamHostLogs` | Server stream of timestamped lines tagged with the requested source |

Mark unavailable observations explicitly. Never include process arguments or environment variables. Live results go to the authorized caller and stay out of stored health summaries.

### Approved log streams

Use a closed source enum for kernel and NVIDIA driver events. Accept bounded tail count, start time and follow mode. Map each source to a fixed agent-side journal filter. Return an explicit unavailable error if the requested source cannot be isolated. Never widen a driver request to the full journal.

Require `approvedlogs` get for a snapshot and both get and watch for follow mode. Apply time, byte and rate limits, report truncation, and stop reading when the stream ends. Audit the actor, target, source, request ID, timing, outcome and byte count. Keep log payloads out of audit storage.

### Health refresh and invasive runs

| Proposed RPC | Impact | Result |
| --- | --- | --- |
| `RefreshHealth` | Run or join the periodic evaluator | Fresh NVIDIA Health Validation summary |
| `CreateDiagnosticRun` | Invasive, explicit maintenance only | Durable run ID and initial status |
| `GetDiagnosticRun`, `ListDiagnosticRuns`, `WatchDiagnosticRun` | Read stored state | Run summaries, events and sanitized findings |
| `CancelDiagnosticRun` | Stop a specific authorized run | Acknowledgement followed by confirmed outcome when available |

Use a closed profile enum for invasive tests. Reject unspecified or unknown profiles. Derive impact from the operation and profile on both server and agent. No caller can downgrade impact. Read-only access must not imply permission to run DCGM tests.

## Invasive DCGM workflow

[NVIDIA documents exclusive access for active checks](https://docs.nvidia.com/datacenter/dcgm/latest/user-guide/feature-overview.html). The proposed first profile is Medium, which includes memory and interconnect tests. Target the whole machine to keep admission simple.

1. The operator reserves the machine outside SRE Plane. The deployment must prevent new workloads from starting and provide a reservation the agent can verify. A confirmation flag or an empty process list alone is insufficient. Leave invasive testing disabled on deployments without that guarantee.
2. The CLI identifies the machine, all targeted GPUs and the invasive profile. The server checks explicit confirmation and [role permissions](access-control.md) before dispatch. Audit denials as well as accepted requests.
3. The agent serializes invasive runs, verifies the reservation, device visibility and idle state, and refuses conflicting work. Use the [DCGM diagnostic API](https://docs.nvidia.com/datacenter/dcgm/latest/dcgm-api/dcgm-api-policies.html) through a dedicated adapter. Never translate the request into unrestricted exec.
4. Persist the run state and stream updates to watchers, then report each test's name, affected devices, outcome and findings. A completed diagnostic can contain failed or skipped tests. Report launch and transport failures separately.
5. On deadline or authorized cancellation, request termination only for a run the agent owns. If termination cannot be confirmed, report Unknown and block another invasive run until reconciled. Never replay on reconnect. The operator verifies completion before releasing the external reservation.

Keep the original passive verdict and its expiry independent of the run. Use a fresh health evaluation after maintenance to assess recovery. SRE Plane does not drain machines, schedule jobs or apply recommended repairs.
