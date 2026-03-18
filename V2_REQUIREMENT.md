# Debug Control V2 Requirement

## Overview

Debug Control V2 evolves the MVP from a generic remote debugging tool into a secure diagnostics control plane for distributed high-end GPU fleets across many data centers. The product gives operators, automation, and approved AI agents one policy-governed interface to inspect machine health, run typed diagnostics, retrieve logs, and audit every action across Kubernetes clusters, VMs, and bare-metal GPU servers.

The core V2 shift is from command-first diagnostics to typed, structured APIs. Shell-based execution remains available as a restricted escape hatch, but the primary interface becomes versioned protobuf RPCs for common diagnostic and health operations.

## Product Vision

- Provide a unified diagnostics plane for GPU infrastructure spanning multiple data centers and clusters.
- Replace ad hoc SSH and fragile command parsing with structured, policy-aware diagnostic APIs.
- Support both passive health reporting and active diagnostic workflows.
- Keep machine current state Kubernetes-native to enable future controller-based automation.
- Make the platform safe for both humans and AI agents through scoped permissions, typed responses, and strong auditability.

## Goals

- Centralized fleet-wide health and diagnostics for GPU servers
- Typed APIs for common diagnostic workflows instead of relying primarily on shell commands
- Passive agent-side health reporting for continuous visibility
- Active, on-demand diagnostics for incident response
- Kubernetes-native current-state model to support controller automation
- Strong support for read-only and diagnostic AI-agent access

## Non-Goals

- Replacing Prometheus, Mimir, Loki, or other telemetry backends
- Full configuration management or orchestration
- General-purpose remote shell platform
- Raw vendor SDK surface exposed directly as the public API

## Target Users

- **SREs / Incident Responders:** Diagnose unhealthy GPU nodes quickly and safely
- **Platform Engineers:** Define policy, automation, and fleet-level operational rules
- **Infrastructure / Data Center Operators:** Investigate node and fabric health across sites
- **Security / Compliance Teams:** Enforce least privilege and review immutable audit trails
- **Approved AI Agents:** Perform bounded read-only inspection and approved diagnostic actions

## Core Principles

### 1. Typed APIs First

- The primary product surface MUST be typed protobuf APIs.
- Public diagnostic APIs MUST return structured responses with stable fields and explicit error handling.
- Text command execution MAY remain as a restricted compatibility or break-glass path.
- Vendor SDKs and tools such as NVML, DCGM, `nvidia-smi`, or OS utilities MUST be treated as internal implementation details rather than the public contract.

### 2. Passive and Active Diagnostics

- The system MUST support low-cost passive health reporting from agents on a periodic basis.
- The system MUST support deeper active diagnostics triggered on demand during incidents.
- Passive health answers "what is unhealthy?"
- Active diagnostics answer "why is it unhealthy?"

### 3. Kubernetes-Native Current State

- Current machine state MUST remain available through the `Machine` CRD.
- The CRD MUST store automation-relevant current status, not full telemetry history.
- Health state in the CRD SHOULD be designed so future controllers can watch it and trigger automation such as cordon, drain, quarantine, or remediation workflows.

### 4. Separation of State Types

- Kubernetes CRDs store current control-plane state.
- Telemetry systems store time-series history and logs.
- Audit systems store operator and agent actions.
- Active diagnostic records MAY be stored in a relational backend for querying and correlation.

## Functional Requirements

### Agent Requirements

#### 1. Passive Health Reporting

- Agents MUST periodically collect summarized machine and GPU health.
- Passive reporting MUST be low-cost and safe to run continuously.
- Agents SHOULD report on a configurable interval such as 30 to 60 seconds.
- Agents MUST be able to push immediate reports on critical state transitions.
- Passive reports SHOULD include at least:
  - Machine identity
  - Agent version and uptime
  - Connectivity and heartbeat state
  - Driver version
  - GPU inventory summary
  - Overall machine health
  - GPU-level health summary
  - Critical condition flags
  - Last report timestamp

#### 2. Active Diagnostics

- Agents MUST expose typed diagnostic handlers callable by the backend.
- Initial active diagnostics SHOULD cover:
  - GPU inventory
  - GPU health
  - GPU process inspection
  - GPU topology and fabric inspection
  - Node debug bundle collection
- Active diagnostics MUST be cancellable where practical.
- Active diagnostics MUST return structured results rather than human-oriented text blobs.
- Active diagnostics MAY include vendor-specific raw detail fields in a clearly isolated section of the response.

#### 3. Restricted Command Execution

- The agent MAY continue to support pre-authorized command execution.
- Command execution MUST be considered secondary to typed diagnostics.
- Command execution MUST remain direct-exec only, without implicit shell interpretation.
- Break-glass commands SHOULD require stricter policy and audit treatment than typed read-only diagnostics.

#### 4. Log Retrieval

- Agents MUST continue to support log retrieval from file paths and journald units.
- Log retrieval MUST remain policy-controlled and auditable.
- Logs MAY be used both by humans and by AI agents in approved scopes.

#### 5. Local Buffering and Reliability

- Agents MUST buffer audit records locally when the backend is unavailable.
- Agents SHOULD be able to buffer pending passive health reports or critical health transitions if delivery fails.
- Delivery retries MUST use bounded retry policies and backoff.

### Backend Requirements

#### 1. Machine CRD as Current-State Surface

The `Machine` CRD remains the Kubernetes-native current-state object.

It SHOULD store:
- Machine identity
- Labels such as datacenter, rack, cluster, pool, role, or environment
- Policy attachment
- Current connectivity and heartbeat status
- Current coarse health phase
- Short conditions list suitable for automation
- Current agent version
- Small GPU summary fields such as GPU count, unhealthy GPU count, and critical reason

It MUST NOT store:
- High-frequency telemetry samples
- Long time-series histories
- Large diagnostic payloads
- Raw logs

#### 2. Policy Model

- Policies MUST support different permission tiers for:
  - Read-only inspection
  - Active diagnostics
  - Restricted command execution
  - Remediation or infrastructure-changing actions
- Policies SHOULD distinguish between human users, service accounts, and AI-agent identities.
- Policies SHOULD allow granting read-only fleet inspection broadly while keeping active diagnostics and remediation more restricted.

#### 3. Typed Diagnostic API

The backend MUST expose protobuf APIs for typed diagnostics.

Initial API categories SHOULD include:
- Fleet inventory and machine state
- Passive health reports
- GPU inventory and capabilities
- GPU health and fault state
- GPU process inspection
- Topology and fabric diagnostics
- Debug bundle requests
- Audit and diagnostic history

Example conceptual RPCs:
- `ListMachines`
- `GetMachine`
- `GetMachineHealth`
- `ListGPUs`
- `GetGPUHealth`
- `ListGPUProcesses`
- `GetTopology`
- `RunDiagnostic`
- `GetDiagnosticRun`
- `ListAudits`

#### 4. Passive Health Ingestion

- The backend MUST accept passive health reports from agents.
- The backend MUST summarize those reports into current machine state.
- The backend SHOULD update `Machine.status` only on meaningful change or on a coarse cadence.
- The backend MUST avoid turning the Kubernetes API server into a high-frequency telemetry sink.

#### 5. Active Diagnostic Orchestration

- The backend MUST route on-demand typed diagnostics to the correct agent.
- The backend MUST track diagnostic request IDs, status, start/end timestamps, cancellation state, and actor identity.
- The backend SHOULD support multi-machine fan-out for fleet-level inspection workflows.

#### 6. AI-Agent Access Model

- The backend MUST support scoped access appropriate for AI-driven workflows.
- A read-only AI role SHOULD be able to:
  - List machines
  - Read current machine health
  - Inspect passive health summaries
  - Read approved logs
  - Read prior diagnostic results and audits within scope
- A diagnostic AI role MAY additionally:
  - Trigger approved typed diagnostics
  - Retrieve structured diagnostic results
- Infrastructure-changing or break-glass operations SHOULD require stronger controls than inspection or diagnostics.

## Data Architecture Requirements

### 1. CRD vs Relational DB

- `Machine` CRD remains the source of truth for current Kubernetes-native machine state.
- A relational database MAY be used for richer operational state, diagnostic run history, fleet correlation, or investigation workflows.
- The design MUST avoid duplicating the same "current truth" in multiple authoritative stores without clear ownership.

### 2. Telemetry Backend

The system SHOULD integrate with telemetry backends for historical signals:

- **Prometheus / Mimir** for time-series metrics
- **Loki** for log storage and search
- other future telemetry systems as needed

The telemetry backend SHOULD store:
- Time-series health metrics
- GPU health trends
- Fabric and node health history
- Event histories and log streams

The telemetry backend MUST NOT replace the CRD as the current automation-facing machine state surface.

### 3. Audit Backend

- Audit records MUST remain immutable.
- Audit records MUST cover:
  - Who performed the action
  - Which machine or scope was targeted
  - Which typed operation or command was invoked
  - Whether the request was allowed or denied
  - Start/end timestamps
  - Result and cancellation metadata
- AI-agent actions MUST be auditable with clear identity attribution.

## GPU-Fleet-Specific Requirements

### Passive Health Signals

Passive health SHOULD eventually cover:
- GPU presence and inventory drift
- Driver and runtime version drift
- Temperature, power, clocks, and utilization summaries
- ECC error summaries and retired pages
- Xid or equivalent GPU fault state
- NVLink / NVSwitch / PCIe link health
- MIG mode and partitioning state
- Node readiness and host resource pressure
- Recent critical transitions

### Active Diagnostic Coverage

Active diagnostics SHOULD eventually cover:
- Detailed GPU inventory and firmware information
- GPU health by device UUID
- GPU process tables
- NVLink / NVSwitch / PCIe topology
- Fabric degradation checks
- Driver/runtime mismatch checks
- Node debug bundle creation

## Automation Requirements

- The CRD status model MUST enable controller-based automation in the future.
- Controllers MAY react to unhealthy machine state to trigger:
  - node cordon
  - node drain
  - quarantine or tainting
  - follow-up diagnostic workflows
  - maintenance annotations or labels
- Automation SHOULD be driven by concise, stable machine conditions rather than raw telemetry fields.

## CLI and UX Requirements

- `debugctl` MUST remain a first-class interface for operators.
- The CLI MUST support JSON output suitable for automation and AI-agent consumers.
- Typed diagnostic commands SHOULD become the primary UX over time.
- Command execution UX MAY remain available for compatibility and break-glass use cases.
- The CLI SHOULD allow explicit fleet filtering by labels, health state, and datacenter-oriented metadata.

## Non-Functional Requirements

### Security

- Least-privilege policy enforcement is mandatory.
- Typed read-only inspection MUST be easier to approve than shell execution.
- AI-agent access MUST be scoped and auditable.
- Transport security and identity assurance MUST be strong enough for multi-datacenter production environments.

### Reliability

- Passive health reporting MUST degrade gracefully during backend outages.
- The system MUST fail closed on authorization failures.
- Current machine state SHOULD remain available even if telemetry backends are temporarily degraded.

### Performance

- Passive reporting MUST be efficient enough for large GPU fleets.
- Backend summaries and CRD updates MUST avoid excessive Kubernetes API churn.
- Fleet inspection workflows SHOULD support large-scale read-heavy access patterns.

### Extensibility

- Public APIs MUST be versioned and evolvable.
- The public API SHOULD be vendor-neutral where practical.
- Vendor-specific implementations MUST be hidden behind internal adapters.

## Success Criteria

V2 is successful when:
- Operators can inspect unhealthy GPU fleets through typed APIs rather than command parsing.
- Agents provide continuous passive health visibility.
- Current machine health is visible in Kubernetes-native state suitable for automation.
- Historical telemetry is stored outside the CRD in purpose-built backends.
- AI agents can safely perform read-only and approved diagnostic workflows with full auditability.
