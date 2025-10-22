# Debug Control Requirement

## Introduction

### Overview

Debug Control provides a single, secure control plane for diagnosing and troubleshooting distributed production systems across heterogeneous environments (bare‑metal, VMs, and Kubernetes clusters). It streamlines incident response by giving Site Reliability Engineers (SREs) a consistent, permissioned interface to run diagnostics and stream real‑time logs from any target without context‑switching.

Modern production estates span multiple clusters, regions, and infrastructure types. During incidents, SREs lose time pivoting between jump boxes, kubeconfigs, and host‑level access patterns, each with its own auth, tooling, and audit model. This fragmentation slows MTTR, increases operational risk, and complicates compliance. Debug Control removes these barriers by centralizing access, execution, and observability primitives behind a uniform workflow and policy layer.

### Goals & Non-Goals

#### Goals

- Provide a centralized, role‑aware interface to discover, select, and debug targets (machines, and the workloads on them like pods/containers).
- Support secure remote execution of common Linux diagnostic commands.
- Offer low‑latency, real‑time log streaming and on‑demand log retrieval from targets.
- Unify authentication, authorization (RBAC), audit logging.
- Integrate cleanly with Kubernetes (multi‑cluster), common VM/cloud providers, and on‑prem bare‑metal estates.

#### Non-Goals

- Full configuration management or orchestration (e.g., replacing Ansible/Terraform/Argo).
- Telemetry collection (e.g., replacing Prometheus/Grafana).
- Advanced, resource-intensive log analysis (e.g., replacing Splunk/Elasticsearch).

### Target Users

- **On‑call SREs / Incident Responders:** Need fast, reliable access to affected resources and signals during outages.
- **Platform Engineers:** Provide paved‑road integrations, access policies, and audit guarantees.
- **Security/Compliance:** Require centralized auditing, and policy enforcement.

## Assumption

- **Privileges:** Agents can run with sufficient privileges on target machines (root/system-level) to execute diagnostic commands and access logs.
- **Network Connectivity:** All targets (bare-metal, VMs, Kubernetes nodes) have outbound network access to the management cluster’s control plane. No inbound connectivity is required.
- **Authentication & Identity:** The management cluster is already integrated with an enterprise IdP (OIDC/SAML), so RBAC can leverage Kubernetes’ built-in authentication model.
- **Agent Deployment:** Organizations can deploy agents on VMs and bare-metal nodes (via systemd) and on Kubernetes clusters (via DaemonSet).
- **Data Retention:** Audit logs and session records will be retained in-cluster for a minimum period (e.g., 30 days) unless explicitly configured otherwise.
- **Failure Modes:** If the backend is unavailable, agents will deny new requests but continue to record and queue audit logs locally until connectivity is restored.

## V1 Requirement

### Agent Requirement

1. **Non-Interactive Command Execution**
   - Execute a curated allow-list of commands (`ps`, `netstat`, `dmesg`).
   - Enforce resource limits (CPU, memory, time).
   - Stream results securely back to the control plane.
2. **Log Retrieval**
   - Provide access to **system and application logs** from files or `journald`.
   - Support simple filters (tail, since).
3. **Auditing & Policy**
   - Generate a detailed audit record for every action and cache records locally if the backend is unreachable.
   - Enforce policies from a locally cached allow-list.
4. **Security & Registration**
   - Use a **bootstrap token** model for secure, one-time registration.
   - All communication to the backend is over outbound-only mTLS.

### Backend Requirement

1. **Core CRDs**
   - `Machine`: Represents a registered agent on a host.
   - `Policy`: Defines the allow-list of commands.
   - `AuditRecord`: Stores an immutable record of every action.
2. **User Interface**
   - A `debugctl` CLI for targeting **specific, known machines** by name.
   - Core flows: `debugctl run 'dmesg' --machine=db-host-01`, `debugctl logs /var/log/app.log --machine=app-vm-02`.
3. **Execution and Agent Lifecycle**
   - Accepts requests from the CLI and dispatches them to the agent on the specified `Machine`.
   - Manages agent registration via bootstrap tokens and tracks agent health via heartbeats.

## V2 Requirement

### Agent Requirement

1. **Interactive Sessions**
   - Support establishing a secure, persistent pseudo-terminal (pty) session with the backend for interactive shell access, with all I/O being auditable.

2. **Container Runtime Awareness**
   - The agent can now interact with the local Container Runtime Interface (CRI) to get logs from or execute commands within specific containers.

### Backend Requirement

1. **Declarative Cluster Onboarding**
   - Introduce a new Cluster CRD (for Kubernetes) and SlurmCluster CRD (for Slurm), allowing administrators to declaratively manage target environments.

2. **On-Demand Workload Discovery**
   - The backend becomes a discovery plane, connecting to managed clusters to get a real-time inventory of machines.
   - When a user targets a workload (e.g., pod/my-app), the backend queries the appropriate cluster's API to find the machine it's running on and dispatches the command to the correct agent.

3. **Interactive Session Broker**
   - The backend manages the lifecycle of interactive sessions, brokering the connection between the user's debugctl CLI and the target agent.
   - Introduces a DebugSession CRD to track active sessions.

4. **Enhanced debugctl CLI**
   - Users can now target workloads directly: debugctl logs pod/my-app-xyz.
   - New command for interactive sessions: debugctl shell my-k8s-node-01.
5. **Architecture**
   - The control plane must be highly available and horizontally scalable.