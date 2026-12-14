# V2 access control

Three cumulative roles cover a single trusted fleet. Each role includes the preceding role's capabilities. Unassigned users have no access. These are proposed SRE Plane roles, independent of Kubernetes' built-in admin roles.

## Capabilities

| Operation | Viewer | Operator | Admin |
| --- | --- | --- | --- |
| List machines and inspect stored health, freshness and coverage | Yes | Yes | Yes |
| List, get and watch diagnostic runs and sanitized findings | Yes | Yes | Yes |
| Request a fresh health evaluation | No | Yes | Yes |
| Inspect live GPU inventory, health and processes | No | Yes | Yes |
| Inspect host CPU, memory and processes | No | Yes | Yes |
| Tail or follow kernel and NVIDIA driver logs | No | Yes | Yes |
| Submit a single-machine DCGM run under verified maintenance | No | Yes | Yes |
| Cancel a diagnostic run | No | Own | Any |
| Query audit records | No | Own | All |
| Register, update or retire machines | No | No | Yes |
| Use generic exec or supply arbitrary file paths or journal units | No | No | Break-glass only |
| Override exclusive access, forge status or edit audit history | No | No | No |

Stored findings exclude process details, raw logs, command output and credentials. Live process inspection returns only the fields defined by the typed API. Watching a run never starts or cancels work.

## Approved operations

Operators and admins can invoke the [built-in catalog](diagnostics.md#built-in-catalog) without an emergency grant. Permissions cover typed operations, never the underlying executable. A log source ID selects a fixed agent-side filter. Reading a supported source through the file path or journal-unit API still requires break-glass authorization. Log contents can be sensitive and must stay out of viewer results and audit records.

## Invasive diagnostics

Operators can investigate a reserved machine without requesting admin access. The role grants no right to reserve or drain a host. The external maintenance system must prevent new workload placement. The agent checks the reservation and device availability immediately before launch. Require confirmation even from admins. If the reservation cannot be verified, reject the request. See the [DCGM workflow](diagnostics.md).

Record the authenticated creator's stable identity at submission. For own-run cancellation, compare that identity with the caller on the server. For own-audit queries, apply the identity constraint before filtering and pagination. Never accept a caller-supplied actor as proof of ownership. Deny ownership-dependent actions when identity is uncertain.

## Break-glass access

Generic exec and unrestricted log retrieval are disabled by default. An admin must present an independently issued, short-lived emergency grant scoped to the actor, machine and operation and supply an incident reference and reason. No fourth standing role is required. Without a configured grant verifier these endpoints stay disabled.

Record the authorization decision before dispatch and the outcome at completion. Fail closed on grant or audit failure. Bound duration and output, stop access at expiry, and never interpret commands through an implicit shell. Treat arbitrary exec as privileged host access. It can circumvent typed diagnostic controls, so deployments that cannot accept this risk must leave exec disabled.

## Enforcement

Use TokenReview for authentication and [SubjectAccessReview](https://kubernetes.io/docs/reference/access-authn-authz/authorization/) for each gRPC operation. Define three Kubernetes ClusterRoles named `sre-viewer`, `sre-operator` and `sre-admin` over virtual authorization resources in the `access.sreplane.io` API group. Use explicit rules for each cumulative role. [Kubernetes RBAC](https://kubernetes.io/docs/reference/access-authn-authz/rbac/) combines grants additively. The server enforces ownership, confirmation and emergency grants separately.

| First role granted | Virtual resources and verbs |
| --- | --- |
| Viewer | `inventory` and `health` get/list, `runs` get/list/watch |
| Operator | `refreshes`, `inspections`, `runs` and `owncancellations` create, `approvedlogs` get/watch, `ownaudits` list |
| Admin | `cancellations` create, `audits` list, `inventory` create/update/delete, `emergencyexec` and `emergencylogs` create |

Only trusted services write the underlying Machine and DiagnosticRun resources. Reject retirement while invasive work is active or termination is uncertain. Human role bindings grant no direct CRD mutation, status writes, role binding management or cluster administration. Kubernetes administrators manage role assignments separately. Check each API directly, including generic exec, logs and cancellation. Deny on review errors. Machine labels are filters, never tenant boundaries.

## Acceptance cases

- A viewer can watch an existing run. Refresh, live process inspection, approved logs, submission and cancellation are denied.
- An operator can tail and follow approved sources. The same operator cannot request generic exec, file paths, journal units or an unrecognized source ID.
- An operator can submit on a reserved idle host and cancel their own run. Another operator cannot cancel it or read the creator's audit records, even with a supplied actor filter.
- An admin can cancel either run. Missing reservation or confirmation blocks DCGM. Missing, expired or mismatched grants block exec and arbitrary logs.
- Direct CRD writes, unauthenticated requests and authorization review failures cannot dispatch work. Losing a watch connection never terminates a run.
