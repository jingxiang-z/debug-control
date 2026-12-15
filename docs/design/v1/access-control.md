# V1 access control

## Operator identity

Gin middleware authenticates every customer request with Kubernetes TokenReview. Derive the audit actor from verified claims. Submit the username, UID and groups to SubjectAccessReview for each operation. Fail closed on review errors.

Agent identity uses [mutual TLS](agent.md#registration) on a separate listener.

## Permissions

These cluster-scoped virtual resources belong to `access.sreplane.io/v1`. The [bundled roles](../../../charts/sreplane/files/rbac) are cumulative. Kubernetes evaluates the caller's effective grants.

| [Operation](api.md#endpoints) | Resource | Verb | First role |
| --- | --- | --- | --- |
| ListMachines | inventory | list | Viewer |
| GetMachine | inventory | get by machine ID | Viewer |
| ListAudits | audits | list | Operator |
| GetAudit | audits | get by record UUID | Operator |
| ExecCommand | exec | create | Admin |
| GetLogs | logs | get for snapshot, watch for follow | Admin |
| CancelOperation | cancellations | create | Admin |

For GetMachine, use the full machine ID as the review's resource name. For GetAudit, check `get` on `audits` with the record UUID as the resource name before looking up the record. A `list` grant alone cannot authorize GetAudit. Check cancellation permission before looking up an operation ID. The [server service account](../../../charts/sreplane/templates/rbac.yaml) owns Machine writes and review permissions. Human roles grant neither.

One `list` review permits a fleet-wide audit query. Actor, machine and action filters narrow the results. See [audit records](audit.md#records) for how the service attributes requests and cancellations.
