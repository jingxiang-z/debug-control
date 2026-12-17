# V1 audit

## Records

The backend records denied ExecCommand and GetLogs attempts and the terminal outcome of dispatched operations. Use the [verified identity](access-control.md#operator-identity) for attribution. Keep request metadata after an HTTP disconnect so the [final outcome](operations.md#termination) can still be recorded.

| Information | Fields |
| --- | --- |
| Request | Operation ID, actor, machine ID, action, command and arguments or log source |
| Outcome | Result, exit code if applicable, byte count, start, end and recording times |
| Cancellation | Original actor, cancelling actor and elapsed time to termination |

## Retrieval

`GET /audits` returns a page of `AuditRecord` objects. `GET /audits/{id}` looks up a single record by its PostgreSQL primary key, `audit_records.id`. Use the same JSON representation for both endpoints. Map the stored `request_id` and `machine` to `operationId` and `machineId`. Keep the action filters `exec` and `logs`.

Use the same completion reasons as the [operation stream](api.md#streaming). For `exited`, inspect `exitCode` to determine whether the command succeeded.

Exclude command output and log contents from both PostgreSQL and the local queue.

```json
{
  "id": "6cab67ab-916c-43f1-8047-d02cffe17063",
  "machineId": "a1b2c3d4e5f678901234567890abcdef",
  "operationId": "op-123",
  "action": "exec",
  "actor": "operator",
  "command": "uptime",
  "result": "exited",
  "exitCode": 0
}
```

Check the [appropriate permission](access-control.md#permissions) before retrieval. Apply list filters before pagination. Both reads return 503 when audit storage is disabled.

## Storage and retention

The chart applies [numbered migrations](../../../charts/sreplane/files/migrations) in order. Direct deployments must apply them before startup. The [initial schema](../../../charts/sreplane/files/migrations/0001_init.sql) creates both `pending_audits` and `audit_records`. Database triggers reject updates and deletes on `audit_records` only.

The [V1 requirements](../../requirements/v1.md#5-audit-collection--storage) set a configurable retention period of at least 30 days. Expiry requires a separate storage policy because ordinary row deletion is blocked.

## Delivery guarantees

When auditing is enabled, the backend creates a new UUID for each dispatch and writes the verified actor, machine, action, operation ID and request parameters to `pending_audits`. It sends the UUID as `audit_id` and records explicit cancellation against the same row. If PostgreSQL cannot accept the initial write, dispatch fails with HTTP 503. With auditing disabled, the backend omits the UUID and the agent skips the queue.

The agent reserves a queue slot before accepting work. It rejects new audited work with `AUDIT_QUEUE_FULL` when all 1,000 default slots are in use. It writes the terminal result to `/var/lib/sred/audit.queue` before sending it, including when session loss cancels the task. Heartbeats report the number of queued results. The uploader retries unconfirmed results with exponential backoff capped at five minutes and resumes after [reconnection](agent.md#reconnection). It saves retry counters once per batch of up to ten attempts. Enqueues and acknowledgments still trigger immediate saves.

An `AuditReplay` only carries a result. It cannot execute a command, deliver output or complete a live request. The backend checks the UUID, machine ID, operation ID and action. One SQL statement moves the matching pending row into `audit_records` with the dispatch UUID as its primary key. The backend sends `AuditAck` after commit or after finding an identical dispatch already recorded. Only this acknowledgment removes the queued result. Reusing an operation ID creates a separate audit record.

## Recovery limits

If an agent disappears before saving a result, the backend retains pending metadata. Pending rows stay out of audit reads until a matching result arrives. The agent saves a snapshot by syncing a temporary file, renaming it over the queue and syncing the parent directory. If a save fails, the agent logs the error, keeps the updated queue in memory and retries every five seconds even while disconnected. It makes a final save attempt at shutdown. A crash before a successful save can lose a new result or cause an already committed result to replay. The backend acknowledges duplicate deliveries by dispatch UUID.

The agent preserves malformed lines and records without matching dispatch IDs in the queue. It logs a warning, counts them toward capacity and skips them during replay. Valid records elsewhere in the file remain eligible for upload. If a line exceeds 4 MiB or the file cannot be read completely, startup fails and the original file stays intact.
