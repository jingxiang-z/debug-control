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

Exclude command output and log contents from both PostgreSQL and the local queue.

```json
{
  "id": "6cab67ab-916c-43f1-8047-d02cffe17063",
  "machineId": "a1b2c3d4e5f678901234567890abcdef",
  "operationId": "op-123",
  "action": "exec",
  "actor": "operator",
  "command": "uptime",
  "result": "ok",
  "exitCode": 0
}
```

Check the [appropriate permission](access-control.md#permissions) before retrieval. Apply list filters before pagination. Both reads return 503 when audit storage is disabled.

## Storage and retention

The chart applies [numbered migrations](../../../charts/sreplane/files/migrations) in order. Direct deployments must apply them before startup. The service inserts and reads records. [Database triggers](../../../charts/sreplane/files/migrations/0001_init.sql) reject updates and deletes.

The [V1 requirements](../../requirements/v1.md#5-audit-collection--storage) set a configurable retention period of at least 30 days. Expiry requires a separate storage policy because ordinary row deletion is blocked.

## Delivery guarantees

When delivery of an `ExecResult` or `LogResult` fails, the agent queues the result on disk at `/var/lib/sred/audit.queue`. Report queue depth in heartbeats and retry with exponential backoff after [reconnection](agent.md#reconnection). Keep retries separate from live output.

A successful gRPC send cannot confirm a PostgreSQL commit. Durable replay across backend restarts requires recoverable request metadata, duplicate detection and a persistence acknowledgment beyond the [agent protocol](../../../proto/agent/v1/service.proto). An operation ID alone cannot identify a duplicate because callers can reuse IDs after completion.
