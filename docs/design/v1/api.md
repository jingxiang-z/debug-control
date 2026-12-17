# V1 customer API

The API uses HTTPS under `/api/v1`. Use camelCase JSON fields for request and response bodies and server-sent events (SSE) for commands and logs.

## Endpoints

Send a bearer token on every request. See [access control](access-control.md#permissions) for the required grants and [OpenAPI generation](#openapi-generation) for the published OpenAPI document.

| OpenAPI operation ID | Method and path | Success |
| --- | --- | --- |
| ListMachines | `GET /machines` | 200, page of machines |
| GetMachine | `GET /machines/{id}` | 200, machine |
| ListAudits | `GET /audits` | 200, page of audit records |
| GetAudit | `GET /audits/{id}` | 200, one audit record |
| ExecCommand | `POST /machines/{id}/exec` | 200, event stream |
| GetLogs | `GET /machines/{id}/logs` | 200, event stream |
| CancelOperation | `POST /operations/{id}/cancel` | 202, cancellation forwarded |

## Identifiers

Use `{id}` when a path identifies one resource. The resource's own JSON field is `id`. Use descriptive names for references and for paths with multiple IDs.

| Resource | Source of `id` | Use |
| --- | --- | --- |
| Machine | Full opaque ID from ListMachines | Inventory lookup, execution and logs |
| Operation | `id` in the `started` event | Cancellation of a command or log stream |
| Audit record | Record UUID from ListAudits | Lookup of one immutable record |

Machine lookups require the full ID. Audit records reference the machine and operation as `machineId` and `operationId`. The OpenAPI operation IDs in the endpoint table name handlers and remain constant across calls.

## Requests and responses

- Lists accept `pageSize` and opaque `pageToken` and return `items` and `nextPageToken`. Filter machines by `q` and `labelSelector`. Filter audits across the fleet by `actor`, `machineId` and `action` before pagination.
- GetAudit returns the same `AuditRecord` shape as a list item. A malformed UUID returns 400. A valid UUID with no matching record returns 404.
- ExecCommand accepts a JSON body with `command`, `args`, `timeoutSeconds` and `maxOutputBytes`.
- GetLogs takes query parameters. Supply exactly one of `file` and `unit`. Optional parameters are `tail`, `since` (RFC 3339, journal units only), `follow`, `maxDurationSeconds` and `maxBytes`. For example, `GET /api/v1/machines/{id}/logs?unit=kubelet&tail=100&follow=true`. Omit query strings from access logs to avoid recording sensitive paths.
- Callers may supply `operationId` in the command body or log query. Otherwise the server assigns one. For commands and logs, zero or omitted limits select 60 seconds and 4 MiB. Cap explicit requests at 3,600 seconds and 4 MiB. Log streams also have a 1 MiB/s rate limit and a maximum tail of 10,000 lines.
- CancelOperation returns 202 with `{"id":"op-123","accepted":true}` when forwarded. The original stream reports the outcome. An unknown operation returns 404.

## Errors

For ordinary requests and before a stream starts, return errors as `{"code":"...","message":"..."}`. Use 400 for invalid input, 401 for missing or invalid credentials, 403 for denied access, 404 for missing resources, 409 for duplicate active IDs and 503 for unavailable dependencies.

## Streaming

ExecCommand and GetLogs return HTTP 200 with `Content-Type: text/event-stream`. Use the SSE `event` field for the event name and `data` for the JSON payload. Terminate each event with a blank line, flush it and disable proxy buffering.

```text
event: started
data: {"id":"op-123"}

event: chunk
data: {"seq":0,"stream":"stdout","data":"b2sK"}

event: completed
data: {"reason":"exited","exitCode":0,"bytesStdout":3,"bytesStderr":0,"truncatedStdout":false,"truncatedStderr":false}

```

| Event | Meaning |
| --- | --- |
| `started` | The backend dispatched the operation. Use `id` for cancellation. This does not guarantee agent acceptance. |
| `chunk` | Incremental output with a sequence number and base64 data. Commands also identify stdout or stderr. |
| `completed` | The operation ended with a known outcome, including a nonzero command exit, timeout, cancellation or output limit. |
| `error` | The agent rejected the request, execution or collection failed, or the backend lost the agent session. The payload contains `code` and `message`. |

After `started`, expect zero or more chunks and exactly one terminal event (`completed` or `error`). EOF before either terminal event means interruption. A cancellation response only confirms forwarding. Read the original stream for the final outcome.

Normal command completion uses `exited` with the process exit code, including a nonzero code. A log snapshot ends with `eof`. Both operations can end with `timeout`, `canceled` or `limit_exceeded`. Command completion includes byte counts and truncation flags for stdout and stderr. Log completion reports the reason, bytes sent and truncation. For example, a log stream that reaches its byte limit ends with this event.

```text
event: completed
data: {"reason":"limit_exceeded","bytesSent":4194304,"truncated":true}

```

Disconnecting stops log collection. Commands require explicit cancellation and remain subject to their timeout. Clients must never replay a command on reconnect. A new GetLogs request starts a separate stream.

## OpenAPI generation

Register the `/api/v1` Gin group in `internal/controlplane/httpapi`. Keep binding structs and serialization there. Use Gin's `ShouldBind` methods to return [structured errors](#errors) for invalid input.

Annotate each handler with its [operation name](#endpoints) as the stable Swaggo `@ID`. Include the full path with `/api/v1`, method, parameters, bearer authentication, media types and success and error models. Use `{id}` in annotations and `:id` in Gin routes. Describe SSE event names and JSON payloads explicitly.

Pin [Swaggo v2.0.0-rc6](https://github.com/swaggo/swag/releases/tag/v2.0.0-rc6) in the Makefile. The `make openapi` target runs `swag init --v3.1 --parseInternal --outputTypes yaml` on the customer API package and publishes OpenAPI 3.1 as `api/openapi/v1.yaml`. Swaggo applies the streaming media type to every response on an SSE route. The generation step restores `application/json` on error responses before generating the client. Compare generated methods and paths with Gin routes. Check all seven operation IDs, bearer security, JSON errors and streaming media types. Correct drift in Go and regenerate. The [SDK build](sdk-cli.md#client-generation) consumes this document.
