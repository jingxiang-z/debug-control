# V1 host operations

ExecCommand and GetLogs each join a customer HTTP stream to an operation on a shared [agent session](agent.md). The dispatcher maps the machine path ID to `machine_id` and the operation ID from the `started` event to `request_id` in the agent protocol.

## Admission and dispatch

1. The Gin handler authenticates the caller, binds inputs and checks the [operation permission](access-control.md#permissions). Apply the [server limits](api.md#requests-and-responses) before dispatch.
2. Pass application values and the request context to the dispatcher. Assign an ID if omitted and reject duplicate active IDs. Record the actor, machine, operation, owning session and audit metadata.
3. When auditing is enabled, persist the verified metadata and a new dispatch UUID before sending the [agent request](../../../proto/v1/service.proto). Return HTTP 503 if this write fails. Return HTTP errors if dispatch fails. After dispatch, commit HTTP 200 and send `started`. This confirms dispatch only.
4. The agent checks the target, ID, parameters and limits. It rejects active duplicates across both kinds of work. Register a cancellable task before acknowledging it, then run it asynchronously.

## Message flow

| Direction | Messages | Meaning |
| --- | --- | --- |
| Backend → agent | `ExecRequest`, `LogRequest` | Start a bounded operation |
| Agent → backend | `Ack`, `CtrlError` | Accept, reject or report a control error |
| Agent → backend | `ExecChunk`, `LogChunk` | Ordered output for a request |
| Backend → agent | `CancelRequest` | Stop the identified operation |
| Agent → backend | `ExecResult`, `LogResult` | Terminal outcome and accounting |
| Agent → backend | `AuditReplay` | Retry a queued outcome independently of live operations |
| Backend → agent | `AuditAck` | Confirm a committed audit UUID |

The dispatcher applies a 60-second default and a one-hour ceiling to commands and logs. It keeps the request registered for up to 15 seconds beyond the dispatched duration to receive the final result.

The gRPC session carries concurrent operations. Each result ends only the operation with the matching `request_id`. The session stays open for other operations and heartbeats. A negative acknowledgment rejects a request before execution. An accepted request produces zero or more chunks and exactly one result while connected, even when it produces no output.

Route responses only to the matching session, request ID and operation. Use a bounded queue per request. Fail a stalled stream explicitly so a slow reader cannot block other requests or heartbeats. The Gin handler writes each [named SSE event](api.md#streaming) in one write and flushes it. Give the write and flush a combined 10-second deadline. Clear the deadline after each successful flush so a quiet stream stays open. On a write or flush failure, detach the reader immediately and apply the same rules as for a disconnect. Translate a final outcome to `completed` and a rejection, control failure or operation failure to `error`. Emit at most one terminal event. An interruption without a result must never be reported as success.

## Commands

Execute the command and argument vector directly without an implicit shell or PTY. An explicitly requested shell runs with the agent's privileges. Stream stdout and stderr separately under one output budget. If the command writes more than the budget, send only the permitted bytes, stop the process group with `SIGKILL` and report `limit_exceeded`. Output that exactly fits the budget can complete normally. Include the termination reason, exit status when available, per-stream byte counts, truncation flags and timing in `ExecResult`. A nonzero exit is a command outcome.

Explicit cancellation, agent session loss and timeout immediately send `SIGKILL` to the command process group. The first observed termination cause determines the outcome. Cancellation and session loss produce `canceled`, and deadline expiry produces `timeout`. Preserve the exit code separately when available. Close the output pipes on termination so descendants outside the process group cannot hold the agent open. Count and hash only chunks queued for transmission.

## Logs

Select one regular file or journal unit. Open file sources in nonblocking mode and reject special files, including named pipes. Reject `since` for files. Use one stream per request for either source. Apply the same deadline to reads, rate limiting and blocked sends. Advance the sequence number and byte count only after the agent send queue accepts a chunk. Stop on cancellation, session loss or a limit. Include the reason, byte count, truncation flag and timing in `LogResult`.

For journal logs, match `_SYSTEMD_UNIT` and append `.service` to names without a dot. A snapshot starts at the beginning and follow starts at the current end unless a starting filter is supplied. A positive `tail` selects the last N entries. Apply `since` as an inclusive lower bound to both the selected history and new entries. Emit each message with a newline and split large messages into chunks of at most 32 KiB.

For files, count newlines backwards from the initial size to locate the last N lines. With no positive tail count, start snapshots at byte zero and follow streams at the initial end. Send the original bytes in chunks of at most 32 KiB, including blank lines, CRLF endings and partial lines. A chunk can split a line or contain several lines.

At EOF, poll every 100 ms. Drain pending writes on the old descriptor while waiting for a replacement, then read the replacement from byte zero. Restart at byte zero if the file shrinks below the cursor or the bytes immediately before the cursor change. This check samples up to 64 bytes. Multiple rotations between polls or a truncate and rewrite with identical sampled bytes can go undetected. Keep the same sequence numbers, deadline, byte budget and rate limiter across file changes.

## Termination

Forward authorized cancellation to the owning session. The agent locates the task by ID and cancels it. If the HTTP connection closes, stop forwarding events. Stop log collection but allow commands to finish within their time limit. A lost agent session interrupts its live streams. Never retry an execution automatically.

Forwarding cancellation does not settle the outcome. Send the result using the live session context so task cancellation cannot suppress it. Release agent task resources on every exit path. The dispatcher retires each request once on rejection, completion or failure and preserves the [audit outcome](audit.md#records).
