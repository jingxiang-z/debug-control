# SRE Plane

SRE Plane is a Kubernetes-native reliability control plane for AI infrastructure. It helps operators investigate GPU machines across Kubernetes clusters, virtual machines and bare-metal servers.

**Pre-release** — V2 is planned as the first public release. Viewers can read machine inventory. Operators and admins can query all audit records. Only the bundled admin role grants command execution, log streaming and cancellation. Its heartbeat reports connectivity. Passive GPU health evaluation and typed active diagnostics are planned for the [V2 MVP](docs/requirements/v2.md).

| Role | Binary |
| --- | --- |
| Control plane | [sreplane](cmd/sreplane/main.go) |
| Host agent | [sred](cmd/sred/main.go) |
| Operator CLI | [srectl](cmd/srectl/main.go) |

## Documentation

- [V1 requirements](docs/requirements/v1.md) and [V1 design](docs/design/v1/README.md) describe the target REST API, Go SDK, CLI, backend and agent.
- [Product vision](PRODUCT.md) explains the operator workflow and scope.
- [V2 MVP requirements](docs/requirements/v2.md) define what must ship and how to verify it.
- [Architecture](ARCHITECTURE.md) links the health model, agent, control plane and diagnostics designs.
- [V2 diagnostic catalog](docs/design/diagnostics.md#built-in-catalog) lists approved inspections, log sources and invasive tests.
- [V2 access control](docs/design/access-control.md) describes planned permissions.
- [Roadmap](docs/roadmap.md) records ideas outside the MVP.

## Develop the current code

Use Linux, Go 1.27.5 or later, a C compiler and systemd development headers for journald support. Generated Go bindings are checked in.

```sh
make build
make test
bin/srectl --help
```

After editing the [agent protocol](proto/v1/service.proto), run `make proto` with the tool versions pinned in the [Makefile](Makefile). This regenerates the Go bindings in `internal/proto/v1`.

The server uses Kubernetes TokenReview, SubjectAccessReview and the [Machine CRD](charts/sreplane/crds/machines.generated.yaml). See the [server Helm chart](charts/sreplane/README.md) for installation, RBAC and CRD generation.

The Helm chart applies the [PostgreSQL audit migrations](charts/sreplane/files/migrations) automatically. When running the server directly with auditing enabled, apply them in numeric order first. Audit storage is enabled by default and can be disabled for local development with `-audit-dsn=""`. With auditing enabled, commands and log requests return HTTP 503 if PostgreSQL cannot store the dispatch metadata.

**Development only** — HTTP and gRPC are plaintext. The REST API requires a Kubernetes bearer token. The agent stream does not yet authenticate machine identity. Keep the deployment isolated and use loopback for local access.

## REST API

The HTTP listener defaults to `-http-listen=127.0.0.1:8080`. The [OpenAPI document](api/openapi/v1.yaml) covers all seven operations used by `srectl`. The gRPC listener (`-listen`) serves only the agent protocol. Clients that used the removed operator gRPC service must migrate to REST or the [Go SDK](pkg/client/v1).

- `GET /api/v1/machines` accepts `labelSelector`, `q`, `pageSize` and `pageToken`. Page size defaults to 50 and is capped at 1000. The case-insensitive `q` filter matches IDs and label values within a Kubernetes page. Follow `nextPageToken` even when `items` is empty.
- `GET /api/v1/machines/{id}` takes the full `id` from a list item. The server omits `lastSeen` until a heartbeat arrives.
- `GET /api/v1/audits` returns the newest records first. Exact filters for `actor`, `machineId` and `action` (`exec` or `logs`) apply before pagination. The default `pageSize` is 50 and the maximum is 500. Pass `nextPageToken` as `pageToken` with the same filters to continue.
- `GET /api/v1/audits/{id}` takes the record UUID from the list. Several records may share an `operationId`. Both audit endpoints return HTTP 503 when storage is disabled.
- `POST /api/v1/machines/{id}/exec` accepts a JSON command and argument vector. It streams stdout and stderr separately.
- `GET /api/v1/machines/{id}/logs` accepts one of `file` or `unit`. File sources must be regular files. Only journal units support `since`. Set `follow=true` to watch new entries.
- `POST /api/v1/operations/{id}/cancel` returns HTTP 202 when the agent session accepts the cancellation for delivery. Read the original stream for the outcome.

Exec and logs use [server-sent events](docs/design/v1/api.md#streaming). The first event identifies the operation. The Go SDK decodes binary chunks and returns a completion or an error. A dropped connection stops log collection. Commands continue until completion, cancellation, timeout or output overflow. The SDK never reconnects automatically.

See the [local REST example](dev/README.md#rest-api) for authentication and port forwarding. After changing Gin handlers or Swaggo annotations, run `make sdk` to regenerate the OpenAPI 3.1 document and [internal Go client](internal/openapi/v1/client.gen.go). Run `make verify-generated` to check both REST and Kubernetes artifacts for drift. The [public Go SDK](pkg/client/v1) wraps the generated client.

All CLI commands use REST. Replace `machines list` with `get machines` and `machines get ID` with `describe machine ID`. Replace `audit list --machine ID` with `get audits --machine-id ID`. Use `get audit UUID` or `describe audit UUID` to inspect one record.

Pass the machine ID as the first argument to `exec` and `logs`. Use `--unit` for journal logs and `--operation-id` to choose a cancellation ID. Run `srectl COMMAND --help` to see the available flags.

```sh
srectl exec "$MACHINE_ID" -- uptime
srectl logs "$MACHINE_ID" --unit kubelet --tail 100 -f
srectl cancel "$OPERATION_ID"
```

Exec and logs default to 60 seconds and 4 MiB of output. Use `--timeout 1h` for a long command or `--max-duration 1h` for a log stream. The server caps both at one hour and 4 MiB. A zero duration selects the default.

For files, `--tail N` starts at the last N lines. Without a positive tail count, a snapshot starts at the beginning and `--follow` starts at the current end. Follow mode restarts at the beginning after detected truncation or rotation.

For journal logs, `--unit kubelet` selects `kubelet.service`. Use `--since` with a duration or RFC 3339 timestamp to select entries at or after that time. With both `--tail N` and `--since`, only entries in the last N that meet the time filter are returned. Without either filter, `--follow` starts with new entries.

The CLI prints the operation ID to stderr, routes command output to the corresponding local streams and preserves command exit codes. Ctrl-C attempts cancellation even while waiting for the first event. If the server has yet to confirm dispatch of a caller-supplied ID after one second, the CLI warns and exits to avoid canceling an unrelated operation. On cancellation or agent session loss, the agent immediately sends `SIGKILL` to the command process group. Commands have no grace period to flush writes or clean up temporary files.

### Go SDK

```go
client, err := v1.NewClient(origin, v1.WithToken(token))
if err != nil {
    return err
}
page, err := client.ListMachines(ctx, v1.ListMachinesOptions{LabelSelector: "env=prod"})
if err != nil {
    return err
}
for _, machine := range page.Items {
    fmt.Println(machine.ID, machine.Status)
}
```

Import `github.com/jingxiang-z/sreplane/pkg/client/v1`. Supply an HTTP or HTTPS origin without `/api/v1`. Use `WithTokenProvider` for rotating credentials and `WithHTTPClient` for a custom transport. Pass `page.NextPageToken` as `PageToken` to read the next page.

## Local development environment

On Linux with Docker, Compose, Kind, Helm, kubectl and Go installed:

```sh
# Terminal 1
make dev-up
make dev-api

# Terminal 2
source .dev/env.sh
bin/srectl get machines
bin/srectl get machines -o yaml
```

This runs the server and PostgreSQL in one Kind cluster, plus three isolated
Docker agents. See the [development guide](dev/README.md) for commands, rebuilding,
and teardown, and the [server Helm chart](charts/sreplane/README.md) for deployment
configuration.

## Configuration

- `SRECTL_API_URL` (`--api-url`, default `http://127.0.0.1:8080`) selects the API origin for all commands. Remove `SRECTL_SERVER` and `--server` from older scripts.
- `srectl` reads `SRECTL_TOKEN`, `SRECTL_KUBECONFIG`, `SRECTL_TIMEOUT`, `SRECTL_CONNECT_TIMEOUT` and `SRECTL_OUTPUT`.
- `sreplane` uses the `sreplane.io/v1` Kubernetes API group. Its default PostgreSQL database is `sreplane`. Set `-audit-dsn` to select a database.
- `sred` sends a heartbeat every 30 seconds. The backend closes a session after 90 seconds without a heartbeat. Session loss cancels active work. The agent reconnects and retries [unconfirmed audit results](docs/design/v1/audit.md#delivery-guarantees) from `/var/lib/sred/audit.queue`. It never replays commands. The agent preserves damaged queue entries for inspection and continues uploading valid results. See [audit recovery limits](docs/design/v1/audit.md#recovery-limits) for disk failures and queue capacity.

## License

[Apache 2.0](LICENSE)
