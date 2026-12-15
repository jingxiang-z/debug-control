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

After editing [protobuf definitions](proto), use `make proto` with the tool versions in the [Makefile](Makefile).

The server uses Kubernetes TokenReview, SubjectAccessReview and the [Machine CRD](charts/sreplane/crds/machines.generated.yaml). See the [server Helm chart](charts/sreplane/README.md) for installation, RBAC and CRD generation.

The Helm chart applies the [PostgreSQL audit migrations](charts/sreplane/files/migrations) automatically. When running the server directly with auditing enabled, apply them in numeric order first. Audit storage is enabled by default and can be disabled for local development with `-audit-dsn=""`.

**Development only** — The current server and agent use plaintext gRPC. TokenReview applies to the operator API. The agent stream does not yet authenticate machine identity. Keep the deployment isolated.

## Local development environment

On Linux with Docker, Compose, Kind, Helm, kubectl and Go installed:

```sh
make dev-up
source .dev/env.sh
bin/srectl machines list
```

This runs the server and PostgreSQL in one Kind cluster, plus three isolated
Docker agents. See the [development guide](dev/README.md) for commands, rebuilding,
and teardown, and the [server Helm chart](charts/sreplane/README.md) for deployment
configuration.

## Configuration

- `srectl` reads `SRECTL_SERVER`, `SRECTL_TOKEN`, `SRECTL_KUBECONFIG`, `SRECTL_TIMEOUT`, `SRECTL_CONNECT_TIMEOUT` and `SRECTL_OUTPUT`.
- `sreplane` uses the `sreplane.io/v1` Kubernetes API group. Its default PostgreSQL database is `sreplane`. Set `-audit-dsn` to select a database.
- `sred` stores its local audit queue at `/var/lib/sred/audit.queue`.

## License

[Apache 2.0](LICENSE)
