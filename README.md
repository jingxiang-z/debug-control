# SRE Plane

SRE Plane is a Kubernetes-native reliability control plane for AI infrastructure. It helps operators investigate GPU machines across Kubernetes clusters, virtual machines and bare-metal servers.

**Pre-release** — V2 is planned as the first public release. The current implementation supports machine inventory, remote command execution, log streaming, cancellation and audit queries. Its heartbeat reports connectivity. Passive GPU health evaluation and typed active diagnostics are planned for the [V2 MVP](docs/requirements/v2.md).

| Role | Binary |
| --- | --- |
| Control plane | [sreplane](cmd/sreplane/main.go) |
| Host agent | [sred](cmd/sred/main.go) |
| Operator CLI | [srectl](cmd/srectl/main.go) |

## Documentation

- [Product vision](PRODUCT.md) explains the operator workflow and scope.
- [V2 MVP requirements](docs/requirements/v2.md) define what must ship and how to verify it.
- [Architecture](ARCHITECTURE.md) links the health model, agent, control plane and diagnostics designs.
- [V2 diagnostic catalog](docs/design/diagnostics.md#built-in-catalog) lists approved inspections, log sources and invasive tests.
- [V2 access control](docs/design/access-control.md) defines Viewer, Operator and Admin permissions.
- [Roadmap](docs/roadmap.md) records ideas outside the MVP.

## Develop the current code

Use Linux, Go 1.24.11 or later, a C compiler and systemd development headers for journald support. Generated Go bindings are checked in.

```sh
make build
make test
bin/srectl --help
```

After editing [protobuf definitions](proto), use `make proto` with the tool versions in the [Makefile](Makefile).

The server uses the Kubernetes [Machine and Policy CRDs](k8s/crds) and Kubernetes TokenReview. See the [example manifests](k8s/manifests) and [PostgreSQL audit migration](db/migrations/0001_init.sql). Audit storage is enabled by default and can be disabled for local development with `-audit-dsn=""`.

**Development only** — The current server and agent use plaintext gRPC. TokenReview applies to the operator API. The agent stream does not yet authenticate machine identity. Keep the deployment isolated.

## Configuration

- `srectl` reads `SRECTL_SERVER`, `SRECTL_TOKEN`, `SRECTL_KUBECONFIG`, `SRECTL_TIMEOUT`, `SRECTL_CONNECT_TIMEOUT` and `SRECTL_OUTPUT`.
- `sreplane` uses the `sreplane.io/v1` Kubernetes API group. Its default PostgreSQL database is `sreplane`. Set `-audit-dsn` to select a database.
- `sred` stores its local audit queue at `/var/lib/sred/audit.queue`.

## Current CLI examples

With a configured server, credentials and connected machine, substitute the registered machine ID for `node-001`.

```sh
srectl machines list --selector=env=prod
srectl machines get node-001
srectl exec --machine=node-001 -- ps aux
srectl logs /var/log/app.log --machine=node-001 --tail=100
srectl logs --journal-unit=nginx.service --machine=node-001 --follow
srectl audit list --machine=node-001
```

## License

[Apache 2.0](LICENSE)
