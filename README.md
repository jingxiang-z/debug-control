# SRE Plane

SRE Plane helps operators find NVIDIA GPU machines that need attention, inspect the findings and check again after a repair.

**Project status** — The current Go implementation is Debug Control v1. It supports machine inventory, remote command execution, log streaming, cancellation and audit queries. Its heartbeat reports connectivity. Passive GPU health evaluation, typed active diagnostics and the new binary names are planned for the [V2 MVP](docs/requirements/v2.md).

| Role | Current binary | Proposed V2 name |
| --- | --- | --- |
| Control plane | [debugcontrol](cmd/debugcontrol/main.go) | `sre-server` |
| Host agent | [debugd](cmd/debugd/main.go) | `sre-agent` |
| Operator CLI | [debugctl](cmd/debugctl/main.go) | `srectl` |

## Documentation

- [Product vision](PRODUCT.md) explains the operator workflow and scope.
- [V2 MVP requirements](docs/requirements/v2.md) define what must ship and how to verify it.
- [Architecture](ARCHITECTURE.md) links the health model, agent, control plane and diagnostics designs.
- [V2 diagnostic catalog](docs/design/diagnostics.md#built-in-catalog) lists approved inspections, log sources and invasive tests.
- [V2 access control](docs/design/access-control.md) defines Viewer, Operator and Admin permissions.
- [Roadmap](docs/roadmap.md) records ideas outside the MVP.
- [V1 requirements](docs/requirements/v1.md) and [V1 design](docs/design/v1.md) preserve the original Debug Control plans. Some features described there remain unimplemented.

## Develop the current code

Use Linux, Go 1.24.11 or later, a C compiler and systemd development headers for journald support. Generated Go bindings are checked in.

```sh
make build
make test
bin/debugctl --help
```

After editing [protobuf definitions](proto), use `make proto` with the tool versions in the [Makefile](Makefile).

The server uses the Kubernetes [Machine and Policy CRDs](k8s/crds) and Kubernetes TokenReview. See the [example manifests](k8s/manifests) and [PostgreSQL audit migration](db/migrations/0001_init.sql). Audit storage is enabled by default and can be disabled for local development with `-audit-dsn=""`.

**Development only** — The current server and agent use plaintext gRPC. TokenReview applies to the operator API. The agent stream does not yet authenticate machine identity. Keep the deployment isolated.

## Current CLI examples

With a configured server, credentials and connected machine, substitute the registered machine ID for `node-001`.

```sh
debugctl machines list --selector=env=prod
debugctl machines get node-001
debugctl exec --machine=node-001 -- ps aux
debugctl logs /var/log/app.log --machine=node-001 --tail=100
debugctl logs --journal-unit=nginx.service --machine=node-001 --follow
debugctl audit list --machine=node-001
```

## License

[Apache 2.0](LICENSE)
