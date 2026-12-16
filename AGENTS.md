# Development guide

SRE Plane is a Go control plane for AI infrastructure. Read `README.md` for
current behavior and setup. V2 is planned: consult `docs/requirements/v2.md` and
relevant files in `docs/design/` before implementing it.

## Layout

- `cmd/`: server (`sreplane`), host agent (`sred`), and Cobra CLI (`srectl`).
- `internal/controlplane/`: operator API, agent streams, dispatcher, Kubernetes
  client, and PostgreSQL audits; `internal/auth/`: Kubernetes authentication.
- `internal/agent/`: connection lifecycle, execution, logs, limits, and audit queue.
- `api/v1/`: Kubernetes types; `proto/`: protobuf contracts; `internal/proto/`: generated Go.
- `charts/sreplane/`: Helm chart, CRD, RBAC, and SQL migrations.
- `dev/` and `scripts/dev.sh`: local Kind server, PostgreSQL, and Docker agents.

## Build and check

Host builds require Linux, Go 1.27.5+, a C compiler, and systemd development
headers. Tool versions are pinned in `Makefile`.

- `make build`: build all three binaries into `bin/`.
- `make test`: run `go test -race -cover ./...`.
- `make vet`: run Go vet.
- `make chart-test`: check chart rendering; requires Helm, Python 3, and PyYAML.

Format changed Go files with `gofmt`. Use focused package tests while iterating,
then run checks appropriate to the change. Report any checks that could not run.

## Generated files and migrations

- After protobuf changes, run `make proto` and include generated bindings.
- After Kubernetes type changes, run `make generate manifests` and
  `make verify-generated`; include types, DeepCopy helpers, and CRD together.
- Do not hand-edit generated files. The default `make` regenerates protobufs.
- Add numbered SQL migrations in `charts/sreplane/files/migrations/`; do not edit
  applied migrations. The chart applies migrations; direct server startup does not.

## Local development

Run `make dev-up`, then `source .dev/env.sh`. See `dev/README.md` for details.
`make dev-down` retains data; `make dev-reset` deletes the cluster and agent volumes.
Keep the local API bound to loopback: current gRPC is plaintext and agent identity
is unauthenticated. Demo agents do not inspect host GPUs; heartbeat Healthy means
connectivity.

Keep credentials, `.dev/`, binaries, and temporary output out of commits. Update
relevant docs when behavior changes and distinguish implemented features from plans.

## Commits

Use Conventional Commits: `type(scope): description`, with an optional scope and
short imperative description. Common types: `feat`, `fix`, `docs`, `refactor`,
`test`, `build`, `ci`, `perf`, `style`, `chore`, `revert`. Mark breaking changes
with `!` and explain them in a `BREAKING CHANGE:` footer.

Examples: `fix(audit): retain records after upload failure`,
`docs: clarify development setup`.
