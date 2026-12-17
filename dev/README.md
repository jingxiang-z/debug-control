# Local development: Kind server and Docker agents

Requires Linux, Docker Engine with the Compose v2 plugin, Kind, Helm 3+, kubectl,
and Go 1.27.5+. Docker must be usable by your current user. Image builds and the
cluster's initial image pulls need internet access. No host PostgreSQL, systemd
headers, or root-owned agent directory is needed; the CLI builds on your host and
the server and agent build in Docker.

Run from the repository root:

```sh
# Terminal 1
make dev-up
make dev-api

# Terminal 2
source .dev/env.sh
bin/srectl get machines
bin/srectl get machines -o yaml
```

`dev-up` creates a single-node `sreplane-dev` Kind cluster, builds both images,
loads the server image into Kind, installs the server chart using
`dev/server-values.yaml` (including PostgreSQL and an admin service account), runs
audit migrations, and starts three agents with Compose. It waits for all three
Machine records to become Healthy. Re-run it after code changes to rebuild and
restart the server and agents. PostgreSQL and agent audit queues retain their data.
The `.dev` directory contains a dedicated kubeconfig and a private CLI environment
file, both excluded from Git and Docker build context. It uses a dedicated Docker
config under `.dev/docker` unless `DOCKER_CONFIG` is explicitly set, keeping local
image builds independent of Docker Desktop credential helpers. The script does
not modify your default kubeconfig or Docker configuration. The Kind cluster name and host port are reserved for this
setup; start with a fresh cluster if you previously created one with the same name
and different port mappings.

The agent gRPC listener is exposed at `127.0.0.1:18443` through a Kind port mapping and NodePort
30443. Agent containers use Linux host networking to reach that address. There is
no background port-forward process. PostgreSQL is only exposed inside the cluster.
Keep the loopback-only binding: the current protocol is plaintext, and agents do
not authenticate their machine identities.

Explore:

```sh
source .dev/env.sh
bin/srectl get machine 00000000000000000000000000000001
bin/srectl describe machine 00000000000000000000000000000001
bin/srectl exec 00000000000000000000000000000001 -- hostname
bin/srectl logs 00000000000000000000000000000002 \
  --file /var/log/sred-demo/agent.log --tail 20
bin/srectl get audits --machine-id 00000000000000000000000000000001

# Disconnect one machine, then reconnect it.
docker compose -p sreplane-dev -f dev/compose.yaml stop agent-3
docker compose -p sreplane-dev -f dev/compose.yaml start agent-3

# Agent and server logs.
docker compose -p sreplane-dev -f dev/compose.yaml logs -f agent-1
kubectl --kubeconfig .dev/kubeconfig -n sreplane-system logs -f deployment/sreplane
```

The three IDs end in `01`, `02`, and `03`. Each agent has a separate hostname and
persistent audit volume. Sample logs are mounted read-only at
`/var/log/sred-demo/agent.log`; edit `dev/fixtures/agent.log` to try log following.
Commands execute as an unprivileged user inside the agent container. These agents
do not inspect your host's GPUs, journal, or filesystem. Inventory Healthy reports
connectivity, not GPU health.

The generated token requests a 24-hour lifetime (the Kubernetes API may shorten
it). Refresh it with:

```sh
make dev-env
source .dev/env.sh
```

Stop the agents and scale the server and database to zero, retaining the cluster
and persistent data:

```sh
make dev-down
```

Run `make dev-up` to resume. To permanently delete the development cluster,
database, and agent audit volumes:

```sh
make dev-reset
```

For remote/VM agents, use the `sred` Docker target with a unique 32-character
lowercase hexadecimal machine ID, a dedicated `/var/lib/sred` volume, and an
address reachable from that host. The development loopback endpoint is only
reachable from this machine.

## Streaming and cancellation

Run a live log stream with a chosen operation ID. Use Ctrl-C to request cancellation or run the second command from another terminal with the same environment.

```sh
bin/srectl logs 00000000000000000000000000000001 --file /var/log/sred-demo/agent.log --tail 1 -f --operation-id demo-follow
bin/srectl cancel demo-follow
```

The CLI and API default to 60 seconds for commands and log streams. Change those limits with `--timeout` and `--max-duration` respectively. The server caps operations at one hour and 4 MiB. Use `bin/srectl exec --help` or `bin/srectl logs --help` for all options.

## REST API

The HTTP service stays inside the cluster. Keep `make dev-api` running for all CLI commands. It forwards the service to `127.0.0.1:8080` using the development kubeconfig. Restart the forward after a server rollout.

```sh
make dev-api
```

In a second terminal, use the local operator token to list machines and retrieve one by ID. Stop the port forward with Ctrl-C when finished.

```sh
source .dev/env.sh
url=http://127.0.0.1:8080/api/v1/machines
curl --fail-with-body -H "Authorization: Bearer $SRECTL_TOKEN" "$url?pageSize=10"
curl --fail-with-body -H "Authorization: Bearer $SRECTL_TOKEN" "$url/00000000000000000000000000000001"
```

To inspect a recorded operation, set `AUDIT_ID` to a record UUID from the ID column of `get audits`. You can also use `-o json` or `-o yaml` for structured output.

```sh
bin/srectl get audits --action exec --page-size 10
bin/srectl get audit "$AUDIT_ID" -o json
bin/srectl describe audit "$AUDIT_ID"
```
