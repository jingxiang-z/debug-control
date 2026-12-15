# V1 design

This is the target design for the [V1 requirements](../../requirements/v1.md). See the [project README](../../../README.md) for what runs today.

```text
srectl → Go SDK ─────── HTTPS (JSON and SSE) ──► sreplane ──► Kubernetes
                                                   │         reviews and Machines
sred ────────── outbound bidirectional gRPC ───────►│
                                                   └──────► PostgreSQL audits
```

One `sreplane` process serves two listeners. Expose only the customer listener through HTTPS ingress. Keep one replica while the process owns the agent connections and active requests in memory.

## Reading the design

| Question | Start here |
| --- | --- |
| What can customers call? | [API](api.md) covers REST resources, limits, errors, SSE and OpenAPI publication. |
| How do clients use the API? | [SDK and CLI](sdk-cli.md) covers client generation, the Go SDK and Cobra commands. |
| Who can perform each operation? | [Access control](access-control.md) maps authenticated identities to Kubernetes permissions. |
| How does a host appear in inventory? | [Agent](agent.md) covers registration, gRPC sessions, heartbeats and reconnects. |
| How does a command or log stream run? | [Operations](operations.md) follows dispatch, execution, cancellation and cleanup. |
| What gets recorded? | [Audit](audit.md) covers attribution, storage, retries and retention. |

## Where requests go

Inventory reads use stored Machine objects. Audit queries read PostgreSQL. Both remain available when a host disconnects, provided their stores and Kubernetes reviews are available. Commands and log streams require a live agent session. Cancellation targets the session that accepted the original request.
