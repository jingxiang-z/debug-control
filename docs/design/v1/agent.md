# V1 agent sessions and inventory

Run `sred` under a dedicated low-privilege account on each host, as a DaemonSet on Kubernetes or a systemd service on VMs and bare-metal machines. Grant only the file and journal access needed for the deployment.

## Registration

Each `sred` opens an outbound bidirectional gRPC stream to `sreplane`. Hosts need no inbound listener. The [AgentService contract](../../../proto/agent/v1/service.proto) defines the messages. Run `make proto` after schema changes.

Exchange a one-time bootstrap token for a time-limited client certificate. Use mutual TLS. The agent verifies the backend against its trusted CA. The backend checks the supplied machine ID against the authenticated certificate before registering a session. Use this ID as the Kubernetes Machine name and expose it as the machine’s [`id`](api.md#identifiers).

## Heartbeats and inventory

A new session supersedes the previous one for that machine. Only the owning session can update status, deliver responses or unregister itself. Mark the machine Pending on connection and Offline on disconnect or heartbeat timeout. A heartbeat reports connectivity, uptime, agent version and audit queue depth.

The agent sends periodic `Status` messages. Healthy describes connectivity only. A stale session cannot mark its replacement Offline.

Use the [typed client](../../../internal/controlplane/k8sclient/machine.go) to create missing [Machines](../../../api/v1/machine_types.go) and update their status subresource from agent sessions. Serve reads from Kubernetes, including when a host is offline. Omit `lastSeen` until the first heartbeat.

## Reconnection

Use one writer per stream for all outbound messages. Cancel the failed session, close its connection and wait for its loops to exit before reconnecting with backoff. Never replay commands or send stale chunks into a replacement session.

Session loss interrupts live [host operations](operations.md). Handle [audit retries](audit.md#delivery-guarantees) separately.
