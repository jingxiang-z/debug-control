# Control plane design

The [MVP](../requirements/v2.md) extends the existing [agent stream](../../proto/agent/v1/service.proto) and [operator API](../../proto/api/v1/service.proto). Add typed report and refresh messages. Keep existing RPCs wire-compatible and apply the V2 permissions to legacy endpoints. Route bounded inspections and approved log streams directly through the dispatcher. End log collection on disconnect. A disconnected DiagnosticRun watcher only stops receiving updates.

## Ingestion

Authenticate the agent connection and verify the report's machine identity before accepting data. The current metadata-only identity needs transport authentication before rollout. Extend the [Machine schema](../../k8s/crds/machine.yaml) with the [health model](health-model.md). Older agents provide connectivity only.

Merge heartbeat and evaluation updates independently. Reject duplicates and older observations. Use observation time for freshness so replaying a buffered result cannot prolong its life. Persist a compact summary without raw sensor data or a run history.

## Freshness and reads

Reconcile expiry on a timer, including after server restart. Recompute freshness on reads so a delayed status update cannot serve a stale Healthy result. Apply label and health filters before pagination. Reads use stored state even when the agent is offline.

## Access and execution

Follow the [three-role access model](access-control.md). Replace V1 Policy evaluation with Kubernetes authorization for the operator API. Reuse PostgreSQL for audit records.

The server creates a DiagnosticRun for each accepted invasive request. A controller reconciles it using the resource UID as the execution identity. The agent persists deduplication state. Reconcile uncertain runs with the agent before allowing additional invasive work. Never automatically repeat an invasive test. Run state survives CLI disconnection.
