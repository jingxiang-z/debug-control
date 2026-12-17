# SRE Plane server chart

Deploys the control plane, Machine CRD, Kubernetes RBAC, audit migrations, and
optional PostgreSQL. Use this same chart for production deployments and local
Kind development, with environment-specific values.

The application is still pre-release: HTTP and gRPC are plaintext and agent streams do not
authenticate machine identity. Those application capabilities must be addressed
before production rollout. The chart does not add transport authentication.
Agent connections and request dispatch are held in process memory, so the chart
runs one server with a Recreate strategy. Server updates interrupt connections;
agents reconnect afterward. Horizontal scaling and high availability require
application changes.

## Install

Build and publish the `sreplane` Dockerfile target. Create a Secret in the release
namespace with a `dsn` key containing your PostgreSQL connection URI, then install
with an explicit image and database configuration:

```sh
kubectl create namespace sreplane-system
kubectl -n sreplane-system create secret generic sreplane-audit \
  --from-file=dsn=/secure/path/audit-dsn

helm upgrade --install sreplane ./charts/sreplane \
  --namespace sreplane-system \
  --set image.repository=your-registry/sreplane \
  --set image.tag=your-release-tag \
  --set audit.existingSecret=sreplane-audit \
  --wait
```

The chart requires an explicit image repository, tag, and audit Secret. Auditing
is enabled by default. Credentials are read from the existing Secret; Helm does
not generate or retain their values in the release configuration. The server uses
its Kubernetes service account for TokenReview, SubjectAccessReview, and Machine
inventory access.

The REST API uses a separate `<server-name>-http` ClusterIP Service. Set `httpService.port` to change its service port (default 8080). The container listens on HTTP port 8080. Disable proxy buffering for exec and log streams and allow idle intervals longer than the one-hour operation limit plus 15 seconds for result delivery. Keep bearer tokens on trusted networks and terminate TLS before exposing this Service to clients. The [development guide](../../dev/README.md#rest-api) shows loopback port forwarding.

The agent-only gRPC Service defaults to ClusterIP. Configure `service.type` for the deployment's
networking; `service.nodePort` optionally selects a fixed NodePort. Resource
requests and memory limits have initial defaults and should be sized for the
fleet. Image pull Secrets, node placement, and PostgreSQL storage class and size
are configurable in [values.yaml](values.yaml). The server runs without root,
drops capabilities, and uses a read-only root filesystem. Its TCP readiness probe
checks the listening socket; it does not perform an authenticated API request.

## PostgreSQL and migrations

Use an external PostgreSQL database with the Secret above, or set
`postgresql.enabled=true` to deploy a single PostgreSQL instance with a PVC.
For bundled PostgreSQL, the Secret must also contain a `password` key, and its DSN
must reference `<server-name>-postgres.<namespace>.svc:5432` with the configured
username and database. The default username and database are `sreplane`.

The bundled database runs without root and defaults to a 10Gi persistent volume.
It is a single instance; backups, recovery, and database high availability are
managed separately. PVCs remain after chart uninstall. Changing the Secret does
not rotate a password already stored in PostgreSQL. Supply an external database
if its lifecycle is managed independently of the application.

Migrations run in an init container before the server starts. PostgreSQL advisory
locking serializes runs, and `sreplane_schema_migrations` records applied filenames.
All pending migrations run in one transaction. SQL lives only in
[files/migrations](files/migrations), packaged directly into this chart. Treat
applied migrations as immutable. The migration connection needs DDL privileges;
set `audit.migrations.enabled=false` if migrations are applied separately with a
different database identity. For an existing schema without this ledger, record
its already applied migration filenames before enabling automatic migrations.

## Admin access

The chart creates viewer, operator, and admin ClusterRoles. Their names are
`<namespace>-<server-name>-viewer`, `-operator`, and `-admin`. Installation grants
no operator access until identities are explicitly configured. Bind existing
users, groups, or service accounts through values, for example:

```yaml
admin:
  subjects:
    - kind: Group
      name: sre-admins
      apiGroup: rbac.authorization.k8s.io
```

ServiceAccount subjects must include a namespace. Alternatively, set
`admin.createServiceAccount=true` to create `<server-name>-admin` and bind it to
the admin role. Obtain a short-lived token with:

```sh
kubectl -n sreplane-system create token sreplane-admin --duration=1h
```

Tokens are not created by the chart. Bind the viewer and operator roles through
ClusterRoleBindings when those access levels are needed. The chart renders rules
from [role definitions](files/rbac), also exercised by Go authorization tests;
their baseline names are replaced with namespace- and release-scoped names.

The [V1 access matrix](../../docs/requirements/v1.md#v1-access-control) covers operator access. Viewers read inventory. Operators and admins can list all audit records and retrieve one by UUID. Custom roles need `list` on `audits` for queries and `get` on `audits` for individual records in the `access.sreplane.io` group. Only admins have execution, logs, and cancellation access within the agent account's OS privileges. These roles grant no direct access to Machine objects.

## Development and CRD generation

[dev/server-values.yaml](../../dev/server-values.yaml) selects the local image,
NodePort, a 1Gi PostgreSQL volume, and an admin service account. It overrides this
same chart. See the [development guide](../../dev/README.md) for `make dev-up`.

Helm installs the bundled CRD on first install, but does not upgrade or delete it.
Apply `charts/sreplane/crds/` explicitly when upgrading the schema. Machine records
are cluster-scoped: use one control plane per Kubernetes cluster even though
release RBAC names are distinct.

Generate the CRD directly into this chart from the
[Go API types](../../api/v1/machine_types.go):

```sh
make generate manifests
make verify-generated
```

Commit the Go types, generated DeepCopy helpers, and generated CRD together.
