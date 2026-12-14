# SRE Plane on Kubernetes

## Install

Run from the repository root in an isolated development cluster.

```sh
kubectl apply -f k8s/crds/
kubectl wait --for=condition=Established --timeout=60s crd/machines.sreplane.io
kubectl apply -f k8s/rbac/
```

The [Machine CRD](crds/machines.generated.yaml) is cluster-scoped. The server creates Machine records as agents report in and updates their status. Install the server and agents separately.

[Server RBAC](rbac/server.yaml) creates the `sreplane-system` namespace and binds the `sreplane` service account there. Run the server with that identity or give its kubeconfig identity equivalent permissions.

## Access

Cluster administrators assign [sre-viewer](rbac/viewer.yaml), [sre-operator](rbac/operator.yaml) or [sre-admin](rbac/admin.yaml) to users or groups with ClusterRoleBindings. Installation grants no user access. The server authenticates tokens with TokenReview and checks virtual resources in `access.sreplane.io` with SubjectAccessReview. These permissions grant no direct access to Machine objects.

The [V1 access matrix](../docs/requirements/v1.md#v1-access-control) covers the six operator RPCs. Viewers read inventory. Operators and admins can query all audit records. Only admins can cancel requests.

Of the shipped roles, only `sre-admin` grants command execution and access to arbitrary files or journal units. Binding it authorizes these operations across the fleet within the agent account's OS privileges. Keep the current plaintext deployment isolated.

Audit records may expose command arguments, log source names and user identities. Grant the operator role only to users who may read this information across the fleet.

## Generate and verify

Edit the [Go API types](../api/v1/machine_types.go) and run the following commands.

```sh
make generate manifests
make verify-generated
```

Commit the Go definitions, generated DeepCopy methods and `crds/<plural>.generated.yaml` together. The pinned controller-gen generates the CRDs. RBAC manifests are maintained separately.
