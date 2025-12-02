# Kubernetes Manifests

This directory contains example Kubernetes manifests for deploying Debug Control components.

## Files Overview

- `example-machine.yaml` - Example Machine CRD instance representing a registered agent
- `example-policy.yaml` - Example Policy CRD defining allow-lists and resource limits
- `user-rbac.yaml` - ServiceAccounts and ClusterRoleBindings for three user roles (developer, poweruser, admin)

## Quick Start

### 1. Apply CRDs

First, install the Custom Resource Definitions:

```bash
kubectl apply -f k8s/crds/machine.yaml
kubectl apply -f k8s/crds/policy.yaml
```

### 2. Create User ServiceAccounts and RBAC

Create three ServiceAccounts with different permission levels:

```bash
kubectl apply -f k8s/manifests/user-rbac.yaml
```

This creates:
- `debug-control-developer` - Read-only access to machines and policies
- `debug-control-poweruser` - Can create/update machines and policies, but cannot delete
- `debug-control-admin` - Full access including delete operations

### 3. Apply Example Policy and Machine

```bash
kubectl apply -f k8s/manifests/example-policy.yaml
kubectl apply -f k8s/manifests/example-machine.yaml
```

## User Roles

Three user roles are defined with different permission levels:

| Role | Machines/Policies | Status Subresource | Delete |
|------|-------------------|-------------------|--------|
| **Developer** | get, list, watch | get, list, watch | No |
| **PowerUser** | get, list, watch, create, update, patch | get, list, watch | No |
| **Admin** | * (all verbs) | * (all verbs) | Yes |

**Note**: These Kubernetes RBAC permissions control access to Machine and Policy CRDs only. The actual authorization for exec/logs operations is enforced by Policy CRDs at the control plane level.

## Using ServiceAccounts

### Generate Tokens

Create tokens for each role:

```bash
# Developer (read-only)
kubectl create token debug-control-developer --duration=24h

# PowerUser (read-write, no delete)
kubectl create token debug-control-poweruser --duration=24h

# Admin (full access)
kubectl create token debug-control-admin --duration=24h
```

### Use with debugctl CLI

```bash
# Set token as environment variable
export DEBUGCTL_TOKEN=$(kubectl create token debug-control-developer --duration=24h)

# Use with CLI
debugctl machines list

# Or pass directly with --token flag
debugctl --token=$(kubectl create token debug-control-developer) machines list
```

## Verification

### Check ServiceAccounts and RBAC

```bash
# Check ServiceAccounts
kubectl get sa debug-control-developer debug-control-poweruser debug-control-admin

# Check ClusterRoles
kubectl get clusterrole | grep debug-control

# Check ClusterRoleBindings
kubectl get clusterrolebinding | grep debug-control
```

### View Policies and Machines

```bash
# View policies
kubectl get policies
kubectl describe policy default-policy

# View machines (created automatically when agents connect)
kubectl get machines
kubectl describe machine example-machine
```

## Testing Permissions

Test that each role has the correct permissions:

```bash
# Test Developer (read-only)
TOKEN=$(kubectl create token debug-control-developer --duration=5m)
kubectl --token=$TOKEN get machines         # Should work
kubectl --token=$TOKEN get policies         # Should work
kubectl --token=$TOKEN delete machine example-machine  # Should fail (forbidden)

# Test PowerUser (read-write, no delete)
TOKEN=$(kubectl create token debug-control-poweruser --duration=5m)
kubectl --token=$TOKEN get machines         # Should work
kubectl --token=$TOKEN patch machine example-machine --type merge -p '{"spec":{}}' # Should work
kubectl --token=$TOKEN delete machine example-machine  # Should fail (forbidden)

# Test Admin (full access)
TOKEN=$(kubectl create token debug-control-admin --duration=5m)
kubectl --token=$TOKEN get machines         # Should work
kubectl --token=$TOKEN delete machine example-machine  # Should work
```

## Architecture

The system uses cluster-scoped CRDs for single-tenant deployments:

```
Cluster-wide Resources:
  - Machines (visible to all users with permissions)
  - Policies (cluster-wide)

ServiceAccounts (in default namespace):
  debug-control-developer
    └─ ClusterRoleBinding
        └─ ClusterRole (read-only)
  
  debug-control-poweruser
    └─ ClusterRoleBinding
        └─ ClusterRole (read-write, no delete)
  
  debug-control-admin
    └─ ClusterRoleBinding
        └─ ClusterRole (full access)
```

## Troubleshooting

### "forbidden" errors when using tokens

Check that:
1. CRDs are installed (`kubectl get crds | grep debugcontrol.io`)
2. RBAC manifest is applied (`kubectl get sa debug-control-developer`)
3. Token is valid and not expired
4. Using correct ServiceAccount for desired permission level

```bash
# Verify token permissions
kubectl create token debug-control-developer --duration=1h | \
  kubectl --token=- auth can-i get machines
```

### Token expires too quickly

Increase token duration (max depends on your cluster configuration):

```bash
kubectl create token debug-control-developer --duration=8760h  # 1 year
```

### Need to revoke access

Delete the ClusterRoleBinding for that user:

```bash
kubectl delete clusterrolebinding debug-control-developer-binding
```

## Next Steps

1. **Deploy Control Plane**: Set up the backend gRPC server
2. **Deploy Agents**: Install agents on target machines
3. **Configure Policies**: Customize policies for your organization's needs
4. **Set up Audit Storage**: Deploy PostgreSQL for audit logs
5. **Multi-Tenant Setup**: Convert to namespace-scoped CRDs if needed
