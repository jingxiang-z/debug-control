# Kubernetes Manifests

This directory contains example Kubernetes manifests for deploying Debug Control components.

## Custom Resources

- `example-machine.yaml` - Example Machine CRD instance representing a registered agent
- `example-policy.yaml` - Example Policy CRD defining allow-lists and resource limits

## Applying CRDs

First, apply the CRD definitions:

```bash
kubectl apply -f k8s/crds/machine.yaml
kubectl apply -f k8s/crds/policy.yaml
```

Then create Policy and Machine instances:

```bash
kubectl apply -f k8s/manifests/example-policy.yaml
kubectl apply -f k8s/manifests/example-machine.yaml
```

## Deployment Manifests

Additional deployment manifests (DaemonSet for agents, Deployment for control plane) will be added as the project progresses.
