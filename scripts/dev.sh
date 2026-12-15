#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
STATE="$ROOT/.dev"
CLUSTER=sreplane-dev
NAMESPACE=sreplane-system
COMPOSE=(docker compose --project-name sreplane-dev --file "$ROOT/dev/compose.yaml")
export KUBECONFIG="$STATE/kubeconfig"
export DOCKER_CONFIG="${DOCKER_CONFIG:-$STATE/docker}"
umask 077

require() {
  local command
  for command in "$@"; do
    command -v "$command" >/dev/null || { echo "Missing prerequisite: $command" >&2; exit 1; }
  done
}

has_cluster() {
  local name
  while IFS= read -r name; do
    if [[ "$name" == "$CLUSTER" ]]; then return 0; fi
  done < <(kind get clusters)
  return 1
}

write_env() {
  local token
  token=$(kubectl -n "$NAMESPACE" create token sreplane-admin --duration=24h)
  {
    printf 'export SRECTL_API_URL=%q\n' 'http://127.0.0.1:8080'
    printf 'export SRECTL_SERVER=%q\n' '127.0.0.1:18443'
    printf 'export SRECTL_TOKEN=%q\n' "$token"
    printf 'export KUBECONFIG=%q\n' "$KUBECONFIG"
    printf 'export DOCKER_CONFIG=%q\n' "$DOCKER_CONFIG"
  } > "$STATE/env.sh"
  echo "CLI configuration written. Run: source .dev/env.sh"
}

up() {
  require docker kind kubectl helm go od tr
  [[ $(uname -s) == Linux ]] || { echo 'This Compose setup requires Linux host networking.' >&2; exit 1; }
  docker info >/dev/null
  docker compose version >/dev/null
  mkdir -p "$STATE" "$DOCKER_CONFIG"
  if has_cluster; then
    kind export kubeconfig --name "$CLUSTER" --kubeconfig "$KUBECONFIG"
  else
    kind create cluster --name "$CLUSTER" --config "$ROOT/dev/kind.yaml" \
      --kubeconfig "$KUBECONFIG" --wait 120s
  fi

  make -C "$ROOT" dev-images
  kind load docker-image sreplane:dev --name "$CLUSTER"
  kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -
  if ! kubectl -n "$NAMESPACE" get secret sreplane-audit >/dev/null 2>&1; then
    local password secret_file
    password=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
    secret_file=$(mktemp "$STATE/secret.XXXXXX")
    trap 'rm -f -- "$secret_file"' EXIT
    printf 'password=%s\ndsn=postgres://sreplane:%s@sreplane-postgres.%s.svc:5432/sreplane?sslmode=disable\n' \
      "$password" "$password" "$NAMESPACE" > "$secret_file"
    kubectl -n "$NAMESPACE" create secret generic sreplane-audit --from-env-file="$secret_file"
    rm -f "$secret_file"
    trap - EXIT
  fi

  # Helm installs CRDs once; apply explicitly here so development schema changes land too.
  kubectl apply -f "$ROOT/charts/sreplane/crds/"
  kubectl wait --for=condition=Established --timeout=60s crd/machines.sreplane.io
  helm upgrade --install sreplane "$ROOT/charts/sreplane" --namespace "$NAMESPACE" \
    --values "$ROOT/dev/server-values.yaml" --wait --timeout 5m
  # The local image tag is reused on rebuilds.
  kubectl -n "$NAMESPACE" rollout restart deployment/sreplane
  kubectl -n "$NAMESPACE" rollout status deployment/sreplane --timeout=180s
  (cd "$ROOT" && go build -o bin/srectl ./cmd/srectl)
  "${COMPOSE[@]}" up -d --force-recreate
  local id n attempt
  for n in 1 2 3; do
    printf -v id '%032x' "$n"
    # Agents create the Machine objects asynchronously; wait for creation first.
    for ((attempt=0; attempt<60; attempt++)); do
      if kubectl get "machines.sreplane.io/$id" >/dev/null 2>&1; then break; fi
      sleep 2
    done
    kubectl wait --for=jsonpath='{.status.phase}'=Healthy --timeout=120s "machines.sreplane.io/$id"
  done
  write_env
  echo 'Ready. Run make dev-api in a separate terminal, then source .dev/env.sh and run bin/srectl get machines.'
}

down() {
  require docker kind kubectl
  "${COMPOSE[@]}" down
  if has_cluster; then
    kind export kubeconfig --name "$CLUSTER" --kubeconfig "$KUBECONFIG"
    local resource found
    for resource in deployment/sreplane statefulset/sreplane-postgres; do
      found=$(kubectl -n "$NAMESPACE" get "$resource" --ignore-not-found -o name)
      if [[ -n "$found" ]]; then
        kubectl -n "$NAMESPACE" scale "$resource" --replicas=0
      fi
    done
  fi
  echo 'Workloads stopped; Kind and persistent data retained. Run make dev-up to resume.'
}

case "${1:-}" in
  up) up ;;
  down) down ;;
  env)
    require kubectl
    write_env
    ;;
  reset)
    require docker kind
    "${COMPOSE[@]}" down --volumes
    kind delete cluster --name "$CLUSTER"
    rm -f "$STATE/env.sh" "$STATE/kubeconfig"
    echo 'Development cluster and agent volumes deleted.'
    ;;
  *) echo "Usage: $0 {up|down|env|reset}" >&2; exit 2 ;;
esac
