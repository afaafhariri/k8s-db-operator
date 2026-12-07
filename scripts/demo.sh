#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${CLUSTER_NAME:-db-operator-demo}"
KIND_CONFIG="${KIND_CONFIG:-deploy/kind-config.yaml}"
IMG="${IMG:-db-operator:dev}"

echo "==> [1/6] Ensuring kind cluster '${CLUSTER_NAME}' (${KIND_CONFIG})"
if ! kind get clusters | grep -qx "${CLUSTER_NAME}"; then
  kind create cluster --name "${CLUSTER_NAME}" --config "${KIND_CONFIG}"
fi
kubectl cluster-info --context "kind-${CLUSTER_NAME}" >/dev/null

echo "==> [2/6] Building and loading operator image '${IMG}'"
docker build -t "${IMG}" .
kind load docker-image "${IMG}" --name "${CLUSTER_NAME}"

echo "==> [3/6] Installing CRDs and deploying 2 operator replicas (leader-elect=true)"
make install
make deploy IMG="${IMG}"
kubectl -n db-operator-system rollout status deployment/db-operator-controller-manager --timeout=120s

echo "==> [4/6] Applying ManagedDatabase sample"
kubectl apply -f config/samples/01_manageddatabase.yaml
echo "Waiting for ManagedDatabase 'orders-db' to reach Phase=Ready..."
for _ in $(seq 1 60); do
  phase="$(kubectl get manageddatabase orders-db -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  if [[ "${phase}" == "Ready" ]]; then
    break
  fi
  sleep 2
done
kubectl get manageddatabase orders-db

echo "==> [5/6] Applying unsafe SQL migration in Strict mode (expecting Rejected)"
kubectl apply -f config/samples/03_migration_unsafe_strict.yaml
sleep 3
kubectl get schemamigration orders-002-unsafe-index
kubectl describe schemamigration orders-002-unsafe-index | tail -n 15

echo "==> [6/6] Applying valid SQL migration and verifying PostgreSQL tracking table"
kubectl apply -f config/samples/02_migration_valid.yaml
for _ in $(seq 1 60); do
  phase="$(kubectl get schemamigration orders-001-init-users -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  if [[ "${phase}" == "Succeeded" ]]; then
    break
  fi
  sleep 2
done
kubectl get schemamigration orders-001-init-users
kubectl get manageddatabase orders-db

kubectl exec orders-db-0 -- psql -U postgres -d orders -c "SELECT version, left(checksum, 12) AS checksum_prefix, applied_at FROM operator_schema_migrations;"

echo "==> Running chaos drift & leader failover tests"
./scripts/chaos-drift-test.sh
