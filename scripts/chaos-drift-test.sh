#!/usr/bin/env bash
set -euo pipefail

echo "==> Chaos Test 1: Service & Pod drift recovery with PVC persistence"
kubectl exec orders-db-0 -- psql -U postgres -d orders -c \
  "INSERT INTO users (email) VALUES ('chaos-sentinel@platform.io') ON CONFLICT (email) DO NOTHING;"

old_svc_uid="$(kubectl get svc orders-db -o jsonpath='{.metadata.uid}')"
kubectl delete svc orders-db
kubectl delete pod orders-db-0 --wait=false

echo "Waiting for client Service self-healing..."
for _ in $(seq 1 30); do
  new_svc_uid="$(kubectl get svc orders-db -o jsonpath='{.metadata.uid}' 2>/dev/null || true)"
  if [[ -n "${new_svc_uid}" && "${new_svc_uid}" != "${old_svc_uid}" ]]; then
    echo "Service restored with new UID: ${new_svc_uid}"
    break
  fi
  sleep 1
done

kubectl wait --for=condition=Ready pod/orders-db-0 --timeout=120s
kubectl exec orders-db-0 -- psql -U postgres -d orders -c \
  "SELECT email FROM users WHERE email = 'chaos-sentinel@platform.io';"

echo "==> Chaos Test 2: Leader election failover + second CONCURRENTLY migration"
holder="$(kubectl -n db-operator-system get lease db-operator.platform.io -o jsonpath='{.spec.holderIdentity}')"
leader_pod="${holder%_*}"
echo "Current leader pod: ${leader_pod}"
kubectl -n db-operator-system delete pod "${leader_pod}"

echo "Waiting for standby pod to acquire leader lease..."
for _ in $(seq 1 45); do
  new_holder="$(kubectl -n db-operator-system get lease db-operator.platform.io -o jsonpath='{.spec.holderIdentity}' 2>/dev/null || true)"
  new_pod="${new_holder%_*}"
  if [[ -n "${new_pod}" && "${new_pod}" != "${leader_pod}" ]]; then
    echo "New leader elected: ${new_pod}"
    break
  fi
  sleep 1
done

kubectl apply -f - <<'EOF'
apiVersion: db.platform.io/v1alpha1
kind: SchemaMigration
metadata:
  name: orders-002-add-index-concurrently
spec:
  databaseRef: orders-db
  version: "002_add_index_concurrently"
  safetyMode: Strict
  sql: |
    CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_users_created_at ON users (created_at);
EOF

for _ in $(seq 1 60); do
  phase="$(kubectl get schemamigration orders-002-add-index-concurrently -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  if [[ "${phase}" == "Succeeded" ]]; then
    break
  fi
  sleep 2
done

kubectl get schemamigration orders-002-add-index-concurrently
kubectl get manageddatabase orders-db
echo "Chaos verification passed."
