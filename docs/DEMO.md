# 2-Minute End-to-End & Chaos Recovery Walkthrough

This walkthrough demonstrates provisioning a stateful PostgreSQL instance, rejecting an unsafe DDL migration in `Strict` mode, applying a safe migration, surviving Service/Pod deletion with persisted data, and surviving an active operator leader crash.

## Prerequisites

- Docker running locally
- `kind`, `kubectl`, and Go `1.27+`

## Option A: One-Command Automated Demo

Standard 2-node cluster (`control-plane` + `worker`):

```bash
./scripts/demo.sh
```

Lightweight 1-node cluster (recommended for 8 GB laptops):

```bash
KIND_CONFIG=deploy/kind-config-single.yaml ./scripts/demo.sh
```

Teardown when finished (reclaims 100% of container memory):

```bash
kind delete cluster --name db-operator-demo
```

## Option B: Step-by-Step Walkthrough

1. **Create cluster, build image, install CRDs & deploy 2 operator replicas (`--leader-elect=true`):**
   ```bash
   kind create cluster --name db-operator-demo --config deploy/kind-config-single.yaml
   docker build -t db-operator:dev .
   kind load docker-image db-operator:dev --name db-operator-demo
   make install deploy IMG=db-operator:dev
   kubectl -n db-operator-system get pods
   ```

2. **Provision a `ManagedDatabase`:**
   ```bash
   kubectl apply -f config/samples/01_manageddatabase.yaml
   kubectl get manageddatabase -w
   ```
   Wait for `PHASE=Ready`, `READY=1`.

3. **Verify Strict zero-downtime DDL guard rejects blocking index creation:**
   ```bash
   kubectl apply -f config/samples/03_migration_unsafe_strict.yaml
   kubectl get schemamigration orders-002-unsafe-index
   kubectl describe schemamigration orders-002-unsafe-index
   ```
   Observe `Phase: Rejected`, `Validated: False`, zero Kubernetes `Job` created, and a `Warning SQLSafetyRejected` event explaining `CREATE INDEX CONCURRENTLY`.

4. **Apply a valid migration and verify PostgreSQL tracking table:**
   ```bash
   kubectl apply -f config/samples/02_migration_valid.yaml
   kubectl get schemamigration orders-001-init-users -w
   kubectl get manageddatabase orders-db
   kubectl exec orders-db-0 -- psql -U postgres -d orders -c "SELECT * FROM operator_schema_migrations;"
   ```
   `ManagedDatabase` now prints `SCHEMA: 001_init_users`.

5. **Run drift & leader failover chaos verification:**
   ```bash
   ./scripts/chaos-drift-test.sh
   ```
   This inserts a sentinel row, deletes both `svc/orders-db` and `pod/orders-db-0`, asserts automatic self-healing and PVC data retention, then kills the active leader operator pod and verifies the standby acquires the `db-operator.platform.io` lease and reconciles `002_add_index_concurrently` (`CREATE INDEX CONCURRENTLY`) to `Succeeded`.
