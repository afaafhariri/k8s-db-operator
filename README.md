# k8s-db-operator

Production-grade Kubernetes Operator in Go (`Kubebuilder` v4 + `controller-runtime`) that automates **stateful PostgreSQL lifecycle management** and **zero-downtime schema migrations** via two cooperating Custom Resource Definitions (`ManagedDatabase` and `SchemaMigration`).

## Architecture

```text
                       kubectl apply / GitOps
                                 │
                                 ▼
                    ┌─────────────────────────┐
                    │     kube-apiserver      │
                    │  (CRDs + Status + RBAC) │
                    └────────────┬────────────┘
                                 │ Watch / Informer Cache
                                 ▼
        ┌────────────────────────────────────────────────┐
        │         db-operator Manager Process            │
        │   (Leader Election + /metrics + /healthz)      │
        │                                                │
        │  ┌──────────────────────┐  ┌────────────────┐  │
        │  │ ManagedDatabase      │  │ SchemaMigration│  │
        │  │ Reconciler           │  │ Reconciler     │  │
        │  │ - Level-triggered    │  │ - Pre-flight   │  │
        │  │ - OwnerReferences    │  │ - SQL linter   │  │
        │  │ - Finalizer cleanup  │  │ - K8s Job run  │  │
        │  │ - Drift self-healing │  │ - Status/Event │  │
        │  └──────────┬───────────┘  └───────┬────────┘  │
        └─────────────┼──────────────────────┼───────────┘
                      │                      │
        ┌─────────────▼───────────┐   ┌──────▼──────────────┐
        │ Owned Resources:        │   │ Owned Resources:    │
        │ • Secret (credentials)  │   │ • ConfigMap (SQL)   │
        │ • ConfigMap (pg.conf)   │   │ • batch/v1 Job      │
        │ • Headless Service      │   │   (--mode=migrate)  │
        │ • Client Service        │   └──────────┬──────────┘
        │ • StatefulSet + PVC     │              │ SQL over TCP
        │ • PodDisruptionBudget   │◄─────────────┘
        └─────────────────────────┘
```

## Key Capabilities

- **`ManagedDatabase` (`db.platform.io/v1alpha1`):**
  - Provisions and self-heals a non-root PostgreSQL `StatefulSet` + PVC, headless & client `Service`s, sorted tuning `ConfigMap` (hashed into pod annotations for rolling restarts), `PodDisruptionBudget`, and generate-once `crypto/rand` credentials `Secret`.
  - Safe teardown via `db.platform.io/finalizer`: blocks deletion while referencing `SchemaMigration` Jobs are `Running` and honors `storage.reclaimPolicy` (`Retain` default or `Delete`).
  - Level-triggered idempotency with `DeepEqual`-gated status updates (zero `ResourceVersion` churn on converged resources).
- **`SchemaMigration` (`db.platform.io/v1alpha1`):**
  - Pre-flight zero-downtime SQL DDL linter (`internal/sqllint`): in `Strict` mode rejects blocking `CREATE/DROP INDEX` without `CONCURRENTLY`, `ADD COLUMN ... NOT NULL` without safe defaults, `DROP TABLE`, `TRUNCATE`, and `LOCK TABLE` before creating any Job.
  - Event-driven database readiness wakeup via `FieldIndexer` on `spec.databaseRef` + `ManagedDatabase` watch, plus per-database migration serialization.
  - Executes migrations in isolated `batch/v1.Job`s (`--mode=migrate`) with `pg_advisory_lock`, `lock_timeout` / `statement_timeout`, `operator_schema_migrations` checksum tracking, automatic non-transactional execution for `CONCURRENTLY`, and post-success immutability tamper detection.
- **Production Operations & Observability:**
  - Multi-replica High Availability with `--leader-elect=true` (`db-operator.platform.io` lease), `/healthz`, `/readyz`, structured Zap JSON logging, and distroless non-root container image (`33 MB` static Go binary).
  - 5 custom Prometheus metrics registered on `controller-runtime`'s registry + importable Grafana dashboard at [deploy/grafana/db-operator-dashboard.json](deploy/grafana/db-operator-dashboard.json).

## Quickstart

### Run Unit & `envtest` Integration Tests (`-race`)

```bash
make test-unit
make test-integration
make lint
```

### Run Full `kind` Cluster & Chaos Failover Demo

```bash
# 2-node kind cluster (or pass KIND_CONFIG=deploy/kind-config-single.yaml on 8 GB machines)
./scripts/demo.sh
```

See [docs/DEMO.md](docs/DEMO.md) for the step-by-step walkthrough.

## Example CRDs

```yaml
apiVersion: db.platform.io/v1alpha1
kind: ManagedDatabase
metadata:
  name: orders-db
spec:
  postgresVersion: "16.4"
  databaseName: orders
  replicas: 1
  storage:
    size: 1Gi
    reclaimPolicy: Retain
  parameters:
    max_connections: "100"
    shared_buffers: "128MB"
```

```yaml
apiVersion: db.platform.io/v1alpha1
kind: SchemaMigration
metadata:
  name: orders-001-init-users
spec:
  databaseRef: orders-db
  version: "001_init_users"
  safetyMode: Strict
  lockTimeout: "5s"
  statementTimeout: "60s"
  sql: |
    CREATE TABLE IF NOT EXISTS users (
      id BIGSERIAL PRIMARY KEY,
      email TEXT NOT NULL UNIQUE,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
```

## Benchmarks & Verification Highlights

Measured against a real local `kube-apiserver` and `etcd` (`envtest` v1.32.0, Go `1.27.4`, `-race` enabled):

- **`ManagedDatabase` reconcile latency (20 CRs, n=60):** `p50 = 0.61 ms`, `p95 = 0.78 ms`, `p99 = 0.83 ms`
- **`SchemaMigration` reconcile latency (20 CRs, n=60):** `p50 = 0.016 ms`, `p95 = 0.024 ms`, `p99 = 0.027 ms`
- **Goroutine leak check (50 CR create/delete churn):** `135 → 135` (`delta = 0`)
- **Linting:** `golangci-lint` (`0 issues`), `go vet`, and generated manifest drift checks enforced in [.github/workflows/ci.yml](.github/workflows/ci.yml)

Full details in [docs/BENCHMARKS.md](docs/BENCHMARKS.md) and [docs/DECISIONS.md](docs/DECISIONS.md).

## Portfolio Context

Project 1 of 3 in a Go cloud-native & systems engineering portfolio:
1. **`k8s-db-operator` (this repo):** Stateful PostgreSQL & zero-downtime schema-migration Kubernetes Operator.
2. **`raft-kv-grpc`:** Raft-backed distributed key-value store over gRPC.
3. **`ebpf-kernel-tracer`:** `cilium/ebpf` DaemonSet tracing live TCP/DNS latency and container syscalls across Project 1's database pods and Project 2's Raft nodes.
