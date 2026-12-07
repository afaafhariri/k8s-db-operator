# Architecture Decision Records (ADRs)

## ADR-001: Kubebuilder + `controller-runtime` with Targeted `FieldIndexer` Watches

- **Status:** Accepted
- **Context:** Building a Kubernetes operator requires informer caches, workqueues with exponential backoff, leader election, metrics/health servers, and CRD generation. Writing all of this on raw `client-go` informers adds hundreds of lines of boilerplate and subtle resync bugs.
- **Decision:** Use Kubebuilder v4 layout with `sigs.k8s.io/controller-runtime` for manager lifecycle, `CreateOrUpdate`, `Owns()` watches, and `controller-gen` CRD/RBAC generation. Where cross-CRD lookups are needed (linking `SchemaMigration` to `ManagedDatabase`), register a `FieldIndexer` on `SchemaMigration.spec.databaseRef` combined with a `Watches(&ManagedDatabase{}, handler.EnqueueRequestsFromMapFunc(...))` mapper.
- **Trade-offs:** Slight framework abstraction cost in exchange for rock-solid informer caching, zero-polling immediate wakeup when a target `ManagedDatabase` transitions to `Ready`, and O(1) indexed listing during serialization checks and DB teardown.

---

## ADR-002: Level-Triggered Idempotent Reconciliation & `DeepEqual` Status Gating

- **Status:** Accepted
- **Context:** Edge-triggered controllers miss intermediate state changes during restarts or watch drops. Naive level-triggered controllers that unconditionally call `Update` or `Status().Update` on every reconcile cause continuous `ResourceVersion` churn, watch storms, and etcd write amplification.
- **Decision:** Reconcile every owned resource deterministically via `controllerutil.CreateOrUpdate` (preserving immutable `StatefulSet.Spec.VolumeClaimTemplates` and server-assigned `Service.Spec.ClusterIP`), and gate all `r.Status().Update` calls behind `!apiequality.Semantic.DeepEqual(oldStatus, obj.Status)`.
- **Trade-offs:** Slightly more care required when populating K8s default fields in mutators, but guarantees that reconciling a converged CR repeatedly performs zero API writes (verified in `envtest`).

---

## ADR-003: Ephemeral Kubernetes `Job`s + PostgreSQL Advisory Locks for Migrations

- **Status:** Accepted
- **Context:** Executing SQL directly inside the operator manager process couples control-plane availability to long-running DDL queries, expands network attack surface (the operator would need direct TCP access to every tenant DB), and mixes controller RBAC with database credentials.
- **Decision:** Execute each `SchemaMigration` inside an owned, immutable `batch/v1.Job` running the same distroless binary with `--mode=migrate`. The migrator mounts the SQL from an immutable `ConfigMap`, reads the target DB `dsn` from its credentials `Secret`, acquires `pg_advisory_lock(hashtext('db_operator_migrations'))` on a dedicated session, and records applied `(version, checksum)` in `operator_schema_migrations`.
- **Trade-offs:** Adds pod startup latency (~1–2s) compared to in-process execution, but delivers strong blast-radius isolation, namespace-scoped network/RBAC boundaries, automatic retry semantics (`backoffLimit`), and clear audit logs per migration.

---

## ADR-004: Strict Zero-Downtime SQL Safety Linter & Non-Transactional `CONCURRENTLY` Support

- **Status:** Accepted
- **Context:** Innocent-looking DDL (`CREATE INDEX`, `DROP INDEX`, `ALTER TABLE ... ADD COLUMN ... NOT NULL` without a constant default, `LOCK TABLE`, `DROP TABLE`, `TRUNCATE`) acquires `ACCESS EXCLUSIVE` or write-blocking locks in PostgreSQL and causes production outages. Additionally, PostgreSQL forbids `CREATE/DROP INDEX CONCURRENTLY` inside explicit `BEGIN/COMMIT` blocks.
- **Decision:** Default `SchemaMigration.spec.safetyMode` to `Strict` and run a comment- and string-literal-aware linter (`internal/sqllint`) before creating any Kubernetes `Job`, rejecting unsafe migrations with `Phase=Rejected` and actionable diagnostics. In `cmd/migrator`, enforce `lock_timeout` and `statement_timeout` on every session, and automatically execute scripts containing `CONCURRENTLY` statements outside `BEGIN/COMMIT` while still holding the session advisory lock.
- **Trade-offs:** Regex/scanner-based linting is simpler than embedding a full C PostgreSQL parser (`libpg_query` / CGO), keeping builds 100% pure Go (`CGO_ENABLED=0`) and distroless-compatible while catching the highest-impact locking DDL mistakes. `Permissive` mode provides an explicit escape hatch when destructive maintenance is intentional.

---

## ADR-005: Finalizer Teardown & Default `storage.reclaimPolicy: Retain`

- **Status:** Accepted
- **Context:** Kubernetes `StatefulSet` deletion does not automatically delete PVCs, and blindly deleting PVCs on CR removal risks irreversible data loss from an accidental `kubectl delete`. Deleting a database while a `SchemaMigration` Job is mid-flight can also leave orphaned pods or corrupted state.
- **Decision:** Attach `db.platform.io/finalizer` to every `ManagedDatabase`. During deletion (`!DeletionTimestamp.IsZero()`), transition to `Phase=Deleting`, wait (requeue `3s`) until no referencing `SchemaMigration` is in `Phase=Running`, then delete labeled PVCs only when `spec.storage.reclaimPolicy == "Delete"`. Default `reclaimPolicy` to `"Retain"`.
- **Trade-offs:** Retained PVCs require explicit cleanup in long-lived dev clusters unless `Delete` is opted into, which is the safer default for stateful databases.
