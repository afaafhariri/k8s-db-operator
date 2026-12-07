# Benchmarks & Resource Verification

## Test Environment

- **Hardware / OS:** Apple Silicon (`darwin/arm64`)
- **Go Runtime:** `go1.27.4`
- **Control Plane:** Real local `kube-apiserver` + `etcd` (`envtest` Kubernetes `v1.32.0`)
- **Flags:** `-race` enabled throughout

## 1. Reconciliation Latency (`envtest`, 20 ManagedDatabases + 20 SchemaMigrations)

Measured via `TestReconcileLatencyAndGoroutineLeaks` in [benchmark_test.go](../internal/controller/benchmark_test.go) (`n = 60` steady-state reconciles per controller after converging 20 `ManagedDatabase` + 20 `SchemaMigration` resources, with `db_operator_reconcile_duration_seconds` Prometheus histograms populated simultaneously):

| Controller | Samples (Steady-State) | p50 | p95 | p99 | Total Prometheus Observations |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ManagedDatabaseReconciler` | 60 | `0.61 ms` (`613 µs`) | `0.78 ms` (`776 µs`) | `0.83 ms` (`827 µs`) | 160 |
| `SchemaMigrationReconciler` | 60 | `0.016 ms` (`15.6 µs`) | `0.024 ms` (`24.3 µs`) | `0.027 ms` (`27.5 µs`) | 144 |

Key observation: `DeepEqual` status gating and deterministic `CreateOrUpdate` mutations keep steady-state reconciliation sub-millisecond at p99 even with the Go race detector enabled and zero `ResourceVersion` churn on converged objects.

## 2. Goroutine Leak Verification (50-CR Create/Delete Churn)

Measured before and after creating and deleting 50 CRs (`25 ManagedDatabase` + `25 SchemaMigration`) including full finalizer teardown, `runtime.GC()`, and `runtime/pprof.Lookup("goroutine")`:

| Metric | Before 50 CR Churn | After 50 CR Churn | Delta |
| --- | ---: | ---: | ---: |
| `runtime.NumGoroutine()` | `135` | `135` | **`0`** |
| `pprof.Lookup("goroutine").Count()` | `135` | `135` | **`0`** |

Result: **Zero goroutine leaks** across 50 CR lifecycles under `-race`.

## 3. Binary & Container Footprint

- **Static Linux binary (`CGO_ENABLED=0 GOOS=linux GOARCH=arm64 -trimpath -ldflags="-s -w"`):** `33 MB`
- **Runtime base image:** `gcr.io/distroless/static:nonroot` (`USER 65532:65532`, no shell/package manager)
- **Default Deployment container requests / limits:** `10m CPU / 64Mi RAM` request, `500m CPU / 128Mi RAM` limit

## Reproducing Locally

```bash
# Reconcile latency & goroutine leak benchmark (real kube-apiserver + etcd via envtest)
KUBEBUILDER_ASSETS="$(./bin/setup-envtest use 1.32.0 --bin-dir ./bin -p path)" \
  go test -race -v -run TestReconcileLatencyAndGoroutineLeaks ./internal/controller/...

# Measure live pod RSS inside a running kind cluster
kubectl -n db-operator-system top pods
```
