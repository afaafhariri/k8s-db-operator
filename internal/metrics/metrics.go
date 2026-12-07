package metrics

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	ReconcileDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "db_operator_reconcile_duration_seconds",
			Help:    "Duration of controller reconciliations in seconds.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		},
		[]string{"controller", "result"},
	)

	ReconcileErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "db_operator_reconcile_errors_total",
			Help: "Total number of categorized reconciliation errors.",
		},
		[]string{"controller", "reason"},
	)

	ManagedDatabases = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "db_operator_managed_databases",
			Help: "Current number of ManagedDatabase resources by namespace and phase.",
		},
		[]string{"namespace", "phase"},
	)

	MigrationsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "db_operator_migrations_total",
			Help: "Total number of SchemaMigration terminal outcomes.",
		},
		[]string{"database", "outcome"},
	)

	MigrationDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "db_operator_migration_duration_seconds",
			Help:    "End-to-end duration of SchemaMigration Jobs in seconds.",
			Buckets: []float64{0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300},
		},
		[]string{"database"},
	)

	phaseMu sync.Mutex
	dbPhase = map[string]string{}
)

func init() {
	ctrlmetrics.Registry.MustRegister(
		ReconcileDuration,
		ReconcileErrors,
		ManagedDatabases,
		MigrationsTotal,
		MigrationDuration,
	)
}

func ObserveReconcile(controller, result string, d time.Duration) {
	ReconcileDuration.WithLabelValues(controller, result).Observe(d.Seconds())
}

func IncReconcileError(controller, reason string) {
	ReconcileErrors.WithLabelValues(controller, reason).Inc()
}

func SetManagedDatabasePhase(namespace, name, phase string) {
	if phase == "" {
		return
	}
	key := namespace + "/" + name
	phaseMu.Lock()
	defer phaseMu.Unlock()

	if prev, ok := dbPhase[key]; ok {
		if prev == phase {
			return
		}
		ManagedDatabases.WithLabelValues(namespace, prev).Dec()
	}
	dbPhase[key] = phase
	ManagedDatabases.WithLabelValues(namespace, phase).Inc()
}

func DeleteManagedDatabasePhase(namespace, name string) {
	key := namespace + "/" + name
	phaseMu.Lock()
	defer phaseMu.Unlock()

	if prev, ok := dbPhase[key]; ok {
		ManagedDatabases.WithLabelValues(namespace, prev).Dec()
		delete(dbPhase, key)
	}
}

func RecordMigrationOutcome(database, outcome string) {
	MigrationsTotal.WithLabelValues(database, outcome).Inc()
}

func ObserveMigrationDuration(database string, d time.Duration) {
	if d < 0 {
		d = 0
	}
	MigrationDuration.WithLabelValues(database).Observe(d.Seconds())
}
