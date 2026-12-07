package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestManagedDatabasePhaseGaugeTransitions(t *testing.T) {
	ns := "metrics-test"
	name := "orders-db"

	SetManagedDatabasePhase(ns, name, "Provisioning")
	require.Equal(t, float64(1), testutil.ToFloat64(ManagedDatabases.WithLabelValues(ns, "Provisioning")))

	SetManagedDatabasePhase(ns, name, "Provisioning")
	require.Equal(t, float64(1), testutil.ToFloat64(ManagedDatabases.WithLabelValues(ns, "Provisioning")))

	SetManagedDatabasePhase(ns, name, "Ready")
	require.Equal(t, float64(0), testutil.ToFloat64(ManagedDatabases.WithLabelValues(ns, "Provisioning")))
	require.Equal(t, float64(1), testutil.ToFloat64(ManagedDatabases.WithLabelValues(ns, "Ready")))

	DeleteManagedDatabasePhase(ns, name)
	require.Equal(t, float64(0), testutil.ToFloat64(ManagedDatabases.WithLabelValues(ns, "Ready")))
}

func TestMigrationAndReconcileMetrics(t *testing.T) {
	ObserveReconcile("manageddatabase", "success", 12*time.Millisecond)
	IncReconcileError("schemamigration", "validation_failed")
	RecordMigrationOutcome("orders-db", "succeeded")
	ObserveMigrationDuration("orders-db", 2*time.Second)

	require.GreaterOrEqual(t, testutil.ToFloat64(ReconcileErrors.WithLabelValues("schemamigration", "validation_failed")), float64(1))
	require.GreaterOrEqual(t, testutil.ToFloat64(MigrationsTotal.WithLabelValues("orders-db", "succeeded")), float64(1))
}
