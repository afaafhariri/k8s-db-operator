package controller

import (
	"context"
	"fmt"
	"runtime"
	"runtime/pprof"
	"sort"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	dbv1alpha1 "github.com/afaafhariri/k8s-db-operator/api/v1alpha1"
	"github.com/afaafhariri/k8s-db-operator/internal/metrics"
)

func TestReconcileLatencyAndGoroutineLeaks(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "bench-scale")

	const scaleCount = 20
	dbs := make([]*dbv1alpha1.ManagedDatabase, scaleCount)
	for i := range scaleCount {
		name := fmt.Sprintf("bench-db-%02d", i)
		dbs[i] = newTestManagedDatabase(ns, name)
		require.NoError(t, k8sClient.Create(ctx, dbs[i]))
	}

	for i := range scaleCount {
		name := fmt.Sprintf("bench-db-%02d", i)
		markStatefulSetReady(t, ns, name)
	}

	require.Eventually(t, func() bool {
		for i := range scaleCount {
			var cur dbv1alpha1.ManagedDatabase
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: fmt.Sprintf("bench-db-%02d", i), Namespace: ns}, &cur); err != nil {
				return false
			}
			if cur.Status.Phase != dbv1alpha1.PhaseReady {
				return false
			}
		}
		return true
	}, 30*time.Second, testInterval)

	for i := range scaleCount {
		sm := &dbv1alpha1.SchemaMigration{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("bench-mig-%02d", i),
				Namespace: ns,
			},
			Spec: dbv1alpha1.SchemaMigrationSpec{
				DatabaseRef: fmt.Sprintf("bench-db-%02d", i),
				Version:     "001_init_bench",
				SafetyMode:  dbv1alpha1.SafetyModeStrict,
				SQL:         "CREATE TABLE bench_items (id BIGSERIAL PRIMARY KEY);",
			},
		}
		require.NoError(t, k8sClient.Create(ctx, sm))
	}

	for i := range scaleCount {
		jobName := fmt.Sprintf("bench-mig-%02d-job", i)
		var job batchv1.Job
		require.Eventually(t, func() bool {
			return k8sClient.Get(ctx, types.NamespacedName{Name: jobName, Namespace: ns}, &job) == nil
		}, 30*time.Second, testInterval)
		job.Status.Succeeded = 1
		require.NoError(t, k8sClient.Status().Update(ctx, &job))
	}

	require.Eventually(t, func() bool {
		for i := range scaleCount {
			var cur dbv1alpha1.SchemaMigration
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: fmt.Sprintf("bench-mig-%02d", i), Namespace: ns}, &cur); err != nil {
				return false
			}
			if cur.Status.Phase != dbv1alpha1.MigrationPhaseSucceeded {
				return false
			}
		}
		return true
	}, 30*time.Second, testInterval)

	// Measure direct steady-state reconcile latency across all 20 ManagedDatabases + 20 SchemaMigrations.
	mdbDurations := make([]time.Duration, 0, scaleCount*3)
	smDurations := make([]time.Duration, 0, scaleCount*3)
	for range 3 {
		for i := range scaleCount {
			t0 := time.Now()
			_, err := mdbReconciler.Reconcile(ctx, ctrl.Request{
				NamespacedName: types.NamespacedName{Name: fmt.Sprintf("bench-db-%02d", i), Namespace: ns},
			})
			require.NoError(t, err)
			mdbDurations = append(mdbDurations, time.Since(t0))

			t1 := time.Now()
			_, err = smReconciler.Reconcile(ctx, ctrl.Request{
				NamespacedName: types.NamespacedName{Name: fmt.Sprintf("bench-mig-%02d", i), Namespace: ns},
			})
			require.NoError(t, err)
			smDurations = append(smDurations, time.Since(t1))
		}
	}

	t.Logf("BENCHMARK ManagedDatabase reconcile (n=%d): p50=%s p95=%s p99=%s",
		len(mdbDurations), percentile(mdbDurations, 50), percentile(mdbDurations, 95), percentile(mdbDurations, 99))
	t.Logf("BENCHMARK SchemaMigration reconcile (n=%d): p50=%s p95=%s p99=%s",
		len(smDurations), percentile(smDurations, 50), percentile(smDurations, 95), percentile(smDurations, 99))

	// Verify Prometheus histogram recorded observations for both controllers.
	mdbHist := &dto.Metric{}
	require.NoError(t, metrics.ReconcileDuration.WithLabelValues("manageddatabase", "success").(interface{ Write(*dto.Metric) error }).Write(mdbHist))
	smHist := &dto.Metric{}
	require.NoError(t, metrics.ReconcileDuration.WithLabelValues("schemamigration", "success").(interface{ Write(*dto.Metric) error }).Write(smHist))
	t.Logf("BENCHMARK Prometheus samples: manageddatabase=%d schemamigration=%d",
		mdbHist.GetHistogram().GetSampleCount(), smHist.GetHistogram().GetSampleCount())

	// Goroutine leak check across 50 CR create/delete cycles (25 ManagedDatabases + 25 SchemaMigrations).
	runtime.GC()
	time.Sleep(300 * time.Millisecond)
	beforeGoroutines := runtime.NumGoroutine()
	beforeProfile := pprof.Lookup("goroutine").Count()

	leakNS := createTestNamespace(t, "bench-leak")
	const churnCount = 25
	for i := range churnCount {
		dbName := fmt.Sprintf("churn-db-%02d", i)
		require.NoError(t, k8sClient.Create(ctx, newTestManagedDatabase(leakNS, dbName)))
		sm := &dbv1alpha1.SchemaMigration{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("churn-mig-%02d", i),
				Namespace: leakNS,
			},
			Spec: dbv1alpha1.SchemaMigrationSpec{
				DatabaseRef: dbName,
				Version:     "001_churn",
				SQL:         "CREATE TABLE churn (id INT);",
			},
		}
		require.NoError(t, k8sClient.Create(ctx, sm))
	}

	require.Eventually(t, func() bool {
		var sts appsv1.StatefulSet
		return k8sClient.Get(ctx, types.NamespacedName{Name: "churn-db-24", Namespace: leakNS}, &sts) == nil
	}, 30*time.Second, testInterval)

	for i := range churnCount {
		sm := &dbv1alpha1.SchemaMigration{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("churn-mig-%02d", i), Namespace: leakNS}}
		require.NoError(t, k8sClient.Delete(ctx, sm))
		db := &dbv1alpha1.ManagedDatabase{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("churn-db-%02d", i), Namespace: leakNS}}
		require.NoError(t, k8sClient.Delete(ctx, db))
	}

	require.Eventually(t, func() bool {
		for i := range churnCount {
			var sm dbv1alpha1.SchemaMigration
			if !apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: fmt.Sprintf("churn-mig-%02d", i), Namespace: leakNS}, &sm)) {
				return false
			}
			var db dbv1alpha1.ManagedDatabase
			if !apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: fmt.Sprintf("churn-db-%02d", i), Namespace: leakNS}, &db)) {
				return false
			}
		}
		return true
	}, 30*time.Second, testInterval)

	runtime.GC()
	time.Sleep(500 * time.Millisecond)
	afterGoroutines := runtime.NumGoroutine()
	afterProfile := pprof.Lookup("goroutine").Count()

	t.Logf("BENCHMARK Goroutines (50 CR churn): before=%d (pprof=%d) after=%d (pprof=%d) delta=%d",
		beforeGoroutines, beforeProfile, afterGoroutines, afterProfile, afterGoroutines-beforeGoroutines)
	require.LessOrEqual(t, afterGoroutines, beforeGoroutines+5, "possible goroutine leak detected")
}

func percentile(vals []time.Duration, p float64) time.Duration {
	cp := append([]time.Duration(nil), vals...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(float64(len(cp)-1) * (p / 100.0))
	return cp[idx]
}
