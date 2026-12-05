package controller

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	dbv1alpha1 "github.com/afaafhariri/k8s-db-operator/api/v1alpha1"
)

func markStatefulSetReady(t *testing.T, ns, name string) {
	t.Helper()
	ctx := context.Background()
	var sts appsv1.StatefulSet
	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, &sts) == nil
	}, testTimeout, testInterval)
	sts.Status.Replicas = 1
	sts.Status.ReadyReplicas = 1
	require.NoError(t, k8sClient.Status().Update(ctx, &sts))
}

func TestSchemaMigrationWaitsForDatabaseAndRunsOnReady(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "sm-wait")

	db := newTestManagedDatabase(ns, "app-db")
	require.NoError(t, k8sClient.Create(ctx, db))

	sm := &dbv1alpha1.SchemaMigration{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mig-001",
			Namespace: ns,
		},
		Spec: dbv1alpha1.SchemaMigrationSpec{
			DatabaseRef: "app-db",
			Version:     "001_init_users",
			SafetyMode:  dbv1alpha1.SafetyModeStrict,
			SQL:         "CREATE TABLE users (id BIGSERIAL PRIMARY KEY, email TEXT NOT NULL);",
		},
	}
	require.NoError(t, k8sClient.Create(ctx, sm))

	require.Eventually(t, func() bool {
		var cur dbv1alpha1.SchemaMigration
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "mig-001", Namespace: ns}, &cur); err != nil {
			return false
		}
		return cur.Status.Phase == dbv1alpha1.MigrationPhaseWaitingForDatabase
	}, testTimeout, testInterval)

	// Marking DB Ready should trigger immediate reconciliation via FieldIndexer watch (< 2s, faster than 5s requeue).
	start := time.Now()
	markStatefulSetReady(t, ns, "app-db")

	var cm corev1.ConfigMap
	var job batchv1.Job
	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "mig-001-sql", Namespace: ns}, &cm) == nil &&
			k8sClient.Get(ctx, types.NamespacedName{Name: "mig-001-job", Namespace: ns}, &job) == nil
	}, 3*time.Second, 50*time.Millisecond)
	require.Less(t, time.Since(start), 4*time.Second)
	require.NotNil(t, cm.Immutable)
	require.True(t, *cm.Immutable)
	require.True(t, metav1.IsControlledBy(&cm, sm))
	require.True(t, metav1.IsControlledBy(&job, sm))

	job.Status.Succeeded = 1
	require.NoError(t, k8sClient.Status().Update(ctx, &job))

	require.Eventually(t, func() bool {
		var cur dbv1alpha1.SchemaMigration
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "mig-001", Namespace: ns}, &cur); err != nil {
			return false
		}
		return cur.Status.Phase == dbv1alpha1.MigrationPhaseSucceeded &&
			meta.IsStatusConditionTrue(cur.Status.Conditions, dbv1alpha1.ConditionJobComplete) &&
			cur.Status.CompletedAt != nil
	}, testTimeout, testInterval)

	require.Eventually(t, func() bool {
		var curDB dbv1alpha1.ManagedDatabase
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "app-db", Namespace: ns}, &curDB); err != nil {
			return false
		}
		return curDB.Status.CurrentSchemaVersion == "001_init_users"
	}, testTimeout, testInterval)

	// Post-success immutability guard: tampering with spec.sql sets Degraded=True and spawns no new Job.
	var latest dbv1alpha1.SchemaMigration
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "mig-001", Namespace: ns}, &latest))
	latest.Spec.SQL = "CREATE TABLE tampered (id INT);"
	require.NoError(t, k8sClient.Update(ctx, &latest))

	require.Eventually(t, func() bool {
		var cur dbv1alpha1.SchemaMigration
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "mig-001", Namespace: ns}, &cur); err != nil {
			return false
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, dbv1alpha1.ConditionDegraded)
		return cond != nil && cond.Status == metav1.ConditionTrue && cond.Reason == "ImmutableMigrationTampered"
	}, testTimeout, testInterval)

	var jobs batchv1.JobList
	require.NoError(t, k8sClient.List(ctx, &jobs))
	count := 0
	for i := range jobs.Items {
		if jobs.Items[i].Namespace == ns {
			count++
		}
	}
	require.Equal(t, 1, count)
}

func TestSchemaMigrationStrictRejectsUnsafeSQL(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "sm-reject")

	db := newTestManagedDatabase(ns, "strict-db")
	require.NoError(t, k8sClient.Create(ctx, db))
	markStatefulSetReady(t, ns, "strict-db")

	sm := &dbv1alpha1.SchemaMigration{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mig-unsafe",
			Namespace: ns,
		},
		Spec: dbv1alpha1.SchemaMigrationSpec{
			DatabaseRef: "strict-db",
			Version:     "001_bad_index",
			SafetyMode:  dbv1alpha1.SafetyModeStrict,
			SQL:         "CREATE INDEX idx_users_email ON users (email);",
		},
	}
	require.NoError(t, k8sClient.Create(ctx, sm))

	require.Eventually(t, func() bool {
		var cur dbv1alpha1.SchemaMigration
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "mig-unsafe", Namespace: ns}, &cur); err != nil {
			return false
		}
		return cur.Status.Phase == dbv1alpha1.MigrationPhaseRejected &&
			meta.IsStatusConditionFalse(cur.Status.Conditions, dbv1alpha1.ConditionValidated)
	}, testTimeout, testInterval)

	var job batchv1.Job
	err := k8sClient.Get(ctx, types.NamespacedName{Name: "mig-unsafe-job", Namespace: ns}, &job)
	require.True(t, apierrors.IsNotFound(err))
}

func TestSchemaMigrationSerializationGate(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "sm-serial")

	db := newTestManagedDatabase(ns, "serial-db")
	require.NoError(t, k8sClient.Create(ctx, db))
	markStatefulSetReady(t, ns, "serial-db")

	require.Eventually(t, func() bool {
		var cur dbv1alpha1.ManagedDatabase
		return k8sClient.Get(ctx, types.NamespacedName{Name: "serial-db", Namespace: ns}, &cur) == nil &&
			cur.Status.Phase == dbv1alpha1.PhaseReady
	}, testTimeout, testInterval)

	sm1 := &dbv1alpha1.SchemaMigration{
		ObjectMeta: metav1.ObjectMeta{Name: "mig-001", Namespace: ns},
		Spec: dbv1alpha1.SchemaMigrationSpec{
			DatabaseRef: "serial-db",
			Version:     "001_first",
			SQL:         "CREATE TABLE a (id INT);",
		},
	}
	require.NoError(t, k8sClient.Create(ctx, sm1))

	var job1 batchv1.Job
	require.Eventually(t, func() bool {
		var cur dbv1alpha1.SchemaMigration
		return k8sClient.Get(ctx, types.NamespacedName{Name: "mig-001", Namespace: ns}, &cur) == nil &&
			cur.Status.Phase == dbv1alpha1.MigrationPhaseRunning &&
			k8sClient.Get(ctx, types.NamespacedName{Name: "mig-001-job", Namespace: ns}, &job1) == nil
	}, testTimeout, testInterval)

	sm2 := &dbv1alpha1.SchemaMigration{
		ObjectMeta: metav1.ObjectMeta{Name: "mig-002", Namespace: ns},
		Spec: dbv1alpha1.SchemaMigrationSpec{
			DatabaseRef: "serial-db",
			Version:     "002_second",
			SQL:         "CREATE TABLE b (id INT);",
		},
	}
	require.NoError(t, k8sClient.Create(ctx, sm2))

	require.Eventually(t, func() bool {
		var cur dbv1alpha1.SchemaMigration
		return k8sClient.Get(ctx, types.NamespacedName{Name: "mig-002", Namespace: ns}, &cur) == nil &&
			cur.Status.Phase == dbv1alpha1.MigrationPhasePending
	}, testTimeout, testInterval)

	var job2 batchv1.Job
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "mig-002-job", Namespace: ns}, &job2)))

	// Complete first migration; second should proceed and create its Job.
	job1.Status.Succeeded = 1
	require.NoError(t, k8sClient.Status().Update(ctx, &job1))

	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "mig-002-job", Namespace: ns}, &job2) == nil
	}, testTimeout, testInterval)
}

func TestSchemaMigrationJobFailureReportsMessage(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "sm-fail")

	db := newTestManagedDatabase(ns, "fail-db")
	require.NoError(t, k8sClient.Create(ctx, db))
	markStatefulSetReady(t, ns, "fail-db")

	sm := &dbv1alpha1.SchemaMigration{
		ObjectMeta: metav1.ObjectMeta{Name: "mig-fail", Namespace: ns},
		Spec: dbv1alpha1.SchemaMigrationSpec{
			DatabaseRef: "fail-db",
			Version:     "001_failing",
			SQL:         "CREATE TABLE broken (id INT);",
		},
	}
	require.NoError(t, k8sClient.Create(ctx, sm))

	var job batchv1.Job
	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "mig-fail-job", Namespace: ns}, &job) == nil
	}, testTimeout, testInterval)

	now := metav1.Now()
	job.Status.StartTime = &now
	job.Status.Failed = 1
	job.Status.Conditions = []batchv1.JobCondition{
		{
			Type:               batchv1.JobFailureTarget,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: now,
			Reason:             "BackoffLimitExceeded",
			Message:            "Job has reached the specified backoff limit",
		},
		{
			Type:               batchv1.JobFailed,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: now,
			Reason:             "BackoffLimitExceeded",
			Message:            "Job has reached the specified backoff limit",
		},
	}
	require.NoError(t, k8sClient.Status().Update(ctx, &job))

	require.Eventually(t, func() bool {
		var cur dbv1alpha1.SchemaMigration
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "mig-fail", Namespace: ns}, &cur); err != nil {
			return false
		}
		return cur.Status.Phase == dbv1alpha1.MigrationPhaseFailed &&
			meta.IsStatusConditionFalse(cur.Status.Conditions, dbv1alpha1.ConditionJobComplete) &&
			cur.Status.Message == "Job has reached the specified backoff limit"
	}, testTimeout, testInterval)
}
