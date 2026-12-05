package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	dbv1alpha1 "github.com/afaafhariri/k8s-db-operator/api/v1alpha1"
)

func newTestManagedDatabase(ns, name string) *dbv1alpha1.ManagedDatabase {
	return &dbv1alpha1.ManagedDatabase{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
		},
		Spec: dbv1alpha1.ManagedDatabaseSpec{
			PostgresVersion: "16.4",
			DatabaseName:    "orders",
			Replicas:        1,
			Storage: dbv1alpha1.StorageSpec{
				Size:          resource.MustParse("1Gi"),
				ReclaimPolicy: dbv1alpha1.ReclaimPolicyRetain,
			},
			Parameters: map[string]string{
				"max_connections": "100",
			},
		},
	}
}

func TestManagedDatabaseProvisioningHappyPath(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "mdb-happy")
	db := newTestManagedDatabase(ns, "orders-db")
	require.NoError(t, k8sClient.Create(ctx, db))

	var secret corev1.Secret
	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db-credentials", Namespace: ns}, &secret) == nil
	}, testTimeout, testInterval)
	require.Equal(t, []byte("postgres"), secret.Data["username"])
	require.Len(t, secret.Data["password"], 32)
	require.Equal(t, []byte("orders"), secret.Data["database"])
	require.Contains(t, string(secret.Data["dsn"]), "orders-db."+ns+".svc.cluster.local:5432/orders")
	require.True(t, metav1.IsControlledBy(&secret, db))

	var cm corev1.ConfigMap
	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db-config", Namespace: ns}, &cm) == nil
	}, testTimeout, testInterval)
	require.Contains(t, cm.Data["postgresql.conf"], "max_connections = '100'")
	require.True(t, metav1.IsControlledBy(&cm, db))

	var headlessSvc corev1.Service
	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db-headless", Namespace: ns}, &headlessSvc) == nil
	}, testTimeout, testInterval)
	require.Equal(t, corev1.ClusterIPNone, headlessSvc.Spec.ClusterIP)
	require.True(t, headlessSvc.Spec.PublishNotReadyAddresses)
	require.True(t, metav1.IsControlledBy(&headlessSvc, db))

	var clientSvc corev1.Service
	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db", Namespace: ns}, &clientSvc) == nil
	}, testTimeout, testInterval)
	require.NotEqual(t, corev1.ClusterIPNone, clientSvc.Spec.ClusterIP)
	require.True(t, metav1.IsControlledBy(&clientSvc, db))

	var pdb policyv1.PodDisruptionBudget
	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db-pdb", Namespace: ns}, &pdb) == nil
	}, testTimeout, testInterval)
	require.True(t, metav1.IsControlledBy(&pdb, db))

	var sts appsv1.StatefulSet
	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db", Namespace: ns}, &sts) == nil
	}, testTimeout, testInterval)
	require.True(t, metav1.IsControlledBy(&sts, db))
	require.Equal(t, "postgres:16.4-alpine", sts.Spec.Template.Spec.Containers[0].Image)

	// Simulate kubelet/statefulset-controller reporting 1 ready replica.
	sts.Status.Replicas = 1
	sts.Status.ReadyReplicas = 1
	require.NoError(t, k8sClient.Status().Update(ctx, &sts))

	var updated dbv1alpha1.ManagedDatabase
	require.Eventually(t, func() bool {
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db", Namespace: ns}, &updated); err != nil {
			return false
		}
		return updated.Status.Phase == dbv1alpha1.PhaseReady && updated.Status.ReadyReplicas == 1
	}, testTimeout, testInterval)
	require.Equal(t, "orders-db."+ns+".svc.cluster.local:5432", updated.Status.Endpoint)
	require.Equal(t, "orders-db-credentials", updated.Status.CredentialsSecretName)
	require.True(t, meta.IsStatusConditionTrue(updated.Status.Conditions, dbv1alpha1.ConditionReady))

	// Verify idempotency: repeated reconciles produce zero ResourceVersion churn.
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db", Namespace: ns}, &sts))
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db", Namespace: ns}, &clientSvc))
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db-config", Namespace: ns}, &cm))
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db-pdb", Namespace: ns}, &pdb))

	dbRV := updated.ResourceVersion
	stsRV := sts.ResourceVersion
	svcRV := clientSvc.ResourceVersion
	cmRV := cm.ResourceVersion
	pdbRV := pdb.ResourceVersion

	for range 5 {
		_, err := mdbReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "orders-db", Namespace: ns}})
		require.NoError(t, err)
	}

	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db", Namespace: ns}, &updated))
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db", Namespace: ns}, &sts))
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db", Namespace: ns}, &clientSvc))
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db-config", Namespace: ns}, &cm))
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "orders-db-pdb", Namespace: ns}, &pdb))

	require.Equal(t, dbRV, updated.ResourceVersion)
	require.Equal(t, stsRV, sts.ResourceVersion)
	require.Equal(t, svcRV, clientSvc.ResourceVersion)
	require.Equal(t, cmRV, cm.ResourceVersion)
	require.Equal(t, pdbRV, pdb.ResourceVersion)
}

func TestManagedDatabasePasswordImmutabilityOnParamUpdate(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "mdb-params")
	db := newTestManagedDatabase(ns, "billing-db")
	require.NoError(t, k8sClient.Create(ctx, db))

	var secret corev1.Secret
	var sts appsv1.StatefulSet
	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "billing-db-credentials", Namespace: ns}, &secret) == nil &&
			k8sClient.Get(ctx, types.NamespacedName{Name: "billing-db", Namespace: ns}, &sts) == nil
	}, testTimeout, testInterval)

	originalPassword := string(secret.Data["password"])
	originalHash := sts.Spec.Template.Annotations[configHashAnnotKey]

	var latest dbv1alpha1.ManagedDatabase
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "billing-db", Namespace: ns}, &latest))
	latest.Spec.Parameters["shared_buffers"] = "256MB"
	require.NoError(t, k8sClient.Update(ctx, &latest))

	require.Eventually(t, func() bool {
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "billing-db", Namespace: ns}, &sts); err != nil {
			return false
		}
		return sts.Spec.Template.Annotations[configHashAnnotKey] != originalHash
	}, testTimeout, testInterval)

	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "billing-db-credentials", Namespace: ns}, &secret))
	require.Equal(t, originalPassword, string(secret.Data["password"]))
}

func TestManagedDatabaseDriftSelfHealing(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "mdb-drift")
	db := newTestManagedDatabase(ns, "drift-db")
	require.NoError(t, k8sClient.Create(ctx, db))

	var clientSvc corev1.Service
	var sts appsv1.StatefulSet
	require.Eventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "drift-db", Namespace: ns}, &clientSvc) == nil &&
			k8sClient.Get(ctx, types.NamespacedName{Name: "drift-db", Namespace: ns}, &sts) == nil
	}, testTimeout, testInterval)

	// Drift 1: delete the client Service.
	oldUID := clientSvc.UID
	require.NoError(t, k8sClient.Delete(ctx, &clientSvc))

	require.Eventually(t, func() bool {
		var recreated corev1.Service
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "drift-db", Namespace: ns}, &recreated); err != nil {
			return false
		}
		return recreated.UID != oldUID
	}, testTimeout, testInterval)

	// Drift 2: mutate the StatefulSet container image.
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "drift-db", Namespace: ns}, &sts))
	sts.Spec.Template.Spec.Containers[0].Image = "postgres:15.0-alpine"
	require.NoError(t, k8sClient.Update(ctx, &sts))

	require.Eventually(t, func() bool {
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "drift-db", Namespace: ns}, &sts); err != nil {
			return false
		}
		return sts.Spec.Template.Spec.Containers[0].Image == "postgres:16.4-alpine"
	}, testTimeout, testInterval)
}

func TestManagedDatabaseFinalizerAndReclaimPolicy(t *testing.T) {
	ctx := context.Background()

	t.Run("RetainPolicyAndActiveMigrationBlock", func(t *testing.T) {
		ns := createTestNamespace(t, "mdb-retain")
		db := newTestManagedDatabase(ns, "retain-db")
		db.Spec.Storage.ReclaimPolicy = dbv1alpha1.ReclaimPolicyRetain
		require.NoError(t, k8sClient.Create(ctx, db))

		var sts appsv1.StatefulSet
		require.Eventually(t, func() bool {
			return k8sClient.Get(ctx, types.NamespacedName{Name: "retain-db", Namespace: ns}, &sts) == nil
		}, testTimeout, testInterval)
		sts.Status.Replicas = 1
		sts.Status.ReadyReplicas = 1
		require.NoError(t, k8sClient.Status().Update(ctx, &sts))

		require.Eventually(t, func() bool {
			var current dbv1alpha1.ManagedDatabase
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: "retain-db", Namespace: ns}, &current); err != nil {
				return false
			}
			return current.Status.Phase == dbv1alpha1.PhaseReady
		}, testTimeout, testInterval)

		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "data-retain-db-0",
				Namespace: ns,
				Labels:    map[string]string{instanceLabelKey: "retain-db"},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}
		require.NoError(t, k8sClient.Create(ctx, pvc))

		sm := &dbv1alpha1.SchemaMigration{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "mig-001",
				Namespace: ns,
			},
			Spec: dbv1alpha1.SchemaMigrationSpec{
				DatabaseRef: "retain-db",
				Version:     "001_init",
				SQL:         "CREATE TABLE t (id INT);",
			},
		}
		require.NoError(t, k8sClient.Create(ctx, sm))

		var job batchv1.Job
		require.Eventually(t, func() bool {
			var cur dbv1alpha1.SchemaMigration
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: "mig-001", Namespace: ns}, &cur); err != nil {
				return false
			}
			if cur.Status.Phase != dbv1alpha1.MigrationPhaseRunning {
				return false
			}
			return k8sClient.Get(ctx, types.NamespacedName{Name: "mig-001-job", Namespace: ns}, &job) == nil
		}, testTimeout, testInterval)

		require.NoError(t, k8sClient.Delete(ctx, db))

		require.Eventually(t, func() bool {
			var deleting dbv1alpha1.ManagedDatabase
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: "retain-db", Namespace: ns}, &deleting); err != nil {
				return false
			}
			return deleting.Status.Phase == dbv1alpha1.PhaseDeleting && !deleting.DeletionTimestamp.IsZero()
		}, testTimeout, testInterval)

		// Complete the migration Job so deletion can proceed.
		job.Status.Succeeded = 1
		require.NoError(t, k8sClient.Status().Update(ctx, &job))

		require.Eventually(t, func() bool {
			var gone dbv1alpha1.ManagedDatabase
			return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "retain-db", Namespace: ns}, &gone))
		}, testTimeout, testInterval)

		// PVC must be retained.
		var retainedPVC corev1.PersistentVolumeClaim
		require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "data-retain-db-0", Namespace: ns}, &retainedPVC))
	})

	t.Run("DeletePolicyRemovesPVCs", func(t *testing.T) {
		ns := createTestNamespace(t, "mdb-delete")
		db := newTestManagedDatabase(ns, "ephemeral-db")
		db.Spec.Storage.ReclaimPolicy = dbv1alpha1.ReclaimPolicyDelete
		require.NoError(t, k8sClient.Create(ctx, db))

		require.Eventually(t, func() bool {
			var current dbv1alpha1.ManagedDatabase
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: "ephemeral-db", Namespace: ns}, &current); err != nil {
				return false
			}
			return current.Status.Phase == dbv1alpha1.PhaseProvisioning
		}, testTimeout, testInterval)

		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "data-ephemeral-db-0",
				Namespace: ns,
				Labels:    map[string]string{instanceLabelKey: "ephemeral-db"},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}
		require.NoError(t, k8sClient.Create(ctx, pvc))

		require.NoError(t, k8sClient.Delete(ctx, db))

		require.Eventually(t, func() bool {
			var gone dbv1alpha1.ManagedDatabase
			return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "ephemeral-db", Namespace: ns}, &gone))
		}, testTimeout, testInterval)

		var deletedPVC corev1.PersistentVolumeClaim
		err := k8sClient.Get(ctx, types.NamespacedName{Name: "data-ephemeral-db-0", Namespace: ns}, &deletedPVC)
		require.True(t, apierrors.IsNotFound(err) || !deletedPVC.DeletionTimestamp.IsZero())
	})
}

func TestManagedDatabaseMissingCredentialsSecretRef(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "mdb-extsec")
	db := newTestManagedDatabase(ns, "ext-db")
	db.Spec.CredentialsSecretRef = "custom-creds"
	require.NoError(t, k8sClient.Create(ctx, db))

	require.Eventually(t, func() bool {
		var current dbv1alpha1.ManagedDatabase
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "ext-db", Namespace: ns}, &current); err != nil {
			return false
		}
		return current.Status.Phase == dbv1alpha1.PhaseDegraded &&
			meta.IsStatusConditionTrue(current.Status.Conditions, dbv1alpha1.ConditionDegraded)
	}, testTimeout, testInterval)
}
