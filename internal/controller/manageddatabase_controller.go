package controller

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	dbv1alpha1 "github.com/afaafhariri/k8s-db-operator/api/v1alpha1"
	"github.com/afaafhariri/k8s-db-operator/internal/metrics"
)

const SchemaMigrationDatabaseRefIndex = ".spec.databaseRef"

type ManagedDatabaseReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder events.EventRecorder
}

// +kubebuilder:rbac:groups=db.platform.io,resources=manageddatabases,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=db.platform.io,resources=manageddatabases/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=db.platform.io,resources=manageddatabases/finalizers,verbs=update
// +kubebuilder:rbac:groups=db.platform.io,resources=schemamigrations,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets;configmaps;services;persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete

func (r *ManagedDatabaseReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, err error) {
	start := time.Now()
	defer func() {
		result := "success"
		if err != nil {
			result = "error"
			metrics.IncReconcileError("manageddatabase", "api_error")
		} else if res.RequeueAfter > 0 {
			result = "requeue"
		}
		metrics.ObserveReconcile("manageddatabase", result, time.Since(start))
	}()

	logger := log.FromContext(ctx)

	var db dbv1alpha1.ManagedDatabase
	if err := r.Get(ctx, req.NamespacedName, &db); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !db.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, &db)
	}

	if !controllerutil.ContainsFinalizer(&db, dbv1alpha1.ManagedDatabaseFinalizer) {
		controllerutil.AddFinalizer(&db, dbv1alpha1.ManagedDatabaseFinalizer)
		if err := r.Update(ctx, &db); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	secretName, result, err := r.reconcileCredentialsSecret(ctx, &db)
	if err != nil || result.RequeueAfter > 0 {
		return result, err
	}

	configContent, configHash := renderPostgresConfig(db.Spec.Parameters)
	if err := r.reconcileConfigMap(ctx, &db, configContent); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.reconcileHeadlessService(ctx, &db); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.reconcileClientService(ctx, &db); err != nil {
		return ctrl.Result{}, err
	}

	sts, err := r.reconcileStatefulSet(ctx, &db, secretName, configHash)
	if err != nil {
		return ctrl.Result{}, err
	}

	if err := r.reconcilePDB(ctx, &db); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.syncStatus(ctx, &db, sts, secretName); err != nil {
		logger.Error(err, "failed to update ManagedDatabase status")
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

func (r *ManagedDatabaseReconciler) reconcileDelete(ctx context.Context, db *dbv1alpha1.ManagedDatabase) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(db, dbv1alpha1.ManagedDatabaseFinalizer) {
		return ctrl.Result{}, nil
	}

	oldStatus := *db.Status.DeepCopy()
	db.Status.ObservedGeneration = db.Generation
	db.Status.Phase = dbv1alpha1.PhaseDeleting
	setCondition(&db.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "Deleting", "ManagedDatabase is being deleted", db.Generation)
	setCondition(&db.Status.Conditions, dbv1alpha1.ConditionProgressing, metav1.ConditionFalse, "Deleting", "ManagedDatabase is being deleted", db.Generation)
	if !apiequality.Semantic.DeepEqual(oldStatus, db.Status) {
		if err := r.Status().Update(ctx, db); err != nil {
			return ctrl.Result{}, err
		}
		r.recordEvent(db, corev1.EventTypeNormal, "Deleting", "Delete", "Cleaning up ManagedDatabase resources")
	}
	metrics.SetManagedDatabasePhase(db.Namespace, db.Name, dbv1alpha1.PhaseDeleting)

	var migrations dbv1alpha1.SchemaMigrationList
	if err := r.List(ctx, &migrations,
		client.InNamespace(db.Namespace),
		client.MatchingFields{SchemaMigrationDatabaseRefIndex: db.Name},
	); err != nil {
		return ctrl.Result{}, err
	}
	for i := range migrations.Items {
		if migrations.Items[i].Status.Phase == dbv1alpha1.MigrationPhaseRunning {
			r.recordEvent(db, corev1.EventTypeNormal, "WaitingForMigrations", "Delete",
				fmt.Sprintf("Waiting for running SchemaMigration %q to finish", migrations.Items[i].Name))
			return ctrl.Result{RequeueAfter: 3 * time.Second}, nil
		}
	}

	reclaimPolicy := db.Spec.Storage.ReclaimPolicy
	if reclaimPolicy == "" {
		reclaimPolicy = dbv1alpha1.ReclaimPolicyRetain
	}

	if reclaimPolicy == dbv1alpha1.ReclaimPolicyDelete {
		var pvcs corev1.PersistentVolumeClaimList
		if err := r.List(ctx, &pvcs,
			client.InNamespace(db.Namespace),
			client.MatchingLabels{instanceLabelKey: db.Name},
		); err != nil {
			return ctrl.Result{}, err
		}
		for i := range pvcs.Items {
			if err := r.Delete(ctx, &pvcs.Items[i]); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
		}
		r.recordEvent(db, corev1.EventTypeNormal, "PVCsDeleted", "Delete", "Deleted PVCs per reclaimPolicy=Delete")
	} else {
		r.recordEvent(db, corev1.EventTypeNormal, "PVCsRetained", "Delete", "Retained PVCs per reclaimPolicy=Retain")
	}

	controllerutil.RemoveFinalizer(db, dbv1alpha1.ManagedDatabaseFinalizer)
	if err := r.Update(ctx, db); err != nil {
		return ctrl.Result{}, err
	}
	metrics.DeleteManagedDatabasePhase(db.Namespace, db.Name)
	return ctrl.Result{}, nil
}

func (r *ManagedDatabaseReconciler) reconcileCredentialsSecret(ctx context.Context, db *dbv1alpha1.ManagedDatabase) (string, ctrl.Result, error) {
	name := credentialsSecretName(db)
	var existing corev1.Secret
	err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: db.Namespace}, &existing)

	if db.Spec.CredentialsSecretRef != "" {
		if apierrors.IsNotFound(err) {
			oldStatus := *db.Status.DeepCopy()
			db.Status.ObservedGeneration = db.Generation
			db.Status.Phase = dbv1alpha1.PhaseDegraded
			setCondition(&db.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "CredentialsSecretMissing",
				fmt.Sprintf("Referenced credentials Secret %q not found", name), db.Generation)
			setCondition(&db.Status.Conditions, dbv1alpha1.ConditionDegraded, metav1.ConditionTrue, "CredentialsSecretMissing",
				fmt.Sprintf("Referenced credentials Secret %q not found", name), db.Generation)
			if !apiequality.Semantic.DeepEqual(oldStatus, db.Status) {
				if uerr := r.Status().Update(ctx, db); uerr != nil {
					return "", ctrl.Result{}, uerr
				}
			}
			metrics.SetManagedDatabasePhase(db.Namespace, db.Name, dbv1alpha1.PhaseDegraded)
			r.recordEvent(db, corev1.EventTypeWarning, "CredentialsSecretMissing", "Reconcile",
				fmt.Sprintf("Referenced credentials Secret %q not found", name))
			return "", ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		return name, ctrl.Result{}, err
	}

	if err == nil {
		return name, ctrl.Result{}, nil
	}
	if !apierrors.IsNotFound(err) {
		return "", ctrl.Result{}, err
	}

	secret, err := buildCredentialsSecret(db)
	if err != nil {
		return "", ctrl.Result{}, err
	}
	if err := controllerutil.SetControllerReference(db, secret, r.Scheme); err != nil {
		return "", ctrl.Result{}, err
	}
	if err := r.Create(ctx, secret); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return name, ctrl.Result{}, nil
		}
		return "", ctrl.Result{}, err
	}
	r.recordEvent(db, corev1.EventTypeNormal, "CredentialsCreated", "Create",
		fmt.Sprintf("Generated credentials Secret %q", name))
	return name, ctrl.Result{}, nil
}

func (r *ManagedDatabaseReconciler) reconcileConfigMap(ctx context.Context, db *dbv1alpha1.ManagedDatabase, content string) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: configMapName(db), Namespace: db.Namespace},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		mutateConfigMap(cm, db, content)
		return controllerutil.SetControllerReference(db, cm, r.Scheme)
	})
	return err
}

func (r *ManagedDatabaseReconciler) reconcileHeadlessService(ctx context.Context, db *dbv1alpha1.ManagedDatabase) error {
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: headlessServiceName(db), Namespace: db.Namespace},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		mutateHeadlessService(svc, db)
		return controllerutil.SetControllerReference(db, svc, r.Scheme)
	})
	return err
}

func (r *ManagedDatabaseReconciler) reconcileClientService(ctx context.Context, db *dbv1alpha1.ManagedDatabase) error {
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: db.Name, Namespace: db.Namespace},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		mutateClientService(svc, db)
		return controllerutil.SetControllerReference(db, svc, r.Scheme)
	})
	return err
}

func (r *ManagedDatabaseReconciler) reconcileStatefulSet(ctx context.Context, db *dbv1alpha1.ManagedDatabase, secretName, configHash string) (*appsv1.StatefulSet, error) {
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: db.Name, Namespace: db.Namespace},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, sts, func() error {
		mutateStatefulSet(sts, db, secretName, configHash)
		return controllerutil.SetControllerReference(db, sts, r.Scheme)
	})
	if err != nil {
		return nil, err
	}
	return sts, nil
}

func (r *ManagedDatabaseReconciler) reconcilePDB(ctx context.Context, db *dbv1alpha1.ManagedDatabase) error {
	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: pdbName(db), Namespace: db.Namespace},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, pdb, func() error {
		mutatePDB(pdb, db)
		return controllerutil.SetControllerReference(db, pdb, r.Scheme)
	})
	return err
}

func (r *ManagedDatabaseReconciler) syncStatus(ctx context.Context, db *dbv1alpha1.ManagedDatabase, sts *appsv1.StatefulSet, secretName string) error {
	oldStatus := *db.Status.DeepCopy()
	replicas := desiredReplicas(db)
	ready := sts.Status.ReadyReplicas == replicas

	db.Status.ObservedGeneration = db.Generation
	db.Status.ReadyReplicas = sts.Status.ReadyReplicas
	db.Status.Endpoint = databaseEndpoint(db)
	db.Status.CredentialsSecretName = secretName

	if ready {
		db.Status.Phase = dbv1alpha1.PhaseReady
		setCondition(&db.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionTrue, "StatefulSetReady", "PostgreSQL StatefulSet is ready", db.Generation)
		setCondition(&db.Status.Conditions, dbv1alpha1.ConditionProgressing, metav1.ConditionFalse, "StatefulSetReady", "ManagedDatabase converged", db.Generation)
		setCondition(&db.Status.Conditions, dbv1alpha1.ConditionDegraded, metav1.ConditionFalse, "Healthy", "No issues detected", db.Generation)
		setCondition(&db.Status.Conditions, dbv1alpha1.ConditionStorageReady, metav1.ConditionTrue, "VolumeReady", "StatefulSet storage is ready", db.Generation)
	} else {
		db.Status.Phase = dbv1alpha1.PhaseProvisioning
		setCondition(&db.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "Provisioning",
			fmt.Sprintf("Waiting for StatefulSet pods (%d/%d ready)", sts.Status.ReadyReplicas, replicas), db.Generation)
		setCondition(&db.Status.Conditions, dbv1alpha1.ConditionProgressing, metav1.ConditionTrue, "Provisioning", "Reconciling StatefulSet", db.Generation)
		setCondition(&db.Status.Conditions, dbv1alpha1.ConditionDegraded, metav1.ConditionFalse, "Healthy", "No issues detected", db.Generation)
		setCondition(&db.Status.Conditions, dbv1alpha1.ConditionStorageReady, metav1.ConditionFalse, "Provisioning", "Waiting for StatefulSet volume readiness", db.Generation)
	}

	metrics.SetManagedDatabasePhase(db.Namespace, db.Name, db.Status.Phase)

	if apiequality.Semantic.DeepEqual(oldStatus, db.Status) {
		return nil
	}
	if err := r.Status().Update(ctx, db); err != nil {
		return err
	}
	if oldStatus.Phase != db.Status.Phase {
		r.recordEvent(db, corev1.EventTypeNormal, db.Status.Phase, "Reconcile",
			fmt.Sprintf("ManagedDatabase transitioned to phase %s", db.Status.Phase))
	}
	return nil
}

func (r *ManagedDatabaseReconciler) recordEvent(obj runtime.Object, eventType, reason, action, note string) {
	if r.Recorder != nil {
		r.Recorder.Eventf(obj, nil, eventType, reason, action, "%s", note)
	}
}

func setCondition(conditions *[]metav1.Condition, condType string, status metav1.ConditionStatus, reason, message string, generation int64) {
	meta.SetStatusCondition(conditions, metav1.Condition{
		Type:               condType,
		Status:             status,
		ObservedGeneration: generation,
		Reason:             reason,
		Message:            message,
	})
}

func IndexSchemaMigrationByDatabaseRef(ctx context.Context, mgr ctrl.Manager) error {
	return mgr.GetFieldIndexer().IndexField(ctx, &dbv1alpha1.SchemaMigration{}, SchemaMigrationDatabaseRefIndex, func(obj client.Object) []string {
		sm, ok := obj.(*dbv1alpha1.SchemaMigration)
		if !ok || sm.Spec.DatabaseRef == "" {
			return nil
		}
		return []string{sm.Spec.DatabaseRef}
	})
}

func (r *ManagedDatabaseReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&dbv1alpha1.ManagedDatabase{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.Secret{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Named("manageddatabase").
		Complete(r)
}
