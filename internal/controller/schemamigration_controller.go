package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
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
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dbv1alpha1 "github.com/afaafhariri/k8s-db-operator/api/v1alpha1"
	"github.com/afaafhariri/k8s-db-operator/internal/metrics"
	"github.com/afaafhariri/k8s-db-operator/internal/sqllint"
)

type SchemaMigrationReconciler struct {
	client.Client
	Scheme        *runtime.Scheme
	Recorder      events.EventRecorder
	MigratorImage string
}

// +kubebuilder:rbac:groups=db.platform.io,resources=schemamigrations,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=db.platform.io,resources=schemamigrations/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=db.platform.io,resources=schemamigrations/finalizers,verbs=update
// +kubebuilder:rbac:groups=db.platform.io,resources=manageddatabases,verbs=get;list;watch
// +kubebuilder:rbac:groups=db.platform.io,resources=manageddatabases/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=configmaps;pods,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *SchemaMigrationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, err error) {
	start := time.Now()
	defer func() {
		result := "success"
		if err != nil {
			result = "error"
			metrics.IncReconcileError("schemamigration", "api_error")
		} else if res.RequeueAfter > 0 {
			result = "requeue"
		}
		metrics.ObserveReconcile("schemamigration", result, time.Since(start))
	}()

	var sm dbv1alpha1.SchemaMigration
	if err := r.Get(ctx, req.NamespacedName, &sm); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !sm.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, &sm)
	}

	if !controllerutil.ContainsFinalizer(&sm, dbv1alpha1.SchemaMigrationFinalizer) {
		controllerutil.AddFinalizer(&sm, dbv1alpha1.SchemaMigrationFinalizer)
		if err := r.Update(ctx, &sm); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	sqlPayload, waitRes, err := r.resolveSQL(ctx, &sm)
	if err != nil || waitRes.RequeueAfter > 0 {
		return waitRes, err
	}
	if sqlPayload == "" {
		return ctrl.Result{}, nil
	}

	checksum := sqllint.Checksum(sqlPayload)

	if sm.Status.Phase == dbv1alpha1.MigrationPhaseSucceeded {
		if sm.Status.Checksum != "" && sm.Status.Checksum != checksum {
			oldStatus := *sm.Status.DeepCopy()
			sm.Status.ObservedGeneration = sm.Generation
			sm.Status.Message = "SQL payload checksum changed after migration succeeded; refusing to re-run"
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionDegraded, metav1.ConditionTrue,
				"ImmutableMigrationTampered", sm.Status.Message, sm.Generation)
			if !apiequality.Semantic.DeepEqual(oldStatus, sm.Status) {
				if err := r.Status().Update(ctx, &sm); err != nil {
					return ctrl.Result{}, err
				}
				r.recordEvent(&sm, corev1.EventTypeWarning, "ImmutableMigrationTampered", "Validate", sm.Status.Message)
			}
		}
		return ctrl.Result{}, nil
	}

	safetyMode := sm.Spec.SafetyMode
	if safetyMode == "" {
		safetyMode = dbv1alpha1.SafetyModeStrict
	}
	if safetyMode == dbv1alpha1.SafetyModeStrict {
		if violations := sqllint.LintStrict(sqlPayload); len(violations) > 0 {
			msg := sqllint.FormatViolations(violations)
			oldPhase := sm.Status.Phase
			changed, err := r.updateStatus(ctx, &sm, func() {
				sm.Status.ObservedGeneration = sm.Generation
				sm.Status.Phase = dbv1alpha1.MigrationPhaseRejected
				sm.Status.Checksum = checksum
				sm.Status.Message = msg
				setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionValidated, metav1.ConditionFalse, "SQLSafetyViolation", msg, sm.Generation)
				setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "SQLSafetyViolation", msg, sm.Generation)
				setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionJobComplete, metav1.ConditionFalse, "SQLSafetyViolation", "Migration rejected before Job creation", sm.Generation)
			})
			if err != nil {
				return ctrl.Result{}, err
			}
			if changed && oldPhase != dbv1alpha1.MigrationPhaseRejected {
				metrics.IncReconcileError("schemamigration", "validation_failed")
				metrics.RecordMigrationOutcome(sm.Spec.DatabaseRef, "rejected")
				r.recordEvent(&sm, corev1.EventTypeWarning, "SQLSafetyRejected", "Validate", msg)
			}
			return ctrl.Result{}, nil
		}
	}

	var db dbv1alpha1.ManagedDatabase
	err = r.Get(ctx, types.NamespacedName{Name: sm.Spec.DatabaseRef, Namespace: sm.Namespace}, &db)
	if apierrors.IsNotFound(err) || (err == nil && !meta.IsStatusConditionTrue(db.Status.Conditions, dbv1alpha1.ConditionReady)) {
		msg := fmt.Sprintf("Waiting for ManagedDatabase %q to become Ready", sm.Spec.DatabaseRef)
		oldPhase := sm.Status.Phase
		_, uerr := r.updateStatus(ctx, &sm, func() {
			sm.Status.ObservedGeneration = sm.Generation
			sm.Status.Phase = dbv1alpha1.MigrationPhaseWaitingForDatabase
			sm.Status.Checksum = checksum
			sm.Status.Message = msg
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionValidated, metav1.ConditionTrue, "SQLValidated", "SQL passed safety checks", sm.Generation)
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "WaitingForDatabase", msg, sm.Generation)
		})
		if uerr != nil {
			return ctrl.Result{}, uerr
		}
		if oldPhase != dbv1alpha1.MigrationPhaseWaitingForDatabase {
			metrics.IncReconcileError("schemamigration", "db_not_ready")
			r.recordEvent(&sm, corev1.EventTypeNormal, "WaitingForDatabase", "Reconcile", msg)
		}
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	var job batchv1.Job
	jobKey := types.NamespacedName{Name: migrationJobName(&sm), Namespace: sm.Namespace}
	err = r.Get(ctx, jobKey, &job)
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	if apierrors.IsNotFound(err) {
		blocker, err := r.findBlockingMigration(ctx, &sm)
		if err != nil {
			return ctrl.Result{}, err
		}
		if blocker != "" {
			msg := fmt.Sprintf("Waiting for active migration %q", blocker)
			oldPhase := sm.Status.Phase
			_, uerr := r.updateStatus(ctx, &sm, func() {
				sm.Status.ObservedGeneration = sm.Generation
				sm.Status.Phase = dbv1alpha1.MigrationPhasePending
				sm.Status.Checksum = checksum
				sm.Status.Message = msg
				setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionValidated, metav1.ConditionTrue, "SQLValidated", "SQL passed safety checks", sm.Generation)
				setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "WaitingForActiveMigration", msg, sm.Generation)
			})
			if uerr != nil {
				return ctrl.Result{}, uerr
			}
			if oldPhase != dbv1alpha1.MigrationPhasePending {
				r.recordEvent(&sm, corev1.EventTypeNormal, "WaitingForActiveMigration", "Reconcile", msg)
			}
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}

		if err := r.ensureMigrationConfigMap(ctx, &sm, sqlPayload, checksum); err != nil {
			return ctrl.Result{}, err
		}

		secretName := db.Status.CredentialsSecretName
		if secretName == "" {
			secretName = credentialsSecretName(&db)
		}
		newJob := buildMigrationJob(&sm, secretName, checksum, r.MigratorImage)
		if err := controllerutil.SetControllerReference(&sm, newJob, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Create(ctx, newJob); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, err
		}

		now := metav1.Now()
		_, uerr := r.updateStatus(ctx, &sm, func() {
			sm.Status.ObservedGeneration = sm.Generation
			sm.Status.Phase = dbv1alpha1.MigrationPhaseRunning
			sm.Status.Checksum = checksum
			sm.Status.JobName = newJob.Name
			if sm.Status.StartedAt == nil {
				sm.Status.StartedAt = &now
			}
			sm.Status.Message = "Migration Job started"
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionValidated, metav1.ConditionTrue, "SQLValidated", "SQL passed safety checks", sm.Generation)
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionJobComplete, metav1.ConditionFalse, "JobRunning", "Migration Job is running", sm.Generation)
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "JobRunning", "Migration Job is running", sm.Generation)
		})
		if uerr != nil {
			return ctrl.Result{}, uerr
		}
		r.recordEvent(&sm, corev1.EventTypeNormal, "JobCreated", "Create", fmt.Sprintf("Created migration Job %q", newJob.Name))
		return ctrl.Result{}, nil
	}

	return r.syncFromJob(ctx, &sm, &db, &job, checksum)
}

func (r *SchemaMigrationReconciler) reconcileDelete(ctx context.Context, sm *dbv1alpha1.SchemaMigration) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(sm, dbv1alpha1.SchemaMigrationFinalizer) {
		return ctrl.Result{}, nil
	}

	bg := metav1.DeletePropagationBackground
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: migrationJobName(sm), Namespace: sm.Namespace}}
	if err := r.Delete(ctx, job, &client.DeleteOptions{PropagationPolicy: &bg}); err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: migrationConfigMapName(sm), Namespace: sm.Namespace}}
	if err := r.Delete(ctx, cm); err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	controllerutil.RemoveFinalizer(sm, dbv1alpha1.SchemaMigrationFinalizer)
	if err := r.Update(ctx, sm); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}

func (r *SchemaMigrationReconciler) resolveSQL(ctx context.Context, sm *dbv1alpha1.SchemaMigration) (string, ctrl.Result, error) {
	hasInline := strings.TrimSpace(sm.Spec.SQL) != ""
	hasCMRef := sm.Spec.SQLConfigMapRef != nil

	if hasInline == hasCMRef {
		msg := "exactly one of spec.sql or spec.sqlConfigMapRef must be specified"
		_, err := r.updateStatus(ctx, sm, func() {
			sm.Status.ObservedGeneration = sm.Generation
			sm.Status.Phase = dbv1alpha1.MigrationPhaseRejected
			sm.Status.Message = msg
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionValidated, metav1.ConditionFalse, "InvalidSpec", msg, sm.Generation)
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "InvalidSpec", msg, sm.Generation)
		})
		return "", ctrl.Result{}, err
	}

	if hasInline {
		return sm.Spec.SQL, ctrl.Result{}, nil
	}

	var cm corev1.ConfigMap
	err := r.Get(ctx, types.NamespacedName{Name: sm.Spec.SQLConfigMapRef.Name, Namespace: sm.Namespace}, &cm)
	if apierrors.IsNotFound(err) {
		msg := fmt.Sprintf("SQL ConfigMap %q not found", sm.Spec.SQLConfigMapRef.Name)
		_, uerr := r.updateStatus(ctx, sm, func() {
			sm.Status.ObservedGeneration = sm.Generation
			sm.Status.Phase = dbv1alpha1.MigrationPhasePending
			sm.Status.Message = msg
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionValidated, metav1.ConditionFalse, "ConfigMapNotFound", msg, sm.Generation)
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "ConfigMapNotFound", msg, sm.Generation)
		})
		if uerr != nil {
			return "", ctrl.Result{}, uerr
		}
		return "", ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	if err != nil {
		return "", ctrl.Result{}, err
	}

	sqlText, ok := cm.Data[sm.Spec.SQLConfigMapRef.Key]
	if !ok || strings.TrimSpace(sqlText) == "" {
		msg := fmt.Sprintf("key %q missing or empty in ConfigMap %q", sm.Spec.SQLConfigMapRef.Key, cm.Name)
		_, uerr := r.updateStatus(ctx, sm, func() {
			sm.Status.ObservedGeneration = sm.Generation
			sm.Status.Phase = dbv1alpha1.MigrationPhaseRejected
			sm.Status.Message = msg
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionValidated, metav1.ConditionFalse, "ConfigMapKeyMissing", msg, sm.Generation)
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "ConfigMapKeyMissing", msg, sm.Generation)
		})
		return "", ctrl.Result{}, uerr
	}
	return sqlText, ctrl.Result{}, nil
}

func (r *SchemaMigrationReconciler) findBlockingMigration(ctx context.Context, sm *dbv1alpha1.SchemaMigration) (string, error) {
	var list dbv1alpha1.SchemaMigrationList
	if err := r.List(ctx, &list,
		client.InNamespace(sm.Namespace),
		client.MatchingFields{SchemaMigrationDatabaseRefIndex: sm.Spec.DatabaseRef},
	); err != nil {
		return "", err
	}

	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == sm.Name || !other.DeletionTimestamp.IsZero() {
			continue
		}
		if other.Status.Phase == dbv1alpha1.MigrationPhaseRunning {
			return other.Name, nil
		}
		switch other.Status.Phase {
		case dbv1alpha1.MigrationPhaseSucceeded, dbv1alpha1.MigrationPhaseFailed, dbv1alpha1.MigrationPhaseRejected:
			continue
		}
		if other.CreationTimestamp.Before(&sm.CreationTimestamp) ||
			(other.CreationTimestamp.Equal(&sm.CreationTimestamp) && other.Name < sm.Name) {
			return other.Name, nil
		}
	}
	return "", nil
}

func (r *SchemaMigrationReconciler) ensureMigrationConfigMap(ctx context.Context, sm *dbv1alpha1.SchemaMigration, sqlPayload, checksum string) error {
	var existing corev1.ConfigMap
	err := r.Get(ctx, types.NamespacedName{Name: migrationConfigMapName(sm), Namespace: sm.Namespace}, &existing)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	cm := buildMigrationConfigMap(sm, sqlPayload, checksum)
	if err := controllerutil.SetControllerReference(sm, cm, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, cm); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	return nil
}

func (r *SchemaMigrationReconciler) syncFromJob(ctx context.Context, sm *dbv1alpha1.SchemaMigration, db *dbv1alpha1.ManagedDatabase, job *batchv1.Job, checksum string) (ctrl.Result, error) {
	succeeded := job.Status.Succeeded > 0 || isJobConditionTrue(job, batchv1.JobComplete)
	failed := isJobConditionTrue(job, batchv1.JobFailed)

	if succeeded {
		now := metav1.Now()
		oldPhase := sm.Status.Phase
		_, err := r.updateStatus(ctx, sm, func() {
			sm.Status.ObservedGeneration = sm.Generation
			sm.Status.Phase = dbv1alpha1.MigrationPhaseSucceeded
			sm.Status.Checksum = checksum
			sm.Status.JobName = job.Name
			if sm.Status.CompletedAt == nil {
				sm.Status.CompletedAt = &now
			}
			sm.Status.Message = "Migration applied successfully"
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionValidated, metav1.ConditionTrue, "SQLValidated", "SQL passed safety checks", sm.Generation)
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionJobComplete, metav1.ConditionTrue, "JobSucceeded", "Migration Job succeeded", sm.Generation)
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionTrue, "MigrationSucceeded", "Migration applied successfully", sm.Generation)
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		if oldPhase != dbv1alpha1.MigrationPhaseSucceeded {
			metrics.RecordMigrationOutcome(sm.Spec.DatabaseRef, "succeeded")
			if sm.Status.StartedAt != nil && sm.Status.CompletedAt != nil {
				metrics.ObserveMigrationDuration(sm.Spec.DatabaseRef, sm.Status.CompletedAt.Sub(sm.Status.StartedAt.Time))
			}
			r.recordEvent(sm, corev1.EventTypeNormal, "MigrationSucceeded", "Complete",
				fmt.Sprintf("Applied schema migration %q", sm.Spec.Version))
		}
		if db.Status.CurrentSchemaVersion != sm.Spec.Version {
			patch := client.MergeFrom(db.DeepCopy())
			db.Status.CurrentSchemaVersion = sm.Spec.Version
			if err := r.Status().Patch(ctx, db, patch); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	if failed {
		failMsg := r.extractJobFailureMessage(ctx, job)
		now := metav1.Now()
		oldPhase := sm.Status.Phase
		_, err := r.updateStatus(ctx, sm, func() {
			sm.Status.ObservedGeneration = sm.Generation
			sm.Status.Phase = dbv1alpha1.MigrationPhaseFailed
			sm.Status.Checksum = checksum
			sm.Status.JobName = job.Name
			if sm.Status.CompletedAt == nil {
				sm.Status.CompletedAt = &now
			}
			sm.Status.Message = failMsg
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionValidated, metav1.ConditionTrue, "SQLValidated", "SQL passed safety checks", sm.Generation)
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionJobComplete, metav1.ConditionFalse, "JobFailed", failMsg, sm.Generation)
			setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "JobFailed", failMsg, sm.Generation)
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		if oldPhase != dbv1alpha1.MigrationPhaseFailed {
			metrics.IncReconcileError("schemamigration", "job_failed")
			metrics.RecordMigrationOutcome(sm.Spec.DatabaseRef, "failed")
			if sm.Status.StartedAt != nil && sm.Status.CompletedAt != nil {
				metrics.ObserveMigrationDuration(sm.Spec.DatabaseRef, sm.Status.CompletedAt.Sub(sm.Status.StartedAt.Time))
			}
			r.recordEvent(sm, corev1.EventTypeWarning, "MigrationFailed", "Fail", failMsg)
		}
		return ctrl.Result{}, nil
	}

	now := metav1.Now()
	_, err := r.updateStatus(ctx, sm, func() {
		sm.Status.ObservedGeneration = sm.Generation
		sm.Status.Phase = dbv1alpha1.MigrationPhaseRunning
		sm.Status.Checksum = checksum
		sm.Status.JobName = job.Name
		if sm.Status.StartedAt == nil {
			sm.Status.StartedAt = &now
		}
		sm.Status.Message = "Migration Job is running"
		setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionValidated, metav1.ConditionTrue, "SQLValidated", "SQL passed safety checks", sm.Generation)
		setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionJobComplete, metav1.ConditionFalse, "JobRunning", "Migration Job is running", sm.Generation)
		setCondition(&sm.Status.Conditions, dbv1alpha1.ConditionReady, metav1.ConditionFalse, "JobRunning", "Migration Job is running", sm.Generation)
	})
	return ctrl.Result{}, err
}

func (r *SchemaMigrationReconciler) extractJobFailureMessage(ctx context.Context, job *batchv1.Job) string {
	var pods corev1.PodList
	if err := r.List(ctx, &pods,
		client.InNamespace(job.Namespace),
		client.MatchingLabels{"job-name": job.Name},
	); err == nil {
		for i := range pods.Items {
			for _, cs := range pods.Items[i].Status.ContainerStatuses {
				if cs.State.Terminated != nil && cs.State.Terminated.Message != "" {
					return strings.TrimSpace(cs.State.Terminated.Message)
				}
				if cs.LastTerminationState.Terminated != nil && cs.LastTerminationState.Terminated.Message != "" {
					return strings.TrimSpace(cs.LastTerminationState.Terminated.Message)
				}
			}
		}
	}
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue && cond.Message != "" {
			return cond.Message
		}
	}
	return "migration Job failed"
}

func isJobConditionTrue(job *batchv1.Job, condType batchv1.JobConditionType) bool {
	for _, cond := range job.Status.Conditions {
		if cond.Type == condType && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func (r *SchemaMigrationReconciler) updateStatus(ctx context.Context, sm *dbv1alpha1.SchemaMigration, mutate func()) (bool, error) {
	oldStatus := *sm.Status.DeepCopy()
	mutate()
	if apiequality.Semantic.DeepEqual(oldStatus, sm.Status) {
		return false, nil
	}
	if err := r.Status().Update(ctx, sm); err != nil {
		return false, err
	}
	return true, nil
}

func (r *SchemaMigrationReconciler) recordEvent(obj runtime.Object, eventType, reason, action, note string) {
	if r.Recorder != nil {
		r.Recorder.Eventf(obj, nil, eventType, reason, action, "%s", note)
	}
}

func (r *SchemaMigrationReconciler) mapDatabaseToMigrations(ctx context.Context, obj client.Object) []reconcile.Request {
	db, ok := obj.(*dbv1alpha1.ManagedDatabase)
	if !ok {
		return nil
	}
	var list dbv1alpha1.SchemaMigrationList
	if err := r.List(ctx, &list,
		client.InNamespace(db.Namespace),
		client.MatchingFields{SchemaMigrationDatabaseRefIndex: db.Name},
	); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		reqs = append(reqs, reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      list.Items[i].Name,
				Namespace: list.Items[i].Namespace,
			},
		})
	}
	return reqs
}

func (r *SchemaMigrationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&dbv1alpha1.SchemaMigration{}).
		Owns(&batchv1.Job{}).
		Owns(&corev1.ConfigMap{}).
		Watches(&dbv1alpha1.ManagedDatabase{}, handler.EnqueueRequestsFromMapFunc(r.mapDatabaseToMigrations)).
		Named("schemamigration").
		Complete(r)
}
