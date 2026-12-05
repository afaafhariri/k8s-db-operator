package controller

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	dbv1alpha1 "github.com/afaafhariri/k8s-db-operator/api/v1alpha1"
)

const (
	postgresPort       int32 = 5432
	postgresUID        int64 = 70
	defaultPGUsername        = "postgres"
	configHashAnnotKey       = "db.platform.io/config-hash"
	instanceLabelKey         = "app.kubernetes.io/instance"
	nameLabelKey             = "app.kubernetes.io/name"
	managedByLabelKey        = "app.kubernetes.io/managed-by"
	managedByValue           = "db-operator"
)

func commonLabels(db *dbv1alpha1.ManagedDatabase) map[string]string {
	return map[string]string{
		nameLabelKey:      "postgres",
		instanceLabelKey:  db.Name,
		managedByLabelKey: managedByValue,
	}
}

func selectorLabels(db *dbv1alpha1.ManagedDatabase) map[string]string {
	return map[string]string{
		nameLabelKey:     "postgres",
		instanceLabelKey: db.Name,
	}
}

func credentialsSecretName(db *dbv1alpha1.ManagedDatabase) string {
	if db.Spec.CredentialsSecretRef != "" {
		return db.Spec.CredentialsSecretRef
	}
	return fmt.Sprintf("%s-credentials", db.Name)
}

func configMapName(db *dbv1alpha1.ManagedDatabase) string {
	return fmt.Sprintf("%s-config", db.Name)
}

func headlessServiceName(db *dbv1alpha1.ManagedDatabase) string {
	return fmt.Sprintf("%s-headless", db.Name)
}

func pdbName(db *dbv1alpha1.ManagedDatabase) string {
	return fmt.Sprintf("%s-pdb", db.Name)
}

func databaseEndpoint(db *dbv1alpha1.ManagedDatabase) string {
	return fmt.Sprintf("%s.%s.svc.cluster.local:%d", db.Name, db.Namespace, postgresPort)
}

func desiredReplicas(db *dbv1alpha1.ManagedDatabase) int32 {
	if db.Spec.Replicas <= 0 {
		return 1
	}
	return db.Spec.Replicas
}

func generatePassword(length int) (string, error) {
	raw := make([]byte, length)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw)[:length], nil
}

func buildCredentialsSecret(db *dbv1alpha1.ManagedDatabase) (*corev1.Secret, error) {
	password, err := generatePassword(32)
	if err != nil {
		return nil, fmt.Errorf("generate password: %w", err)
	}
	dsn := fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=disable",
		defaultPGUsername, password, databaseEndpoint(db), db.Spec.DatabaseName)

	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      credentialsSecretName(db),
			Namespace: db.Namespace,
			Labels:    commonLabels(db),
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"username": []byte(defaultPGUsername),
			"password": []byte(password),
			"database": []byte(db.Spec.DatabaseName),
			"dsn":      []byte(dsn),
		},
	}, nil
}

func renderPostgresConfig(params map[string]string) (string, string) {
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "%s = '%s'\n", k, strings.ReplaceAll(params[k], "'", "''"))
	}
	content := b.String()
	sum := sha256.Sum256([]byte(content))
	return content, hex.EncodeToString(sum[:])
}

func postgresArgs(params map[string]string) []string {
	if len(params) == 0 {
		return nil
	}
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	args := make([]string, 0, len(keys)*2)
	for _, k := range keys {
		args = append(args, "-c", fmt.Sprintf("%s=%s", k, params[k]))
	}
	return args
}

func mutateConfigMap(cm *corev1.ConfigMap, db *dbv1alpha1.ManagedDatabase, configContent string) {
	cm.Labels = commonLabels(db)
	cm.Data = map[string]string{
		"postgresql.conf": configContent,
	}
}

func mutateHeadlessService(svc *corev1.Service, db *dbv1alpha1.ManagedDatabase) {
	svc.Labels = commonLabels(db)
	svc.Spec.Type = corev1.ServiceTypeClusterIP
	svc.Spec.ClusterIP = corev1.ClusterIPNone
	svc.Spec.PublishNotReadyAddresses = true
	svc.Spec.Selector = selectorLabels(db)
	svc.Spec.Ports = []corev1.ServicePort{
		{
			Name:       "postgres",
			Port:       postgresPort,
			Protocol:   corev1.ProtocolTCP,
			TargetPort: intstr.FromInt32(postgresPort),
		},
	}
}

func mutateClientService(svc *corev1.Service, db *dbv1alpha1.ManagedDatabase) {
	svc.Labels = commonLabels(db)
	svc.Spec.Type = corev1.ServiceTypeClusterIP
	svc.Spec.Selector = selectorLabels(db)
	svc.Spec.Ports = []corev1.ServicePort{
		{
			Name:       "postgres",
			Port:       postgresPort,
			Protocol:   corev1.ProtocolTCP,
			TargetPort: intstr.FromInt32(postgresPort),
		},
	}
}

func effectiveResources(spec corev1.ResourceRequirements) corev1.ResourceRequirements {
	res := *spec.DeepCopy()
	if len(res.Requests) == 0 {
		res.Requests = corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("100m"),
			corev1.ResourceMemory: resource.MustParse("256Mi"),
		}
	}
	if len(res.Limits) == 0 {
		res.Limits = corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("500m"),
			corev1.ResourceMemory: resource.MustParse("512Mi"),
		}
	}
	return res
}

func mutateStatefulSet(sts *appsv1.StatefulSet, db *dbv1alpha1.ManagedDatabase, secretName, configHash string) {
	replicas := desiredReplicas(db)
	labels := commonLabels(db)
	selLabels := selectorLabels(db)

	sts.Labels = labels
	sts.Spec.Replicas = ptr.To(replicas)

	if sts.CreationTimestamp.IsZero() {
		sts.Spec.ServiceName = headlessServiceName(db)
		sts.Spec.PodManagementPolicy = appsv1.OrderedReadyPodManagement
		sts.Spec.Selector = &metav1.LabelSelector{MatchLabels: selLabels}
		sts.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{
			{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "data",
					Labels: labels,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					StorageClassName: db.Spec.Storage.StorageClassName,
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: db.Spec.Storage.Size,
						},
					},
				},
			},
		}
	}

	probeCmd := []string{"sh", "-c", `pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"`}

	sts.Spec.Template.Labels = labels
	if sts.Spec.Template.Annotations == nil {
		sts.Spec.Template.Annotations = map[string]string{}
	}
	sts.Spec.Template.Annotations[configHashAnnotKey] = configHash

	podSpec := &sts.Spec.Template.Spec
	podSpec.SecurityContext = &corev1.PodSecurityContext{
		RunAsNonRoot: ptr.To(true),
		RunAsUser:    ptr.To(postgresUID),
		RunAsGroup:   ptr.To(postgresUID),
		FSGroup:      ptr.To(postgresUID),
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}

	container := corev1.Container{
		Name:            "postgres",
		Image:           fmt.Sprintf("postgres:%s-alpine", db.Spec.PostgresVersion),
		ImagePullPolicy: corev1.PullIfNotPresent,
		Args:            postgresArgs(db.Spec.Parameters),
		Ports: []corev1.ContainerPort{
			{
				Name:          "postgres",
				ContainerPort: postgresPort,
				Protocol:      corev1.ProtocolTCP,
			},
		},
		Env: []corev1.EnvVar{
			{Name: "POSTGRES_DB", Value: db.Spec.DatabaseName},
			{
				Name: "POSTGRES_USER",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
						Key:                  "username",
					},
				},
			},
			{
				Name: "POSTGRES_PASSWORD",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
						Key:                  "password",
					},
				},
			},
			{Name: "PGDATA", Value: "/var/lib/postgresql/data/pgdata"},
		},
		Resources: effectiveResources(db.Spec.Resources),
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				Exec: &corev1.ExecAction{Command: probeCmd},
			},
			InitialDelaySeconds: 5,
			PeriodSeconds:       10,
			TimeoutSeconds:      5,
			SuccessThreshold:    1,
			FailureThreshold:    3,
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				Exec: &corev1.ExecAction{Command: probeCmd},
			},
			InitialDelaySeconds: 15,
			PeriodSeconds:       20,
			TimeoutSeconds:      5,
			SuccessThreshold:    1,
			FailureThreshold:    3,
		},
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: ptr.To(false),
			Capabilities: &corev1.Capabilities{
				Drop: []corev1.Capability{"ALL"},
			},
		},
		TerminationMessagePath:   corev1.TerminationMessagePathDefault,
		TerminationMessagePolicy: corev1.TerminationMessageReadFile,
		VolumeMounts: []corev1.VolumeMount{
			{Name: "data", MountPath: "/var/lib/postgresql/data"},
			{Name: "config", MountPath: "/etc/postgresql/conf.d", ReadOnly: true},
		},
	}

	podSpec.Containers = []corev1.Container{container}
	podSpec.Volumes = []corev1.Volume{
		{
			Name: "config",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: configMapName(db)},
					DefaultMode:          ptr.To(corev1.ConfigMapVolumeSourceDefaultMode),
				},
			},
		},
	}
}

func mutatePDB(pdb *policyv1.PodDisruptionBudget, db *dbv1alpha1.ManagedDatabase) {
	pdb.Labels = commonLabels(db)
	pdb.Spec.Selector = &metav1.LabelSelector{MatchLabels: selectorLabels(db)}
	if desiredReplicas(db) > 1 {
		pdb.Spec.MinAvailable = ptr.To(intstr.FromInt32(1))
		pdb.Spec.MaxUnavailable = nil
	} else {
		pdb.Spec.MinAvailable = nil
		pdb.Spec.MaxUnavailable = ptr.To(intstr.FromInt32(1))
	}
}

func migrationLabels(sm *dbv1alpha1.SchemaMigration) map[string]string {
	return map[string]string{
		nameLabelKey:              "schema-migrator",
		instanceLabelKey:          sm.Name,
		managedByLabelKey:         managedByValue,
		"db.platform.io/database": sm.Spec.DatabaseRef,
	}
}

func migrationConfigMapName(sm *dbv1alpha1.SchemaMigration) string {
	return fmt.Sprintf("%s-sql", sm.Name)
}

func migrationJobName(sm *dbv1alpha1.SchemaMigration) string {
	return fmt.Sprintf("%s-job", sm.Name)
}

func buildMigrationConfigMap(sm *dbv1alpha1.SchemaMigration, sqlPayload, checksum string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      migrationConfigMapName(sm),
			Namespace: sm.Namespace,
			Labels:    migrationLabels(sm),
		},
		Immutable: ptr.To(true),
		Data: map[string]string{
			"migration.sql": sqlPayload,
			"checksum":      checksum,
		},
	}
}

func buildMigrationJob(sm *dbv1alpha1.SchemaMigration, secretName, checksum, migratorImage string) *batchv1.Job {
	if migratorImage == "" {
		migratorImage = "db-operator:dev"
	}
	lockTimeout := sm.Spec.LockTimeout
	if lockTimeout == "" {
		lockTimeout = "5s"
	}
	stmtTimeout := sm.Spec.StatementTimeout
	if stmtTimeout == "" {
		stmtTimeout = "60s"
	}
	labels := migrationLabels(sm)
	nonRootUID := int64(65532)

	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      migrationJobName(sm),
			Namespace: sm.Namespace,
			Labels:    labels,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            ptr.To(sm.Spec.BackoffLimit),
			TTLSecondsAfterFinished: ptr.To(int32(3600)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: labels,
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot: ptr.To(true),
						RunAsUser:    ptr.To(nonRootUID),
						RunAsGroup:   ptr.To(nonRootUID),
						SeccompProfile: &corev1.SeccompProfile{
							Type: corev1.SeccompProfileTypeRuntimeDefault,
						},
					},
					Containers: []corev1.Container{
						{
							Name:            "migrator",
							Image:           migratorImage,
							ImagePullPolicy: corev1.PullIfNotPresent,
							Args: []string{
								"--mode=migrate",
								"--version=" + sm.Spec.Version,
								"--sql-file=/migrations/migration.sql",
								"--checksum=" + checksum,
								"--lock-timeout=" + lockTimeout,
								"--statement-timeout=" + stmtTimeout,
							},
							Env: []corev1.EnvVar{
								{
									Name: "MIGRATION_DSN",
									ValueFrom: &corev1.EnvVarSource{
										SecretKeyRef: &corev1.SecretKeySelector{
											LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
											Key:                  "dsn",
										},
									},
								},
							},
							SecurityContext: &corev1.SecurityContext{
								AllowPrivilegeEscalation: ptr.To(false),
								ReadOnlyRootFilesystem:   ptr.To(true),
								Capabilities: &corev1.Capabilities{
									Drop: []corev1.Capability{"ALL"},
								},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "sql", MountPath: "/migrations", ReadOnly: true},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "sql",
							VolumeSource: corev1.VolumeSource{
								ConfigMap: &corev1.ConfigMapVolumeSource{
									LocalObjectReference: corev1.LocalObjectReference{Name: migrationConfigMapName(sm)},
									DefaultMode:          ptr.To(corev1.ConfigMapVolumeSourceDefaultMode),
								},
							},
						},
					},
				},
			},
		},
	}
}
