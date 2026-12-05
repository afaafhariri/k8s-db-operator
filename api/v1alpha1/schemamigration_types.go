package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// SchemaMigrationFinalizer guarantees owned migration resources are cleaned up on deletion.
	SchemaMigrationFinalizer = "db.platform.io/migration-finalizer"

	// Safety modes for SQL DDL validation.
	SafetyModeStrict     = "Strict"
	SafetyModePermissive = "Permissive"

	// SchemaMigration high-level phases.
	MigrationPhasePending            = "Pending"
	MigrationPhaseWaitingForDatabase = "WaitingForDatabase"
	MigrationPhaseValidating         = "Validating"
	MigrationPhaseRunning            = "Running"
	MigrationPhaseSucceeded          = "Succeeded"
	MigrationPhaseFailed             = "Failed"
	MigrationPhaseRejected           = "Rejected"

	// Standard Kubernetes condition types for SchemaMigration.
	ConditionValidated   = "Validated"
	ConditionJobComplete = "JobComplete"
)

// ConfigMapKeySelector identifies a key in a ConfigMap in the same namespace.
type ConfigMapKeySelector struct {
	// Name of the ConfigMap in the same namespace
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// Key inside the ConfigMap containing the SQL script
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`
}

// SchemaMigrationSpec defines the desired state of SchemaMigration.
// +kubebuilder:validation:XValidation:rule="(has(self.sql) && size(self.sql) > 0) != has(self.sqlConfigMapRef)",message="exactly one of sql or sqlConfigMapRef must be specified"
type SchemaMigrationSpec struct {
	// Target ManagedDatabase name in the same namespace
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	DatabaseRef string `json:"databaseRef"`

	// Monotonically increasing semantic or numeric version, e.g. "001_init_users"
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Pattern=`^[0-9]{3,}_[a-z0-9_]+$`
	Version string `json:"version"`

	// Inline SQL statements to execute (mutually exclusive with SQLConfigMapRef)
	// +kubebuilder:validation:Optional
	SQL string `json:"sql,omitempty"`

	// Optional reference to a ConfigMap containing the SQL payload
	// +kubebuilder:validation:Optional
	SQLConfigMapRef *ConfigMapKeySelector `json:"sqlConfigMapRef,omitempty"`

	// SafetyMode enforces zero-downtime DDL checks before running: "Strict" (default) or "Permissive"
	// In Strict mode, destructive/table-locking DDL without lock_timeout or CONCURRENTLY is rejected.
	// +kubebuilder:default="Strict"
	// +kubebuilder:validation:Enum=Strict;Permissive
	SafetyMode string `json:"safetyMode,omitempty"`

	// Lock timeout applied to the migration session (e.g. "5s") to avoid blocking production traffic
	// +kubebuilder:default="5s"
	LockTimeout string `json:"lockTimeout,omitempty"`

	// Statement timeout applied to the migration session (e.g. "60s")
	// +kubebuilder:default="60s"
	StatementTimeout string `json:"statementTimeout,omitempty"`

	// BackoffLimit for the Kubernetes Job
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=5
	BackoffLimit int32 `json:"backoffLimit,omitempty"`
}

// SchemaMigrationStatus defines the observed state of SchemaMigration.
type SchemaMigrationStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Phase: Pending, WaitingForDatabase, Validating, Running, Succeeded, Failed, Rejected
	Phase string `json:"phase,omitempty"`

	// SHA-256 checksum of the normalized SQL payload (used to detect post-apply tampering)
	Checksum string `json:"checksum,omitempty"`

	// Name of the Kubernetes Job executing this migration
	JobName string `json:"jobName,omitempty"`

	// Execution timestamps and duration
	StartedAt   *metav1.Time `json:"startedAt,omitempty"`
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`

	// Human-readable failure or rejection reason
	Message string `json:"message,omitempty"`

	// Standard Conditions: Ready, Validated, JobComplete
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=smig
// +kubebuilder:printcolumn:name="Database",type=string,JSONPath=`.spec.databaseRef`
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.spec.version`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Job",type=string,JSONPath=`.status.jobName`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// SchemaMigration is the Schema for the schemamigrations API.
type SchemaMigration struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SchemaMigrationSpec   `json:"spec,omitempty"`
	Status SchemaMigrationStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// SchemaMigrationList contains a list of SchemaMigration.
type SchemaMigrationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SchemaMigration `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SchemaMigration{}, &SchemaMigrationList{})
}
