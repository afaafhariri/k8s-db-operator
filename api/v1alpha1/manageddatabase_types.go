package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// ManagedDatabaseFinalizer ensures orderly pre-delete cleanup of owned resources and PVCs.
	ManagedDatabaseFinalizer = "db.platform.io/finalizer"

	// ReclaimPolicyRetain keeps PersistentVolumeClaims after ManagedDatabase deletion.
	ReclaimPolicyRetain = "Retain"
	// ReclaimPolicyDelete deletes PersistentVolumeClaims on ManagedDatabase deletion.
	ReclaimPolicyDelete = "Delete"

	// ManagedDatabase high-level phases.
	PhaseProvisioning = "Provisioning"
	PhaseReady        = "Ready"
	PhaseDegraded     = "Degraded"
	PhaseDeleting     = "Deleting"

	// Standard Kubernetes condition types for ManagedDatabase.
	ConditionReady        = "Ready"
	ConditionProgressing  = "Progressing"
	ConditionDegraded     = "Degraded"
	ConditionStorageReady = "StorageReady"
)

// ManagedDatabaseSpec defines the desired state of ManagedDatabase.
type ManagedDatabaseSpec struct {
	// Engine version, e.g. "16.4" or "17.0"
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Pattern=`^(15|16|17)(\.[0-9]+)?$`
	PostgresVersion string `json:"postgresVersion"`

	// Logical database name created on initialization
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z][a-z0-9_]*$`
	DatabaseName string `json:"databaseName"`

	// Number of database replicas (v1 enforces 1; validated via marker)
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1
	Replicas int32 `json:"replicas,omitempty"`

	// Storage configuration
	// +kubebuilder:validation:Required
	Storage StorageSpec `json:"storage"`

	// Compute resource requests and limits
	// +kubebuilder:validation:Optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// Optional PostgreSQL tuning parameters written to ConfigMap (e.g. max_connections, shared_buffers)
	// +kubebuilder:validation:Optional
	Parameters map[string]string `json:"parameters,omitempty"`

	// Optional existing Secret name containing username/password; if omitted, operator generates one
	// +kubebuilder:validation:Optional
	CredentialsSecretRef string `json:"credentialsSecretRef,omitempty"`
}

// StorageSpec configures persistent volume sizing, StorageClass, and teardown retention.
type StorageSpec struct {
	// Persistent volume size, e.g. "1Gi", "10Gi"
	// +kubebuilder:validation:Required
	Size resource.Quantity `json:"size"`

	// Optional StorageClassName
	// +kubebuilder:validation:Optional
	StorageClassName *string `json:"storageClassName,omitempty"`

	// ReclaimPolicy on ManagedDatabase deletion: "Retain" (default) or "Delete"
	// +kubebuilder:default="Retain"
	// +kubebuilder:validation:Enum=Retain;Delete
	ReclaimPolicy string `json:"reclaimPolicy,omitempty"`
}

// ManagedDatabaseStatus defines the observed state of ManagedDatabase.
type ManagedDatabaseStatus struct {
	// ObservedGeneration reflects the generation most recently reconciled
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// High-level phase: Provisioning, Ready, Degraded, Deleting
	Phase string `json:"phase,omitempty"`

	// ReadyReplicas reported by the underlying StatefulSet
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`

	// Connection endpoint (e.g. "<name>.<namespace>.svc.cluster.local:5432")
	Endpoint string `json:"endpoint,omitempty"`

	// Name of the credentials Secret (generated or referenced)
	CredentialsSecretName string `json:"credentialsSecretName,omitempty"`

	// Latest successfully applied migration version (updated when SchemaMigration succeeds)
	CurrentSchemaVersion string `json:"currentSchemaVersion,omitempty"`

	// Standard Kubernetes Conditions: Ready, Progressing, Degraded, StorageReady
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=mdb
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.spec.postgresVersion`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Schema",type=string,JSONPath=`.status.currentSchemaVersion`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ManagedDatabase is the Schema for the manageddatabases API.
type ManagedDatabase struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ManagedDatabaseSpec   `json:"spec,omitempty"`
	Status ManagedDatabaseStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// ManagedDatabaseList contains a list of ManagedDatabase.
type ManagedDatabaseList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ManagedDatabase `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ManagedDatabase{}, &ManagedDatabaseList{})
}
