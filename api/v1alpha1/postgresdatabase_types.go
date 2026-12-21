/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	ConditionReady = "Ready"

	ReasonReconciling         = "Reconciling"
	ReasonProvisioned         = "Provisioned"
	ReasonReconcileFailed     = "ReconcileFailed"
	ReasonIncorrectResource   = "IncorrectResource"
	ReasonPostgresConnection  = "PostgresConnection"
	ReasonAdminSecretNotFound = "AdminSecretNotFound"

	EventReasonDBRetained                      = "DBRetained"
	EventReasonSecretNotFound                  = "SecretNotFound"
	EventReasonSecretRetained                  = "SecretRetained"
	EventReasonUnknownDeletionPolicy           = "UnknownDeletionPolicy"
	EventReasonAdminSecretNotFound             = "AdminSecretNotFound"
	EventReasonAdminSecretIncorrectKey         = "AdminSecretIncorrectKey"
	EventReasonAdminSecretInUse                = "AdminSecretInUse"
	EventReasonAdminServerChanged              = "AdminServerChanged"
	EventReasonSecretIncorrectKey              = "SecretIncorrectKey"
	EventReasonPostgresInvalidConnectionString = "InvalidConnectionString"
	EventReasonPostgresConnectionFailed        = "PostgresConnectionFailed"
	EventReasonDatabaseCreated                 = "DatabaseCreated"
	EventReasonDatabaseCreateFailed            = "DatabaseCreateFailed"
	EventReasonDatabaseDropSkipped             = "DatabaseDropSkipped"
	EventReasonDatabaseDropFailed              = "DatabaseDropFailed"
	EventReasonDatabaseDropped                 = "DatabaseDropped"
	EventReasonRoleCreated                     = "RoleCreated"
	EventReasonRoleCreateFailed                = "RoleCreateFailed"
	EventReasonRoleDropSkipped                 = "RoleDropSkipped"
	EventReasonRoleDropFailed                  = "RoleDropFailed"
	EventReasonRoleDropped                     = "RoleDropped"
	EventReasonSecretProvisioned               = "SecretProvisioned"
	EventReasonPasswordMismatch                = "PasswordMismatch"
	EventReasonAnotherRoleOwner                = "AnotherRoleOwner"
	EventReasonAnotherDatabaseOwner            = "AnotherDatabaseOwner"

	ActionProvision   = "Provision"
	ActionVerifyLogin = "VerifyLogin"
	ActionCleanup     = "Cleanup"

	APIGroup     = "db.yaroslav-koval.github.io"
	WatchedLabel = APIGroup + "/watched"
	WatchedValue = "true"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// PostgresDatabaseSpec defines the desired state of PostgresDatabase.
type PostgresDatabaseSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file
	// The following markers will use OpenAPI v3 schema to validate the value
	// More info: https://book.kubebuilder.io/reference/markers/crd-validation.html

	// database is the name of a Postgres database.
	// +required
	// +kubebuilder:validation:MinLength=4
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z_][a-z0-9_]*$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf"
	Database string `json:"database"`

	// external connects to a Postgres server that already exists.
	// +required
	External ExternalSpec `json:"external"`

	// deletionPolicy says what happens to the database when this object is deleted.
	// +optional
	// +kubebuilder:default=Delete
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`
}

// DeletionPolicy says what happens to the database when the object is deleted.
// +k8s:enum
type DeletionPolicy string

const (
	DeletionPolicyDelete DeletionPolicy = "Delete"
	DeletionPolicyRetain DeletionPolicy = "Retain"
)

// ExternalSpec describes a Postgres server that already exists.
type ExternalSpec struct {
	// adminSecretRef points to the Secret key that holds the admin connection URL.
	// +required
	AdminSecretRef SecretKeyRef `json:"adminSecretRef"`
}

// SecretKeyRef points to one key of a Secret in the same namespace.
type SecretKeyRef struct {
	// name is the name of the Secret.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// key is the key inside the Secret.
	// +required
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`
}

// PostgresDatabaseStatus defines the observed state of PostgresDatabase.
type PostgresDatabaseStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// For Kubernetes API conventions, see:
	// https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md#typical-status-properties

	// conditions holds one condition, "Ready".
	//
	// - True, reason Provisioned: the role, the database and the connection Secret are ready.
	// - False: the last reconcile failed. The reason is AdminSecretNotFound, IncorrectResource,
	//   PostgresConnection or ReconcileFailed, and the message holds the error.
	// - Unknown, reason Reconciling: the first reconcile has started.
	//
	// The condition is not updated while the object is being deleted.
	// Failures during deletion are reported only as Events.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// secretName is the name of the Secret with the application connection URL.
	// +optional
	SecretName string `json:"secretName,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=pgdb
// +kubebuilder:printcolumn:name="Database",type=string,JSONPath=`.spec.database`
// +kubebuilder:printcolumn:name="SecretName",type=string,JSONPath=`.status.secretName`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=='Ready')].status`
// +kubebuilder:printcolumn:name="Reason",type=string,priority=1,JSONPath=`.status.conditions[?(@.type=='Ready')].reason`

// PostgresDatabase is the Schema for the postgresdatabases API.
type PostgresDatabase struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of PostgresDatabase
	// +required
	Spec PostgresDatabaseSpec `json:"spec"`

	// status defines the observed state of PostgresDatabase
	// +optional
	Status PostgresDatabaseStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// PostgresDatabaseList contains a list of PostgresDatabase.
type PostgresDatabaseList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`

	Items []PostgresDatabase `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &PostgresDatabase{}, &PostgresDatabaseList{})

		return nil
	})
}
