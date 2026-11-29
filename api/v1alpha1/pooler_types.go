/*
Copyright 2026 The CNMSQL - CloudNative for MySQL Authors.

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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Consistency modes of split reads.
const (
	// PoolerConsistencyEventual sends split reads to any ready replica.
	PoolerConsistencyEventual = "Eventual"
	// PoolerConsistencyReadYourWrites sends split reads to a replica that has
	// applied the session's last write.
	PoolerConsistencyReadYourWrites = "ReadYourWrites"
)

// Hostgroup names of the routing table.
const (
	PoolerHostgroupWriter      = "writer"
	PoolerHostgroupSplitReader = "splitReader"
	PoolerHostgroupReplica     = "replica"
)

// Server states, mapped to mysql_servers.status.
const (
	PoolerServerOnline      = "ONLINE"
	PoolerServerOfflineSoft = "OFFLINE_SOFT"
	PoolerServerOfflineHard = "OFFLINE_HARD"
)

// Condition types of a Pooler.
const (
	PoolerConditionReady              = "Ready"
	PoolerConditionRoutingApplied     = "RoutingApplied"
	PoolerConditionUsersSynced        = "UsersSynced"
	PoolerConditionWriterAvailable    = "WriterAvailable"
	PoolerConditionUnsupportedVersion = "UnsupportedVersion"
)

// Reasons a MySQL account is not proxied.
const (
	PoolerSkipHostNotWildcard     = "HostNotWildcard"
	PoolerSkipUnsupportedPlugin   = "UnsupportedPlugin"
	PoolerSkipLocked              = "Locked"
	PoolerSkipCertificateRequired = "CertificateRequired"
)

// PoolerSpec defines a ProxySQL deployment in front of one Cluster.
type PoolerSpec struct {
	// Cluster is the Cluster in this namespace the pooler fronts. Immutable.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec.cluster is immutable"
	Cluster LocalObjectReference `json:"cluster"`

	// ReadWriteSplit sends reads on the main port to replicas. Off by
	// default: every query on the main port goes to the primary.
	// +optional
	ReadWriteSplit *ReadWriteSplitConfiguration `json:"readWriteSplit,omitempty"`

	// ReadOnlyPort exposes the read-only listener (3307, replicas only).
	// Set false for a pooler that reaches only the primary.
	// +kubebuilder:default=true
	// +optional
	ReadOnlyPort *bool `json:"readOnlyPort,omitempty"`

	// Instances is the number of ProxySQL pods.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +optional
	Instances *int32 `json:"instances,omitempty"`

	// ImageName overrides the operator's default ProxySQL image.
	// +optional
	ImageName string `json:"imageName,omitempty"`

	// ProxySQL tunes ProxySQL global variables (mysql-* only; admin-* and
	// variables the operator owns are rejected by the webhook).
	// +optional
	ProxySQL *ProxySQLConfiguration `json:"proxysql,omitempty"`

	// Template customises the ProxySQL pods (resources, affinity, ...),
	// merged over the operator's pod spec.
	// +optional
	Template *PoolerPodTemplateSpec `json:"template,omitempty"`

	// ServiceTemplate customises the pooler Service.
	// +optional
	ServiceTemplate *ServiceTemplateSpec `json:"serviceTemplate,omitempty"`

	// Monitoring enables a PodMonitor for the ProxySQL metrics endpoint.
	// +optional
	Monitoring *PoolerMonitoringConfiguration `json:"monitoring,omitempty"`

	// Certificates optionally provides the TLS Secrets. Each one left empty
	// is issued by the operator from the Cluster's CA Issuer.
	// +optional
	Certificates *PoolerCertificates `json:"certificates,omitempty"`

	// Paused stops accepting new client connections (PROXYSQL PAUSE) without
	// dropping the pods.
	// +optional
	Paused bool `json:"paused,omitempty"`
}

// PoolerPodTemplateSpec is the user-customisable part of the ProxySQL pods.
// The cluster API has no general pod template type, so this exposes the
// common scheduling and resource knobs rather than a full corev1.PodTemplateSpec.
type PoolerPodTemplateSpec struct {
	// Metadata applied to the pods.
	// +optional
	ObjectMeta Metadata `json:"metadata,omitempty"`

	// Resources of the ProxySQL container.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// Affinity rules for the pods.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`

	// NodeSelector constrains the pods to matching nodes.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations of the pods.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
}

// PoolerMonitoringConfiguration configures metrics scraping.
type PoolerMonitoringConfiguration struct {
	// EnablePodMonitor creates a PodMonitor for the metrics endpoint.
	// +optional
	EnablePodMonitor bool `json:"enablePodMonitor,omitempty"`
}

// PoolerCertificates names the TLS Secrets of a pooler.
type PoolerCertificates struct {
	// ServerTLSSecret is the client-facing certificate (tls.crt/tls.key).
	// Required when the operator issues no certificates for the Cluster and
	// so has no Issuer to sign one (webhook-enforced).
	// +optional
	ServerTLSSecret string `json:"serverTLSSecret,omitempty"`
	// ClientTLSSecret is the certificate the pooler presents to the instance
	// manager and mysqld. It must chain to the Cluster's client CA and carry
	// CN cnmsql-pooler. Required when the operator issues no certificates
	// for the Cluster and so has no Issuer to sign one, and when the Cluster
	// sets spec.certificates.clientCASecret, which the operator's Issuer
	// does not sign with (webhook-enforced).
	// +optional
	ClientTLSSecret string `json:"clientTLSSecret,omitempty"`
}

// ReadWriteSplitConfiguration configures read/write splitting on the main port.
type ReadWriteSplitConfiguration struct {
	// +kubebuilder:default=false
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// Consistency of split reads. Eventual: any ready replica, bounded by
	// the Cluster's maxReadyLag. ReadYourWrites: a replica that has applied
	// the session's last write (rejected by the webhook until implemented).
	// +kubebuilder:validation:Enum=Eventual;ReadYourWrites
	// +kubebuilder:default=Eventual
	// +optional
	Consistency string `json:"consistency,omitempty"`
}

// ProxySQLConfiguration tunes ProxySQL.
type ProxySQLConfiguration struct {
	// Parameters are ProxySQL global variables (mysql-* only).
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`
}

// PoolerStatus defines the observed state of Pooler.
type PoolerStatus struct {
	// Servers is the routing table the operator computed for this pooler;
	// the in-pod manager applies it to mysql_servers.
	// +optional
	Servers []PoolerServer `json:"servers,omitempty"`
	// SkippedUsers lists MySQL accounts not proxied, with the reason
	// (host not '%', unsupported plugin, locked). Names only, never hashes.
	// +optional
	SkippedUsers []PoolerSkippedUser `json:"skippedUsers,omitempty"`
	// Instances is the number of ProxySQL pods.
	// +optional
	Instances int32 `json:"instances,omitempty"`
	// ReadyInstances is the number of ready ProxySQL pods.
	// +optional
	ReadyInstances int32 `json:"readyInstances,omitempty"`
	// Conditions of the Pooler.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// PoolerServer is one entry of the computed routing table.
type PoolerServer struct {
	// Hostgroup the server is listed in.
	// +kubebuilder:validation:Enum=writer;splitReader;replica
	Hostgroup string `json:"hostgroup"`
	// Instance is the name of the Cluster instance.
	Instance string `json:"instance"`
	// Host is the instance Service DNS name.
	Host string `json:"host"`
	// Port of the MySQL listener.
	Port int32 `json:"port"`
	// State maps to mysql_servers.status.
	// +kubebuilder:validation:Enum=ONLINE;OFFLINE_SOFT;OFFLINE_HARD
	State string `json:"state"`
	// Weight maps to mysql_servers.weight.
	Weight int32 `json:"weight"`
}

// PoolerSkippedUser is a MySQL account the pooler does not proxy.
type PoolerSkippedUser struct {
	// Name is the account's user name.
	Name string `json:"name"`
	// Host is the account's host part, as in mysql.user.
	Host string `json:"host"`
	// Reason is why the account is not proxied: one of HostNotWildcard,
	// UnsupportedPlugin, Locked, CertificateRequired.
	Reason string `json:"reason"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:subresource:scale:specpath=.spec.instances,statuspath=.status.instances
// +kubebuilder:resource:shortName=pooler
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=".spec.cluster.name"
// +kubebuilder:printcolumn:name="Split",type=boolean,JSONPath=".spec.readWriteSplit.enabled"
// +kubebuilder:printcolumn:name="Instances",type=integer,JSONPath=".status.instances"
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=".status.readyInstances"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// Pooler is the Schema for the poolers API
type Pooler struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of Pooler
	// +required
	Spec PoolerSpec `json:"spec"`

	// status defines the observed state of Pooler
	// +optional
	Status PoolerStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// PoolerList contains a list of Pooler
type PoolerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Pooler `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Pooler{}, &PoolerList{})
}
