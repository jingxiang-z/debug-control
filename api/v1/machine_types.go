package v1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=mach
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Agent Version",type=string,JSONPath=".status.agentVersion"
// +kubebuilder:printcolumn:name="Last Seen",type=date,JSONPath=".status.lastHeartbeat"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// Machine represents a host managed by SRE Plane.
type Machine struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MachineSpec   `json:"spec,omitempty"`
	Status MachineStatus `json:"status,omitempty"`
}

type MachineSpec struct {
	// Reference to the bootstrap token used for registration
	BootstrapTokenRef string `json:"bootstrapTokenRef,omitempty"`
}

type MachineStatus struct {
	// Current lifecycle state of the machine
	// +kubebuilder:validation:Enum=Pending;Healthy;Degraded;Unhealthy;Offline
	Phase string `json:"phase,omitempty"`
	// Timestamp of last successful heartbeat
	LastHeartbeat *metav1.Time `json:"lastHeartbeat,omitempty"`
	// Installed agent version string
	AgentVersion string `json:"agentVersion,omitempty"`
	// Agent uptime in seconds
	Uptime int32 `json:"uptime,omitempty"`
	// Number of queued audit records
	AuditQueueDepth int32              `json:"auditQueueDepth,omitempty"`
	Conditions      []MachineCondition `json:"conditions,omitempty"`
}

// MachineCondition preserves the optional fields of the v1 condition schema.
type MachineCondition struct {
	Type               string       `json:"type,omitempty"`
	Status             string       `json:"status,omitempty"`
	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`
	Reason             string       `json:"reason,omitempty"`
	Message            string       `json:"message,omitempty"`
}

// +kubebuilder:object:root=true

// MachineList contains a collection of machines.
type MachineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Machine `json:"items"`
}
