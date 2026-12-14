// Package v1 defines the sreplane.io/v1 Kubernetes API.
//
// +kubebuilder:object:generate=true
// +groupName=sreplane.io
package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var GroupVersion = schema.GroupVersion{Group: "sreplane.io", Version: "v1"}

// AddToScheme registers the SRE Plane resources with a Kubernetes scheme.
func AddToScheme(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion, &Machine{}, &MachineList{})
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}
