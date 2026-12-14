package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var GroupVersion = schema.GroupVersion{Group: "agenty.local", Version: "v1alpha1"}

// AddToScheme registers the typed list and watch objects for this API version.
func AddToScheme(scheme *runtime.Scheme) {
	scheme.AddKnownTypes(GroupVersion, &AgentProfile{}, &AgentProfileList{})
	metav1.AddToGroupVersion(scheme, GroupVersion)
}

// AgentProfile defines who can launch and access their own sessions under this name.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:printcolumn:name="Display name",type=string,JSONPath=".spec.displayName"
// +kubebuilder:printcolumn:name="Groups",type=string,JSONPath=".spec.allowedGroups"
type AgentProfile struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec AgentProfileSpec `json:"spec"`
}

type AgentProfileSpec struct {
	// DisplayName is the label shown in the profile picker.
	// +kubebuilder:validation:Pattern=`\S`
	DisplayName string `json:"displayName"`

	// AllowedGroups grants access on any matching OIDC group. An explicit
	// empty array allows every authenticated user.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:items:Pattern=`\S`
	AllowedGroups []string `json:"allowedGroups"`

	// +kubebuilder:default=delegated
	// +kubebuilder:validation:Enum=delegated
	Identity string `json:"identity,omitempty"`

	// +kubebuilder:default=interactive
	// +kubebuilder:validation:Enum=interactive
	Mode string `json:"mode,omitempty"`

	// +kubebuilder:default=ask
	// +kubebuilder:validation:Enum=ask
	Policy string `json:"policy,omitempty"`
}

// AgentProfileList contains the profiles returned by a namespace list.
// +kubebuilder:object:root=true
type AgentProfileList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentProfile `json:"items"`
}
