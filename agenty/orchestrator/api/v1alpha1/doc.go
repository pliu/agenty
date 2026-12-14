// Package v1alpha1 defines Agenty's Kubernetes API.
//
// +kubebuilder:object:generate=true
// +groupName=agenty.local
package v1alpha1

//go:generate go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.21.0 object crd paths=. output:crd:artifacts:config=../../helm/crds
