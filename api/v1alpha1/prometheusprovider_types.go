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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DefaultProviderName is the name of the provider a PrometheusAlertCheck falls
// back to when spec.providerRef is unset. It is looked up in the check's own
// namespace first, then in FallbackProviderNamespace.
const DefaultProviderName = "default"

// FallbackProviderNamespace is the namespace searched for the default provider
// when the check's namespace has none.
const FallbackProviderNamespace = "monitoring"

// PrometheusProviderSpec is how to reach one Prometheus.
type PrometheusProviderSpec struct {
	// Address is the base URL of the Prometheus API, for example
	// http://prometheus.monitoring:9090.
	// +kubebuilder:validation:MinLength=1
	Address string `json:"address"`

	// CredentialsRef names a Secret in the provider's namespace with either a
	// "token" key (bearer) or "username" and "password" keys (basic auth).
	// Unset means no authentication.
	// +optional
	CredentialsRef *corev1.LocalObjectReference `json:"credentialsRef,omitempty"`

	// Interval is how often the checks using this provider are evaluated.
	// Defaults to 30s; values under 5s count as 5s.
	// +kubebuilder:default="30s"
	// +optional
	Interval *metav1.Duration `json:"interval,omitempty"`
}

// +kubebuilder:object:root=true

// PrometheusProvider holds the connection settings of one Prometheus. A provider
// named "default" in a check's namespace, or in "monitoring", is what checks
// without a providerRef use.
type PrometheusProvider struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec PrometheusProviderSpec `json:"spec"`
}

// +kubebuilder:object:root=true

// PrometheusProviderList contains a list of PrometheusProvider
type PrometheusProviderList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []PrometheusProvider `json:"items"`
}

func init() {
	SchemeBuilder.Register(&PrometheusProvider{}, &PrometheusProviderList{})
}
