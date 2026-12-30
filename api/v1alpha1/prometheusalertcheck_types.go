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

	rolloutv1alpha1 "github.com/kuberik/rollout-controller/api/v1alpha1"
)

// ProviderRef names a PrometheusProvider.
type ProviderRef struct {
	// Name of the provider.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// Namespace of the provider. Defaults to the check's namespace.
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// ObservationSpec says how the dashboard draws the alert's measured value. It
// replaces the healthcheck.kuberik.com/observation-* annotations.
type ObservationSpec struct {
	// Name of the observation. Defaults to the alertname.
	// +optional
	Name string `json:"name,omitempty"`
	// Limit is the value at which the alert fires, a decimal such as "0.05".
	// +optional
	Limit string `json:"limit,omitempty"`
	// Direction says which side of Limit is unhealthy.
	// +kubebuilder:validation:Enum=Above;Below
	// +optional
	Direction string `json:"direction,omitempty"`
	// Unit of the value, for example Ratio.
	// +optional
	Unit string `json:"unit,omitempty"`
}

// PrometheusAlertCheckSpec defines the desired state of PrometheusAlertCheck.
// +kubebuilder:validation:XValidation:rule="(has(self.alertname) && size(self.alertname) > 0) || (has(self.alertLabels) && size(self.alertLabels) > 0)",message="alertname or alertLabels is required"
type PrometheusAlertCheckSpec struct {
	// ProviderRef names the PrometheusProvider to ask. Unset uses the provider
	// named "default" in the check's namespace, else in "monitoring".
	// +optional
	ProviderRef *ProviderRef `json:"providerRef,omitempty"`

	// Alertname selects the alerting rule by name. When set, a Prometheus that
	// has not loaded a rule of that name leaves the check Pending, never Healthy.
	// +optional
	Alertname string `json:"alertname,omitempty"`

	// AlertLabels selects alerts by label, in addition to alertname.
	// +optional
	AlertLabels map[string]string `json:"alertLabels,omitempty"`

	// Observation configures the measured value shown for the check.
	// +optional
	Observation *ObservationSpec `json:"observation,omitempty"`

	// Bake is copied to the generated HealthCheck's spec.bake. The generated
	// HealthCheck also carries this object's labels and annotations (continuously
	// synced, without kubectl and flux bookkeeping keys).
	// +optional
	Bake *rolloutv1alpha1.BakeSpec `json:"bake,omitempty"`
}

// PrometheusAlertCheckStatus defines the observed state of PrometheusAlertCheck.
type PrometheusAlertCheckStatus struct {
	// HealthCheckName is the HealthCheck generated for this check.
	// +optional
	HealthCheckName string `json:"healthCheckName,omitempty"`

	// Conditions of the check. Ready is True once the HealthCheck exists and
	// matches the spec.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// PrometheusAlertCheck generates one HealthCheck of class prometheus-alert.
type PrometheusAlertCheck struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec PrometheusAlertCheckSpec `json:"spec"`

	// +optional
	Status PrometheusAlertCheckStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// PrometheusAlertCheckList contains a list of PrometheusAlertCheck
type PrometheusAlertCheckList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []PrometheusAlertCheck `json:"items"`
}

func init() {
	SchemeBuilder.Register(&PrometheusAlertCheck{}, &PrometheusAlertCheckList{})
}
