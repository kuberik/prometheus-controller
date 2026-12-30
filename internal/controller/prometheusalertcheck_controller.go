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

package controller

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	prometheusv1alpha1 "github.com/kuberik/prometheus-controller/api/v1alpha1"
	rolloutv1alpha1 "github.com/kuberik/rollout-controller/api/v1alpha1"
	"github.com/kuberik/rollout-controller/pkg/producer"
)

// PrometheusAlertCheckKind is the kind recorded in a generated HealthCheck's
// spec.sourceRef.
const PrometheusAlertCheckKind = "PrometheusAlertCheck"

// PrometheusAlertCheckReconciler generates one HealthCheck of class
// prometheus-alert per PrometheusAlertCheck, with the same name and namespace.
// The PrometheusAlertHealthCheckReconciler evaluates it.
type PrometheusAlertCheckReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=kuberik.com,resources=prometheusalertchecks,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kuberik.com,resources=prometheusalertchecks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kuberik.com,resources=prometheusalertchecks/finalizers,verbs=update
// +kubebuilder:rbac:groups=kuberik.com,resources=prometheusproviders,verbs=get;list;watch
// +kubebuilder:rbac:groups=kuberik.com,resources=healthchecks,verbs=get;list;watch;create;update;patch;delete

// Reconcile creates or updates the HealthCheck generated for one PrometheusAlertCheck.
func (r *PrometheusAlertCheckReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	pac := &prometheusv1alpha1.PrometheusAlertCheck{}
	if err := r.Get(ctx, req.NamespacedName, pac); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	hc := &rolloutv1alpha1.HealthCheck{ObjectMeta: metav1.ObjectMeta{Name: pac.Name, Namespace: pac.Namespace}}
	// A HealthCheck of that name that something else owns is not ours to rewrite.
	if err := r.Get(ctx, client.ObjectKeyFromObject(hc), hc); err == nil {
		if !metav1.IsControlledBy(hc, pac) {
			log.Info("HealthCheck exists and is not controlled by this PrometheusAlertCheck", "healthCheck", hc.Name)
			return ctrl.Result{}, r.setReady(ctx, pac, metav1.ConditionFalse, "NameConflict",
				fmt.Sprintf("HealthCheck %s exists and is not controlled by this PrometheusAlertCheck", hc.Name), "")
		}
	} else if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	hc = &rolloutv1alpha1.HealthCheck{ObjectMeta: metav1.ObjectMeta{Name: pac.Name, Namespace: pac.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, hc, func() error {
		if err := controllerutil.SetControllerReference(pac, hc, r.Scheme); err != nil {
			return err
		}
		desired := desiredHealthCheck(pac)
		// Labels and annotations are the producer's, wholesale: an entry removed
		// from the PrometheusAlertCheck leaves the HealthCheck.
		hc.Labels = desired.Labels
		hc.Annotations = desired.Annotations
		hc.Spec = desired.Spec
		return nil
	})
	if err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.setReady(ctx, pac, metav1.ConditionTrue, "HealthCheckReady",
		fmt.Sprintf("HealthCheck %s matches the spec", hc.Name), hc.Name)
}

// desiredHealthCheck is the HealthCheck a PrometheusAlertCheck stands for,
// without its owner reference. The class is prometheus-alert, today's, so
// readers of HealthChecks do not change.
func desiredHealthCheck(pac *prometheusv1alpha1.PrometheusAlertCheck) *rolloutv1alpha1.HealthCheck {
	labels, annotations := producer.Metadata(pac.Labels, pac.Annotations)
	if len(labels) == 0 {
		labels = nil
	}
	if len(annotations) == 0 {
		annotations = nil
	}
	class := HealthCheckClassPrometheusAlert
	hc := &rolloutv1alpha1.HealthCheck{}
	hc.Labels, hc.Annotations = labels, annotations
	hc.Spec.Class = &class
	hc.Spec.SourceRef = &rolloutv1alpha1.HealthCheckSourceRef{
		APIVersion: prometheusv1alpha1.GroupVersion.String(), Kind: PrometheusAlertCheckKind, Name: pac.Name,
	}
	hc.Spec.Bake = pac.Spec.Bake.DeepCopy()
	return hc
}

func (r *PrometheusAlertCheckReconciler) setReady(ctx context.Context, pac *prometheusv1alpha1.PrometheusAlertCheck, status metav1.ConditionStatus, reason, msg, hcName string) error {
	before := pac.Status.DeepCopy()
	pac.Status.HealthCheckName = hcName
	meta.SetStatusCondition(&pac.Status.Conditions, metav1.Condition{
		Type: "Ready", Status: status, Reason: reason, Message: msg, ObservedGeneration: pac.Generation,
	})
	if equality.Semantic.DeepEqual(before, &pac.Status) {
		return nil
	}
	return r.Status().Update(ctx, pac)
}

// generatedHealthCheckChanges drops HealthCheck updates that touch only status:
// the generator has nothing to do for them.
func generatedHealthCheckChanges() builder.Predicates {
	return builder.WithPredicates(predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
			!equality.Semantic.DeepEqual(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
			!equality.Semantic.DeepEqual(e.ObjectOld.GetAnnotations(), e.ObjectNew.GetAnnotations()) ||
			!equality.Semantic.DeepEqual(e.ObjectOld.GetOwnerReferences(), e.ObjectNew.GetOwnerReferences())
	}})
}

// SetupWithManager sets up the controller with the Manager.
func (r *PrometheusAlertCheckReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&prometheusv1alpha1.PrometheusAlertCheck{}).
		Owns(&rolloutv1alpha1.HealthCheck{}, generatedHealthCheckChanges()).
		Named("prometheusalertcheck").
		Complete(r)
}
