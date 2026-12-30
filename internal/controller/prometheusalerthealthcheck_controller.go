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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	kuberikcomv1alpha1 "github.com/kuberik/rollout-controller/api/v1alpha1"
	"github.com/kuberik/rollout-controller/pkg/bake"
	obs "github.com/kuberik/rollout-controller/pkg/healthcheck/observation"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	// HealthCheckClassPrometheusAlert is the class for Prometheus alert-based health checks
	HealthCheckClassPrometheusAlert = "prometheus-alert"

	// Annotation keys for Prometheus alert configuration
	AnnotationPrometheusURL               = "healthcheck.kuberik.com/prometheus-url"
	AnnotationPrometheusAlertLabels       = "healthcheck.kuberik.com/prometheus-alert-labels"
	AnnotationPrometheusCredentialsSecret = "healthcheck.kuberik.com/prometheus-credentials-secret"
	AnnotationRequeueInterval             = "healthcheck.kuberik.com/requeue-interval"
	// AnnotationLastScrapeTime is deprecated and no longer written: the window
	// starts at status.lastEvaluatedTime. It is read once as a fallback.
	AnnotationLastScrapeTime = "healthcheck.kuberik.com/last-scrape-time"

	// Secret keys for Prometheus credentials
	SecretKeyToken    = "token"
	SecretKeyUsername = "username"
	SecretKeyPassword = "password"
)

const (
	// minAlertQueryStep and maxAlertQueryStep bound the resolution of the ALERTS
	// range query (see alertQueryStep): as fine as one second for a window of
	// about a minute or less, never coarser than 15s however long the window is.
	// A firing that lasts at least maxAlertQueryStep is always seen.
	minAlertQueryStep = time.Second
	maxAlertQueryStep = 15 * time.Second
	// maxLookBack bounds how far back a window reaches when this controller has
	// no record of its previous poll (after a restart) or has not been able to
	// query for a long time: 24h is 5760 points at maxAlertQueryStep.
	maxLookBack = 24 * time.Hour
)

// prometheusQueryResponse represents the response from the Prometheus query API
type prometheusQueryResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Value  []interface{}     `json:"value"`  // for instant query: [timestamp, value]
			Values [][]interface{}   `json:"values"` // for range query: [[timestamp, value], ...]
		} `json:"result"`
	} `json:"data"`
	Error     string `json:"error"`
	ErrorType string `json:"errorType"`
}

// AlertQuerier is an interface for querying Prometheus alerts
type AlertQuerier interface {
	QueryAlerts(ctx context.Context, prometheusURL, query string, start, end time.Time, auth *prometheusAuth) (*prometheusQueryResponse, error)
}

type prometheusAuth struct {
	Token    string
	Username string
	Password string
}

// DefaultAlertQuerier is the default implementation that calls the real Prometheus API
type DefaultAlertQuerier struct {
	Client *http.Client
}

// QueryAlerts queries the Prometheus range query API for ALERTS
func (q *DefaultAlertQuerier) QueryAlerts(ctx context.Context, prometheusURL, query string, start, end time.Time, auth *prometheusAuth) (*prometheusQueryResponse, error) {
	httpClient := q.Client
	if httpClient == nil {
		httpClient = http.DefaultClient
	}

	u, err := url.Parse(strings.TrimRight(prometheusURL, "/") + "/api/v1/query_range")
	if err != nil {
		return nil, fmt.Errorf("invalid Prometheus URL: %w", err)
	}

	params := url.Values{}
	params.Set("query", query)
	params.Set("end", fmt.Sprintf("%d", end.Unix()))
	stepSeconds := int64(alertQueryStep(start, end) / time.Second)
	params.Set("start", fmt.Sprintf("%d", start.Unix()))
	params.Set("step", fmt.Sprintf("%d", stepSeconds))
	u.RawQuery = params.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	if auth != nil {
		if auth.Token != "" {
			req.Header.Set("Authorization", "Bearer "+auth.Token)
		} else if auth.Username != "" {
			req.SetBasicAuth(auth.Username, auth.Password)
		}
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to query Prometheus: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("prometheus API returned status %d: %s", resp.StatusCode, string(body))
	}

	var result prometheusQueryResponse
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %w", err)
	}

	if result.Status != statusSuccess {
		return nil, fmt.Errorf("prometheus query failed: %s (%s)", result.Error, result.ErrorType)
	}

	return &result, nil
}

// PrometheusAlertHealthCheckReconciler reconciles HealthCheck objects with class "prometheus-alert"
type PrometheusAlertHealthCheckReconciler struct {
	client.Client
	Scheme       *runtime.Scheme
	AlertQuerier AlertQuerier

	// Now is the clock; nil means time.Now.
	Now func() time.Time

	// polled remembers, per check, the end of the last window whose verdict
	// was persisted. The next window starts there, so the look-back covers
	// exactly the time since the previous successful evaluation, however long
	// the check has been steady (a steady check writes no status).
	polled sync.Map // types.NamespacedName -> time.Time
}

func (r *PrometheusAlertHealthCheckReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// lookBackStart is where the window of an evaluation at now begins: the end of
// the previous persisted poll if this controller has one in memory, else
// windowStart (after a restart: the last status write, which is the last time
// anything changed, so nothing since then is unseen), never further back than
// maxLookBack.
func (r *PrometheusAlertHealthCheckReconciler) lookBackStart(hc *kuberikcomv1alpha1.HealthCheck, now time.Time, interval time.Duration) time.Time {
	start := windowStart(hc, now, interval)
	if t, ok := r.polled.Load(client.ObjectKeyFromObject(hc)); ok {
		start = t.(time.Time)
	}
	if floor := now.Add(-maxLookBack); start.Before(floor) {
		start = floor
	}
	return start
}

// recordPoll remembers that the window ending at end was evaluated and its
// verdict persisted. A write that conflicted or failed is not recorded: its
// verdict was thrown away, so the next window must cover it again.
func (r *PrometheusAlertHealthCheckReconciler) recordPoll(hc *kuberikcomv1alpha1.HealthCheck, end time.Time, res ctrl.Result, err error) {
	if err == nil && !res.Requeue { //nolint:staticcheck // SA1019: the reconcile asks for the start over this way
		r.polled.Store(client.ObjectKeyFromObject(hc), end)
	}
}

// +kubebuilder:rbac:groups=kuberik.com,resources=healthchecks,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=kuberik.com,resources=healthchecks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch

// Reconcile fetches alert status from Prometheus and updates the HealthCheck status
func (r *PrometheusAlertHealthCheckReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// Fetch the HealthCheck instance
	healthCheck := &kuberikcomv1alpha1.HealthCheck{}
	if err := r.Get(ctx, req.NamespacedName, healthCheck); err != nil {
		if apierrors.IsNotFound(err) {
			r.polled.Delete(req.NamespacedName)
			return ctrl.Result{}, nil
		}
		log.Error(err, "Failed to get HealthCheck")
		return ctrl.Result{}, err
	}

	// Check if this is a prometheus-alert health check
	if healthCheck.Spec.Class == nil || *healthCheck.Spec.Class != HealthCheckClassPrometheusAlert {
		return ctrl.Result{}, nil
	}

	// A check generated from a PrometheusAlertCheck reads its settings from the
	// producer; everything below is the annotation-driven legacy path.
	if isGenerated(healthCheck) {
		return r.reconcileGenerated(ctx, healthCheck)
	}

	// Get Prometheus URL from annotations
	prometheusURL, err := r.getPrometheusURL(healthCheck)
	if err != nil {
		log.Error(err, "Failed to get Prometheus URL")
		return r.updatePendingStatus(ctx, healthCheck, err.Error(), []observation{}...)
	}

	// Get alert labels from annotations
	alertLabels, err := r.getAlertLabels(healthCheck)
	if err != nil {
		log.Error(err, "Failed to get alert labels")
		return r.updatePendingStatus(ctx, healthCheck, err.Error(), []observation{}...)
	}

	// Get optional credentials
	auth, err := r.getCredentials(ctx, healthCheck)
	if err != nil {
		log.Error(err, "Failed to get Prometheus credentials")
		return r.updatePendingStatus(ctx, healthCheck, fmt.Sprintf("Failed to get credentials: %v", err), []observation{}...)
	}

	// Build the ALERTS query from labels
	query := buildAlertsQuery(alertLabels)

	// Determine time range: from last scrape to now
	now := r.now()
	lastScrape := r.lookBackStart(healthCheck, now, r.getRequeueInterval(healthCheck))

	// Get alert querier
	querier := r.AlertQuerier
	if querier == nil {
		querier = &DefaultAlertQuerier{}
	}

	// Query Prometheus
	result, err := querier.QueryAlerts(ctx, prometheusURL, query, lastScrape, now, auth)
	if err != nil {
		log.Error(err, "Failed to query Prometheus", "query", query)
		errMsg := fmt.Sprintf("Failed to query Prometheus: %v", err)
		return r.updatePendingStatus(ctx, healthCheck, errMsg, []observation{}...)
	}

	// Check if any alert is firing in the range
	healthStatus, message := r.evaluateAlertResult(result, alertLabels)
	ctx = withVerdict(ctx, healthStatus)
	var errAt *time.Time
	healthStatus, message, errAt = withErrorTime(healthStatus, message, activeSeries(result))
	if n := len(activeSeries(result)); n > obs.Max {
		message = fmt.Sprintf("%s (%d alerts, showing %d)", message, n, obs.Max)
	}

	// Observations are best effort: a failing rules lookup or bad annotation
	// degrades them, never the status.
	var snap *alertSnapshot
	if rq, ok := querier.(RuleQuerier); ok {
		if rules, rerr := rq.QueryRules(ctx, prometheusURL, auth); rerr != nil {
			log.Error(rerr, "Failed to query Prometheus rules; observations degrade to ALERTS only")
		} else {
			matched := matchAlerts(rules, alertLabels)
			snap = &matched
		}
	}
	observations, cfgErr := alertObservations(healthCheck.Annotations, alertLabels, snap, result, healthStatus, metav1.NewTime(now))
	if cfgErr != nil {
		log.Error(cfgErr, "Ignoring observation limit annotations")
	}

	log.Info("Evaluated Prometheus alerts",
		"query", query,
		"healthStatus", healthStatus,
		"resultCount", len(result.Data.Result))

	var failures []kuberikcomv1alpha1.HealthCheckFailure
	if healthStatus == kuberikcomv1alpha1.HealthStatusUnhealthy {
		failures = alertFailures(activeSeries(result), alertLabels, healthCheck.Annotations, metav1.NewTime(*errAt))
	}
	res, err := r.updateHealthCheckStatusWithFailures(ctx, healthCheck, healthStatus, message, errAt, failures, observations...)
	r.recordPoll(healthCheck, now, res, err)
	return res, err
}

// getPrometheusURL extracts the Prometheus URL from HealthCheck annotations
func (r *PrometheusAlertHealthCheckReconciler) getPrometheusURL(healthCheck *kuberikcomv1alpha1.HealthCheck) (string, error) {
	if healthCheck.Annotations == nil {
		return "", fmt.Errorf("no annotations found on HealthCheck")
	}

	prometheusURL, exists := healthCheck.Annotations[AnnotationPrometheusURL]
	if !exists || prometheusURL == "" {
		return "", fmt.Errorf("annotation %s not found or empty", AnnotationPrometheusURL)
	}

	return prometheusURL, nil
}

// getAlertLabels extracts alert labels from HealthCheck annotations
// Format: comma-separated key=value pairs, e.g. "alertname=MyAlert,severity=critical"
func (r *PrometheusAlertHealthCheckReconciler) getAlertLabels(healthCheck *kuberikcomv1alpha1.HealthCheck) (map[string]string, error) {
	if healthCheck.Annotations == nil {
		return nil, fmt.Errorf("no annotations found on HealthCheck")
	}

	labelsStr, exists := healthCheck.Annotations[AnnotationPrometheusAlertLabels]
	if !exists || labelsStr == "" {
		return nil, fmt.Errorf("annotation %s not found or empty", AnnotationPrometheusAlertLabels)
	}

	labels := make(map[string]string)
	for _, pair := range strings.Split(labelsStr, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid label format %q, expected key=value", pair)
		}
		labels[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
	}

	if len(labels) == 0 {
		return nil, fmt.Errorf("no valid labels found in %s", AnnotationPrometheusAlertLabels)
	}

	return labels, nil
}

// buildAlertsQuery constructs a PromQL ALERTS query from the given labels
func buildAlertsQuery(labels map[string]string) string {
	parts := make([]string, 0, len(labels))
	for _, k := range sortedLabelKeys(labels) {
		parts = append(parts, fmt.Sprintf(`%s="%s"`, k, labels[k]))
	}
	return fmt.Sprintf("ALERTS{%s}", strings.Join(parts, ","))
}

func sortedLabelKeys(labels map[string]string) []string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// formatAlertLabels renders labels as a sorted, human-readable list such as
// "alertname=HighErrorRate, app=checkout-api" for use in status messages.
func formatAlertLabels(labels map[string]string) string {
	parts := make([]string, 0, len(labels))
	for _, k := range sortedLabelKeys(labels) {
		parts = append(parts, k+"="+labels[k])
	}
	return strings.Join(parts, ", ")
}

// getCredentials retrieves optional Prometheus credentials from a Kubernetes Secret
func (r *PrometheusAlertHealthCheckReconciler) getCredentials(ctx context.Context, healthCheck *kuberikcomv1alpha1.HealthCheck) (*prometheusAuth, error) {
	if healthCheck.Annotations == nil {
		return nil, nil
	}

	secretRef, exists := healthCheck.Annotations[AnnotationPrometheusCredentialsSecret]
	if !exists || secretRef == "" {
		return nil, nil
	}

	// Parse secret reference (format: "name" or "namespace/name")
	secretNamespace := healthCheck.Namespace
	secretName := secretRef
	if parts := strings.Split(secretRef, "/"); len(parts) == 2 {
		secretNamespace = parts[0]
		secretName = parts[1]
	}

	return r.authFromSecret(ctx, secretNamespace, secretName)
}

// authFromSecret reads bearer or basic credentials from a Secret.
func (r *PrometheusAlertHealthCheckReconciler) authFromSecret(ctx context.Context, secretNamespace, secretName string) (*prometheusAuth, error) {
	// Fetch the secret
	secret := &corev1.Secret{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: secretNamespace, Name: secretName}, secret); err != nil {
		return nil, fmt.Errorf("failed to get secret %s/%s: %w", secretNamespace, secretName, err)
	}

	auth := &prometheusAuth{}

	// Check for bearer token
	if token, exists := secret.Data[SecretKeyToken]; exists {
		auth.Token = string(token)
		return auth, nil
	}

	// Check for basic auth
	if username, exists := secret.Data[SecretKeyUsername]; exists {
		auth.Username = string(username)
		if password, exists := secret.Data[SecretKeyPassword]; exists {
			auth.Password = string(password)
		}
		return auth, nil
	}

	return nil, fmt.Errorf("secret %s/%s must contain either %q or %q key", secretNamespace, secretName, SecretKeyToken, SecretKeyUsername)
}

// evaluateAlertResult checks if any alert is firing in the query result
func (r *PrometheusAlertHealthCheckReconciler) evaluateAlertResult(result *prometheusQueryResponse, labels map[string]string) (kuberikcomv1alpha1.HealthStatus, string) {
	if len(result.Data.Result) == 0 {
		return kuberikcomv1alpha1.HealthStatusHealthy, fmt.Sprintf("No alerts firing for %s", formatAlertLabels(labels))
	}

	// The worst state across every series wins, regardless of the order
	// Prometheus lists them in: firing beats pending beats healthy.
	pending := false
	for _, series := range result.Data.Result {
		alertState := series.Metric["alertstate"]
		if alertState == "pending" {
			pending = true
			continue
		}
		if alertState != alertStateFiring {
			continue
		}

		// For range queries, check all values
		for _, values := range series.Values {
			if len(values) >= 2 {
				if valueStr, ok := values[1].(string); ok && valueStr == "1" {
					return kuberikcomv1alpha1.HealthStatusUnhealthy, fmt.Sprintf("Alert firing for %s", formatAlertLabels(labels))
				}
			}
		}

		// For instant queries, check the single value
		if len(series.Value) >= 2 {
			if valueStr, ok := series.Value[1].(string); ok && valueStr == "1" {
				return kuberikcomv1alpha1.HealthStatusUnhealthy, fmt.Sprintf("Alert firing for %s", formatAlertLabels(labels))
			}
		}
	}

	if pending {
		return kuberikcomv1alpha1.HealthStatusPending, fmt.Sprintf("Alert pending for %s", formatAlertLabels(labels))
	}

	return kuberikcomv1alpha1.HealthStatusHealthy, fmt.Sprintf("No alerts firing for %s", formatAlertLabels(labels))
}

// windowStart is where the look-back window begins when this controller has no
// poll in memory: the last status write (status.lastEvaluatedTime). A check that has not been evaluated yet falls back
// to the deprecated last-scrape-time annotation, which is no longer written, and
// then to one interval back.
func windowStart(hc *kuberikcomv1alpha1.HealthCheck, now time.Time, interval time.Duration) time.Time {
	var start time.Time
	switch {
	case hc.Status.LastEvaluatedTime != nil:
		start = hc.Status.LastEvaluatedTime.Time
	default:
		if t, err := time.Parse(time.RFC3339, hc.Annotations[AnnotationLastScrapeTime]); err == nil {
			start = t
		}
	}
	if start.IsZero() {
		start = now.Add(-interval)
	}
	return start
}

// updatePendingStatus marks the HealthCheck Pending: the check could not be evaluated, so it records no failures.
func (r *PrometheusAlertHealthCheckReconciler) updatePendingStatus(ctx context.Context, healthCheck *kuberikcomv1alpha1.HealthCheck, newMessage string, observations ...observation) (ctrl.Result, error) {
	return r.updateHealthCheckStatusWithFailures(ctx, healthCheck, kuberikcomv1alpha1.HealthStatusPending, newMessage, nil, nil, observations...)
}

// updateHealthCheckStatusWithFailures is updateHealthCheckStatus plus the
// firing alerts to record in status.failures. Recorded failures are a witness:
// they are merged, never dropped here (a Healthy or Pending evaluation passes
// none and leaves them untouched).
func (r *PrometheusAlertHealthCheckReconciler) updateHealthCheckStatusWithFailures(ctx context.Context, healthCheck *kuberikcomv1alpha1.HealthCheck, newStatus kuberikcomv1alpha1.HealthStatus, newMessage string, errAt *time.Time, failures []kuberikcomv1alpha1.HealthCheckFailure, observations ...observation) (ctrl.Result, error) {
	return r.writeStatus(ctx, healthCheck, r.getRequeueInterval(healthCheck), newStatus, newMessage, errAt, failures, observations...)
}

// writeStatus records one evaluation. It reads, modifies and writes the whole
// status, so fields it does not own are kept as they were read, and keeps the health
// history through bake.Observe.
func (r *PrometheusAlertHealthCheckReconciler) writeStatus(ctx context.Context, healthCheck *kuberikcomv1alpha1.HealthCheck, requeueAfter time.Duration, newStatus kuberikcomv1alpha1.HealthStatus, newMessage string, errAt *time.Time, failures []kuberikcomv1alpha1.HealthCheckFailure, observations ...observation) (ctrl.Result, error) {
	now := metav1.Now()
	before := healthCheck.Status.DeepCopy()

	// Work on the object we already hold: r.Update refreshed it with the new
	// resourceVersion after the annotation write, whereas re-reading through
	// the cache returns the stale version and the status write conflicts,
	// which retries the reconcile (and the Prometheus query) immediately.
	latest := healthCheck.DeepCopy()

	// Check if status has changed
	statusChanged := latest.Status.Status != newStatus

	// Update status fields
	latest.Status.Status = newStatus
	latest.Status.Message = &newMessage

	// Update LastChangeTime only if status changed
	if statusChanged {
		latest.Status.LastChangeTime = &now
	}

	// lastErrorTime is the time of the error as the inputs give it (never now),
	// and only moves forward: it is a witness that survives recovery.
	if newStatus == kuberikcomv1alpha1.HealthStatusUnhealthy && errAt != nil {
		if t := metav1.NewTime(*errAt); latest.Status.LastErrorTime == nil || t.After(latest.Status.LastErrorTime.Time) {
			latest.Status.LastErrorTime = &t
		}
	}
	// An alert check watches the same alert for ever: no identity, only Unhealthy restarts it.
	floorOnRecovery(&latest.Status, *before, verdictFrom(ctx, newStatus), now.Time, requeueAfter)
	bake.Observe(&latest.Status, verdictFrom(ctx, newStatus), nil, now.Time, latest.CreationTimestamp.Time)
	if len(failures) > 0 {
		latest.Status.Failures = mergeFailures(latest.Status.Failures, failures)
	}

	// A check that could not evaluate passes an empty, non-nil list: it has
	// nothing to observe and must not show the last evaluation's alerts.
	if observations != nil {
		merged, _ := obs.Merge(latest.Status.Observations, obs.Sort(observations))
		latest.Status.Observations = merged
	}

	// There is no periodic stamp. A check writes status only when something really changed, compared with
	// the object as it was read: the generic reconciler's reset for a Rollout's attempt (Pending, "Re-check for ...")
	// differs from any verdict, so it is always overwritten by the next reading. The
	// bookkeeping that moves with every reading (lastEvaluatedTime, lastNotHealthyTime) is written
	// with a real change.
	{
		cur := latest.Status.DeepCopy()
		cur.LastEvaluatedTime = before.LastEvaluatedTime
		cur.LastNotHealthyTime = before.LastNotHealthyTime
		for i := range cur.Failures { // lastSeenTime moves with every reading
			for _, old := range before.Failures {
				if old.Source == cur.Failures[i].Source && old.Kind == cur.Failures[i].Kind {
					cur.Failures[i].LastSeenTime = old.LastSeenTime
				}
			}
		}
		if equality.Semantic.DeepEqual(before, cur) {
			return ctrl.Result{RequeueAfter: requeueAfter}, nil
		}
	}
	latest.Status.LastEvaluatedTime = &now

	// Update the status
	if err := r.Status().Update(ctx, latest); err != nil {
		if apierrors.IsConflict(err) {
			// Written since this reconcile read the check (the generic reconciler's reset for a Rollout's
			// attempt, say): the verdict computed here comes from a reading older than that write and is
			// not merged into the fresh object. The reconcile starts over and queries again.
			return ctrl.Result{Requeue: true}, nil //nolint:staticcheck // SA1019: start over at once, rate limited
		}
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

// getRequeueInterval extracts the requeue interval from HealthCheck annotations
func (r *PrometheusAlertHealthCheckReconciler) getRequeueInterval(healthCheck *kuberikcomv1alpha1.HealthCheck) time.Duration {
	defaultInterval := 30 * time.Second

	if healthCheck.Annotations == nil {
		return defaultInterval
	}

	if intervalStr, exists := healthCheck.Annotations[AnnotationRequeueInterval]; exists {
		if interval, err := time.ParseDuration(intervalStr); err == nil {
			// Ensure minimum interval of 5 seconds
			if interval < 5*time.Second {
				return 5 * time.Second
			}
			return interval
		}
	}

	return defaultInterval
}

// findHealthChecksForSecret maps Secret events to HealthCheck reconciliation requests
func (r *PrometheusAlertHealthCheckReconciler) findHealthChecksForSecret(ctx context.Context, obj client.Object) []reconcile.Request {
	var requests []reconcile.Request

	secret, ok := obj.(*corev1.Secret)
	if !ok {
		return requests
	}

	// List all HealthChecks to find ones that reference this Secret
	healthCheckList := &kuberikcomv1alpha1.HealthCheckList{}
	if err := r.List(ctx, healthCheckList); err != nil {
		logf.FromContext(ctx).Error(err, "failed to list HealthChecks")
		return requests
	}

	for _, healthCheck := range healthCheckList.Items {
		// Check if this is a prometheus-alert health check
		if healthCheck.Spec.Class == nil || *healthCheck.Spec.Class != HealthCheckClassPrometheusAlert {
			continue
		}

		// Check if this HealthCheck references the Secret
		if r.healthCheckReferencesSecret(&healthCheck, secret) {
			requests = append(requests, reconcile.Request{
				NamespacedName: types.NamespacedName{
					Namespace: healthCheck.Namespace,
					Name:      healthCheck.Name,
				},
			})
		}
	}

	return requests
}

// healthCheckReferencesSecret checks if a HealthCheck references a specific Secret
func (r *PrometheusAlertHealthCheckReconciler) healthCheckReferencesSecret(healthCheck *kuberikcomv1alpha1.HealthCheck, secret *corev1.Secret) bool {
	if healthCheck.Annotations == nil {
		return false
	}

	secretRef, exists := healthCheck.Annotations[AnnotationPrometheusCredentialsSecret]
	if !exists {
		return false
	}

	// Parse secret reference
	secretNamespace := healthCheck.Namespace
	secretName := secretRef
	if parts := strings.Split(secretRef, "/"); len(parts) == 2 {
		secretNamespace = parts[0]
		secretName = parts[1]
	}

	return secretNamespace == secret.Namespace && secretName == secret.Name
}

// SetupWithManager sets up the controller with the Manager.
func (r *PrometheusAlertHealthCheckReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&kuberikcomv1alpha1.HealthCheck{}, builder.WithPredicates(obs.IgnoreObservationOnlyUpdates(), ignoreOwnBookkeepingUpdates())).
		Watches(
			&corev1.Secret{},
			handler.EnqueueRequestsFromMapFunc(r.findHealthChecksForSecret),
		).
		Named("prometheusalerthealthcheck").
		Complete(r)
}

// ignoreOwnBookkeepingUpdates drops HealthCheck updates that only touch what
// this controller writes on every poll: status and the last-scrape-time
// annotation. Without it each poll's own writes enqueue the next reconcile
// immediately and requeue-interval is never honoured. Any other change
// (spec, labels, other annotations) still reconciles at once, and so does a
// change of status or message on an already-evaluated check: that is how
// rollout-controller's reset on a new deployment reaches us. (Our own
// transitions pass too, costing one extra poll on a state change.)
func ignoreOwnBookkeepingUpdates() predicate.Predicate {
	strip := func(in map[string]string) map[string]string {
		out := make(map[string]string, len(in))
		for k, v := range in {
			if k != AnnotationLastScrapeTime {
				out[k] = v
			}
		}
		return out
	}
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		if e.ObjectOld == nil || e.ObjectNew == nil {
			return true
		}
		if oldHC, ok := e.ObjectOld.(*kuberikcomv1alpha1.HealthCheck); ok {
			if newHC, ok := e.ObjectNew.(*kuberikcomv1alpha1.HealthCheck); ok && oldHC.Status.Status != "" &&
				(oldHC.Status.Status != newHC.Status.Status || ptr.Deref(oldHC.Status.Message, "") != ptr.Deref(newHC.Status.Message, "")) {
				return true
			}
		}
		return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
			!equality.Semantic.DeepEqual(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
			!equality.Semantic.DeepEqual(strip(e.ObjectOld.GetAnnotations()), strip(e.ObjectNew.GetAnnotations())) ||
			!equality.Semantic.DeepEqual(e.ObjectOld.GetDeletionTimestamp(), e.ObjectNew.GetDeletionTimestamp())
	}}
}

// alertQueryStep is the step of a range query over [start, end]: a sixtieth of
// the window, between one and fifteen seconds. A window of one poll is sampled
// as finely as it always was, and a long window (a restart, a long outage of
// the source) has more points but is capped at 15s, so 24h is 5760 points,
// under Prometheus' limit of 11000 per series.
func alertQueryStep(start, end time.Time) time.Duration {
	step := (end.Sub(start) / 60).Truncate(time.Second)
	return min(max(step, minAlertQueryStep), maxAlertQueryStep)
}
