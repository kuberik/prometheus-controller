package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	prometheusv1alpha1 "github.com/kuberik/prometheus-controller/api/v1alpha1"
	kuberikcomv1alpha1 "github.com/kuberik/rollout-controller/api/v1alpha1"
)

const (
	defaultProviderInterval = 30 * time.Second
	minProviderInterval     = 5 * time.Second
)

// isGenerated says whether the HealthCheck was generated from a PrometheusAlertCheck.
func isGenerated(hc *kuberikcomv1alpha1.HealthCheck) bool {
	ref := hc.Spec.SourceRef
	return ref != nil && ref.Kind == PrometheusAlertCheckKind &&
		strings.HasPrefix(ref.APIVersion, prometheusv1alpha1.GroupVersion.Group+"/")
}

// ActiveAlertQuerier lists the alerts Prometheus currently holds, pending and
// firing, with the time each became active. DefaultAlertQuerier implements it.
type ActiveAlertQuerier interface {
	QueryActiveAlerts(ctx context.Context, prometheusURL string, auth *prometheusAuth) ([]promAlert, error)
}

type promAlertsResponse struct {
	Status string `json:"status"`
	Data   struct {
		Alerts []promAlert `json:"alerts"`
	} `json:"data"`
	Error     string `json:"error"`
	ErrorType string `json:"errorType"`
}

// QueryActiveAlerts reads GET /api/v1/alerts.
func (q *DefaultAlertQuerier) QueryActiveAlerts(ctx context.Context, prometheusURL string, auth *prometheusAuth) ([]promAlert, error) {
	httpClient := q.Client
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	u, err := url.Parse(strings.TrimRight(prometheusURL, "/") + "/api/v1/alerts")
	if err != nil {
		return nil, fmt.Errorf("invalid Prometheus URL: %w", err)
	}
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
		return nil, fmt.Errorf("failed to query Prometheus alerts: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("prometheus alerts API returned status %d: %s", resp.StatusCode, string(body))
	}
	var parsed promAlertsResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("failed to unmarshal alerts response: %w", err)
	}
	if parsed.Status != statusSuccess {
		return nil, fmt.Errorf("prometheus alerts query failed: %s (%s)", parsed.Error, parsed.ErrorType)
	}
	return parsed.Data.Alerts, nil
}

// +kubebuilder:rbac:groups=kuberik.com,resources=prometheusalertchecks,verbs=get;list;watch
// +kubebuilder:rbac:groups=kuberik.com,resources=prometheusproviders,verbs=get;list;watch

// resolveProvider finds the PrometheusProvider a check uses. An explicit
// providerRef wins (its namespace defaults to the check's). Without one the
// provider named "default" is looked up in the check's namespace, then in
// "monitoring".
func (r *PrometheusAlertHealthCheckReconciler) resolveProvider(ctx context.Context, pac *prometheusv1alpha1.PrometheusAlertCheck) (*prometheusv1alpha1.PrometheusProvider, error) {
	get := func(ns, name string) (*prometheusv1alpha1.PrometheusProvider, error) {
		p := &prometheusv1alpha1.PrometheusProvider{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, p); err != nil {
			return nil, err
		}
		return p, nil
	}
	if ref := pac.Spec.ProviderRef; ref != nil {
		ns := ref.Namespace
		if ns == "" {
			ns = pac.Namespace
		}
		p, err := get(ns, ref.Name)
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("PrometheusProvider %s/%s not found", ns, ref.Name)
		}
		return p, err
	}
	namespaces := []string{pac.Namespace}
	if pac.Namespace != prometheusv1alpha1.FallbackProviderNamespace {
		namespaces = append(namespaces, prometheusv1alpha1.FallbackProviderNamespace)
	}
	for _, ns := range namespaces {
		p, err := get(ns, prometheusv1alpha1.DefaultProviderName)
		if err == nil {
			return p, nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
	}
	return nil, fmt.Errorf("no providerRef and no PrometheusProvider %q in namespace %s or %s",
		prometheusv1alpha1.DefaultProviderName, pac.Namespace, prometheusv1alpha1.FallbackProviderNamespace)
}

func providerInterval(p *prometheusv1alpha1.PrometheusProvider) time.Duration {
	if p == nil || p.Spec.Interval == nil || p.Spec.Interval.Duration <= 0 {
		return defaultProviderInterval
	}
	if p.Spec.Interval.Duration < minProviderInterval {
		return minProviderInterval
	}
	return p.Spec.Interval.Duration
}

// reconcileGenerated evaluates a HealthCheck generated from a PrometheusAlertCheck.
//
// Health rules: a pending alert is Pending; a firing alert is Unhealthy with the
// time Prometheus gives for it (its activeAt, or the newest firing sample of the
// window) as lastErrorTime, never now, and the consumer decides by its cutoff
// whether that error is its own; a firing alert with no time is held Pending; a
// named rule that Prometheus has not loaded is Pending with a message, never
// Healthy. The health history (healthySince) is kept
// by bake.Observe in the status writer.
//
//nolint:gocyclo // one evaluation: read, look back, judge, write, in that order
func (r *PrometheusAlertHealthCheckReconciler) reconcileGenerated(ctx context.Context, hc *kuberikcomv1alpha1.HealthCheck) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	interval := defaultProviderInterval
	pending := func(msg string) (ctrl.Result, error) {
		res, err := r.writeStatus(ctx, hc, interval, kuberikcomv1alpha1.HealthStatusPending, msg, nil, nil, []observation{}...)
		return res, err
	}

	pac := &prometheusv1alpha1.PrometheusAlertCheck{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: hc.Namespace, Name: hc.Spec.SourceRef.Name}, pac); err != nil {
		if apierrors.IsNotFound(err) {
			return pending(fmt.Sprintf("PrometheusAlertCheck %s not found", hc.Spec.SourceRef.Name))
		}
		return ctrl.Result{}, err
	}
	provider, err := r.resolveProvider(ctx, pac)
	if err != nil {
		log.Error(err, "Failed to resolve provider")
		return pending(err.Error())
	}
	interval = providerInterval(provider)

	var auth *prometheusAuth
	if ref := provider.Spec.CredentialsRef; ref != nil && ref.Name != "" {
		if auth, err = r.authFromSecret(ctx, provider.Namespace, ref.Name); err != nil {
			return pending(fmt.Sprintf("Failed to get credentials: %v", err))
		}
	}

	selector := map[string]string{}
	for k, v := range pac.Spec.AlertLabels {
		selector[k] = v
	}
	if pac.Spec.Alertname != "" {
		selector[labelAlertName] = pac.Spec.Alertname
	}

	querier := r.AlertQuerier
	if querier == nil {
		querier = &DefaultAlertQuerier{}
	}
	aq, ok := querier.(ActiveAlertQuerier)
	if !ok {
		return pending("The alert querier cannot list active alerts")
	}
	alerts, err := aq.QueryActiveAlerts(ctx, provider.Spec.Address, auth)
	if err != nil {
		log.Error(err, "Failed to query Prometheus alerts")
		return pending(fmt.Sprintf("Failed to query Prometheus: %v", err))
	}

	// The rules tell whether a named rule exists at all (an alert that is not
	// loaded never fires, which is not health) and feed the observations.
	var snap *alertSnapshot
	if rq, ok := querier.(RuleQuerier); ok {
		rules, rerr := rq.QueryRules(ctx, provider.Spec.Address, auth)
		switch {
		case rerr != nil && pac.Spec.Alertname != "":
			return pending(fmt.Sprintf("Cannot check that alert rule %s is loaded: %v", pac.Spec.Alertname, rerr))
		case rerr != nil:
			log.Error(rerr, "Failed to query Prometheus rules; observations degrade to ALERTS only")
		default:
			if pac.Spec.Alertname != "" && !ruleLoaded(rules, pac.Spec.Alertname) {
				return pending(fmt.Sprintf("Alert rule %s is not loaded in Prometheus", pac.Spec.Alertname))
			}
			matched := matchAlerts(rules, selector)
			snap = &matched
		}
	} else if pac.Spec.Alertname != "" {
		return pending(fmt.Sprintf("Cannot check that alert rule %s is loaded", pac.Spec.Alertname))
	}

	// Firing seen anywhere since the last evaluation counts, so an alert that
	// fired and resolved between two polls is not missed. It carries its own
	// sample time; whether it is before the consumer's cutoff is the consumer's
	// call.
	now := r.now()
	windowFrom := r.lookBackStart(hc, now, interval)
	var windowFiring []promAlert
	if windowFrom.Before(now) {
		ranged, qerr := querier.QueryAlerts(ctx, provider.Spec.Address, buildAlertsQuery(selector), windowFrom, now, auth)
		if qerr != nil {
			log.Error(qerr, "Failed to query Prometheus ALERTS history")
			return pending(fmt.Sprintf("Failed to query Prometheus: %v", qerr))
		}
		for _, s := range activeSeries(ranged) {
			if s.firing {
				windowFiring = append(windowFiring, promAlert{Labels: s.labels, State: alertStateFiring, ActiveAt: s.at})
			}
		}
	}

	var firing, pendingAlerts []promAlert
	for _, a := range alerts {
		if !labelsContain(a.Labels, selector) {
			continue
		}
		switch a.State {
		case alertStateFiring:
			firing = append(firing, a)
		case alertStatePending:
			pendingAlerts = append(pendingAlerts, a)
		}
	}

	// A firing series from the window that the alerts API does not list any more
	// (it resolved) still counts.
	for _, w := range windowFiring {
		if !containsLabels(firing, w.Labels) {
			firing = append(firing, w)
		}
	}

	failingResult := alertsResult(firing, pendingAlerts)
	status, message := r.evaluateAlertResult(failingResult, selector)
	ctx = withVerdict(ctx, status) // bake.Observe is told the verdict, also when it is held Pending below
	var errAt *time.Time
	status, message, errAt = withErrorTime(status, message, activeSeries(failingResult))
	if n := len(activeSeries(failingResult)); n > 16 {
		message = fmt.Sprintf("%s (%d alerts)", message, n)
	}

	nowT := metav1.Now()
	observations, cfgErr := alertObservations(observationAnnotations(hc, pac), selector, snap,
		failingResult, status, nowT)
	if cfgErr != nil {
		log.Error(cfgErr, "Ignoring observation settings")
	}
	var failures []kuberikcomv1alpha1.HealthCheckFailure
	if status == kuberikcomv1alpha1.HealthStatusUnhealthy {
		failures = alertFailures(activeSeries(failingResult), selector, hc.Annotations, metav1.NewTime(*errAt))
	}
	res, err := r.writeStatus(ctx, hc, interval, status, message, errAt, failures, observations...)
	r.recordPoll(hc, now, res, err)
	return res, err
}

func containsLabels(list []promAlert, labels map[string]string) bool {
	for _, a := range list {
		if len(a.Labels) == len(labels) && labelsContain(a.Labels, labels) {
			return true
		}
	}
	return false
}

func ruleLoaded(rules []promRule, name string) bool {
	for _, r := range rules {
		if r.Name == name {
			return true
		}
	}
	return false
}

// observationAnnotations is the check's annotations with spec.observation laid
// over the observation-* annotations it replaces.
func observationAnnotations(hc *kuberikcomv1alpha1.HealthCheck, pac *prometheusv1alpha1.PrometheusAlertCheck) map[string]string {
	out := map[string]string{}
	for k, v := range hc.Annotations {
		out[k] = v
	}
	if o := pac.Spec.Observation; o != nil {
		set := func(key, v string) {
			if v != "" {
				out[key] = v
			}
		}
		set(AnnotationObservationName, o.Name)
		set(AnnotationObservationLimit, o.Limit)
		set(AnnotationObservationDirection, o.Direction)
		set(AnnotationObservationUnit, o.Unit)
	}
	return out
}

// alertsResult renders alerts as the ALERTS-series response the shared
// evaluation and failure code reads.
func alertsResult(firing, pending []promAlert) *prometheusQueryResponse {
	type series struct {
		Metric map[string]string `json:"metric"`
		Value  []interface{}     `json:"value"`
	}
	var all []series
	add := func(list []promAlert, state string) {
		for _, a := range list {
			m := map[string]string{}
			for k, v := range a.Labels {
				m[k] = v
			}
			m["alertstate"] = state
			ts := float64(0)
			if a.ActiveAt != nil {
				ts = float64(a.ActiveAt.UnixNano()) / 1e9
			}
			all = append(all, series{Metric: m, Value: []interface{}{ts, "1"}})
		}
	}
	add(firing, alertStateFiring)
	add(pending, alertStatePending)
	raw, _ := json.Marshal(map[string]interface{}{"status": "success", "data": map[string]interface{}{"resultType": "vector", "result": all}})
	out := &prometheusQueryResponse{}
	_ = json.Unmarshal(raw, out)
	return out
}

// withErrorTime turns an Unhealthy verdict into the error time it reports. The
// time comes from the alerts themselves; when none of the firing alerts carries
// one the check is held Pending instead, because an error time is never "now".
func withErrorTime(status kuberikcomv1alpha1.HealthStatus, message string, series []alertSeries) (kuberikcomv1alpha1.HealthStatus, string, *time.Time) {
	if status != kuberikcomv1alpha1.HealthStatusUnhealthy {
		return status, message, nil
	}
	t, ok := errorTime(series)
	if !ok {
		return kuberikcomv1alpha1.HealthStatusPending, message + " (no time reported for it yet, holding)", nil
	}
	return status, message, &t
}

type verdictCtxKey struct{}

// withVerdict carries the provider's own verdict to the status writer: a firing alert with
// no time is written Pending (no error time is invented) but is still a failure for the
// clock, which it ends (bake.Observe).
func withVerdict(ctx context.Context, v kuberikcomv1alpha1.HealthStatus) context.Context {
	return context.WithValue(ctx, verdictCtxKey{}, v)
}

func verdictFrom(ctx context.Context, written kuberikcomv1alpha1.HealthStatus) kuberikcomv1alpha1.HealthStatus {
	if v, ok := ctx.Value(verdictCtxKey{}).(kuberikcomv1alpha1.HealthStatus); ok {
		return v
	}
	return written
}
