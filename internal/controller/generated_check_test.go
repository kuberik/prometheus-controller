package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	prometheusv1alpha1 "github.com/kuberik/prometheus-controller/api/v1alpha1"
	rolloutv1alpha1 "github.com/kuberik/rollout-controller/api/v1alpha1"
	"github.com/kuberik/rollout-controller/pkg/bake"
)

func newNamespace(prefix string) string {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: prefix}}
	Expect(k8sClient.Create(context.Background(), ns)).To(Succeed())
	return ns.Name
}

var _ = Describe("PrometheusAlertCheck generator", func() {
	var (
		ctx = context.Background()
		ns  string
		r   *PrometheusAlertCheckReconciler
	)

	BeforeEach(func() {
		ns = newNamespace("gen-")
		r = &PrometheusAlertCheckReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
	})

	newCheck := func(name string) *prometheusv1alpha1.PrometheusAlertCheck {
		pac := &prometheusv1alpha1.PrometheusAlertCheck{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns,
				Labels: map[string]string{"app": "api"},
				Annotations: map[string]string{"kuberik.com/severity": "Warning",
					"kubectl.kubernetes.io/last-applied-configuration": "{}",
					"kustomize.toolkit.fluxcd.io/checksum":             "abc"}},
			Spec: prometheusv1alpha1.PrometheusAlertCheckSpec{
				Alertname:   "ApiErrorRate",
				AlertLabels: map[string]string{"service": "api"},
				Bake: &rolloutv1alpha1.BakeSpec{
					Time:    &metav1.Duration{Duration: 30 * time.Minute},
					MinTime: &metav1.Duration{Duration: 15 * time.Minute},
				},
			},
		}
		Expect(k8sClient.Create(ctx, pac)).To(Succeed())
		return pac
	}
	reconcileCheck := func(name string) {
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: ns}})
		Expect(err).NotTo(HaveOccurred())
	}
	getHC := func(name string) *rolloutv1alpha1.HealthCheck {
		hc := &rolloutv1alpha1.HealthCheck{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, hc)).To(Succeed())
		return hc
	}

	It("creates a prometheus-alert HealthCheck with sourceRef, owner, the producer's labels and annotations (not bookkeeping keys) and bake", func() {
		pac := newCheck("api-errors")
		reconcileCheck("api-errors")

		hc := getHC("api-errors")
		Expect(*hc.Spec.Class).To(Equal("prometheus-alert"))
		Expect(hc.Spec.SourceRef).To(Equal(&rolloutv1alpha1.HealthCheckSourceRef{
			APIVersion: "kuberik.com/v1alpha1", Kind: "PrometheusAlertCheck", Name: "api-errors",
		}))
		Expect(hc.Labels).To(Equal(map[string]string{"app": "api"}))
		Expect(hc.Annotations).To(HaveKeyWithValue("kuberik.com/severity", "Warning"))
		Expect(hc.Annotations).NotTo(HaveKey("kubectl.kubernetes.io/last-applied-configuration"))
		Expect(hc.Annotations).NotTo(HaveKey("kustomize.toolkit.fluxcd.io/checksum"))
		Expect(hc.Spec.Bake.Time.Duration).To(Equal(30 * time.Minute))
		Expect(hc.Spec.Bake.MinTime.Duration).To(Equal(15 * time.Minute))
		Expect(metav1.IsControlledBy(hc, pac)).To(BeTrue())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "api-errors", Namespace: ns}, pac)).To(Succeed())
		Expect(pac.Status.HealthCheckName).To(Equal("api-errors"))
		Expect(pac.Status.Conditions).To(HaveLen(1))
		Expect(pac.Status.Conditions[0].Status).To(Equal(metav1.ConditionTrue))
	})

	It("syncs labels, annotations and bake on every reconcile", func() {
		pac := newCheck("sync")
		reconcileCheck("sync")

		// The evaluator writes its bookkeeping annotation on the generated check.
		hc := getHC("sync")
		hc.Annotations["stray"] = "x"
		Expect(k8sClient.Update(ctx, hc)).To(Succeed())

		Expect(k8sClient.Get(ctx, client_key(ns, "sync"), pac)).To(Succeed())
		pac.Labels = map[string]string{"tier": "web"}
		pac.Annotations = nil
		pac.Spec.Bake.Time = &metav1.Duration{Duration: time.Hour}
		Expect(k8sClient.Update(ctx, pac)).To(Succeed())
		reconcileCheck("sync")

		hc = getHC("sync")
		Expect(hc.Labels).To(Equal(map[string]string{"tier": "web"}))
		Expect(hc.Annotations).NotTo(HaveKey("stray"))
		Expect(hc.Annotations).NotTo(HaveKey("kuberik.com/severity"))
		Expect(hc.Spec.Bake.Time.Duration).To(Equal(time.Hour))
	})

	It("does not rewrite a HealthCheck it does not control, and says NameConflict", func() {
		Expect(k8sClient.Create(ctx, &rolloutv1alpha1.HealthCheck{
			ObjectMeta: metav1.ObjectMeta{Name: "taken", Namespace: ns, Labels: map[string]string{"mine": "yes"}},
			Spec:       rolloutv1alpha1.HealthCheckSpec{Class: ptr.To("kustomization")},
		})).To(Succeed())
		pac := newCheck("taken")
		reconcileCheck("taken")

		hc := getHC("taken")
		Expect(*hc.Spec.Class).To(Equal("kustomization"))
		Expect(hc.Labels).To(Equal(map[string]string{"mine": "yes"}))
		Expect(k8sClient.Get(ctx, client_key(ns, "taken"), pac)).To(Succeed())
		Expect(pac.Status.Conditions[0].Status).To(Equal(metav1.ConditionFalse))
		Expect(pac.Status.Conditions[0].Reason).To(Equal("NameConflict"))
	})

	It("requires alertname or alertLabels", func() {
		err := k8sClient.Create(ctx, &prometheusv1alpha1.PrometheusAlertCheck{
			ObjectMeta: metav1.ObjectMeta{Name: "empty", Namespace: ns},
		})
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
	})
})

func client_key(ns, name string) types.NamespacedName {
	return types.NamespacedName{Namespace: ns, Name: name}
}

// fakeProm serves /api/v1/alerts and /api/v1/rules from mutable fixtures.
type fakeProm struct {
	*httptest.Server
	mu     sync.Mutex
	alerts string
	rules  string
	// ranged is the ALERTS query_range result, a list of series JSON. Samples
	// outside the queried [start, end] are dropped, as Prometheus does.
	ranged []string
	// firings are ALERTS firing intervals [from, to): the query_range answer has
	// a sample at every step of the queried grid (start, start+step, ...) inside one.
	firings []firingInterval
	queries []rangeQuery
}

type firingInterval struct{ from, to time.Time }

// rangeQuery is one query_range request as the fake saw it.
type rangeQuery struct {
	start, end time.Time
	step       time.Duration
}

func (f *fakeProm) rangeAnswer(req *http.Request) string {
	q := req.URL.Query()
	sec := func(k string) int64 { n, _ := strconv.ParseInt(q.Get(k), 10, 64); return n }
	start, end, step := time.Unix(sec("start"), 0), time.Unix(sec("end"), 0), time.Duration(sec("step"))*time.Second
	f.queries = append(f.queries, rangeQuery{start, end, step})
	var out []string
	for _, raw := range f.ranged {
		var s struct {
			Metric map[string]string `json:"metric"`
			Values [][]any           `json:"values"`
		}
		_ = json.Unmarshal([]byte(raw), &s)
		var kept [][]any
		for _, v := range s.Values {
			if ts := int64(v[0].(float64)); ts >= start.Unix() && ts <= end.Unix() {
				kept = append(kept, v)
			}
		}
		if len(kept) > 0 {
			b, _ := json.Marshal(map[string]any{"metric": s.Metric, "values": kept})
			out = append(out, string(b))
		}
	}
	if len(f.firings) > 0 && step > 0 {
		var kept [][]any
		for t := start; !t.After(end); t = t.Add(step) {
			for _, fi := range f.firings {
				if !t.Before(fi.from) && t.Before(fi.to) {
					kept = append(kept, []any{t.Unix(), "1"})
					break
				}
			}
		}
		if len(kept) > 0 {
			b, _ := json.Marshal(map[string]any{
				"metric": map[string]string{"alertname": "ApiErrorRate", "service": "api", "severity": "critical", "alertstate": "firing"},
				"values": kept})
			out = append(out, string(b))
		}
	}
	return strings.Join(out, ",")
}

// addFiring makes the fake report ALERTS firing from from until to (exclusive).
func (f *fakeProm) addFiring(from, to time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.firings = append(f.firings, firingInterval{from, to})
}

func (f *fakeProm) rangeQueries() []rangeQuery {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]rangeQuery(nil), f.queries...)
}

func newFakeProm() *fakeProm {
	f := &fakeProm{
		alerts: `{"status":"success","data":{"alerts":[]}}`,
		rules:  ruleListJSON("ApiErrorRate"),
	}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api/v1/alerts":
			_, _ = fmt.Fprint(w, f.alerts)
		case "/api/v1/rules":
			_, _ = fmt.Fprint(w, f.rules)
		case "/api/v1/query_range":
			_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[`+f.rangeAnswer(req)+`]}}`)
		default:
			http.Error(w, "unexpected "+req.URL.Path, http.StatusInternalServerError)
		}
	}))
	return f
}

func (f *fakeProm) setAlerts(alerts ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	body := ""
	for i, a := range alerts {
		if i > 0 {
			body += ","
		}
		body += a
	}
	f.alerts = `{"status":"success","data":{"alerts":[` + body + `]}}`
}

func (f *fakeProm) setRange(series ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ranged = append([]string(nil), series...)
	f.firings = nil
}

// rangeFiringAt is an ALERTS range series that fired, with its sample time.
func rangeFiringAt(t time.Time) string {
	return fmt.Sprintf(`{"metric":{"alertname":"ApiErrorRate","service":"api","severity":"critical","alertstate":"firing"},"values":[[%d,"1"]]}`, t.Unix())
}

func ruleListJSON(names ...string) string {
	rules := ""
	for i, n := range names {
		if i > 0 {
			rules += ","
		}
		rules += fmt.Sprintf(`{"name":%q,"query":"rate(errors[5m]) > 0.05","type":"alerting","labels":{"service":"api"},"alerts":[]}`, n)
	}
	return `{"status":"success","data":{"groups":[{"rules":[` + rules + `]}]}}`
}

func alertJSON(state string, activeAt time.Time) string {
	return fmt.Sprintf(`{"labels":{"alertname":"ApiErrorRate","service":"api","severity":"critical"},"state":%q,"activeAt":%q,"value":"1.2e-01"}`,
		state, activeAt.UTC().Format(time.RFC3339))
}

var _ = Describe("PrometheusAlertCheck evaluation", func() {
	var (
		ctx  = context.Background()
		ns   string
		prom *fakeProm
		rec  *PrometheusAlertHealthCheckReconciler
		pac  *prometheusv1alpha1.PrometheusAlertCheck
	)

	makeProvider := func(namespace, name string, interval time.Duration) {
		Expect(k8sClient.Create(ctx, &prometheusv1alpha1.PrometheusProvider{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec: prometheusv1alpha1.PrometheusProviderSpec{
				Address:  prom.URL,
				Interval: &metav1.Duration{Duration: interval},
			},
		})).To(Succeed())
	}

	// makeCheck creates the PrometheusAlertCheck and its generated HealthCheck.
	makeCheck := func(spec prometheusv1alpha1.PrometheusAlertCheckSpec) *rolloutv1alpha1.HealthCheck {
		pac = &prometheusv1alpha1.PrometheusAlertCheck{ObjectMeta: metav1.ObjectMeta{Name: "api-errors", Namespace: ns}, Spec: spec}
		Expect(k8sClient.Create(ctx, pac)).To(Succeed())
		gen := &PrometheusAlertCheckReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := gen.Reconcile(ctx, reconcile.Request{NamespacedName: client_key(ns, pac.Name)})
		Expect(err).NotTo(HaveOccurred())
		hc := &rolloutv1alpha1.HealthCheck{}
		Expect(k8sClient.Get(ctx, client_key(ns, pac.Name), hc)).To(Succeed())
		return hc
	}
	evaluate := func() (*rolloutv1alpha1.HealthCheck, reconcile.Result) {
		res, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: client_key(ns, "api-errors")})
		Expect(err).NotTo(HaveOccurred())
		hc := &rolloutv1alpha1.HealthCheck{}
		Expect(k8sClient.Get(ctx, client_key(ns, "api-errors"), hc)).To(Succeed())
		return hc, res
	}
	baseSpec := func() prometheusv1alpha1.PrometheusAlertCheckSpec {
		return prometheusv1alpha1.PrometheusAlertCheckSpec{Alertname: "ApiErrorRate", AlertLabels: map[string]string{"service": "api"}}
	}

	BeforeEach(func() {
		ns = newNamespace("eval-")
		prom = newFakeProm()
		rec = &PrometheusAlertHealthCheckReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), AlertQuerier: &DefaultAlertQuerier{}}
		makeProvider(ns, "default", 45*time.Second)
	})
	AfterEach(func() { prom.Close() })

	It("is Healthy when the rule is loaded and nothing is active, and stamps lastEvaluatedTime", func() {
		makeCheck(baseSpec())
		hc, res := evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
		Expect(hc.Status.LastEvaluatedTime).NotTo(BeNil())
		Expect(res.RequeueAfter).To(Equal(45 * time.Second))
	})

	// A bake judges the check from its status alone, with the cutoff of the
	// consumer (the deploy or retry that began the attempt).
	judge := func(hc *rolloutv1alpha1.HealthCheck, cutoff time.Time) bake.Result {
		return bake.Evaluate(hc.Status, &rolloutv1alpha1.BakeSpec{Time: &metav1.Duration{Duration: time.Minute}}, cutoff, nil, time.Now())
	}
	recent := func(d time.Duration) time.Time { return time.Now().Add(d).Truncate(time.Second) }

	// No periodic stamp. A steady check writes nothing; a request is answered by the generic
	// reconciler (Pending, then a marker) and the provider just overwrites the Pending as always.
	It("a steady check writes once and then never: Healthy, Pending and firing alike", func() {
		makeCheck(baseSpec())
		count := func(setup func(), n int) int {
			setup()
			writes, rv := 0, ""
			for i := 0; i < n; i++ {
				time.Sleep(1100 * time.Millisecond) // a write of the same status in the same second would be a no-op
				hc, _ := evaluate()
				if hc.ResourceVersion != rv {
					writes++
					rv = hc.ResourceVersion
				}
			}
			return writes
		}
		Expect(count(func() {}, 4)).To(Equal(1), "Healthy: the first reading only")
		Expect(count(func() { prom.setAlerts(alertJSON("pending", time.Now().Add(-time.Minute))) }, 4)).To(Equal(1), "Pending: the transition only")
		fired := recent(-time.Second)
		Expect(count(func() { prom.setAlerts(alertJSON("firing", fired)) }, 4)).To(Equal(1), "firing: the transition only (the same evidence is not news)")
	})

	It("rewrites the generic reconciler's reset with its verdict, history intact", func() {
		makeCheck(baseSpec())
		hc, _ := evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
		since := hc.Status.HealthySince.DeepCopy()
		By("the generic reconciler resets the check for a Rollout's attempt: Pending, nothing else")
		msg := rolloutv1alpha1.ResetMessagePrefix + "ns/app attempt 1"
		hc.Status.Status, hc.Status.Message = rolloutv1alpha1.HealthStatusPending, &msg
		entries := []rolloutv1alpha1.ObservedRollout{{Namespace: "ns", Name: "app", DeploymentID: 3, Attempt: 1}}
		hc.Status.ObservedRollouts = entries
		Expect(k8sClient.Status().Update(ctx, hc)).To(Succeed())
		hc, _ = evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy), "the provider's normal pass rewrote it")
		Expect(*hc.Status.Message).NotTo(HavePrefix(rolloutv1alpha1.ResetMessagePrefix))
		Expect(hc.Status.HealthySince).To(Equal(since))
		Expect(hc.Status.ObservedRollouts).To(Equal(entries), "the provider's write kept the entries")
		Expect(hc.Status.LastEvaluatedTime.Time).To(BeTemporally(">=", since.Time), "the provider wrote the reading and dated it")
	})

	// A reset that lands between the provider's evaluation and its write must not be
	// answered with the verdict computed before it. The write conflicts; the reconcile starts over.
	It("a status write that conflicts evaluates again: the verdict computed before the reset is not written", func() {
		makeCheck(baseSpec())
		hc, _ := evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
		fired := recent(-time.Second)
		prom.setAlerts(alertJSON("firing", fired))
		raced := false
		rec.AlertQuerier = &afterQuery{DefaultAlertQuerier: &DefaultAlertQuerier{}, after: func() {
			if raced {
				return
			}
			raced = true
			cur := &rolloutv1alpha1.HealthCheck{}
			Expect(k8sClient.Get(ctx, client_key(ns, "api-errors"), cur)).To(Succeed())
			msg := rolloutv1alpha1.ResetMessagePrefix + "ns/app attempt 2"
			cur.Status.Status, cur.Status.Message = rolloutv1alpha1.HealthStatusPending, &msg
			cur.Status.ObservedRollouts = []rolloutv1alpha1.ObservedRollout{{Namespace: "ns", Name: "app", DeploymentID: 3, Attempt: 2}}
			Expect(k8sClient.Status().Update(ctx, cur)).To(Succeed())
			prom.setAlerts() // the source moved on after the evaluation about to be written
		}}
		res, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: client_key(ns, "api-errors")})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.Requeue).To(BeTrue(), "start over") //nolint:staticcheck // SA1019
		cur := &rolloutv1alpha1.HealthCheck{}
		Expect(k8sClient.Get(ctx, client_key(ns, "api-errors"), cur)).To(Succeed())
		Expect(cur.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusPending), "the reset stands: the pre-reset verdict was not written")
		Expect(cur.Status.LastErrorTime).To(BeNil())
		hc, _ = evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy), "the next write is from a new evaluation")
		Expect(hc.Status.ObservedRollouts).To(HaveLen(1))
	})

	It("takes the error time of a firing that resolved between two polls from its sample", func() {
		makeCheck(baseSpec())
		at := recent(-20 * time.Second)
		prom.setRange(rangeFiringAt(at)) // alerts API lists nothing: it already resolved
		hc, _ := evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusUnhealthy))
		Expect(hc.Status.LastErrorTime.Time.UTC()).To(Equal(at.UTC()))
		Expect(hc.Status.Failures).To(HaveLen(1))
		Expect(hc.Status.Failures[0].FirstSeenTime.Time.UTC()).To(Equal(at.UTC()))
		Expect(hc.Status.Failures[0].LastSeenTime).NotTo(BeNil(), "lastSeenTime: still present in this reading")
	})

	It("holds a pending alert as Pending", func() {
		makeCheck(baseSpec())
		prom.setAlerts(alertJSON("pending", time.Now()))
		hc, _ := evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusPending))
		Expect(*hc.Status.Message).To(ContainSubstring("pending"))
		Expect(hc.Status.LastErrorTime).To(BeNil())
	})

	It("fails a firing alert that became active after the cutoff, with a failure record", func() {
		makeCheck(baseSpec())
		cutoff := recent(-time.Minute)
		activeAt := cutoff.Add(5 * time.Second)
		prom.setAlerts(alertJSON("firing", activeAt))
		hc, _ := evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusUnhealthy))
		Expect(hc.Status.LastErrorTime.Time.UTC()).To(Equal(activeAt.UTC()))
		Expect(hc.Status.Failures).To(HaveLen(1))
		Expect(hc.Status.Failures[0].Kind).To(Equal(rolloutv1alpha1.FailureKindAlert))
		res := judge(hc, cutoff)
		Expect(res.Failed).To(BeTrue(), res.Reason)
	})

	It("reports an alert firing since before the cutoff Unhealthy with its own time, which does not fail the consumer", func() {
		makeCheck(baseSpec())
		cutoff := recent(-time.Minute)
		// Fired less than bake.DefaultUnhealthyTimeout before now: an alert still firing
		// from before the cutoff gets that long to resolve before the consumer fails it
		// TimedOut (rollout-controller 208c770), so the cases below judge it inside.
		activeAt := recent(-5 * time.Minute)
		prom.setAlerts(alertJSON("firing", activeAt))
		prom.setRange(rangeFiringAt(activeAt)) // the window also sees it: one failure, not two
		hc, _ := evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusUnhealthy))
		Expect(hc.Status.LastErrorTime.Time.UTC()).To(Equal(activeAt.UTC()))
		Expect(hc.Status.Failures).To(HaveLen(1))

		res := judge(hc, cutoff)
		Expect(res.Failed).To(BeFalse(), res.Reason)
		Expect(res.Baked).To(BeFalse())
		// The same alert is this attempt's error for a consumer whose cutoff is earlier.
		Expect(judge(hc, activeAt.Add(-time.Minute)).Failed).To(BeTrue())
		// Exactly at the cutoff is not after it.
		Expect(judge(hc, activeAt).Failed).To(BeFalse())

		// Once it resolves the check is Healthy again and starts its healthy run.
		prom.setAlerts()
		prom.setRange()
		hc, _ = evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
		Expect(hc.Status.HealthySince).NotTo(BeNil())
		Expect(hc.Status.LastErrorTime.Time.UTC()).To(Equal(activeAt.UTC()), "the witness survives recovery")
	})

	It("never stamps now as the error time: an error time comes from the inputs", func() {
		makeCheck(baseSpec())
		long := recent(-3 * time.Hour)
		prom.setAlerts(alertJSON("firing", long))
		hc, _ := evaluate()
		Expect(hc.Status.LastErrorTime.Time.UTC()).To(Equal(long.UTC()))
		Expect(time.Since(hc.Status.LastErrorTime.Time)).To(BeNumerically(">", 2*time.Hour))
		Expect(hc.Status.Failures[0].FirstSeenTime.Time.UTC()).To(Equal(long.UTC()))

		// A later evaluation of the same alert does not move it to now.
		hc, _ = evaluate()
		Expect(hc.Status.LastErrorTime.Time.UTC()).To(Equal(long.UTC()))
	})

	It("a firing alert with no activeAt ends the run of health, though it is stored Pending", func() {
		makeCheck(baseSpec())
		hc, _ := evaluate()
		Expect(hc.Status.HealthySince).NotTo(BeNil())
		prom.mu.Lock()
		prom.alerts = `{"status":"success","data":{"alerts":[{"labels":{"alertname":"ApiErrorRate","service":"api"},"state":"firing","value":"1"}]}}`
		prom.mu.Unlock()
		hc, _ = evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusPending))
		Expect(hc.Status.LastErrorTime).To(BeNil())
		Expect(hc.Status.HealthySince).To(BeNil())
	})

	It("holds Pending, with no error time, a firing alert that has no activeAt", func() {
		makeCheck(baseSpec())
		prom.mu.Lock()
		prom.alerts = `{"status":"success","data":{"alerts":[{"labels":{"alertname":"ApiErrorRate","service":"api"},"state":"firing","value":"1"}]}}`
		prom.mu.Unlock()
		hc, _ := evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusPending))
		Expect(hc.Status.LastErrorTime).To(BeNil())
		Expect(hc.Status.Failures).To(BeEmpty())
		Expect(*hc.Status.Message).To(ContainSubstring("no time"))
	})

	It("leaves healthySince alone on Pending, and Unhealthy clears it", func() {
		makeCheck(baseSpec())
		hc, _ := evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
		Expect(hc.Status.HealthySince).NotTo(BeNil())
		since := hc.Status.HealthySince.DeepCopy()

		prom.setAlerts(alertJSON("pending", time.Now()))
		hc, _ = evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusPending))
		Expect(hc.Status.HealthySince).To(Equal(since))

		prom.setAlerts()
		hc, _ = evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
		Expect(hc.Status.HealthySince).To(Equal(since))

		prom.setAlerts(alertJSON("firing", recent(-time.Second)))
		hc, _ = evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusUnhealthy))
		Expect(hc.Status.HealthySince).To(BeNil())
	})

	It("leaves healthySince alone on an unloaded rule", func() {
		makeCheck(baseSpec())
		hc, _ := evaluate()
		since := hc.Status.HealthySince.DeepCopy()
		prom.mu.Lock()
		prom.rules = ruleListJSON("SomethingElse")
		prom.mu.Unlock()
		hc, _ = evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusPending))
		Expect(hc.Status.HealthySince).To(Equal(since))
		Expect(hc.Status.LastErrorTime).To(BeNil())
	})

	It("is Pending, never Healthy, when the named rule is not loaded", func() {
		makeCheck(baseSpec())
		prom.mu.Lock()
		prom.rules = ruleListJSON("SomethingElse")
		prom.mu.Unlock()
		hc, _ := evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusPending))
		Expect(*hc.Status.Message).To(ContainSubstring("ApiErrorRate is not loaded"))
	})

	It("does not need a loaded rule when only labels select the alert", func() {
		makeCheck(prometheusv1alpha1.PrometheusAlertCheckSpec{AlertLabels: map[string]string{"service": "api"}})
		prom.mu.Lock()
		prom.rules = ruleListJSON()
		prom.mu.Unlock()
		hc, _ := evaluate()
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
	})

	It("takes spec.observation over the annotations", func() {
		spec := baseSpec()
		spec.Observation = &prometheusv1alpha1.ObservationSpec{Limit: "0.05", Direction: "Above", Unit: "Ratio"}
		makeCheck(spec)
		prom.setAlerts(alertJSON("firing", time.Now().Add(5*time.Second)))
		prom.mu.Lock()
		prom.rules = `{"status":"success","data":{"groups":[{"rules":[{"name":"ApiErrorRate","query":"a > 1 and b > 2","type":"alerting","labels":{"service":"api"},"alerts":[{"labels":{"alertname":"ApiErrorRate","service":"api","severity":"critical"},"state":"firing","value":"1.2e-01"}]}]}]}}`
		prom.mu.Unlock()
		hc, _ := evaluate()
		Expect(hc.Status.Observations).NotTo(BeEmpty())
		o := hc.Status.Observations[0]
		Expect(o.Limit).To(Equal("0.05"))
		Expect(o.Unit).To(Equal("Ratio"))
	})

	Describe("provider lookup", func() {
		It("uses an explicit providerRef, in the check's namespace by default", func() {
			makeProvider(ns, "other", 10*time.Second)
			spec := baseSpec()
			spec.ProviderRef = &prometheusv1alpha1.ProviderRef{Name: "other"}
			makeCheck(spec)
			_, res := evaluate()
			Expect(res.RequeueAfter).To(Equal(10 * time.Second))
		})

		It("falls back to default in the check's namespace before monitoring", func() {
			p, err := rec.resolveProvider(ctx, &prometheusv1alpha1.PrometheusAlertCheck{ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: ns}})
			Expect(err).NotTo(HaveOccurred())
			Expect(p.Namespace).To(Equal(ns))
		})

		It("falls back to default in monitoring when the namespace has none", func() {
			err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "monitoring"}})
			if err != nil {
				Expect(apierrors.IsAlreadyExists(err)).To(BeTrue())
			}
			shared := &prometheusv1alpha1.PrometheusProvider{
				ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "monitoring"},
				Spec:       prometheusv1alpha1.PrometheusProviderSpec{Address: prom.URL},
			}
			if err := k8sClient.Create(ctx, shared); err != nil {
				Expect(apierrors.IsAlreadyExists(err)).To(BeTrue())
			}
			bare := newNamespace("bare-")
			p, err := rec.resolveProvider(ctx, &prometheusv1alpha1.PrometheusAlertCheck{ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: bare}})
			Expect(err).NotTo(HaveOccurred())
			Expect(p.Namespace).To(Equal("monitoring"))
			Expect(p.Name).To(Equal("default"))
		})

		It("reports Pending when no provider can be found", func() {
			Expect(k8sClient.Delete(ctx, &prometheusv1alpha1.PrometheusProvider{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns}})).To(Succeed())
			spec := baseSpec()
			spec.ProviderRef = &prometheusv1alpha1.ProviderRef{Name: "missing"}
			makeCheck(spec)
			hc, _ := evaluate()
			Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusPending))
			Expect(*hc.Status.Message).To(ContainSubstring("not found"))
		})
	})
})

var _ = Describe("legacy annotation-driven HealthChecks", func() {
	It("still evaluate through the annotations and ALERTS, untouched by the generated path", func() {
		ctx := context.Background()
		ns := newNamespace("legacy-")
		var paths []string
		var mu sync.Mutex
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			mu.Lock()
			paths = append(paths, req.URL.Path)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
		}))
		defer srv.Close()
		hc := &rolloutv1alpha1.HealthCheck{
			ObjectMeta: metav1.ObjectMeta{Name: "legacy", Namespace: ns, Annotations: map[string]string{
				AnnotationPrometheusURL: srv.URL, AnnotationPrometheusAlertLabels: "alertname=ApiErrorRate",
			}},
			Spec: rolloutv1alpha1.HealthCheckSpec{Class: ptr.To(HealthCheckClassPrometheusAlert)},
		}
		Expect(k8sClient.Create(ctx, hc)).To(Succeed())
		rec := &PrometheusAlertHealthCheckReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), AlertQuerier: &DefaultAlertQuerier{}}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: client_key(ns, "legacy")})
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, client_key(ns, "legacy"), hc)).To(Succeed())
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
		Expect(hc.Status.LastEvaluatedTime).NotTo(BeNil())
		mu.Lock()
		defer mu.Unlock()
		Expect(paths).To(ContainElement("/api/v1/query_range"))
		Expect(paths).NotTo(ContainElement("/api/v1/alerts"))
		Expect(hc.Status.HealthySince).NotTo(BeNil())
	})

	It("takes the error time of a firing legacy check from the ALERTS sample, never now", func() {
		ctx := context.Background()
		ns := newNamespace("legacy-fire-")
		at := time.Now().Add(-90 * time.Second).Truncate(time.Second)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[`+rangeFiringAt(at)+`]}}`)
		}))
		defer srv.Close()
		hc := &rolloutv1alpha1.HealthCheck{
			ObjectMeta: metav1.ObjectMeta{Name: "legacy", Namespace: ns, Annotations: map[string]string{
				AnnotationPrometheusURL: srv.URL, AnnotationPrometheusAlertLabels: "alertname=ApiErrorRate",
			}},
			Spec: rolloutv1alpha1.HealthCheckSpec{Class: ptr.To(HealthCheckClassPrometheusAlert)},
		}
		Expect(k8sClient.Create(ctx, hc)).To(Succeed())
		rec := &PrometheusAlertHealthCheckReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), AlertQuerier: &DefaultAlertQuerier{}}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: client_key(ns, "legacy")})
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, client_key(ns, "legacy"), hc)).To(Succeed())
		Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusUnhealthy))
		Expect(hc.Status.LastErrorTime.Time.UTC()).To(Equal(at.UTC()))
		Expect(hc.Status.HealthySince).To(BeNil())
	})
})

var _ = Describe("windowStart", func() {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	mk := func() *rolloutv1alpha1.HealthCheck { return &rolloutv1alpha1.HealthCheck{} }

	It("is one interval back for a check never evaluated", func() {
		Expect(windowStart(mk(), now, time.Minute)).To(Equal(now.Add(-time.Minute)))
	})
	It("is the last evaluation", func() {
		hc := mk()
		hc.Status.LastEvaluatedTime = &metav1.Time{Time: now.Add(-20 * time.Second)}
		Expect(windowStart(hc, now, time.Minute)).To(Equal(now.Add(-20 * time.Second)))
	})
	It("falls back to the deprecated annotation only when never evaluated", func() {
		hc := mk()
		hc.Annotations = map[string]string{AnnotationLastScrapeTime: now.Add(-5 * time.Minute).Format(time.RFC3339)}
		Expect(windowStart(hc, now, time.Minute)).To(Equal(now.Add(-5 * time.Minute)))
		hc.Status.LastEvaluatedTime = &metav1.Time{Time: now.Add(-10 * time.Second)}
		Expect(windowStart(hc, now, time.Minute)).To(Equal(now.Add(-10 * time.Second)))
	})
})

// afterQuery runs after each active-alerts query, so a test can change the world between the evaluation and the write.
type afterQuery struct {
	*DefaultAlertQuerier
	after func()
}

func (q *afterQuery) QueryActiveAlerts(ctx context.Context, url string, auth *prometheusAuth) ([]promAlert, error) {
	alerts, err := q.DefaultAlertQuerier.QueryActiveAlerts(ctx, url, auth)
	q.after()
	return alerts, err
}
