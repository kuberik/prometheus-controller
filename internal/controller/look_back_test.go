package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	prometheusv1alpha1 "github.com/kuberik/prometheus-controller/api/v1alpha1"
	rolloutv1alpha1 "github.com/kuberik/rollout-controller/api/v1alpha1"
)

// The look-back window covers the time since this controller's previous
// persisted poll of the check, at a step of a sixtieth of the window between 1s and 15s, however long the check
// has been steady (a steady check writes no status, so lastEvaluatedTime does
// not move). These specs drive a fake clock against a fake Prometheus that
// answers query_range from the requested start, end and step.
var _ = Describe("alert look-back window", func() {
	type path struct {
		name string
		make func(ctx context.Context, ns string, prom *fakeProm)
	}
	paths := []path{
		{"annotation-driven check", func(ctx context.Context, ns string, prom *fakeProm) {
			Expect(k8sClient.Create(ctx, &rolloutv1alpha1.HealthCheck{
				ObjectMeta: metav1.ObjectMeta{Name: "lb", Namespace: ns, Annotations: map[string]string{
					AnnotationPrometheusURL: prom.URL, AnnotationPrometheusAlertLabels: "alertname=ApiErrorRate",
				}},
				Spec: rolloutv1alpha1.HealthCheckSpec{Class: ptr.To(HealthCheckClassPrometheusAlert)},
			})).To(Succeed())
		}},
		{"generated check", func(ctx context.Context, ns string, prom *fakeProm) {
			Expect(k8sClient.Create(ctx, &prometheusv1alpha1.PrometheusProvider{
				ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns},
				Spec: prometheusv1alpha1.PrometheusProviderSpec{Address: prom.URL,
					Interval: &metav1.Duration{Duration: 30 * time.Second}},
			})).To(Succeed())
			Expect(k8sClient.Create(ctx, &prometheusv1alpha1.PrometheusAlertCheck{
				ObjectMeta: metav1.ObjectMeta{Name: "lb", Namespace: ns},
				Spec:       prometheusv1alpha1.PrometheusAlertCheckSpec{Alertname: "ApiErrorRate", AlertLabels: map[string]string{"service": "api"}},
			})).To(Succeed())
			gen := &PrometheusAlertCheckReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			_, err := gen.Reconcile(ctx, reconcile.Request{NamespacedName: client_key(ns, "lb")})
			Expect(err).NotTo(HaveOccurred())
		}},
	}

	for _, p := range paths {
		Describe(p.name, func() {
			var (
				ctx   = context.Background()
				ns    string
				prom  *fakeProm
				base  time.Time
				clock time.Time
				rec   *PrometheusAlertHealthCheckReconciler
			)
			newRec := func() *PrometheusAlertHealthCheckReconciler {
				return &PrometheusAlertHealthCheckReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(),
					AlertQuerier: &DefaultAlertQuerier{}, Now: func() time.Time { return clock }}
			}
			evaluate := func() *rolloutv1alpha1.HealthCheck {
				_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: client_key(ns, "lb")})
				Expect(err).NotTo(HaveOccurred())
				hc := &rolloutv1alpha1.HealthCheck{}
				Expect(k8sClient.Get(ctx, client_key(ns, "lb"), hc)).To(Succeed())
				return hc
			}
			lastQuery := func() rangeQuery {
				qs := prom.rangeQueries()
				Expect(qs).NotTo(BeEmpty())
				return qs[len(qs)-1]
			}

			BeforeEach(func() {
				ns = newNamespace("lookback-")
				prom = newFakeProm()
				base = time.Now().Truncate(time.Second)
				clock = base
				rec = newRec()
				p.make(ctx, ns, prom)
			})
			AfterEach(func() { prom.Close() })

			It("catches a 30s firing after 24h steady, with a window of one poll at a fine step", func() {
				hc := evaluate()
				Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
				rv := hc.ResourceVersion
				for k := 1; k <= 48; k++ { // a poll every 30 minutes for 24h
					clock = base.Add(time.Duration(k) * 30 * time.Minute)
					hc = evaluate()
					Expect(hc.ResourceVersion).To(Equal(rv), "a steady check writes nothing")
				}
				Expect(hc.Status.LastEvaluatedTime.Time).To(BeTemporally("~", base, 5*time.Second), "lastEvaluatedTime stayed 24h behind")
				polled := clock
				prom.addFiring(polled.Add(7*time.Second), polled.Add(37*time.Second))
				clock = polled.Add(45 * time.Second)
				hc = evaluate()
				Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusUnhealthy))
				Expect(hc.Status.LastErrorTime.Time).To(BeTemporally(">=", polled.Add(7*time.Second)))
				Expect(hc.Status.LastErrorTime.Time).To(BeTemporally("<", polled.Add(37*time.Second)))
				q := lastQuery()
				Expect(q.step).To(Equal(time.Second), "a window of one poll is sampled as finely as before")
				Expect(q.start).To(BeTemporally("~", polled, maxAlertQueryStep), "from the previous poll, not from the last change")
				Expect(q.end.Sub(q.start)).To(BeNumerically("<", time.Minute+maxAlertQueryStep))
			})

			It("catches a firing in the gap of a restart, from lastEvaluatedTime", func() {
				hc := evaluate()
				Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
				prom.addFiring(base.Add(time.Hour), base.Add(time.Hour+30*time.Second))
				clock = base.Add(3 * time.Hour)
				rec = newRec() // the new process remembers no poll
				hc = evaluate()
				Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusUnhealthy))
				Expect(hc.Status.LastErrorTime.Time).To(BeTemporally("~", base.Add(time.Hour), 30*time.Second))
				q := lastQuery()
				Expect(q.step).To(Equal(maxAlertQueryStep), "a window of hours is capped at 15s")
				Expect(q.start).To(BeTemporally("~", base, maxAlertQueryStep))
			})

			It("after a restart reaches back at most 24h, even from a status 30 days old", func() {
				hc := evaluate()
				old := metav1.NewTime(base.Add(-30 * 24 * time.Hour))
				hc.Status.LastEvaluatedTime = &old
				Expect(k8sClient.Status().Update(ctx, hc)).To(Succeed())
				prom.addFiring(base.Add(-12*time.Hour), base.Add(-12*time.Hour+30*time.Second))
				prom.addFiring(base.Add(-26*time.Hour), base.Add(-26*time.Hour+30*time.Second))
				rec = newRec()
				hc = evaluate()
				Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusUnhealthy))
				Expect(hc.Status.LastErrorTime.Time).To(BeTemporally("~", base.Add(-12*time.Hour), 30*time.Second), "the firing inside the cap; the one before it is out of reach")
				q := lastQuery()
				Expect(q.start).To(BeTemporally("~", base.Add(-24*time.Hour), maxAlertQueryStep))
				Expect(q.end.Sub(q.start)/q.step).To(BeNumerically("<", 11000), "within Prometheus' points per series")
			})

			It("catches a firing as short as one step wherever it falls on the grid", func() {
				hc := evaluate()
				Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
				for off := time.Duration(0); off < maxAlertQueryStep; off += time.Second {
					from := clock.Add(5*time.Second + off)
					prom.mu.Lock()
					prom.firings = []firingInterval{{from, from.Add(maxAlertQueryStep)}}
					prom.mu.Unlock()
					clock = clock.Add(time.Minute)
					hc = evaluate()
					Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusUnhealthy), "offset %s", off)
					Expect(hc.Status.LastErrorTime.Time).To(BeTemporally(">=", from))
					prom.mu.Lock()
					prom.firings = nil
					prom.mu.Unlock()
					clock = clock.Add(time.Minute)
					hc = evaluate()
					Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy), "offset %s", off)
				}
			})

			It("catches a one-step firing that falls across the boundaries of short consecutive windows", func() {
				hc := evaluate()
				Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
				from := clock.Add(3 * time.Second)
				prom.addFiring(from, from.Add(maxAlertQueryStep))
				for i := 0; i < 4; i++ { // windows of 7s
					clock = clock.Add(7 * time.Second)
					hc = evaluate()
				}
				Expect(hc.Status.LastErrorTime).NotTo(BeNil(), "some window sampled it; the witness stays after recovery")
				Expect(hc.Status.LastErrorTime.Time).To(BeTemporally(">=", from))
			})

			It("catches a firing of a few seconds inside an ordinary one-poll window", func() {
				hc := evaluate()
				Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusHealthy))
				from := clock.Add(10*time.Second + 300*time.Millisecond)
				prom.addFiring(from, from.Add(3*time.Second))
				clock = clock.Add(30 * time.Second)
				hc = evaluate()
				Expect(hc.Status.Status).To(Equal(rolloutv1alpha1.HealthStatusUnhealthy))
				Expect(lastQuery().step).To(BeNumerically("<=", time.Second))
			})
		})
	}
})

var _ = Describe("alert query step", func() {
	t0 := time.Unix(1_800_000_000, 0)
	DescribeTable("is a sixtieth of the window, between 1s and 15s",
		func(window, want time.Duration) {
			Expect(alertQueryStep(t0, t0.Add(window))).To(Equal(want))
		},
		Entry("a poll-interval window", 30*time.Second, time.Second),
		Entry("under a minute", 45*time.Second, time.Second),
		Entry("three minutes", 3*time.Minute, 3*time.Second),
		Entry("fifteen minutes", 15*time.Minute, 15*time.Second),
		Entry("a restart gap of hours", 3*time.Hour, maxAlertQueryStep),
		Entry("the 24h cap", 24*time.Hour, maxAlertQueryStep),
	)

	It("keeps the 24h window under Prometheus' points per series", func() {
		Expect(24 * time.Hour / alertQueryStep(t0, t0.Add(24*time.Hour))).To(BeNumerically("<", 11000))
	})

	It("samples a window of one poll finely enough to see a firing of a few seconds", func() {
		step := alertQueryStep(t0, t0.Add(30*time.Second))
		Expect(step).To(BeNumerically("<", 3*time.Second))
	})
})
