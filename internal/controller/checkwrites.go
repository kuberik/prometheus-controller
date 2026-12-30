package controller

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kuberikcomv1alpha1 "github.com/kuberik/rollout-controller/api/v1alpha1"
	"github.com/kuberik/rollout-controller/pkg/bake"
)

// floorOnRecovery keeps the skew floor (lastNotHealthyTime) a lower bound of our own evidence even
// though it is not written at every reading (a check writes status only on a real change). The
// reading that sees a check Healthy after a persisted non-Healthy state follows, within one
// interval, a reading that was not Healthy (had it been Healthy, that reading would have been
// written as the transition). So the floor is at least now - interval. A reset by the generic
// reconciler says nothing about the source and is skipped.
func floorOnRecovery(st *kuberikcomv1alpha1.HealthCheckStatus, prev kuberikcomv1alpha1.HealthCheckStatus, verdict kuberikcomv1alpha1.HealthStatus, now time.Time, interval time.Duration) {
	if verdict != kuberikcomv1alpha1.HealthStatusHealthy || prev.Status == kuberikcomv1alpha1.HealthStatusHealthy || prev.Status == "" || bake.IsReset(prev) {
		return
	}
	lower := metav1.NewTime(now.Add(-interval))
	if st.LastNotHealthyTime == nil || lower.After(st.LastNotHealthyTime.Time) {
		st.LastNotHealthyTime = &lower
	}
}
