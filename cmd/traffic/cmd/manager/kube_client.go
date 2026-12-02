package manager

import (
	"context"
	"errors"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
)

const (
	kubeWaitWouldExceedDeadline = "would_exceed_deadline"
	kubeWaitCanceled            = "canceled"
	kubeWaitOther               = "other"
)

func newKubeClientRateLimitFailures() *prometheus.CounterVec {
	failures := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "telepresence_kube_client_rate_limit_failures_total",
		Help: "Failed local rate limiter waits on the shared Kubernetes client.",
	}, []string{"reason"})
	for _, reason := range []string{kubeWaitWouldExceedDeadline, kubeWaitCanceled, kubeWaitOther} {
		failures.WithLabelValues(reason)
	}
	return failures
}

func newKubeClient(cfg *rest.Config, failures *prometheus.CounterVec) (*kubernetes.Clientset, error) {
	config := rest.CopyConfig(cfg)
	config.RateLimiter = &observedKubeRateLimiter{
		RateLimiter: flowcontrol.NewTokenBucketRateLimiter(config.QPS, config.Burst),
		failures:    failures,
	}
	return kubernetes.NewForConfig(config)
}

type observedKubeRateLimiter struct {
	flowcontrol.RateLimiter
	failures *prometheus.CounterVec
}

func (l *observedKubeRateLimiter) Wait(ctx context.Context) error {
	err := l.RateLimiter.Wait(ctx)
	if err == nil {
		return nil
	}
	reason := kubeWaitOther
	switch {
	case errors.Is(err, context.Canceled):
		reason = kubeWaitCanceled
	// The token bucket's predictive deadline refusal has no exported error type.
	case err.Error() == "rate: Wait(n=1) would exceed context deadline":
		reason = kubeWaitWouldExceedDeadline
	}
	l.failures.WithLabelValues(reason).Inc()
	return err
}
