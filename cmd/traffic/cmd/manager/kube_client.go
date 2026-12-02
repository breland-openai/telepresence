package manager

import (
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/managerutil"
)

func newKubeClientRateLimitFailures() *prometheus.CounterVec {
	failures := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "telepresence_kube_client_rate_limit_failures_total",
		Help: "Failed local rate limiter waits on the shared Kubernetes client.",
	}, []string{"reason"})
	for _, reason := range []string{managerutil.KubeWaitWouldExceedDeadline, managerutil.KubeWaitCanceled, managerutil.KubeWaitOther} {
		failures.WithLabelValues(reason)
	}
	return failures
}

func newKubeClient(cfg *rest.Config, failures *prometheus.CounterVec) (*kubernetes.Clientset, error) {
	config := rest.CopyConfig(cfg)
	config.RateLimiter = managerutil.NewKubeRateLimiter(config.QPS, config.Burst, func(reason string) {
		failures.WithLabelValues(reason).Inc()
	})
	return kubernetes.NewForConfig(config)
}
