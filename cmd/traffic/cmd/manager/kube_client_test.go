package manager

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/rest"

	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/managerutil"
)

func TestKubeClientRateLimitFailures(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 2 {
			w.WriteHeader(http.StatusTooManyRequests)
		}
	}))
	t.Cleanup(server.Close)

	failures := newKubeClientRateLimitFailures()
	registry := prometheus.NewRegistry()
	registry.MustRegister(failures)
	client, err := newKubeClient(&rest.Config{Host: server.URL, QPS: 0.01, Burst: 2}, failures)
	require.NoError(t, err)
	get := func(ctx context.Context, client rest.Interface) error {
		return client.Get().AbsPath("/").MaxRetries(0).Do(ctx).Error()
	}

	// The two API groups spend tokens from the same initial burst.
	require.NoError(t, get(t.Context(), client.CoreV1().RESTClient()))
	require.True(t, apierrors.IsTooManyRequests(get(t.Context(), client.AppsV1().RESTClient())))
	for _, reason := range []string{"would_exceed_deadline", "canceled", "other"} {
		require.Zero(t, testutil.ToFloat64(failures.WithLabelValues(reason)))
	}

	deadline, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err = get(deadline, client.CoreV1().RESTClient())
	require.ErrorContains(t, err, "client rate limiter Wait returned an error: rate: Wait(n=1) would exceed context deadline")
	require.True(t, managerutil.IsKubeRateLimitDeadline(err))
	require.NoError(t, deadline.Err())

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, get(canceled, client.CoreV1().RESTClient()), context.Canceled)
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	require.ErrorIs(t, get(expired, client.CoreV1().RESTClient()), context.DeadlineExceeded)
	require.EqualValues(t, 2, requests.Load())

	const want = `
# HELP telepresence_kube_client_rate_limit_failures_total Failed local rate limiter waits on the shared Kubernetes client.
# TYPE telepresence_kube_client_rate_limit_failures_total counter
telepresence_kube_client_rate_limit_failures_total{reason="canceled"} 1
telepresence_kube_client_rate_limit_failures_total{reason="other"} 1
telepresence_kube_client_rate_limit_failures_total{reason="would_exceed_deadline"} 1
`
	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(want)))
}
