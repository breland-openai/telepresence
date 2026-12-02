package managerutil

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"k8s.io/client-go/util/flowcontrol"
)

const (
	KubeWaitWouldExceedDeadline = "would_exceed_deadline"
	KubeWaitCanceled            = "canceled"
	KubeWaitOther               = "other"
)

type kubeRateLimitDeadlineError struct{ error }

func (e kubeRateLimitDeadlineError) Unwrap() error { return e.error }

// IsKubeRateLimitDeadline reports that the local limiter declined the request before its deadline.
func IsKubeRateLimitDeadline(err error) bool {
	var refusal kubeRateLimitDeadlineError
	return errors.As(err, &refusal)
}

type observedKubeRateLimiter struct {
	flowcontrol.RateLimiter
	onFailure func(string)
}

func NewKubeRateLimiter(qps float32, burst int, onFailure func(string)) flowcontrol.RateLimiter {
	return &observedKubeRateLimiter{RateLimiter: flowcontrol.NewTokenBucketRateLimiter(qps, burst), onFailure: onFailure}
}

func (l *observedKubeRateLimiter) Wait(ctx context.Context) error {
	err := l.RateLimiter.Wait(ctx)
	if err == nil {
		return nil
	}
	reason := KubeWaitOther
	switch {
	case errors.Is(err, context.Canceled):
		reason = KubeWaitCanceled
	// The token bucket's predictive deadline refusal has no exported error type.
	case err.Error() == "rate: Wait(n=1) would exceed context deadline":
		reason = KubeWaitWouldExceedDeadline
		err = kubeRateLimitDeadlineError{err}
	}
	if l.onFailure != nil {
		l.onFailure(reason)
	}
	return err
}

// RetryKubeRead retries only a local limiter deadline refusal. Each read uses the caller's budget.
func RetryKubeRead(ctx context.Context, read func() error) error {
	const maxAttempts = 3
	for attempt := 0; ; attempt++ {
		err := read()
		if !IsKubeRateLimitDeadline(err) {
			return err
		}
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), err)
		}
		if attempt == maxAttempts-1 {
			return err
		}
		delay := (250 * time.Millisecond) << attempt
		delay += time.Duration(rand.Int64N(int64(delay / 2)))
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= delay {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(ctx.Err(), err)
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), err)
		}
	}
}
