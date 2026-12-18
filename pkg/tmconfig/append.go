package tmconfig

import (
	"context"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/wait"
)

// AddCommand adds a command to the configmap.
func AddCommand(ctx context.Context, namespace string, command AdminCommand) error {
	// Spread competing writers over at most 2.74s of sleep. Only a
	// conflict guarantees that the update did not commit.
	delay := wait.Backoff{Steps: 9, Duration: 10 * time.Millisecond, Factor: 1.8, Jitter: 1}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := appendCommand(ctx, namespace, command)
		if !apierrors.IsConflict(err) || delay.Steps <= 1 {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay.Step()):
		}
	}
}
