// Package quicretry spaces transport recovery attempts across clients.
package quicretry

import (
	"context"
	"math/rand/v2"
	"time"
)

// Wait spreads a reconnect burst across a 30-second window around one minute.
func Wait(ctx context.Context) bool {
	t := time.NewTimer(45*time.Second + rand.N(30*time.Second))
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return ctx.Err() == nil
	}
}
