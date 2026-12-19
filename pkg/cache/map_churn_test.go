package cache

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// A real cluster cannot guarantee sub-interval writes or control the notifier clock.
func TestSubscribeProgressDuringContinuousWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		done := make(chan struct{})
		defer close(done)
		m := NewMap[string, int](func(a, b int) bool { return a == b }, 5*time.Millisecond)
		ch := m.Subscribe(done, func(k string, _ int) bool { return k == "watched" })
		<-ch
		m.Store("watched", 1)
		for i := range 50 {
			m.Store("other", i)
			time.Sleep(time.Millisecond)
		}
		synctest.Wait()
		select {
		case d := <-ch:
			require.Equal(t, map[string]int{"watched": 1}, d.Upserts)
		default:
			t.Fatal("unrelated writes postponed an update for ten notification intervals")
		}
	})
}
