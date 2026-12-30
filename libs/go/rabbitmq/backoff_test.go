package rabbitmq

import (
	"context"
	"slices"
	"testing"
	"time"
)

func TestWaitsGrowFromOneToThirtySeconds(t *testing.T) {
	var waits []time.Duration
	for wait, i := minBackoff, 0; i < 8; wait, i = nextBackoff(wait), i+1 {
		waits = append(waits, wait/time.Second)
	}
	grows := slices.Equal(waits, []time.Duration{1, 2, 4, 8, 16, 30, 30, 30})
	t.Run("LCO-16 the waits between attempts through an outage grow from 1 to 30 seconds", func(t *testing.T) {
		if !grows {
			t.Errorf("waits of %v seconds", waits)
		}
	})
	t.Run("LCO-20 the waits between connection attempts grow from 1 to 30 seconds", func(t *testing.T) {
		if !grows {
			t.Errorf("waits of %v seconds", waits)
		}
	})
}

func TestNoAttemptStartsOnceAStopWasAsked(t *testing.T) {
	t.Run("LCO-19 a wait that ends together with the stop does not go on to another attempt", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		// With the stop and the timer both ready, either may be noticed
		// first; neither may lead to another attempt.
		for range 1000 {
			if pause(ctx, 0) {
				t.Fatal("the wait said to go on although the stop had been asked")
			}
		}
	})
}
