package rabbitmq

import (
	"slices"
	"testing"
	"time"
)

func TestWaitsGrowFromOneToThirtySeconds(t *testing.T) {
	for _, name := range []string{
		"LCO-16 the waits between attempts through an outage grow from 1 to 30 seconds",
		"LCO-20 the waits between connection attempts grow from 1 to 30 seconds",
	} {
		t.Run(name, func(t *testing.T) {
			var waits []time.Duration
			for wait, i := minBackoff, 0; i < 8; wait, i = nextBackoff(wait), i+1 {
				waits = append(waits, wait/time.Second)
			}
			if want := []time.Duration{1, 2, 4, 8, 16, 30, 30, 30}; !slices.Equal(waits, want) {
				t.Errorf("waits of %v seconds, want %v", waits, want)
			}
		})
	}
}
