package main

import (
	"strings"
	"testing"
)

func TestServeChecksTheGiveUpTime(t *testing.T) {
	const refusal = "PAYMENT_GIVE_UP_AFTER must be at least 1m"
	t.Run("REC-24 refuses to start with a give-up time shorter than 1 minute", func(t *testing.T) {
		t.Setenv("PAYMENT_GIVE_UP_AFTER", "59s")
		if err := serve(t.Context()); err == nil || !strings.Contains(err.Error(), refusal) {
			t.Fatalf("serve returned %v, want a refusal saying %q", err, refusal)
		}
	})
	// The rest of the configuration is missing here, so serve still refuses
	// to start, but not for the give-up time.
	for name, value := range map[string]string{"1 minute": "1m", "the default of 15 minutes": ""} {
		t.Run("REC-24 accepts "+name, func(t *testing.T) {
			if value != "" {
				t.Setenv("PAYMENT_GIVE_UP_AFTER", value)
			}
			if err := serve(t.Context()); err == nil || strings.Contains(err.Error(), refusal) {
				t.Fatalf("serve returned %v, want an error about other settings only", err)
			}
		})
	}
}
