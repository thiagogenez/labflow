package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thiagogenez/labflow/services/psp-simulator/internal/card"
)

// configure sets a valid configuration whose secret key comes from a file
// holding secretKey.
func configure(t *testing.T, publishableKey, secretKey string) {
	t.Helper()
	dir := t.TempDir()
	for name, value := range map[string]string{"db": "pw", "sk": secretKey} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("DATABASE_URL", "postgres://psp_app@unused/psp")
	t.Setenv("DATABASE_PASSWORD_FILE", filepath.Join(dir, "db"))
	t.Setenv("PUBLISHABLE_KEY", publishableKey)
	t.Setenv("SECRET_KEY_FILE", filepath.Join(dir, "sk"))
}

func TestServeRejectsEqualKeys(t *testing.T) {
	configure(t, "same", "same")
	err := serve(t.Context())
	if err == nil || !strings.Contains(err.Error(), "must differ") {
		t.Fatalf("serve with equal keys: %v, want a configuration error", err)
	}
}

func TestServeRejectsSlowDelayBeyondChargeLimit(t *testing.T) {
	configure(t, "pk", "sk")
	t.Setenv("SLOW_DELAY", "11s")
	err := serve(t.Context())
	if err == nil || !strings.Contains(err.Error(), "SLOW_DELAY") {
		t.Fatalf("serve with SLOW_DELAY=11s: %v, want a configuration error", err)
	}
}

// The cards command prints a card of the outcome asked for, as the body of
// POST /v1/tokens; the card package's tests cover every outcome and prefix.
func TestCardsPrintsACardOfTheOutcomeAsked(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), []string{"cards", "-outcome", "pending_late"}, &out); err != nil {
		t.Fatal(err)
	}
	var tc card.TestCard
	if err := json.Unmarshal(out.Bytes(), &tc); err != nil {
		t.Fatalf("output %q: %v", out.String(), err)
	}
	if c, err := card.Parse(tc.Number, tc.ExpMonth, tc.ExpYear, tc.CVC, time.Now()); err != nil || c.Outcome != card.PendingLate {
		t.Fatalf("card %+v parsed as %+v, %v: want the outcome pending_late", tc, c, err)
	}
}
