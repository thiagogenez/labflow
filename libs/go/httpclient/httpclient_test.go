package httpclient

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// get calls url and returns the status, closing the body.
func get(t *testing.T, client *http.Client, url string) (int, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

// A redirect is answered as the 3xx it is and never followed.
func TestRedirectIsNotFollowed(t *testing.T) {
	var reached atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached.Add(1) }))
	t.Cleanup(other.Close)
	srv := httptest.NewServer(http.RedirectHandler(other.URL, http.StatusTemporaryRedirect))
	t.Cleanup(srv.Close)
	if code, err := get(t, New(time.Second), srv.URL); err != nil || code != http.StatusTemporaryRedirect {
		t.Fatalf("got %d, %v; want the 307 itself", code, err)
	}
	if n := reached.Load(); n != 0 {
		t.Fatalf("the redirect was followed: the other host received %d requests", n)
	}
}

// Response headers are bounded: an answer whose headers exceed 16 KiB fails
// the call instead of being read.
func TestOversizedResponseHeadersFailTheCall(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Padding", strings.Repeat("x", 2*maxResponseHeaderBytes))
	}))
	t.Cleanup(srv.Close)
	if code, err := get(t, New(time.Second), srv.URL); err == nil {
		t.Fatalf("got %d; want an error for headers beyond %d bytes", code, maxResponseHeaderBytes)
	}
}

// Concurrent calls keep their connections: a second wave opens no new one,
// where the transport's default of 2 idle connections per host would close
// the others after the first.
func TestConcurrentCallsKeepTheirConnections(t *testing.T) {
	const concurrent = 8
	var (
		mu      sync.Mutex
		waiting int
		gate    = make(chan struct{})
		opened  atomic.Int32
	)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		// Hold each call until the whole wave has arrived, so that every
		// call needs a connection of its own.
		mu.Lock()
		waiting++
		held := gate
		if waiting%concurrent == 0 {
			close(gate)
			gate = make(chan struct{})
		}
		mu.Unlock()
		<-held
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	client := New(5 * time.Second)

	for wave := 1; wave <= 2; wave++ {
		var calls sync.WaitGroup
		for range concurrent {
			calls.Go(func() {
				if code, err := get(t, client, srv.URL); err != nil || code != http.StatusOK {
					t.Errorf("wave %d: got %d, %v; want 200", wave, code, err)
				}
			})
		}
		calls.Wait()
		if got := opened.Load(); got != concurrent {
			t.Fatalf("%d connections opened by the end of wave %d, want %d", got, wave, concurrent)
		}
	}
}
