// Package httpclient builds the HTTP client every LabFlow service calls
// another service or an external provider with.
package httpclient

import (
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	// maxResponseHeaderBytes bounds an answer's headers; callers bound the
	// body where they read it.
	maxResponseHeaderBytes = 16 << 10
	// maxIdleConnsPerHost keeps the connections of concurrent calls to one
	// host; the transport's default of 2 would close the others after each
	// burst.
	maxIdleConnsPerHost = 32
)

// New returns a client whose every call, body included, is bounded by
// timeout. A redirect stays the 3xx it is, so no other host receives the
// request or answers for the one called. Response headers are bounded, idle
// connections are kept for concurrent callers, and every call is traced and
// carries the trace context. A proxy set in the environment is used, as with
// http.DefaultTransport.
func New(timeout time.Duration) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxResponseHeaderBytes = maxResponseHeaderBytes
	transport.MaxIdleConnsPerHost = maxIdleConnsPerHost
	return &http.Client{
		Timeout:       timeout,
		Transport:     otelhttp.NewTransport(transport),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}
