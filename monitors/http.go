package monitors

import (
	"context"
	"io"
	"net/http"
	"strings"
	"time"

	pulse "github.com/mm-malkani/go-pulse"
)

// HTTPOption configures HTTPMonitor.
type HTTPOption func(*httpConfig)

type httpConfig struct {
	client *http.Client
}

// WithHTTPClient overrides the *http.Client used to execute probe requests.
func WithHTTPClient(client *http.Client) HTTPOption {
	return func(c *httpConfig) {
		if client != nil {
			c.client = client
		}
	}
}

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 64*1024))
	_ = body.Close()
}

// HTTPMonitor probes a target URL with an HTTP GET request and reports StatusUp
// for 2xx responses.
type HTTPMonitor struct {
	name   string
	url    string
	client *http.Client
}

// NewHTTPMonitor creates an HTTP GET monitor for url.
func NewHTTPMonitor(name, url string, opts ...HTTPOption) *HTTPMonitor {
	cfg := httpConfig{client: http.DefaultClient}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &HTTPMonitor{
		name:   name,
		url:    url,
		client: cfg.client,
	}
}

func (m *HTTPMonitor) Name() string {
	return m.name
}

func (m *HTTPMonitor) Check(ctx context.Context) pulse.ServiceHealth {
	startedAt := time.Now()
	if ctx.Err() != nil || strings.TrimSpace(m.url) == "" {
		return result(m.name, pulse.StatusDown, startedAt)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.url, nil)
	if err != nil {
		return result(m.name, pulse.StatusDown, startedAt)
	}

	resp, err := m.client.Do(req)
	if err != nil {
		return result(m.name, pulse.StatusDown, startedAt)
	}
	defer drainAndClose(resp.Body)

	if ctx.Err() != nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return result(m.name, pulse.StatusDown, startedAt)
	}
	return result(m.name, pulse.StatusUp, startedAt)
}
