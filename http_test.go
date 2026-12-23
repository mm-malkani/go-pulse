package pulse

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestCheckerMuxAndRedaction(t *testing.T) {
	c, err := New(WithCacheTTL(0))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	_ = c.Register(
		stubMonitor{name: "secret-db", fn: func(ctx context.Context) ServiceHealth {
			return ServiceHealth{Name: "secret-db", Status: StatusUp}
		}},
		WithProbe(ProbeReadiness),
	)

	// Default Checker.Mux redacts service details.
	mux := c.Mux()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var redacted map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &redacted); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if _, exists := redacted["services"]; exists {
		t.Fatalf("expected services to be redacted by default, got %v", redacted)
	}

	// WithDetailsFunc exposes details only when authorized.
	authMux := c.Mux(WithDetailsFunc(func(r *http.Request) bool {
		return r.Header.Get("X-Internal") == "true"
	}))

	rec = httptest.NewRecorder()
	authMux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	var unauth map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &unauth)
	if _, exists := unauth["services"]; exists {
		t.Fatalf("expected unauthorized request to be redacted, got %v", unauth)
	}

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	req.Header.Set("X-Internal", "true")
	rec = httptest.NewRecorder()
	authMux.ServeHTTP(rec, req)
	var authed Report
	_ = json.Unmarshal(rec.Body.Bytes(), &authed)
	if len(authed.Services) != 1 || authed.Services[0].Name != "secret-db" {
		t.Fatalf("expected authorized request to include details, got %+v", authed)
	}

	// Liveness and startup respond 200.
	for _, path := range []string{"/livez", "/startupz"} {
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: expected 200, got %d", path, rec.Code)
		}
	}

	// Drain flips /readyz to 503 while /livez remains 200.
	c.Drain()
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on draining /readyz, got %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /livez while draining, got %d", rec.Code)
	}
}

func TestCheckerHandlerDegradedReturns200(t *testing.T) {
	c, _ := New(WithCacheTTL(0))
	_ = c.Register(
		stubMonitor{name: "opt", fn: func(ctx context.Context) ServiceHealth {
			return ServiceHealth{Name: "opt", Status: StatusDown}
		}},
		WithProbe(ProbeReadiness),
		WithOptional(),
	)

	h := c.Handler(ProbeReadiness, WithDetailed())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for degraded readiness, got %d", rec.Code)
	}
	var report Report
	_ = json.Unmarshal(rec.Body.Bytes(), &report)
	if report.Status != ReportStatusDegraded {
		t.Fatalf("expected degraded status, got %q", report.Status)
	}
}

func TestHandlerOKAndError(t *testing.T) {
	upHandler, err := Handler([]Monitor{
		stubMonitor{name: "db", fn: func(ctx context.Context) ServiceHealth {
			return ServiceHealth{Name: "db", Status: StatusUp}
		}},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	rec := httptest.NewRecorder()
	upHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var report Report
	if err := json.Unmarshal(rec.Body.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if report.Status != ReportStatusOK || len(report.Services) != 1 {
		t.Fatalf("unexpected report: %+v", report)
	}

	downHandler, err := Handler(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	rec = httptest.NewRecorder()
	downHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
}

func TestHandlerMethodNotAllowed(t *testing.T) {
	h, err := Handler(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/health", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
	if allow := rec.Header().Get("Allow"); allow != http.MethodGet {
		t.Fatalf("expected Allow: GET, got %q", allow)
	}
}

func TestMiddlewareInterceptsAndForwards(t *testing.T) {
	mw, err := Middleware(
		[]Monitor{
			stubMonitor{name: "api", fn: func(ctx context.Context) ServiceHealth {
				return ServiceHealth{Name: "api", Status: StatusUp}
			}},
		},
		WithEndpoint("/healthz"),
		WithHandlerTimeout(2*time.Second),
		WithHandlerConcurrency(4),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var nextCalled bool
	wrapped := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nextCalled = true
		w.WriteHeader(http.StatusTeapot)
	}))

	rec := httptest.NewRecorder()
	wrapped.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if nextCalled || rec.Code != http.StatusOK {
		t.Fatalf("expected intercept on /healthz, called=%v code=%d", nextCalled, rec.Code)
	}

	rec = httptest.NewRecorder()
	wrapped.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/other", nil))
	if !nextCalled || rec.Code != http.StatusTeapot {
		t.Fatalf("expected forwarding to next handler, called=%v code=%d", nextCalled, rec.Code)
	}

	nextCalled = false
	rec = httptest.NewRecorder()
	wrapped.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/healthz", nil))
	if !nextCalled || rec.Code != http.StatusTeapot {
		t.Fatalf("expected POST forwarding to next handler, called=%v code=%d", nextCalled, rec.Code)
	}
}

func TestHandlerValidation(t *testing.T) {
	if _, err := Handler(nil, WithEndpoint("no-leading-slash")); err == nil {
		t.Fatal("expected error for endpoint missing leading slash")
	} else {
		var cfgErr *ConfigError
		if !errors.As(err, &cfgErr) {
			t.Fatalf("expected *ConfigError, got %T", err)
		}
	}
	if _, err := Middleware(nil, WithHandlerTimeout(0)); err == nil {
		t.Fatal("expected error for zero timeout")
	}
}
