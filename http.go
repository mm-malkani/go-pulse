package pulse

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

const (
	// DefaultEndpoint is the default path matched by Middleware.
	DefaultEndpoint = "/health"
	// DefaultLivenessPath is the default path mounted for ProbeLiveness by Mux.
	DefaultLivenessPath = "/livez"
	// DefaultReadinessPath is the default path mounted for ProbeReadiness by Mux.
	DefaultReadinessPath = "/readyz"
	// DefaultStartupPath is the default path mounted for ProbeStartup by Mux.
	DefaultStartupPath = "/startupz"
)

// HandlerOption configures HTTP handlers and middleware.
type HandlerOption func(*handlerConfig)

type handlerConfig struct {
	runConfig
	endpoint      string
	detailed      bool
	detailsFunc   func(*http.Request) bool
	livenessPath  string
	readinessPath string
	startupPath   string
}

func defaultHandlerConfig() handlerConfig {
	return handlerConfig{
		runConfig:     defaultRunConfig(),
		endpoint:      DefaultEndpoint,
		livenessPath:  DefaultLivenessPath,
		readinessPath: DefaultReadinessPath,
		startupPath:   DefaultStartupPath,
	}
}

func (c handlerConfig) validate() error {
	if err := c.runConfig.validate(); err != nil {
		return err
	}
	if strings.TrimSpace(c.endpoint) == "" || !strings.HasPrefix(c.endpoint, "/") {
		return &ConfigError{Field: "endpoint", Message: "must be a non-empty path starting with '/'"}
	}
	return nil
}

func (c handlerConfig) showDetails(r *http.Request) bool {
	if c.detailsFunc != nil {
		return c.detailsFunc(r)
	}
	return c.detailed
}

// WithEndpoint sets the HTTP path intercepted by Middleware.
func WithEndpoint(path string) HandlerOption {
	return func(c *handlerConfig) {
		c.endpoint = path
	}
}

// WithHandlerTimeout sets the per-monitor timeout for standalone Handler and Middleware.
func WithHandlerTimeout(d time.Duration) HandlerOption {
	return func(c *handlerConfig) {
		c.timeout = d
	}
}

// WithHandlerConcurrency sets the concurrency limit for standalone Handler and Middleware.
func WithHandlerConcurrency(n int) HandlerOption {
	return func(c *handlerConfig) {
		c.concurrency = n
	}
}

// WithDetailed includes per-service details (name, status, latency) in HTTP
// JSON responses. By default, Checker HTTP handlers redact service details to
// avoid leaking internal topology.
func WithDetailed() HandlerOption {
	return func(c *handlerConfig) {
		c.detailed = true
	}
}

// WithDetailsFunc dynamically controls whether per-service details are included
// for a given HTTP request (e.g., allow only internal IPs or bearer tokens).
func WithDetailsFunc(fn func(*http.Request) bool) HandlerOption {
	return func(c *handlerConfig) {
		c.detailsFunc = fn
	}
}

// WithProbePaths customizes the paths mounted by Checker.Mux.
func WithProbePaths(liveness, readiness, startup string) HandlerOption {
	return func(c *handlerConfig) {
		if liveness != "" {
			c.livenessPath = liveness
		}
		if readiness != "" {
			c.readinessPath = readiness
		}
		if startup != "" {
			c.startupPath = startup
		}
	}
}

func statusCodeForReport(status ReportStatus) int {
	if status == ReportStatusError {
		return http.StatusServiceUnavailable
	}
	// Both ReportStatusOK and ReportStatusDegraded return 200 OK.
	return http.StatusOK
}

func encodeReport(w http.ResponseWriter, r *http.Request, report Report, cfg handlerConfig) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(statusCodeForReport(report.Status))

	if !cfg.showDetails(r) {
		redacted := struct {
			Status    ReportStatus `json:"status"`
			Timestamp string       `json:"timestamp"`
			Draining  bool         `json:"draining,omitempty"`
		}{
			Status:    report.Status,
			Timestamp: report.Timestamp,
			Draining:  report.Draining,
		}
		_ = json.NewEncoder(w).Encode(redacted)
		return
	}

	_ = json.NewEncoder(w).Encode(report)
}

// Handler returns an http.Handler backed by Checker for a single Probe.
// By default, service details are redacted; pass WithDetailed or WithDetailsFunc
// to expose them. Non-GET requests receive HTTP 405 Method Not Allowed.
func (c *Checker) Handler(probe Probe, opts ...HandlerOption) http.Handler {
	cfg := defaultHandlerConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		report := c.Check(r.Context(), probe)
		encodeReport(w, r, report, cfg)
	})
}

// Mux returns an *http.ServeMux with /livez, /readyz, and /startupz mounted
// (customizable via WithProbePaths).
func (c *Checker) Mux(opts ...HandlerOption) *http.ServeMux {
	cfg := defaultHandlerConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	mux := http.NewServeMux()
	mux.Handle(cfg.livenessPath, c.Handler(ProbeLiveness, opts...))
	mux.Handle(cfg.readinessPath, c.Handler(ProbeReadiness, opts...))
	mux.Handle(cfg.startupPath, c.Handler(ProbeStartup, opts...))
	return mux
}

func copyMonitors(monitors []Monitor) []Monitor {
	if len(monitors) == 0 {
		return nil
	}
	cp := make([]Monitor, len(monitors))
	copy(cp, monitors)
	return cp
}

// Handler returns a standalone http.Handler that runs monitors on GET requests
// with no caching or state tracking. For Kubernetes probes, singleflight
// caching, graceful draining, and thresholds, use New().Handler(...).
func Handler(monitors []Monitor, opts ...HandlerOption) (http.Handler, error) {
	cfg := defaultHandlerConfig()
	// Standalone Handler defaults to detailed output unless overridden.
	cfg.detailed = true
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	snapshot := copyMonitors(monitors)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		report, _ := Run(
			r.Context(),
			snapshot,
			WithTimeout(cfg.timeout),
			WithConcurrency(cfg.concurrency),
		)
		encodeReport(w, r, report, cfg)
	}), nil
}

// Middleware returns standard net/http middleware that intercepts GET requests
// matching the configured endpoint (default "/health") and forwards all other
// requests to next.
func Middleware(monitors []Monitor, opts ...HandlerOption) (func(http.Handler) http.Handler, error) {
	cfg := defaultHandlerConfig()
	cfg.detailed = true
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	snapshot := copyMonitors(monitors)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != cfg.endpoint || r.Method != http.MethodGet {
				next.ServeHTTP(w, r)
				return
			}
			report, _ := Run(
				r.Context(),
				snapshot,
				WithTimeout(cfg.timeout),
				WithConcurrency(cfg.concurrency),
			)
			encodeReport(w, r, report, cfg)
		})
	}, nil
}
