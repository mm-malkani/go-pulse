package pulse

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultTimeout is the default per-monitor execution timeout.
	DefaultTimeout = 5 * time.Second
	// DefaultConcurrency is the default maximum number of concurrent checks.
	DefaultConcurrency = 10
	// DefaultCacheTTL is the default per-probe cache TTL for Checker.
	DefaultCacheTTL = 2 * time.Second
)

// Status represents the health state of a single service.
type Status string

const (
	// StatusUp indicates the service responded as healthy.
	StatusUp Status = "up"
	// StatusDown indicates the service failed, panicked, or timed out.
	StatusDown Status = "down"
)

// ReportStatus represents the aggregate health state across checks.
type ReportStatus string

const (
	// ReportStatusOK indicates all required and optional checks reported up.
	ReportStatusOK ReportStatus = "ok"
	// ReportStatusDegraded indicates all required checks are up, but one or
	// more optional checks reported down. HTTP handlers still return 200.
	ReportStatusDegraded ReportStatus = "degraded"
	// ReportStatusError indicates a required check is down, the service is
	// draining (readiness), startup has not completed (startup), or no monitors
	// were passed to Run. HTTP handlers return 503.
	ReportStatusError ReportStatus = "error"
)

// Probe identifies a Kubernetes-style health probe role. Roles can be combined
// using bitwise OR when registering a check.
type Probe uint8

const (
	// ProbeLiveness indicates the process is alive and not deadlocked.
	// Avoid registering external database checks here.
	ProbeLiveness Probe = 1 << iota
	// ProbeReadiness indicates the instance is ready to serve traffic.
	ProbeReadiness
	// ProbeStartup indicates the instance has completed initialization.
	ProbeStartup
)

// ServiceHealth is the JSON-serializable result for a single monitor.
type ServiceHealth struct {
	Name     string `json:"name"`
	Status   Status `json:"status"`
	Latency  int64  `json:"latency"`
	Optional bool   `json:"optional,omitempty"`
}

// Report is the JSON-serializable aggregate result returned by Run or Checker.Check.
type Report struct {
	Status    ReportStatus    `json:"status"`
	Timestamp string          `json:"timestamp"`
	Draining  bool            `json:"draining,omitempty"`
	Services  []ServiceHealth `json:"services"`
}

// StateChange describes a transition between health states for a registered
// check. It is passed to the OnStateChange hook on Checker.
type StateChange struct {
	Name      string
	From      Status
	To        Status
	Probe     Probe
	Optional  bool
	Latency   int64
	Timestamp time.Time
}

// Monitor defines a single health check executed by the engine.
// Implementations must not panic; if one does, the engine recovers it and
// reports the service as down.
type Monitor interface {
	Name() string
	Check(ctx context.Context) ServiceHealth
}

type runConfig struct {
	timeout     time.Duration
	concurrency int
}

func defaultRunConfig() runConfig {
	return runConfig{
		timeout:     DefaultTimeout,
		concurrency: DefaultConcurrency,
	}
}

func (c runConfig) validate() error {
	if c.timeout <= 0 {
		return &ConfigError{Field: "timeout", Message: "must be greater than 0"}
	}
	if c.concurrency <= 0 {
		return &ConfigError{Field: "concurrency", Message: "must be a positive integer"}
	}
	return nil
}

// Option configures Run.
type Option func(*runConfig)

// WithTimeout sets the per-monitor timeout.
func WithTimeout(d time.Duration) Option {
	return func(c *runConfig) {
		c.timeout = d
	}
}

// WithConcurrency sets the maximum number of monitors checked concurrently.
func WithConcurrency(n int) Option {
	return func(c *runConfig) {
		c.concurrency = n
	}
}

func monitorName(m Monitor, index int) string {
	if m != nil {
		if name := strings.TrimSpace(m.Name()); name != "" {
			return name
		}
	}
	return fmt.Sprintf("monitor-%d", index+1)
}

func checkOne(ctx context.Context, m Monitor, index int, timeout time.Duration) ServiceHealth {
	startedAt := time.Now()
	fallback := monitorName(m, index)

	down := func() ServiceHealth {
		return ServiceHealth{
			Name:    fallback,
			Status:  StatusDown,
			Latency: time.Since(startedAt).Milliseconds(),
		}
	}

	if m == nil {
		return down()
	}

	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if checkCtx.Err() != nil {
		return down()
	}

	type outcome struct {
		result ServiceHealth
		ok     bool
	}

	done := make(chan outcome, 1)
	go func() {
		defer func() {
			if recover() != nil {
				done <- outcome{ok: false}
			}
		}()
		res := m.Check(checkCtx)
		done <- outcome{result: res, ok: true}
	}()

	select {
	case <-checkCtx.Done():
		return down()
	case out := <-done:
		if !out.ok {
			return down()
		}
		if out.result.Status != StatusUp && out.result.Status != StatusDown {
			return down()
		}
		name := strings.TrimSpace(out.result.Name)
		if name == "" {
			name = fallback
		}
		return ServiceHealth{
			Name:    name,
			Status:  out.result.Status,
			Latency: time.Since(startedAt).Milliseconds(),
		}
	}
}

// Run executes all provided monitors concurrently with bounded concurrency and
// per-monitor timeouts, returning a deterministic Report ordered identically
// to the input slice.
func Run(ctx context.Context, monitors []Monitor, opts ...Option) (Report, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	cfg := defaultRunConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.validate(); err != nil {
		return Report{}, err
	}

	if len(monitors) == 0 {
		return Report{
			Status:    ReportStatusError,
			Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
			Services:  []ServiceHealth{},
		}, nil
	}

	services := make([]ServiceHealth, len(monitors))
	workerCount := cfg.concurrency
	if workerCount > len(monitors) {
		workerCount = len(monitors)
	}

	jobs := make(chan int, len(monitors))
	for i := range monitors {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	wg.Add(workerCount)
	for i := 0; i < workerCount; i++ {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				services[idx] = checkOne(ctx, monitors[idx], idx, cfg.timeout)
			}
		}()
	}
	wg.Wait()

	status := ReportStatusOK
	for _, s := range services {
		if s.Status != StatusUp {
			status = ReportStatusError
			break
		}
	}

	return Report{
		Status:    status,
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Services:  services,
	}, nil
}
