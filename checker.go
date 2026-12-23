package pulse

import (
	"context"
	"sync"
	"time"
)

// CheckerOption configures a Checker created with New.
type CheckerOption func(*checkerConfig)

type checkerConfig struct {
	runConfig
	cacheTTL      time.Duration
	started       bool
	onStateChange func(StateChange)
}

func defaultCheckerConfig() checkerConfig {
	return checkerConfig{
		runConfig: defaultRunConfig(),
		cacheTTL:  DefaultCacheTTL,
		started:   true,
	}
}

// WithDefaultTimeout sets the default per-check timeout on a Checker.
func WithDefaultTimeout(d time.Duration) CheckerOption {
	return func(c *checkerConfig) {
		c.timeout = d
	}
}

// WithDefaultConcurrency sets the maximum concurrent checks per probe run.
func WithDefaultConcurrency(n int) CheckerOption {
	return func(c *checkerConfig) {
		c.concurrency = n
	}
}

// WithCacheTTL sets how long probe results are cached. Set to 0 to disable
// caching while keeping singleflight request coalescing active.
func WithCacheTTL(d time.Duration) CheckerOption {
	return func(c *checkerConfig) {
		c.cacheTTL = d
	}
}

// WithInitialStarted controls whether /startupz initially reports ok (default
// true). Set to false when you want /startupz to return 503 until SetStarted(true)
// is called.
func WithInitialStarted(started bool) CheckerOption {
	return func(c *checkerConfig) {
		c.started = started
	}
}

// OnStateChange registers a callback invoked whenever a check transitions
// between StatusUp and StatusDown after applying its configured thresholds.
// The callback is invoked without holding internal locks, making it safe to log
// (e.g. with log/slog), update metrics, or send alerts.
func OnStateChange(fn func(StateChange)) CheckerOption {
	return func(c *checkerConfig) {
		c.onStateChange = fn
	}
}

// CheckOption configures an individual check registered on a Checker.
type CheckOption func(*checkConfig)

type checkConfig struct {
	probe            Probe
	optional         bool
	timeout          time.Duration
	failureThreshold int
	successThreshold int
}

func defaultCheckConfig() checkConfig {
	return checkConfig{
		probe:            ProbeReadiness,
		failureThreshold: 1,
		successThreshold: 1,
	}
}

// WithProbe assigns one or more probe roles to a check (bitwise OR allowed).
// Defaults to ProbeReadiness.
func WithProbe(p Probe) CheckOption {
	return func(c *checkConfig) {
		c.probe = p
	}
}

// WithOptional marks a check as non-critical. When an optional check is down,
// the aggregate report status becomes ReportStatusDegraded (HTTP 200) instead
// of ReportStatusError (HTTP 503).
func WithOptional() CheckOption {
	return func(c *checkConfig) {
		c.optional = true
	}
}

// WithCheckTimeout overrides the Checker's default timeout for a single check.
func WithCheckTimeout(d time.Duration) CheckOption {
	return func(c *checkConfig) {
		c.timeout = d
	}
}

// WithFailureThreshold requires n consecutive failures before an up check
// transitions to down. Defaults to 1.
func WithFailureThreshold(n int) CheckOption {
	return func(c *checkConfig) {
		c.failureThreshold = n
	}
}

// WithSuccessThreshold requires n consecutive successes before a down check
// transitions to up. Defaults to 1.
func WithSuccessThreshold(n int) CheckOption {
	return func(c *checkConfig) {
		c.successThreshold = n
	}
}

type registeredCheck struct {
	monitor Monitor
	cfg     checkConfig
	index   int

	// Mutable state protected by Checker.mu.
	initialized          bool
	effectiveStatus      Status
	consecutiveFailures  int
	consecutiveSuccesses int
}

type cachedReport struct {
	report    Report
	expiresAt time.Time
}

type inflightCall struct {
	done   chan struct{}
	report Report
}

// Checker coordinates Kubernetes-style health probes (liveness, readiness,
// startup) with built-in singleflight coalescing, TTL caching, graceful
// shutdown draining, flap-resistant thresholds, and state-transition hooks.
type Checker struct {
	cfg checkerConfig

	mu       sync.Mutex
	checks   []*registeredCheck
	draining bool
	started  bool
	cache    map[Probe]cachedReport
	inflight map[Probe]*inflightCall
	gen      map[Probe]uint64
}

// New creates a new Checker configured with opts.
func New(opts ...CheckerOption) (*Checker, error) {
	cfg := defaultCheckerConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.runConfig.validate(); err != nil {
		return nil, err
	}
	if cfg.cacheTTL < 0 {
		return nil, &ConfigError{Field: "cacheTTL", Message: "must be >= 0"}
	}

	return &Checker{
		cfg:      cfg,
		started:  cfg.started,
		cache:    make(map[Probe]cachedReport),
		inflight: make(map[Probe]*inflightCall),
		gen:      make(map[Probe]uint64),
	}, nil
}

// Register adds a monitor to the Checker.
func (c *Checker) Register(m Monitor, opts ...CheckOption) error {
	if m == nil {
		return &ConfigError{Field: "monitor", Message: "must not be nil"}
	}

	cfg := defaultCheckConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.probe == 0 {
		return &ConfigError{Field: "probe", Message: "must specify at least one Probe flag"}
	}
	if cfg.timeout < 0 {
		return &ConfigError{Field: "checkTimeout", Message: "must be >= 0"}
	}
	if cfg.failureThreshold <= 0 {
		return &ConfigError{Field: "failureThreshold", Message: "must be a positive integer"}
	}
	if cfg.successThreshold <= 0 {
		return &ConfigError{Field: "successThreshold", Message: "must be a positive integer"}
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	entry := &registeredCheck{
		monitor: m,
		cfg:     cfg,
		index:   len(c.checks),
	}
	c.checks = append(c.checks, entry)

	// Invalidate cached results for affected probes.
	for _, p := range []Probe{ProbeLiveness, ProbeReadiness, ProbeStartup} {
		if cfg.probe&p != 0 {
			delete(c.cache, p)
			c.gen[p]++
		}
	}
	return nil
}

// Drain marks the service as draining so ProbeReadiness immediately returns
// ReportStatusError (HTTP 503) with Draining=true while ProbeLiveness stays ok.
func (c *Checker) Drain() {
	c.SetDraining(true)
}

// SetDraining updates the draining state and invalidates the readiness cache.
func (c *Checker) SetDraining(draining bool) {
	c.mu.Lock()
	c.draining = draining
	delete(c.cache, ProbeReadiness)
	c.gen[ProbeReadiness]++
	c.mu.Unlock()
}

// IsDraining reports whether the Checker is currently in draining state.
func (c *Checker) IsDraining() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.draining
}

// SetStarted updates the startup state for ProbeStartup and invalidates its cache.
func (c *Checker) SetStarted(started bool) {
	c.mu.Lock()
	c.started = started
	delete(c.cache, ProbeStartup)
	c.gen[ProbeStartup]++
	c.mu.Unlock()
}

// IsStarted reports whether startup has completed.
func (c *Checker) IsStarted() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.started
}

// Check executes (or returns a cached/coalesced result for) the given probe.
func (c *Checker) Check(ctx context.Context, probe Probe) Report {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()

	// Graceful drain short-circuits readiness immediately.
	if probe == ProbeReadiness && c.draining {
		c.mu.Unlock()
		return Report{
			Status:    ReportStatusError,
			Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
			Draining:  true,
		}
	}

	// Startup gate short-circuits startup until SetStarted(true).
	if probe == ProbeStartup && !c.started {
		c.mu.Unlock()
		return Report{
			Status:    ReportStatusError,
			Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		}
	}

	// Return cached report if still fresh.
	if c.cfg.cacheTTL > 0 {
		if entry, ok := c.cache[probe]; ok && time.Now().Before(entry.expiresAt) {
			rep := cloneReport(entry.report)
			c.mu.Unlock()
			return rep
		}
	}

	// Singleflight: coalesce concurrent requests for the same probe.
	if call, ok := c.inflight[probe]; ok {
		c.mu.Unlock()
		select {
		case <-call.done:
			return cloneReport(call.report)
		case <-ctx.Done():
			return Report{
				Status:    ReportStatusError,
				Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
			}
		}
	}

	call := &inflightCall{done: make(chan struct{})}
	c.inflight[probe] = call
	startGen := c.gen[probe]

	matching := make([]*registeredCheck, 0, len(c.checks))
	for _, chk := range c.checks {
		if chk.cfg.probe&probe != 0 {
			matching = append(matching, chk)
		}
	}
	c.mu.Unlock()

	// Detach cancellation so one disconnecting client does not abort a shared
	// health check for other callers waiting on the same singleflight call.
	sharedCtx := context.WithoutCancel(ctx)
	report, transitions := c.executeProbe(sharedCtx, probe, matching)

	c.mu.Lock()
	call.report = report
	delete(c.inflight, probe)
	if c.cfg.cacheTTL > 0 && c.gen[probe] == startGen {
		c.cache[probe] = cachedReport{
			report:    report,
			expiresAt: time.Now().Add(c.cfg.cacheTTL),
		}
	}
	close(call.done)
	c.mu.Unlock()

	// Invoke state-transition hook outside the lock to avoid deadlocks.
	if c.cfg.onStateChange != nil {
		for _, ev := range transitions {
			c.cfg.onStateChange(ev)
		}
	}

	return cloneReport(report)
}

func (c *Checker) executeProbe(ctx context.Context, probe Probe, matching []*registeredCheck) (Report, []StateChange) {
	now := time.Now().UTC()
	if len(matching) == 0 {
		return Report{
			Status:    ReportStatusOK,
			Timestamp: now.Format(time.RFC3339Nano),
			Services:  []ServiceHealth{},
		}, nil
	}

	rawResults := make([]ServiceHealth, len(matching))
	workerCount := c.cfg.concurrency
	if workerCount > len(matching) {
		workerCount = len(matching)
	}

	jobs := make(chan int, len(matching))
	for i := range matching {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	wg.Add(workerCount)
	for i := 0; i < workerCount; i++ {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				chk := matching[idx]
				timeout := chk.cfg.timeout
				if timeout == 0 {
					timeout = c.cfg.timeout
				}
				rawResults[idx] = checkOne(ctx, chk.monitor, chk.index, timeout)
			}
		}()
	}
	wg.Wait()

	services := make([]ServiceHealth, len(matching))
	var transitions []StateChange
	agg := ReportStatusOK

	c.mu.Lock()
	for i, chk := range matching {
		raw := rawResults[i]
		prev := chk.effectiveStatus
		hadInit := chk.initialized

		if !chk.initialized {
			chk.initialized = true
			chk.effectiveStatus = raw.Status
			if raw.Status == StatusUp {
				chk.consecutiveSuccesses = 1
				chk.consecutiveFailures = 0
			} else {
				chk.consecutiveFailures = 1
				chk.consecutiveSuccesses = 0
			}
		} else if raw.Status == StatusUp {
			chk.consecutiveSuccesses++
			chk.consecutiveFailures = 0
			if chk.effectiveStatus == StatusDown && chk.consecutiveSuccesses >= chk.cfg.successThreshold {
				chk.effectiveStatus = StatusUp
			}
		} else {
			chk.consecutiveFailures++
			chk.consecutiveSuccesses = 0
			if chk.effectiveStatus == StatusUp && chk.consecutiveFailures >= chk.cfg.failureThreshold {
				chk.effectiveStatus = StatusDown
			}
		}

		if hadInit && prev != chk.effectiveStatus {
			transitions = append(transitions, StateChange{
				Name:      raw.Name,
				From:      prev,
				To:        chk.effectiveStatus,
				Probe:     probe,
				Optional:  chk.cfg.optional,
				Latency:   raw.Latency,
				Timestamp: now,
			})
		}

		services[i] = ServiceHealth{
			Name:     raw.Name,
			Status:   chk.effectiveStatus,
			Latency:  raw.Latency,
			Optional: chk.cfg.optional,
		}

		if chk.effectiveStatus != StatusUp {
			if chk.cfg.optional {
				if agg == ReportStatusOK {
					agg = ReportStatusDegraded
				}
			} else {
				agg = ReportStatusError
			}
		}
	}
	c.mu.Unlock()

	return Report{
		Status:    agg,
		Timestamp: now.Format(time.RFC3339Nano),
		Services:  services,
	}, transitions
}

func cloneReport(r Report) Report {
	if r.Services == nil {
		return r
	}
	cp := make([]ServiceHealth, len(r.Services))
	copy(cp, r.Services)
	r.Services = cp
	return r
}
