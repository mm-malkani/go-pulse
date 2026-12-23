package pulse

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCheckerValidation(t *testing.T) {
	if _, err := New(WithCacheTTL(-time.Second)); err == nil {
		t.Fatal("expected error for negative cacheTTL")
	}
	if _, err := New(WithDefaultTimeout(0)); err == nil {
		t.Fatal("expected error for zero default timeout")
	}

	c, err := New()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := c.Register(nil); err == nil {
		t.Fatal("expected error for nil monitor")
	}
	m := stubMonitor{name: "x", fn: func(ctx context.Context) ServiceHealth { return ServiceHealth{Name: "x", Status: StatusUp} }}
	if err := c.Register(m, WithProbe(0)); err == nil {
		t.Fatal("expected error for zero probe mask")
	}
	if err := c.Register(m, WithFailureThreshold(0)); err == nil {
		t.Fatal("expected error for zero failureThreshold")
	}
	if err := c.Register(m, WithSuccessThreshold(0)); err == nil {
		t.Fatal("expected error for zero successThreshold")
	}
}

func TestCheckerProbeSeparationAndDegraded(t *testing.T) {
	c, err := New(WithCacheTTL(0))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	_ = c.Register(
		stubMonitor{name: "db", fn: func(ctx context.Context) ServiceHealth {
			return ServiceHealth{Name: "db", Status: StatusUp}
		}},
		WithProbe(ProbeReadiness),
	)
	_ = c.Register(
		stubMonitor{name: "analytics", fn: func(ctx context.Context) ServiceHealth {
			return ServiceHealth{Name: "analytics", Status: StatusDown}
		}},
		WithProbe(ProbeReadiness),
		WithOptional(),
	)

	// Liveness has no checks -> ok
	if rep := c.Check(context.Background(), ProbeLiveness); rep.Status != ReportStatusOK {
		t.Fatalf("expected liveness ok, got %+v", rep)
	}

	// Readiness has required db up + optional analytics down -> degraded
	rep := c.Check(context.Background(), ProbeReadiness)
	if rep.Status != ReportStatusDegraded {
		t.Fatalf("expected readiness degraded, got %+v", rep)
	}
	if len(rep.Services) != 2 || !rep.Services[1].Optional {
		t.Fatalf("expected optional flag on analytics, got %+v", rep.Services)
	}
}

func TestCheckerSingleflightCoalescing(t *testing.T) {
	c, err := New(WithCacheTTL(0))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var calls atomic.Int32
	_ = c.Register(
		stubMonitor{name: "slow-db", fn: func(ctx context.Context) ServiceHealth {
			calls.Add(1)
			time.Sleep(60 * time.Millisecond)
			return ServiceHealth{Name: "slow-db", Status: StatusUp}
		}},
		WithProbe(ProbeReadiness),
	)

	const callers = 15
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			rep := c.Check(context.Background(), ProbeReadiness)
			if rep.Status != ReportStatusOK {
				t.Errorf("expected ok, got %+v", rep)
			}
		}()
	}
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected singleflight to coalesce %d callers into 1 execution, got %d", callers, got)
	}
}

func TestCheckerTTLCache(t *testing.T) {
	c, err := New(WithCacheTTL(150 * time.Millisecond))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var calls atomic.Int32
	_ = c.Register(
		stubMonitor{name: "db", fn: func(ctx context.Context) ServiceHealth {
			calls.Add(1)
			return ServiceHealth{Name: "db", Status: StatusUp}
		}},
		WithProbe(ProbeReadiness),
	)

	_ = c.Check(context.Background(), ProbeReadiness)
	_ = c.Check(context.Background(), ProbeReadiness)
	_ = c.Check(context.Background(), ProbeReadiness)
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected cached result (1 call), got %d", got)
	}

	time.Sleep(180 * time.Millisecond)
	_ = c.Check(context.Background(), ProbeReadiness)
	if got := calls.Load(); got != 2 {
		t.Fatalf("expected cache expiry (2 calls), got %d", got)
	}
}

func TestCheckerGracefulDrainAndStartupGate(t *testing.T) {
	c, err := New(WithInitialStarted(false), WithCacheTTL(time.Minute))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Startup gate initially blocks /startupz.
	if rep := c.Check(context.Background(), ProbeStartup); rep.Status != ReportStatusError {
		t.Fatalf("expected startup error before SetStarted(true), got %+v", rep)
	}
	c.SetStarted(true)
	if rep := c.Check(context.Background(), ProbeStartup); rep.Status != ReportStatusOK {
		t.Fatalf("expected startup ok after SetStarted(true), got %+v", rep)
	}

	// Warm readiness cache.
	if rep := c.Check(context.Background(), ProbeReadiness); rep.Status != ReportStatusOK {
		t.Fatalf("expected readiness ok before drain, got %+v", rep)
	}

	// Drain invalidates readiness cache immediately while keeping liveness up.
	c.Drain()
	if !c.IsDraining() {
		t.Fatal("expected IsDraining() to be true")
	}
	rep := c.Check(context.Background(), ProbeReadiness)
	if rep.Status != ReportStatusError || !rep.Draining {
		t.Fatalf("expected readiness error with Draining=true, got %+v", rep)
	}
	if live := c.Check(context.Background(), ProbeLiveness); live.Status != ReportStatusOK {
		t.Fatalf("expected liveness ok during drain, got %+v", live)
	}
}

func TestCheckerThresholdsAndStateChangeHook(t *testing.T) {
	var rawStatus atomic.Int32 // 0 = up, 1 = down
	var events []StateChange
	var mu sync.Mutex

	c, err := New(
		WithCacheTTL(0),
		OnStateChange(func(ev StateChange) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		}),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	_ = c.Register(
		stubMonitor{name: "db", fn: func(ctx context.Context) ServiceHealth {
			if rawStatus.Load() == 0 {
				return ServiceHealth{Name: "db", Status: StatusUp}
			}
			return ServiceHealth{Name: "db", Status: StatusDown}
		}},
		WithProbe(ProbeReadiness),
		WithFailureThreshold(3),
		WithSuccessThreshold(2),
	)

	// Initial check sets state to up (no transition event).
	if rep := c.Check(context.Background(), ProbeReadiness); rep.Status != ReportStatusOK {
		t.Fatalf("expected initial up, got %+v", rep)
	}

	// 2 consecutive failures should NOT trip down (threshold = 3).
	rawStatus.Store(1)
	for i := 0; i < 2; i++ {
		if rep := c.Check(context.Background(), ProbeReadiness); rep.Status != ReportStatusOK {
			t.Fatalf("failure %d: expected hysteresis to stay up, got %+v", i+1, rep)
		}
	}

	// 3rd failure flips up -> down.
	if rep := c.Check(context.Background(), ProbeReadiness); rep.Status != ReportStatusError {
		t.Fatalf("failure 3: expected transition to down, got %+v", rep)
	}

	// 1 success should NOT recover (threshold = 2).
	rawStatus.Store(0)
	if rep := c.Check(context.Background(), ProbeReadiness); rep.Status != ReportStatusError {
		t.Fatalf("success 1: expected hysteresis to stay down, got %+v", rep)
	}

	// 2nd success recovers down -> up.
	if rep := c.Check(context.Background(), ProbeReadiness); rep.Status != ReportStatusOK {
		t.Fatalf("success 2: expected recovery to up, got %+v", rep)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(events) != 2 {
		t.Fatalf("expected 2 state transitions, got %d: %+v", len(events), events)
	}
	if events[0].From != StatusUp || events[0].To != StatusDown {
		t.Fatalf("expected first transition up->down, got %+v", events[0])
	}
	if events[1].From != StatusDown || events[1].To != StatusUp {
		t.Fatalf("expected second transition down->up, got %+v", events[1])
	}
}

func TestCheckerConfigErrorType(t *testing.T) {
	_, err := New(WithCacheTTL(-1))
	var cfgErr *ConfigError
	if !errors.As(err, &cfgErr) {
		t.Fatalf("expected *ConfigError, got %T", err)
	}
}
