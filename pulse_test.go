package pulse

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type stubMonitor struct {
	name string
	fn   func(ctx context.Context) ServiceHealth
}

func (s stubMonitor) Name() string                       { return s.name }
func (s stubMonitor) Check(ctx context.Context) ServiceHealth { return s.fn(ctx) }

func TestRunEmptyMonitors(t *testing.T) {
	report, err := Run(context.Background(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if report.Status != ReportStatusError {
		t.Fatalf("expected status %q, got %q", ReportStatusError, report.Status)
	}
	if report.Services == nil || len(report.Services) != 0 {
		t.Fatalf("expected empty non-nil services slice, got %#v", report.Services)
	}
	if report.Timestamp == "" {
		t.Fatal("expected non-empty timestamp")
	}

	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if _, ok := decoded["services"].([]any); !ok {
		t.Fatalf("expected JSON services to be an array, got %T", decoded["services"])
	}
}

func TestRunConfigValidation(t *testing.T) {
	tests := []struct {
		name string
		opts []Option
	}{
		{"zero timeout", []Option{WithTimeout(0)}},
		{"negative timeout", []Option{WithTimeout(-time.Second)}},
		{"zero concurrency", []Option{WithConcurrency(0)}},
		{"negative concurrency", []Option{WithConcurrency(-2)}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Run(context.Background(), nil, tc.opts...)
			var cfgErr *ConfigError
			if !errors.As(err, &cfgErr) {
				t.Fatalf("expected *ConfigError, got %T (%v)", err, err)
			}
		})
	}
}

func TestRunOrderingAndStatusAggregation(t *testing.T) {
	monitors := []Monitor{
		stubMonitor{name: "slow-up", fn: func(ctx context.Context) ServiceHealth {
			time.Sleep(25 * time.Millisecond)
			return ServiceHealth{Name: "slow-up", Status: StatusUp}
		}},
		stubMonitor{name: "fast-down", fn: func(ctx context.Context) ServiceHealth {
			return ServiceHealth{Name: "fast-down", Status: StatusDown}
		}},
		stubMonitor{name: "fast-up", fn: func(ctx context.Context) ServiceHealth {
			return ServiceHealth{Name: "fast-up", Status: StatusUp}
		}},
	}

	report, err := Run(context.Background(), monitors, WithConcurrency(3))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if report.Status != ReportStatusError {
		t.Fatalf("expected %q, got %q", ReportStatusError, report.Status)
	}
	wantNames := []string{"slow-up", "fast-down", "fast-up"}
	wantStatuses := []Status{StatusUp, StatusDown, StatusUp}
	for i := range wantNames {
		if report.Services[i].Name != wantNames[i] {
			t.Fatalf("index %d: want name %q, got %q", i, wantNames[i], report.Services[i].Name)
		}
		if report.Services[i].Status != wantStatuses[i] {
			t.Fatalf("index %d: want status %q, got %q", i, wantStatuses[i], report.Services[i].Status)
		}
		if report.Services[i].Latency < 0 {
			t.Fatalf("index %d: negative latency %d", i, report.Services[i].Latency)
		}
	}
}

func TestRunAllUp(t *testing.T) {
	monitors := []Monitor{
		stubMonitor{name: "a", fn: func(ctx context.Context) ServiceHealth { return ServiceHealth{Name: "a", Status: StatusUp} }},
		stubMonitor{name: "b", fn: func(ctx context.Context) ServiceHealth { return ServiceHealth{Name: "b", Status: StatusUp} }},
	}

	report, err := Run(context.Background(), monitors)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if report.Status != ReportStatusOK {
		t.Fatalf("expected %q, got %q", ReportStatusOK, report.Status)
	}
}

func TestRunErrorIsolationPanicNilAndInvalidStatus(t *testing.T) {
	monitors := []Monitor{
		nil,
		stubMonitor{name: "panicker", fn: func(ctx context.Context) ServiceHealth {
			panic("boom")
		}},
		stubMonitor{name: "bad-status", fn: func(ctx context.Context) ServiceHealth {
			return ServiceHealth{Name: "bad-status", Status: Status("unknown")}
		}},
		stubMonitor{name: "healthy", fn: func(ctx context.Context) ServiceHealth {
			return ServiceHealth{Name: "", Status: StatusUp}
		}},
	}

	report, err := Run(context.Background(), monitors)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if report.Status != ReportStatusError {
		t.Fatalf("expected %q, got %q", ReportStatusError, report.Status)
	}

	if report.Services[0].Name != "monitor-1" || report.Services[0].Status != StatusDown {
		t.Fatalf("unexpected nil monitor result: %+v", report.Services[0])
	}
	if report.Services[1].Name != "panicker" || report.Services[1].Status != StatusDown {
		t.Fatalf("unexpected panicker result: %+v", report.Services[1])
	}
	if report.Services[2].Name != "bad-status" || report.Services[2].Status != StatusDown {
		t.Fatalf("unexpected bad-status result: %+v", report.Services[2])
	}
	if report.Services[3].Name != "healthy" || report.Services[3].Status != StatusUp {
		t.Fatalf("unexpected healthy fallback-name result: %+v", report.Services[3])
	}
}

func TestRunTimeoutAbortsSlowMonitor(t *testing.T) {
	var ctxDone atomic.Bool
	monitors := []Monitor{
		stubMonitor{name: "hang", fn: func(ctx context.Context) ServiceHealth {
			<-ctx.Done()
			ctxDone.Store(true)
			return ServiceHealth{Name: "hang", Status: StatusUp}
		}},
	}

	report, err := Run(context.Background(), monitors, WithTimeout(40*time.Millisecond))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if report.Services[0].Status != StatusDown {
		t.Fatalf("expected timed-out monitor to be down, got %+v", report.Services[0])
	}

	// Give goroutine a moment to observe cancellation.
	deadline := time.Now().Add(200 * time.Millisecond)
	for !ctxDone.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !ctxDone.Load() {
		t.Fatal("expected monitor context to be cancelled on timeout")
	}
}

func TestRunBoundedConcurrency(t *testing.T) {
	const limit = 2
	const total = 6
	var active, maxActive atomic.Int32

	monitors := make([]Monitor, total)
	for i := range monitors {
		monitors[i] = stubMonitor{
			name: "m",
			fn: func(ctx context.Context) ServiceHealth {
				cur := active.Add(1)
				for {
					prev := maxActive.Load()
					if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(20 * time.Millisecond)
				active.Add(-1)
				return ServiceHealth{Name: "m", Status: StatusUp}
			},
		}
	}

	report, err := Run(context.Background(), monitors, WithConcurrency(limit))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if report.Status != ReportStatusOK {
		t.Fatalf("expected ok, got %q", report.Status)
	}
	if got := maxActive.Load(); got > limit {
		t.Fatalf("expected max concurrency <= %d, got %d", limit, got)
	}
}
