// Package monitors provides zero-dependency, standard-library health-check
// monitors implementing pulse.Monitor.
package monitors

import (
	"context"
	"time"

	pulse "github.com/mm-malkani/go-pulse"
)

// FuncMonitor adapts a simple error-returning function into a pulse.Monitor.
type FuncMonitor struct {
	name string
	fn   func(ctx context.Context) error
}

// NewFuncMonitor creates a monitor backed by fn. Returning nil reports StatusUp;
// returning a non-nil error (or a nil fn) reports StatusDown.
func NewFuncMonitor(name string, fn func(ctx context.Context) error) *FuncMonitor {
	return &FuncMonitor{name: name, fn: fn}
}

func (m *FuncMonitor) Name() string {
	return m.name
}

func (m *FuncMonitor) Check(ctx context.Context) pulse.ServiceHealth {
	startedAt := time.Now()
	if ctx.Err() != nil || m.fn == nil {
		return result(m.name, pulse.StatusDown, startedAt)
	}
	if err := m.fn(ctx); err != nil {
		return result(m.name, pulse.StatusDown, startedAt)
	}
	return result(m.name, pulse.StatusUp, startedAt)
}

func result(name string, status pulse.Status, startedAt time.Time) pulse.ServiceHealth {
	return pulse.ServiceHealth{
		Name:    name,
		Status:  status,
		Latency: time.Since(startedAt).Milliseconds(),
	}
}
