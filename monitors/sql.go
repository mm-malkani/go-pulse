package monitors

import (
	"context"
	"time"

	pulse "github.com/mm-malkani/go-pulse"
)

// Pinger is the minimal interface satisfied by *sql.DB and custom database
// wrappers without importing any database driver.
type Pinger interface {
	PingContext(ctx context.Context) error
}

// SQLMonitor checks database connectivity using PingContext. It supports
// Postgres, MySQL, MSSQL, SQLite, and any other driver backed by database/sql.
// The monitor never closes the caller-owned Pinger.
type SQLMonitor struct {
	name   string
	pinger Pinger
}

// NewSQLMonitor creates a monitor that pings the provided Pinger.
func NewSQLMonitor(name string, pinger Pinger) *SQLMonitor {
	return &SQLMonitor{name: name, pinger: pinger}
}

func (m *SQLMonitor) Name() string {
	return m.name
}

func (m *SQLMonitor) Check(ctx context.Context) pulse.ServiceHealth {
	startedAt := time.Now()
	if ctx.Err() != nil || m.pinger == nil {
		return result(m.name, pulse.StatusDown, startedAt)
	}
	if err := m.pinger.PingContext(ctx); err != nil {
		return result(m.name, pulse.StatusDown, startedAt)
	}
	return result(m.name, pulse.StatusUp, startedAt)
}
