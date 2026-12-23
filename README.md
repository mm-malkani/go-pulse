# go-pulse

Zero-dependency Go health checks with **Kubernetes-safe probes**, **singleflight TTL caching**, **graceful shutdown draining**, **flap protection**, and **`slog`/metrics hooks** — in 10 lines.

## Why `go-pulse`?

Most health-check libraries are just lists of `Ping()` wrappers. In Go, wrapping any client takes one line — what actually causes production outages is *everything around the check*:

- **Wrong probe wiring:** One database blip kills your pod via `/livez` instead of pulling traffic via `/readyz`.
- **Thundering herds:** K8s, load balancers, and dashboards all hit `/readyz` at once and DDoS your DB.
- **502 deploy spikes:** Your server shuts down before the load balancer stops sending traffic.
- **Flapping alerts:** A single 100ms timeout pages on-call and pulls healthy pods out of rotation.
- **Topology leaks:** Public `/health` endpoints expose internal database names and latencies.

`go-pulse` solves all five out of the box using only the Go standard library.

## Features

- **Liveness, Readiness & Startup Probes:** Mount `/livez`, `/readyz`, and `/startupz` with `checker.Mux()`, plus `Optional` checks that report `"degraded"` (HTTP `200`) instead of causing an outage (`503`).
- **Singleflight + TTL Cache:** Concurrent requests to the same probe coalesce into a single execution, and results are cached for a configurable TTL (default `2s`). Disconnecting callers never cancel the shared check.
- **Graceful Shutdown Drain:** `checker.Drain()` immediately flips `/readyz` to `503` (`"draining": true`) while `/livez` stays `200`, eliminating deploy-time 502s.
- **Flap Protection & Transition Hooks:** Per-check `failureThreshold` and `successThreshold` hysteresis, plus lock-free `OnStateChange` callbacks for `log/slog`, Prometheus, or alerting.
- **Safe-by-Default Redaction:** `Checker.Handler` / `Checker.Mux` redact `services` by default. Use `WithDetailed()` or `WithDetailsFunc(func(*http.Request) bool)` to expose details only to authorized callers.
- **Zero External Dependencies:** Pure Go standard library (`go 1.22+`).

## Installation

```bash
go get github.com/mm-malkani/go-pulse
```

## Quick Start (Production `net/http`)

```go
package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	pulse "github.com/mm-malkani/go-pulse"
	"github.com/mm-malkani/go-pulse/monitors"
)

func main() {
	checker, err := pulse.New(
		pulse.WithCacheTTL(2*time.Second),
		pulse.OnStateChange(func(ev pulse.StateChange) {
			slog.Warn("health transition", "service", ev.Name, "from", ev.From, "to", ev.To)
		}),
	)
	if err != nil {
		panic(err)
	}

	// Required dependency on /readyz with flap protection.
	_ = checker.Register(
		monitors.NewSQLMonitor("primary-db", db), // *sql.DB satisfies monitors.Pinger
		pulse.WithProbe(pulse.ProbeReadiness),
		pulse.WithFailureThreshold(3),
		pulse.WithSuccessThreshold(2),
	)

	// Optional dependency: reports "degraded" (HTTP 200) if down.
	_ = checker.Register(
		monitors.NewHTTPMonitor("analytics", "https://analytics.internal/health"),
		pulse.WithProbe(pulse.ProbeReadiness),
		pulse.WithOptional(),
	)

	// Mounts /livez, /readyz, and /startupz with details redacted by default.
	mux := checker.Mux()
	srv := &http.Server{Addr: ":8080", Handler: mux}

	// On SIGTERM:
	//   checker.Drain()      // /readyz -> 503 immediately, /livez stays 200
	//   srv.Shutdown(ctx)    // finish in-flight requests cleanly
	_ = srv.ListenAndServe()
	os.Exit(0)
}
```

See [examples/nethttp/main.go](examples/nethttp/main.go) for a complete runnable example with `SIGTERM` draining and `WithDetailsFunc`.

## Built-In Monitors (`monitors/`)

Intentionally minimal — bring your own driver and wrap anything else with `NewFuncMonitor`:

| Monitor | Description |
| :--- | :--- |
| `NewFuncMonitor(name, fn)` | Wraps any `func(ctx context.Context) error` (Redis, Mongo, Kafka, custom checks) |
| `NewSQLMonitor(name, pinger)` | Calls `PingContext(ctx)` on `*sql.DB` (Postgres, MySQL, MSSQL, SQLite) or any `Pinger` |
| `NewHTTPMonitor(name, url, opts...)` | HTTP `GET` probe; expects 2xx |

## JSON Contract

Redacted (default on `Checker.Mux` / `Checker.Handler`):

```json
{
  "status": "ok",
  "timestamp": "2026-12-24T00:00:00.000000000Z"
}
```

Detailed (`WithDetailed()`, authorized `WithDetailsFunc`, or `pulse.Run`):

```json
{
  "status": "degraded",
  "timestamp": "2026-12-24T00:00:00.000000000Z",
  "services": [
    { "name": "primary-db", "status": "up", "latency": 4 },
    { "name": "analytics", "status": "down", "latency": 120, "optional": true }
  ]
}
```

- `ok` → HTTP `200`
- `degraded` (only optional checks down) → HTTP `200`
- `error` (required check down, draining, or startup gate closed) → HTTP `503`

## Development

```bash
go vet ./...
go build ./...
go test -race -v ./...
```

## License

MIT
