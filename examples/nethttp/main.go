package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	pulse "github.com/mm-malkani/go-pulse"
	"github.com/mm-malkani/go-pulse/monitors"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	checker, err := pulse.New(
		pulse.WithCacheTTL(2*time.Second),
		pulse.WithDefaultTimeout(3*time.Second),
		pulse.WithInitialStarted(false),
		pulse.OnStateChange(func(ev pulse.StateChange) {
			logger.Warn("health state changed",
				"service", ev.Name,
				"from", ev.From,
				"to", ev.To,
				"optional", ev.Optional,
				"latency_ms", ev.Latency,
			)
		}),
	)
	if err != nil {
		logger.Error("failed to create checker", "error", err)
		os.Exit(1)
	}

	_ = checker.Register(
		monitors.NewFuncMonitor("primary-db", func(ctx context.Context) error {
			// Replace with: monitors.NewSQLMonitor("primary-db", db)
			return nil
		}),
		pulse.WithProbe(pulse.ProbeReadiness),
		pulse.WithFailureThreshold(3),
		pulse.WithSuccessThreshold(2),
	)

	_ = checker.Register(
		monitors.NewHTTPMonitor("analytics-api", "https://example.com"),
		pulse.WithProbe(pulse.ProbeReadiness),
		pulse.WithOptional(),
	)

	mux := checker.Mux(
		pulse.WithDetailsFunc(func(r *http.Request) bool {
			return r.Header.Get("X-Internal") == "true"
		}),
	)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	srv := &http.Server{Addr: ":8080", Handler: mux}

	go func() {
		logger.Info("listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	// Signal Kubernetes /startupz that initialization has completed.
	checker.SetStarted(true)

	// Graceful shutdown: flip /readyz to 503 immediately while /livez stays 200.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	logger.Info("draining readiness probe")
	checker.Drain()
	time.Sleep(2 * time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
