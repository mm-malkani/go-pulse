package monitors

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	pulse "github.com/mm-malkani/go-pulse"
)

type fakePinger struct {
	err error
}

func (f fakePinger) PingContext(ctx context.Context) error {
	return f.err
}

func TestSQLMonitor(t *testing.T) {
	up := NewSQLMonitor("pg", fakePinger{})
	if got := up.Check(context.Background()); got.Status != pulse.StatusUp || got.Name != "pg" {
		t.Fatalf("expected up, got %+v", got)
	}

	down := NewSQLMonitor("pg", fakePinger{err: errors.New("connection refused")})
	if got := down.Check(context.Background()); got.Status != pulse.StatusDown {
		t.Fatalf("expected down, got %+v", got)
	}

	nilDB := NewSQLMonitor("pg", nil)
	if got := nilDB.Check(context.Background()); got.Status != pulse.StatusDown {
		t.Fatalf("expected down for nil pinger, got %+v", got)
	}
}

func TestFuncMonitor(t *testing.T) {
	up := NewFuncMonitor("custom", func(ctx context.Context) error { return nil })
	if got := up.Check(context.Background()); got.Status != pulse.StatusUp {
		t.Fatalf("expected up, got %+v", got)
	}

	down := NewFuncMonitor("custom", func(ctx context.Context) error { return errors.New("fail") })
	if got := down.Check(context.Background()); got.Status != pulse.StatusDown {
		t.Fatalf("expected down, got %+v", got)
	}
}

func TestHTTPMonitor(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ok" && r.Method == http.MethodGet {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	up := NewHTTPMonitor("svc", srv.URL+"/ok")
	if got := up.Check(context.Background()); got.Status != pulse.StatusUp {
		t.Fatalf("expected up, got %+v", got)
	}

	down := NewHTTPMonitor("svc", srv.URL+"/fail")
	if got := down.Check(context.Background()); got.Status != pulse.StatusDown {
		t.Fatalf("expected down, got %+v", got)
	}
}
