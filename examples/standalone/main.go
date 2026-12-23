package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	pulse "github.com/mm-malkani/go-pulse"
	"github.com/mm-malkani/go-pulse/monitors"
)

func main() {
	checks := []pulse.Monitor{
		monitors.NewFuncMonitor("cache", func(ctx context.Context) error {
			return nil
		}),
		monitors.NewHTTPMonitor("example", "https://example.com"),
	}

	report, err := pulse.Run(
		context.Background(),
		checks,
		pulse.WithTimeout(3*time.Second),
		pulse.WithConcurrency(5),
	)
	if err != nil {
		panic(err)
	}

	out, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(out))
}
