//go:build examples

package main

import (
	"context"
	"time"

	"github.com/cploutarchou/logkit"
)

// Async logging example with non-blocking behavior.
func main() {
	logger := logkit.New().
		Hook(logkit.NewConsoleHook(logkit.JSONFormatter{})).
		Async(1024, 2).
		Build()
	defer logger.Close()

	for i := 0; i < 5; i++ {
		logger.LogAsync(context.Background(), logkit.Info, "async message", logkit.Fields{"i": i})
	}
	// Give workers some time to flush before process exit in example.
	time.Sleep(200 * time.Millisecond)
}
