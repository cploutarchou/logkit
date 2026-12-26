package main

import (
	"context"

	"github.com/cploutarchou/logkit"
)

// Async logging example with non-blocking behavior.
func main() {
	logger := logkit.New().
		Hook(logkit.NewConsoleHook(logkit.JSONFormatter{})).
		Async(1024, 2).
		Build()
	defer logger.Close() // writes the entries that are still queued

	for i := 0; i < 5; i++ {
		logger.LogAsync(context.Background(), logkit.Info, "async message", logkit.Fields{"i": i})
	}
}
