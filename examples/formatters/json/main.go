package main

import (
	"context"
	"github.com/cploutarchou/logkit"
)

// Example showing JSONFormatter.
func main() {
	logger := logkit.New().
		Hook(logkit.NewConsoleHook(logkit.JSONFormatter{})).
		Build()

	logger.Info(context.Background(), "json output", logkit.Fields{
		"transaction_id": "tx-123",
		"amount":         100,
	})
}
