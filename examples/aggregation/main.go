package main

import (
	"context"
	"fmt"

	"github.com/cploutarchou/logkit"
)

// Aggregation example showing counts by level and field keys.
func main() {
	agg := logkit.NewAggregator()
	logger := logkit.New().Aggregator(agg).Hook(logkit.NewConsoleHook(logkit.NewTextFormatter())).Build()

	logger.Info(context.Background(), "purchase", logkit.Fields{"user": "u1", "type": "order"})
	logger.Warn(context.Background(), "low balance", logkit.Fields{"user": "u2"})

	levels, keys := agg.Snapshot()
	fmt.Println("level counts:", levels)
	fmt.Println("field key counts:", keys)
}
