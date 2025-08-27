package main

import (
	"context"
	"fmt"
	"github.com/cploutarchou/logkit"
)

// Mongo-like example without importing any Mongo driver.

type MongoCollection interface {
	InsertOne(ctx context.Context, document any) error
}

type MongoHook struct{ Coll MongoCollection }

func (h MongoHook) Fire(ctx context.Context, e *logkit.Entry) error {
	if h.Coll == nil {
		return fmt.Errorf("collection is nil")
	}
	doc := map[string]any{
		"ts":       e.Time,
		"level":    e.Level.String(),
		"message":  e.Message,
		"fields":   e.Fields,
		"trace_id": e.TraceID,
		"span_id":  e.SpanID,
	}
	return h.Coll.InsertOne(ctx, doc)
}

// mockColl prints the document instead of inserting.
type mockColl struct{}

func (mockColl) InsertOne(_ context.Context, document any) error {
	fmt.Printf("Mongo INSERT: %#v\n", document)
	return nil
}

func main() {
	hook := MongoHook{Coll: mockColl{}}
	logger := logkit.New().Hook(hook).Build()

	logger.Info(context.Background(), "mongo example", logkit.Fields{"user": "u1", "action": "login"})
}
