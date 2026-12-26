package main

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/cploutarchou/logkit"
)

// DBExecContext is a minimal interface compatible with *sql.DB and *sql.Tx
// for ExecContext. This allows wiring any real SQL driver without importing
// it here in the example.
type DBExecContext interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

var _ DBExecContext = (*sql.DB)(nil) // a real database works too

// SQLHook is an example Hook that writes log entries into an SQL table.
// Schema suggestion:
// CREATE TABLE logs (ts TEXT, level TEXT, message TEXT, fields TEXT);
// Note: Proper production code should use prepared statements, context deadlines,
// error handling, and structured field serialization.
type SQLHook struct{ DB DBExecContext }

func (h SQLHook) Fire(ctx context.Context, e *logkit.Entry) error {
	if h.DB == nil {
		return fmt.Errorf("db is nil")
	}
	// Very simple serializer for fields; in production use json.Marshal.
	fields := fmt.Sprintf("%v", e.Fields)
	_, err := h.DB.ExecContext(ctx,
		"INSERT INTO logs (ts, level, message, fields) VALUES (?, ?, ?, ?)",
		e.Time.Format(time.RFC3339Nano), e.Level.String(), e.Message, fields,
	)
	return err
}

// mockDB is a minimal demonstration of DBExecContext that prints the query
// instead of executing it. You need to replace it with the real *sql.DB in production.
type mockDB struct{}

func (m mockDB) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	fmt.Printf("SQL EXEC: %s\nARGS: %v\n", query, args)
	return mockResult(1), nil
}

type mockResult int64

func (r mockResult) LastInsertId() (int64, error) { return int64(r), nil }
func (r mockResult) RowsAffected() (int64, error) { return int64(r), nil }

func main() {
	// In production, use a real *sql.DB (e.g., Postgres/MySQL/SQLite) implementing ExecContext.
	// db, _ := sql.Open("postgres", os.Getenv("DSN"))
	// hook := SQLHook{DB: db}

	// For this example, we use a mock that prints the SQL.
	hook := SQLHook{DB: mockDB{}}

	logger := logkit.New().Hook(hook).Build()
	logger.Info(context.Background(), "order created", logkit.Fields{"order_id": 123, "amount": 99.5})
}
