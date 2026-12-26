# logkit

Structured logging for Go. Each log entry goes to the outputs ("hooks") you choose: the console, rotating files, Elasticsearch, Kafka, RabbitMQ or your own function. You can also log in the background, filter and sample entries, and expose counters to Prometheus.

## Installation

logkit needs Go 1.23 or later.

```bash
go get github.com/cploutarchou/logkit
```

While this repository is private, set up Go to fetch it over SSH first:

```bash
# If you already use GOPRIVATE, add this path to its current value instead.
go env -w GOPRIVATE=github.com/cploutarchou/logkit
git config --global url."git@github.com:cploutarchou/logkit".insteadOf "https://github.com/cploutarchou/logkit"
```

All hooks live in one package, so importing logkit also brings in the Kafka, Elasticsearch and RabbitMQ clients, even if you only log to the console.

## Quick start

```go
package main

import (
	"context"

	"github.com/cploutarchou/logkit"
)

func main() {
	logger := logkit.New().
		Hook(logkit.NewConsoleHook(logkit.NewTextFormatter())).
		Build()

	logger.Info(context.Background(), "User logged in", logkit.Fields{"user_id": "123"})
}
```

This prints:

```
2026-01-15T10:30:00.123456789Z INFO User logged in | user_id=123
```

The level is shown in color. If your terminal doesn't support that, set `Color = false` on the formatter, as in [Rotating files](#rotating-files).

## Levels and fields

Each level has a method: `Trace`, `Debug`, `Info`, `Warn`, `Error`, `Fatal` and `Panic`.

- Entries below `Info` are discarded unless you lower the minimum with `logkit.New().Level(logkit.Debug)`.
- `Fatal` and `Panic` only mark the entry. They don't exit the program or panic.
- If you need the hook's error, use `logger.Log(ctx, level, message, fields)`, which returns it.

`WithFields` returns a logger that adds the same fields to every entry. Fields passed in a call win over shared fields with the same name:

```go
apiLogger := logger.WithFields(logkit.Fields{"service": "api"})
apiLogger.Info(context.Background(), "Request handled", logkit.Fields{"status": 200})
```

To link logs to traces, pass `trace_id` and `span_id` as fields, in the call or with `WithFields`. Both formatters then also show them at the top level of the entry.

## Hooks

| Output | Create it with | When it sends |
|---|---|---|
| Console | `NewConsoleHook(formatter)` | Right away, to stdout or the writer set with `WithWriter` |
| Rotating file | `NewRotatingFileHook(path, formatter)` | Right away |
| Elasticsearch | `NewElasticHook(url)` or `NewElasticHookWithClient(client, index)` | In the background, in batches |
| Kafka | `NewSaramaKafkaHook(brokers, topic)` | In the background |
| RabbitMQ | `NewRabbitMQHook(channel, exchange)` | Right away |
| Any HTTP endpoint | `&LegacyElasticHook{Endpoint: url, Formatter: JSONFormatter{}}` | Right away, one POST per entry |
| Several of these | `NewMultiHook(hooks...)` | As each hook does |
| Only some entries | `FilterHook{...}` | As the wrapped hook does |
| Your own | `HookFunc(...)` | Up to you |

A logger has one hook, and calling `Hook` again replaces it. Use `NewMultiHook` to send entries to several places.

Give the console and file hooks their own formatter, or pass `nil` to use the one set with `logkit.New().Formatter(...)`. The Elasticsearch, Kafka and RabbitMQ hooks use JSON unless you set their `Formatter` field.

The Elasticsearch and Kafka hooks queue entries and send them in the background:

- When the queue is full (4,096 entries), new entries are dropped and passed to `OnDrop`.
- `Close()` sends what is still queued. If that takes longer than 5 seconds, it gives up and tells `OnError`. Set `CloseTimeout` to change the limit.
- Logging to a hook that is closed returns an error.
- Don't log to the same logger from `OnError` or `OnDrop`. A hook that fails would then keep reporting its own reports.

### JSON output

```go
logger := logkit.New().
	Hook(logkit.NewConsoleHook(logkit.JSONFormatter{})).
	Build()

logger.Info(context.Background(), "Payment processed", logkit.Fields{
	"transaction_id": "tx-123",
	"amount":         100,
})
```

The console and file hooks write one entry per line. A field that holds an error is written as the error's message.

### Rotating files

```go
formatter := logkit.NewTextFormatter()
formatter.Color = false // keep color codes out of the file

fileHook := logkit.NewRotatingFileHook("logs/app.log", formatter)
fileHook.MaxSizeMB = 100 // default 10
fileHook.MaxBackups = 5  // default 7
defer fileHook.Close()

logger := logkit.New().Hook(fileHook).Build()
logger.Info(context.Background(), "Server started", nil)
```

Once the file reaches `MaxSizeMB`, the next entry starts a new one. The old file is compressed to `app.log.<date>-<time>.log.gz` in the same folder, and only the newest `MaxBackups` are kept.

Several hooks in one program can write to the same file. Don't let several programs do that, because they would rotate it under each other.

### Elasticsearch

```go
esHook := logkit.NewElasticHook("http://localhost:9200/logs/_doc")
esHook.OnError = func(err error) { log.Println("elasticsearch:", err) }
defer esHook.Close() // sends what is still queued

logger := logkit.New().Hook(esHook).Build()
logger.Info(context.Background(), "Event indexed", logkit.Fields{"tenant_id": "t-1"})
```

The URL sets the server and the index, here `logs`. Entries are sent every 2 seconds, or sooner once 1,000 entries or 1 MiB are waiting. Change this with `FlushInterval`, `FlushActions` and `FlushBytes`.

- **Errors:** delivery problems are reported only to `OnError`, so set it.
- **Login:** set `Username` and `Password`, `APIKey`, or `BearerToken`. A user name and password in the URL work too.
- **Custom certificates:** set `TLSConfig`.
- **Retries:** if Elasticsearch is busy or can't be reached, a request is tried again `RetryMax` times (default 2, which takes less than a second). To get through a restart of Elasticsearch, set `RetryMax` to 100, for example, and `BulkQueueSize` to what you log in that time. An entry can be stored twice if only the reply gets lost. To avoid that, give each entry its own `_id` with `ExtraMetaFn`.
- **Data streams:** these work too, but only for entries without their own `_id`.
- **Other servers:** the official client refuses servers that aren't Elasticsearch. Use `LegacyElasticHook` for those.

### Kafka

```go
kafkaHook := logkit.NewSaramaKafkaHook([]string{"localhost:9092"}, "logs")
kafkaHook.KeyField = "correlation_id"
kafkaHook.OnError = func(err error) { log.Println("kafka:", err) }
defer kafkaHook.Close() // sends what is still queued

logger := logkit.New().Hook(kafkaHook).Build()
logger.Info(context.Background(), "User action", logkit.Fields{
	"correlation_id": "abc-123",
	"user_id":        "456",
})
```

- **Errors:** connection and delivery problems are reported only to `OnError`, so set it.
- **Outages:** if Kafka isn't up yet, entries wait in the queue while the hook keeps trying to connect. It also gets through a restart of Kafka. In a longer outage, entries it gives up on are reported to `OnError`. An entry can arrive twice if only Kafka's confirmation gets lost.
- **TLS and login:** set `TLSConfig` and `SASL`. `SASL` only supports the PLAIN mechanism.
- **Your own settings:** set `Config` to a [sarama](https://github.com/IBM/sarama) configuration. It replaces the built-in settings, including `TLSConfig` and `SASL`.
- **Per-entry choices:** set `TopicFn`, `PartitionKeyFn` or `DynamicHeaders` to pick the topic, key or headers for each entry. If several goroutines log, these functions can run at the same time.

### RabbitMQ

This uses the [amqp091-go](https://github.com/rabbitmq/amqp091-go) client:

```go
conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
if err != nil {
	log.Fatal(err)
}
defer conn.Close()

channel, err := conn.Channel()
if err != nil {
	log.Fatal(err)
}

rabbitHook := logkit.NewRabbitMQHook(channel, "logs").WithRoutingKeyField("tenant_id")

logger := logkit.New().Hook(rabbitHook).Build()
logger.Info(context.Background(), "Tenant action", logkit.Fields{
	"tenant_id": "tenant-1",
	"user_id":   "456",
})
```

The routing key comes from the `tenant_id` field. Set `RoutingKeyFunc` to compute it instead, or `ExchangeField` to read the exchange from a field.

The hook doesn't create the exchange, so it must already exist. It also doesn't reconnect: if the connection drops, open a new channel and pass it to `SetChannel`.

### Several hooks at once

```go
fileHook := logkit.NewRotatingFileHook("logs/app.log", logkit.JSONFormatter{})
defer fileHook.Close()

logger := logkit.New().
	Hook(logkit.NewMultiHook(
		logkit.NewConsoleHook(logkit.NewTextFormatter()),
		fileHook,
	)).
	Build()

logger.Info(context.Background(), "Server started", nil)
```

If one hook fails, the others still run.

### Filtering and sampling

This keeps about half of the entries at `Warn` or above and discards the rest:

```go
hook := logkit.FilterHook{
	Next:    logkit.NewConsoleHook(logkit.NewTextFormatter()),
	Filter:  logkit.LevelFilter{Min: logkit.Warn},
	Sampler: logkit.ProbabilisticSampler{Rate: 0.5},
}

logger := logkit.New().Hook(hook).Build()
logger.Warn(context.Background(), "Low balance", logkit.Fields{"user_id": "123"})
```

Both `Filter` and `Sampler` are optional, and you can implement either interface for your own rules.

### Your own hook

```go
hook := logkit.HookFunc(func(ctx context.Context, e *logkit.Entry) error {
	_, err := fmt.Fprintln(os.Stderr, e.Level, e.Message, e.Fields)
	return err
})

logger := logkit.New().Hook(hook).Build()
logger.Error(context.Background(), "Disk full", logkit.Fields{"disk": "/dev/sda1"})
```

Any type with a `Fire(ctx context.Context, e *logkit.Entry) error` method is also a hook. See [examples/db](examples/db) for two of them.

In async mode, several workers can call your hook at the same time, so protect any shared data it writes to.

## Async mode

By default, each log call waits for the hook. `Async` moves that work to background workers:

```go
logger := logkit.New().
	Hook(logkit.NewConsoleHook(logkit.NewTextFormatter())).
	Async(4096, 4). // queue size, number of workers
	Build()
defer logger.Close() // writes what is still queued

logger.Info(context.Background(), "Order processed", logkit.Fields{"order_id": "456"})
```

- When the queue is full, or the logger is closed, new entries are dropped and counted in `logkit_dropped`.
- `Close()` waits up to 5 seconds for queued entries. Change that with `CloseTimeout(...)` on the builder. Entries that are still queued after that are dropped and counted in `logkit_dropped` too.
- If your hook also has a `Close()`, close the logger first.
- Maps and slices in fields are copied, so you can change them after logging. Don't change what a pointer refers to, because a worker may still be reading it.
- With more than one worker, entries can be written out of order.
- An entry is still written if the context you logged it with is cancelled in the meantime.
- The Elasticsearch and Kafka hooks already send in the background, so they don't need async mode.
- `LogAsync` is `Log` without the returned error. It only runs in the background when `Async` is set.

## Metrics

```go
metrics := logkit.NewMetrics()

logger := logkit.New().
	Metrics(metrics).
	Hook(logkit.NewConsoleHook(logkit.NewTextFormatter())).
	Build()
logger.Info(context.Background(), "Server started", nil)

http.Handle("/metrics", metrics.Handler())
log.Fatal(http.ListenAndServe(":9090", nil))
```

| Counter | Counts entries that |
|---|---|
| `logkit_emitted` | the hook accepted |
| `logkit_errors` | the hook returned an error for |
| `logkit_dropped` | didn't fit in the async queue |

A counter appears after its first use. The Elasticsearch and Kafka hooks accept an entry before delivering it, so later failures and drops go to their `OnError` and `OnDrop` functions, not to these counters.

## Counting levels and fields

An `Aggregator` counts entries per level and how often each field name is used:

```go
counts := logkit.NewAggregator()

logger := logkit.New().
	Aggregator(counts).
	Hook(logkit.NewConsoleHook(logkit.NewTextFormatter())).
	Build()
logger.Info(context.Background(), "Order created", logkit.Fields{"user_id": "123"})

levels, fields := counts.Snapshot()
fmt.Println(levels, fields) // map[INFO:1] map[user_id:1]
```

It counts every entry at or above the minimum level, including ones that are later dropped or fail.

## Examples

Run these from the repository root. None of them needs a server.

| Command | Shows |
|---|---|
| `go run ./examples/formatters/text` | Text output with and without color |
| `go run ./examples/formatters/json` | JSON output |
| `go run ./examples/async` | Async mode |
| `go run ./examples/aggregation` | Counting levels and fields |
| `go run ./examples/db/sql` | A custom hook that writes SQL inserts, using a mock database |
| `go run ./examples/db/mongo` | A custom hook that inserts documents, using a mock collection |
