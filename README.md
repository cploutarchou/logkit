# logkit

A high-performance, async-first logging framework for Go with pluggable hooks (Kafka, Elasticsearch, OpenTelemetry), log rotation/compression, sampling/filtering, Prometheus-style metrics, aggregation, and colorized console output.

Status: minimal, dependency-free core. External systems are integrated via interfaces so you can wire your preferred clients (sarama, ES official client, OTel SDK) without forcing dependencies.

## Installation

Go modules:

```
go get github.com/cploutarchou/logkit
```

## Quick Start

### Basic Logging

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

    fields := logkit.Fields{"user_id": "123"}
    logger.Info(context.Background(), "User logged in", fields)
}
```

### Async Logging

```go
logger := logkit.New().
    Hook(logkit.NewConsoleHook(logkit.JSONFormatter{})).
    Async(4096, 4).
    Build()

defer logger.Close()

fields := logkit.Fields{"order_id": "456"}
logger.LogAsync(context.Background(), logkit.Info, "Order processed", fields)
```

### Structured Logging with JSON

```go
logger := logkit.New().
    Hook(logkit.NewConsoleHook(logkit.JSONFormatter{})).
    Build()

fields := logkit.Fields{
    "transaction_id": "tx-123",
    "amount":         100,
}
logger.Info(context.Background(), "Payment processed", fields)
```

### Kafka Integration (pluggable)

Provide your own KafkaProducer implementation (e.g., using sarama/franz-go):

```go
type MyProducer struct{}
func (p *MyProducer) Send(ctx context.Context, topic string, key, value []byte) error {
    // Implement with your Kafka client
    return nil
}

prod := &MyProducer{}
kafkaHook := logkit.NewKafkaHook(prod, "logs").WithKeyField("correlation_id")

logger := logkit.New().
    Hook(kafkaHook).
    Async(4096, 4).
    Build()

fields := logkit.Fields{
    "correlation_id": "abc-123",
    "user_id":        "456",
}
logger.LogAsync(context.Background(), logkit.Info, "User action", fields)
```

### Elasticsearch Integration

```go
esHook := logkit.NewElasticHook("http://localhost:9200/logs/_doc")
logger := logkit.New().Hook(esHook).Async(4096, 4).Build()
logger.LogAsync(context.Background(), logkit.Info, "Indexed event", logkit.Fields{"tenant_id": "t-1"})
```

### OpenTelemetry Integration (lightweight OTLP/HTTP)

```go
otelHook := logkit.NewOpenTelemetryHook("http://localhost:4318/v1/logs")
logger := logkit.New().Hook(otelHook).Async(4096, 4).Build()
logger.Info(context.Background(), "otel event", logkit.Fields{"trace_id": "...", "span_id": "..."})
```

### Log Rotation and Compression

```go
fileHook := logkit.NewRotatingFileHook("logs/app.log", logkit.NewTextFormatter())
fileHook.MaxSizeMB = 100
fileHook.MaxBackups = 5

logger := logkit.New().Hook(fileHook).Build()
```

### Sampling and Filtering

```go
base := logkit.NewConsoleHook(logkit.NewTextFormatter())
filter := logkit.FilterHook{Next: base, Filter: logkit.LevelFilter{Min: logkit.Info}, Sampler: logkit.ProbabilisticSampler{Rate: 0.5}}

logger := logkit.New().Hook(filter).Async(4096, 4).Build()
```

### Multiple Hooks (MultiHook)

```go
multi := logkit.NewMultiHook(
    logkit.NewConsoleHook(logkit.NewTextFormatter()),
    logkit.NewRotatingFileHook("logs/app.log", logkit.JSONFormatter{}),
)
logger := logkit.New().Hook(multi).Async(4096, 4).Build()
```

### Prometheus Metrics

```go
m := logkit.NewMetrics()
logger := logkit.New().Metrics(m).Hook(logkit.NewConsoleHook(logkit.NewTextFormatter())).Build()

// Expose metrics
// http.Handle("/metrics", m.Handler())
// http.ListenAndServe(":9090", nil)
```

### Analytics and Aggregation

```go
agg := logkit.NewAggregator()
logger := logkit.New().Aggregator(agg).Hook(logkit.NewConsoleHook(logkit.NewTextFormatter())).Build()

// Later
levels, keys := agg.Snapshot()
_ = levels; _ = keys
```

## Examples

A full set of runnable examples is available in the examples/ directory:
- basic, async
- formatters/text, formatters/json
- hooks/kafka, hooks/elasticsearch, hooks/opentelemetry, hooks/rotation, hooks/sampling_filter, hooks/multi
- metrics, aggregation
- db/sql (generic SQL via ExecContext), db/mongo (document DB style)
- custom/custom_formatter, custom/custom_hook

To run an example:

```
cd examples/basic
go run .
```

## Notes
- Kafka, Elasticsearch, and OpenTelemetry hooks are intentionally lightweight. Replace or wrap them with your production clients/exporters as needed.
- Async logging is non-blocking and drops when the queue is full; the metric `logkit_dropped` increments on drops.
- Use `logger.Close()` on shutdown to stop workers when using async mode.
- Windows console ANSI colors can be disabled via TextFormatter.Color = false.


### RabbitMQ Integration (pluggable)

Provide your own RabbitPublisher implementation (e.g., using github.com/rabbitmq/amqp091-go):

```go
type MyPublisher struct{}
func (p *MyPublisher) Publish(ctx context.Context, exchange, routingKey string, body []byte) error {
    // Implement with your AMQP client (channel.PublishWithContext)
    return nil
}

pub := &MyPublisher{}
rabbitHook := logkit.NewRabbitMQHook(pub, "logs").WithRoutingKeyField("tenant_id")

logger := logkit.New().Hook(rabbitHook).Async(4096, 4).Build()

fields := logkit.Fields{
    "tenant_id": "tenant-1",
    "user_id":   "456",
}
logger.LogAsync(context.Background(), logkit.Info, "Tenant action", fields)
```

See also the runnable example at examples/hooks/rabbitmq.
