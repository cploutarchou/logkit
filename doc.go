// Package logkit is a structured logger that sends each entry to the outputs you choose,
// called hooks: the console, rotating files, Elasticsearch, Kafka, RabbitMQ or your own
// function. It can log in the background, filter and sample entries, and count them.
//
//	logger := logkit.New().
//		Hook(logkit.NewConsoleHook(logkit.NewTextFormatter())).
//		Build()
//	logger.Info(ctx, "User logged in", logkit.Fields{"user_id": "123"})
package logkit
