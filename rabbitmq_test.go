package logkit

import (
	"context"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestRabbitMQHook_WithRoutingKeyField(t *testing.T) {
	hook := &RabbitMQHook{}

	tests := []struct {
		field       string
		expectedKey string
	}{
		{
			field:       "key1",
			expectedKey: "key1",
		},
		{
			field:       "",
			expectedKey: "",
		},
	}

	for _, tt := range tests {
		resultHook := hook.WithRoutingKeyField(tt.field)
		if resultHook.RoutingKeyField != tt.expectedKey {
			t.Fatalf("expected RoutingKeyField %q, got %q", tt.expectedKey, resultHook.RoutingKeyField)
		}
	}
}

func TestRabbitMQHook_Fire_NoChannel_ReturnsError(t *testing.T) {
	// Use nil channel to avoid needing a real AMQP connection.
	hook := NewRabbitMQHook(nil, "test-exchange")

	// Ensure we have a formatter that satisfies the project Formatter interface.
	hook.Formatter = testFormatter{out: []byte(`{"Message":"test message","key":"value"}`)}

	entry := &Entry{
		Message: "test message",
		Fields: map[string]interface{}{
			"key": "value",
		},
	}

	err := hook.Fire(context.Background(), entry)
	if err == nil {
		t.Fatalf("expected error when Channel is nil, got nil")
	}
}

func TestNewRabbitMQHook_Defaults(t *testing.T) {
	// Pass nil channel; we only validate defaults and stored exchange.
	exchange := "test-exchange"
	hook := NewRabbitMQHook(nil, exchange)

	if hook.Channel != nil {
		t.Fatalf("expected Channel to be nil")
	}
	if hook.Exchange != exchange {
		t.Fatalf("expected Exchange %q, got %q", exchange, hook.Exchange)
	}
	if hook.Formatter == nil {
		t.Fatalf("expected default Formatter to be set")
	}
	if hook.Publishing.ContentType != "application/json" {
		t.Fatalf("expected Publishing.ContentType to be application/json, got %q", hook.Publishing.ContentType)
	}
	if hook.Publishing.DeliveryMode != amqp.Persistent {
		t.Fatalf("expected Publishing.DeliveryMode to be %d, got %d", amqp.Persistent, hook.Publishing.DeliveryMode)
	}
}

// testFormatter provides a deterministic payload and satisfies the Formatter interface.
type testFormatter struct {
	out []byte
	err error
}

func (f testFormatter) Format(entry *Entry) ([]byte, error) { return f.out, f.err }
func (f testFormatter) ContentType() string                 { return "application/json" }
