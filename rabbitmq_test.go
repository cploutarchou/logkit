package logkit

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"strings"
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

func TestRabbitMQHook_Publishes(t *testing.T) {
	ch, srv := newRabbitChannel(t)
	hook := NewRabbitMQHook(ch, "logs").WithRoutingKeyField("tenant_id")
	if err := hook.Fire(context.Background(), &Entry{Message: "hello", Fields: Fields{"tenant_id": "t-1"}}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the entry is published", func() bool { return len(srv.messages()) == 1 })
	got := srv.messages()[0]
	if got.exchange != "logs" || got.key != "t-1" || !strings.Contains(got.body, `"message":"hello"`) {
		t.Fatalf("unexpected message: %+v", got)
	}
}

func TestRabbitMQHook_BuildPublishing_HeadersStayWithTheirEntry(t *testing.T) {
	ch, _ := newRabbitChannel(t)
	hook := NewRabbitMQHook(ch, "logs")
	hook.Publishing.Headers = amqp.Table{"app": "svc"}
	var seen []amqp.Table
	hook.BuildPublishing = func(_ context.Context, e *Entry, _ []byte, base amqp.Publishing) amqp.Publishing {
		seen = append(seen, maps.Clone(base.Headers))
		base.Headers["only-for-"+e.Message] = "yes"
		return base
	}
	for _, msg := range []string{"first", "second"} {
		if err := hook.Fire(context.Background(), &Entry{Message: msg}); err != nil {
			t.Fatal(err)
		}
	}
	if want := (amqp.Table{"app": "svc"}); !reflect.DeepEqual(seen[1], want) {
		t.Fatalf("the second entry started with headers %v, want %v", seen[1], want)
	}
}

func TestRabbitMQHook_BuildPublishing_NestedHeaders(t *testing.T) {
	ch, _ := newRabbitChannel(t)
	hook := NewRabbitMQHook(ch, "logs")
	hook.Publishing.Headers = amqp.Table{"nested": amqp.Table{"n": 1}}
	hook.BuildPublishing = func(_ context.Context, _ *Entry, _ []byte, base amqp.Publishing) amqp.Publishing {
		base.Headers["nested"].(amqp.Table)["n"] = 2
		return base
	}
	if err := hook.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
		t.Fatal(err)
	}
	if got := hook.Publishing.Headers["nested"].(amqp.Table)["n"]; got != 1 {
		t.Fatalf("the template changed to %v", got)
	}
}

func TestRabbitMQHook_ContentType(t *testing.T) {
	ch, srv := newRabbitChannel(t)
	for i, tt := range []struct {
		formatter    Formatter
		chosen, want string
	}{
		{JSONFormatter{}, "", "application/json"},
		{nil, "", "application/json"},
		{NewTextFormatter(), "", "text/plain"},
		{NewTextFormatter(), "text/x-log", "text/x-log"},
	} {
		hook := NewRabbitMQHook(ch, "logs")
		hook.Formatter = tt.formatter
		if tt.chosen != "" {
			hook.Publishing.ContentType = tt.chosen
		}
		var got string
		hook.BuildPublishing = func(_ context.Context, _ *Entry, _ []byte, base amqp.Publishing) amqp.Publishing {
			got = base.ContentType
			return base
		}
		if err := hook.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
			t.Fatal(err)
		}
		if got != tt.want {
			t.Errorf("%T with content type %q: sent as %q, want %q", tt.formatter, tt.chosen, got, tt.want)
		}
		hook.BuildPublishing = func(context.Context, *Entry, []byte, amqp.Publishing) amqp.Publishing {
			return amqp.Publishing{} // leaves the type open
		}
		name := fmt.Sprintf("entry %d", i)
		if err := hook.Fire(context.Background(), &Entry{Message: name}); err != nil {
			t.Fatal(err)
		}
		eventually(t, name+" is published", func() bool {
			for _, m := range srv.messages() {
				if strings.Contains(m.body, name) {
					got = m.contentType
					return true
				}
			}
			return false
		})
		if got != tt.want {
			t.Errorf("%T with a BuildPublishing that sets no type: sent as %q, want %q", tt.formatter, got, tt.want)
		}
	}
}

func TestRabbitMQHook_LongRoutingKey(t *testing.T) {
	ch, _ := newRabbitChannel(t)
	hook := NewRabbitMQHook(ch, "logs").WithRoutingKeyField("key")
	if err := hook.Fire(context.Background(), &Entry{Fields: Fields{"key": strings.Repeat("k", 256)}}); err == nil {
		t.Fatal("the key was cut without an error")
	}
	if err := hook.Fire(context.Background(), &Entry{Fields: Fields{"key": strings.Repeat("k", 255)}}); err != nil {
		t.Fatal(err)
	}
}

func TestRabbitMQHook_SetChannelWhileLogging(t *testing.T) {
	first, _ := newRabbitChannel(t)
	second, srv := newRabbitChannel(t)
	hook := NewRabbitMQHook(first, "logs")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 50; i++ {
			_ = hook.Fire(context.Background(), &Entry{Message: "x"})
		}
	}()
	hook.SetChannel(second)
	<-done
	if err := hook.Fire(context.Background(), &Entry{Message: "last"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the new channel is used", func() bool { return len(srv.messages()) > 0 })
}
