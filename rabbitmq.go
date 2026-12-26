package logkit

import (
	"context"
	"errors"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
)

// RabbitMQHook publishes each entry to a RabbitMQ exchange while the caller waits. The exchange
// must already exist. The hook doesn't reconnect: if the connection drops, open a new channel
// and pass it to SetChannel.
type RabbitMQHook struct {
	Channel         *amqp.Channel // use SetChannel to replace it while logging
	Exchange        string
	ExchangeField   string              // if an entry has this field, it names the exchange to use instead
	RoutingKeyField string              // the field that holds the routing key
	RoutingKeyFunc  func(*Entry) string // computes the routing key, used instead of RoutingKeyField
	Formatter       Formatter           // default JSONFormatter

	Mandatory bool // ask RabbitMQ to return messages that no queue receives

	// Publishing is the template for each message. Its content type is the formatter's, unless
	// you set another one than application/json.
	Publishing amqp.Publishing

	// BuildPublishing can change each message before it is sent. base is a copy of Publishing
	// with the entry as its body.
	BuildPublishing func(ctx context.Context, e *Entry, body []byte, base amqp.Publishing) amqp.Publishing

	mu sync.RWMutex // guards Channel
}

// NewRabbitMQHook returns a hook that publishes entries as persistent JSON messages.
func NewRabbitMQHook(ch *amqp.Channel, exchange string) *RabbitMQHook {
	return &RabbitMQHook{
		Channel:   ch,
		Exchange:  exchange,
		Formatter: JSONFormatter{},
		Publishing: amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: 2,
			Headers:      amqp.Table{},
		},
	}
}

// WithRoutingKeyField takes the routing key of each message from the given field.
func (h *RabbitMQHook) WithRoutingKeyField(field string) *RabbitMQHook {
	h.RoutingKeyField = field
	return h
}

// SetChannel makes the hook publish on another channel, for example after a reconnect.
// It is safe to call while other goroutines are logging.
func (h *RabbitMQHook) SetChannel(ch *amqp.Channel) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.Channel = ch
}

// Fire publishes the entry and returns an error if that isn't possible.
func (h *RabbitMQHook) Fire(ctx context.Context, e *Entry) error {
	h.mu.RLock()
	channel := h.Channel
	h.mu.RUnlock()
	if channel == nil {
		return errors.New("rabbitmq channel not set")
	}
	if e == nil {
		return errors.New("log entry is nil")
	}

	// Serialize entry
	formatter := orJSON(h.Formatter)
	payload, err := formatter.Format(e)
	if err != nil {
		return err
	}

	exchange := h.Exchange
	if h.ExchangeField != "" && e.Fields != nil {
		if v, ok := e.Fields[h.ExchangeField]; ok && v != nil {
			exchange = toString(v)
		}
	}

	// Determine routing key
	var routingKey string
	if h.RoutingKeyFunc != nil {
		routingKey = h.RoutingKeyFunc(e)
	} else if h.RoutingKeyField != "" && e.Fields != nil {
		if v, ok := e.Fields[h.RoutingKeyField]; ok && v != nil {
			routingKey = toString(v)
		}
	}

	const maxName = 255 // the client would cut longer names without an error
	if len(exchange) > maxName || len(routingKey) > maxName {
		return errors.New("rabbitmq: exchange or routing key is longer than 255 bytes")
	}

	// Build base publishing (copy template, then set Body)
	base := h.Publishing
	// Copy the headers too, so that what BuildPublishing changes stays with this entry.
	base.Headers = cloneTable(base.Headers)
	base.Body = payload
	const jsonType = "application/json"
	if base.ContentType == "" || base.ContentType == jsonType { // not chosen by the caller
		if base.ContentType = formatter.ContentType(); base.ContentType == "" {
			base.ContentType = jsonType
		}
	}

	pub := base
	if h.BuildPublishing != nil {
		pub = h.BuildPublishing(ctx, e, payload, base)
		// Always ensure Body is set to the payload
		if len(pub.Body) == 0 {
			pub.Body = payload
		}
		if pub.Headers == nil {
			pub.Headers = amqp.Table{}
		}
		if pub.ContentType == "" {
			pub.ContentType = base.ContentType
		}
	}

	return channel.PublishWithContext(ctx, exchange, routingKey, h.Mandatory, false, pub)
}

// cloneTable copies a header table and the tables in it. It never returns nil.
func cloneTable(t amqp.Table) amqp.Table {
	out := make(amqp.Table, len(t))
	for name, v := range t {
		if nested, ok := v.(amqp.Table); ok {
			v = cloneTable(nested)
		}
		out[name] = v
	}
	return out
}
