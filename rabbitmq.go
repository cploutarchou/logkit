package logkit

import (
	"context"
	"encoding/json"
	"errors"

	amqp "github.com/rabbitmq/amqp091-go"
)

type RabbitMQHook struct {
	Channel         *amqp.Channel
	Exchange        string
	ExchangeField   string
	RoutingKeyField string
	RoutingKeyFunc  func(*Entry) string
	Formatter       Formatter

	Mandatory bool

	Publishing amqp.Publishing

	BuildPublishing func(ctx context.Context, e *Entry, body []byte, base amqp.Publishing) amqp.Publishing
}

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

func (h *RabbitMQHook) WithRoutingKeyField(field string) *RabbitMQHook {
	h.RoutingKeyField = field
	return h
}

func (h *RabbitMQHook) Fire(ctx context.Context, e *Entry) error {
	if h.Channel == nil {
		return errors.New("rabbitmq channel not set")
	}
	if e == nil {
		return errors.New("log entry is nil")
	}

	if h.Formatter == nil {
		h.Formatter = JSONFormatter{}
	}

	// Serialize entry
	var (
		payload []byte
		err     error
	)
	if h.Formatter != nil {
		payload, err = h.Formatter.Format(e)
	} else {
		payload, err = json.Marshal(e)
	}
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

	// Build base publishing (copy template, then set Body)
	base := h.Publishing
	// Ensure that the Headers map is non-nil to allow additions in BuildPublishing.
	if base.Headers == nil {
		base.Headers = amqp.Table{}
	}
	base.Body = payload
	if base.ContentType == "" {
		base.ContentType = "application/json"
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
			pub.ContentType = "application/json"
		}
	}

	return h.Channel.PublishWithContext(ctx, exchange, routingKey, h.Mandatory, false, pub)
}
