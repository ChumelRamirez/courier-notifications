// Package consumer reads MessageSent events from RabbitMQ.
//
// Topology:
//
//	courier.events (topic) --chat.message.sent--> notifications.message-sent (quorum queue)
//	                                                  | after 5 failed deliveries, or a poison message
//	                                                  v
//	courier.events.dlx (fanout) --> notifications.message-sent.dlq
//
// Transient failures are nacked with requeue after a short backoff;
// quorum queues count redeliveries and dead-letter the message once
// x-delivery-limit is reached, so a bad message can't loop forever.
package consumer

import (
	"context"
	"log/slog"
	"sync"
	"time"

	eventsv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/events/v1"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"
)

const (
	Exchange      = "courier.events"
	RoutingKey    = "chat.message.sent"
	Queue         = "notifications.message-sent"
	DLX           = "courier.events.dlx"
	DLQ           = "notifications.message-sent.dlq"
	DeliveryLimit = 5
)

// Handler processes one event.
type Handler func(ctx context.Context, evt *eventsv1.MessageSent) error

type Consumer struct {
	url         string
	handler     Handler
	log         *slog.Logger
	concurrency int
	backoff     time.Duration
}

func New(url string, h Handler, concurrency int, log *slog.Logger) *Consumer {
	return &Consumer{url: url, handler: h, log: log, concurrency: max(concurrency, 1), backoff: 500 * time.Millisecond}
}

// Declare creates the exchanges, queues and bindings. It is idempotent.
func Declare(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(Exchange, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare(DLX, "fanout", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(DLQ, true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
		return err
	}
	if err := ch.QueueBind(DLQ, "", DLX, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(Queue, true, false, false, false, amqp.Table{
		"x-queue-type":           "quorum",
		"x-dead-letter-exchange": DLX,
		"x-delivery-limit":       DeliveryLimit,
	}); err != nil {
		return err
	}
	return ch.QueueBind(Queue, RoutingKey, Exchange, false, nil)
}

// Run consumes until ctx is cancelled, reconnecting with backoff when the
// broker connection drops.
func (c *Consumer) Run(ctx context.Context) {
	wait := time.Second
	for ctx.Err() == nil {
		err := c.session(ctx)
		if ctx.Err() != nil {
			return
		}
		c.log.Warn("rabbitmq session ended; reconnecting", "err", err, "in", wait)
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = min(wait*2, 30*time.Second)
	}
}

func (c *Consumer) session(ctx context.Context) error {
	conn, err := amqp.Dial(c.url)
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := Declare(ch); err != nil {
		return err
	}
	if err := ch.Qos(c.concurrency*4, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.ConsumeWithContext(ctx, Queue, "courier-notifications", false, false, false, false, nil)
	if err != nil {
		return err
	}
	c.log.Info("consuming", "queue", Queue, "concurrency", c.concurrency)

	var wg sync.WaitGroup
	for range c.concurrency {
		wg.Go(func() {
			for d := range deliveries {
				c.handle(ctx, d)
			}
		})
	}
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	select {
	case <-ctx.Done():
		_ = ch.Close() // closes deliveries so workers drain and exit
		wg.Wait()
		return nil
	case err := <-closed:
		wg.Wait()
		return err
	}
}

func (c *Consumer) handle(ctx context.Context, d amqp.Delivery) {
	ctx = otel.GetTextMapPropagator().Extract(ctx, headerCarrier(d.Headers))
	ctx, span := otel.Tracer("courier-notifications").Start(ctx, "consume "+RoutingKey)
	defer span.End()

	var evt eventsv1.MessageSent
	if err := proto.Unmarshal(d.Body, &evt); err != nil {
		c.log.Error("poison message; dead-lettering", "message_id", d.MessageId, "err", err)
		_ = d.Nack(false, false)
		return
	}
	hctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := c.handler(hctx, &evt); err != nil {
		c.log.Warn("handling failed; requeueing", "event_id", evt.GetEventId(), "err", err)
		span.RecordError(err)
		select {
		case <-time.After(c.backoff):
		case <-ctx.Done():
		}
		_ = d.Nack(false, true)
		return
	}
	_ = d.Ack(false)
}

type headerCarrier amqp.Table

func (h headerCarrier) Get(k string) string {
	if v, ok := h[k].(string); ok {
		return v
	}
	return ""
}
func (h headerCarrier) Set(k, v string) { h[k] = v }
func (h headerCarrier) Keys() []string {
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	return keys
}
