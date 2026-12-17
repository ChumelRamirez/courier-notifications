package consumer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	chatv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/chat/v1"
	eventsv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/events/v1"
	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/protobuf/proto"
)

// Integration test against a real broker: runs only when TEST_RABBITMQ_URL
// is set (CI sets it). It checks redelivery after a failure and
// dead-lettering of poison messages.
func TestConsumerRetriesAndDeadLetters(t *testing.T) {
	url := os.Getenv("TEST_RABBITMQ_URL")
	if url == "" {
		t.Skip("TEST_RABBITMQ_URL not set")
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := Declare(ch); err != nil {
		t.Fatal(err)
	}
	_, _ = ch.QueuePurge(Queue, false)
	_, _ = ch.QueuePurge(DLQ, false)

	var calls atomic.Int32
	done := make(chan string, 1)
	handler := func(_ context.Context, evt *eventsv1.MessageSent) error {
		if calls.Add(1) == 1 {
			return errors.New("transient")
		}
		done <- evt.GetEventId()
		return nil
	}
	c := New(url, handler, 1, slog.New(slog.NewTextHandler(io.Discard, nil)))
	c.backoff = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)

	body, _ := proto.Marshal(&eventsv1.MessageSent{EventId: "e1", Message: &chatv1.Message{Id: "e1"}})
	pub := func(b []byte) {
		if err := ch.PublishWithContext(ctx, Exchange, RoutingKey, false, false, amqp.Publishing{Body: b}); err != nil {
			t.Fatal(err)
		}
	}
	pub(body)
	select {
	case id := <-done:
		if id != "e1" || calls.Load() != 2 {
			t.Fatalf("id=%s calls=%d", id, calls.Load())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("event was not redelivered")
	}

	pub([]byte("not protobuf \xff\xff"))
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		q, err := ch.QueueDeclarePassive(DLQ, true, false, false, false, amqp.Table{"x-queue-type": "quorum"})
		if err != nil {
			t.Fatal(err)
		}
		if q.Messages == 1 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("poison message did not reach the dead-letter queue")
}
