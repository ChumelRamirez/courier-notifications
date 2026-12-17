# courier-notifications

[![CI](https://github.com/ChumelRamirez/courier-notifications/actions/workflows/ci.yml/badge.svg)](https://github.com/ChumelRamirez/courier-notifications/actions/workflows/ci.yml)

The notifications service for **Courier**: a RabbitMQ consumer that turns chat events into per-user inboxes, plus a gRPC API to read them.

> Part of [Courier](https://github.com/ChumelRamirez/courier-deploy): [deploy & architecture](https://github.com/ChumelRamirez/courier-deploy) · [proto](https://github.com/ChumelRamirez/courier-proto) · [gateway](https://github.com/ChumelRamirez/courier-gateway) · [user](https://github.com/ChumelRamirez/courier-user) · [chat](https://github.com/ChumelRamirez/courier-chat) · **notifications**

## Rules

For every `MessageSent` event, for each room member except the sender:

| Recipient | Result |
| --- | --- |
| `@mentioned` | **MENTION** notification, pushed live if they're online |
| offline (no presence in Redis) | **MESSAGE** notification, waiting in their inbox |
| online, not mentioned | nothing: they already saw it live |

Mentions are resolved to user ids with one `BatchGetUsers` gRPC call to the user service. Presence is one pipelined Redis `EXISTS` per recipient.

## Queue topology and failure handling

```
courier.events (topic) ──chat.message.sent──▶ notifications.message-sent (quorum, x-delivery-limit=5)
                                                   │  after 5 failed deliveries, or undecodable
                                                   ▼
                                courier.events.dlx (fanout) ──▶ notifications.message-sent.dlq
```

- **Manual acks, at-least-once.** A message is acked only after its notifications are stored.
- **Retry with backoff.** A failing handler (Mongo or user service down) waits, then nacks with requeue.
- **Bounded retries.** Quorum queues count deliveries; after 5 the broker dead-letters the message, so a poison event can't spin forever. Undecodable bodies go to the DLQ immediately.
- **Idempotent writes.** A unique `(user_id, message_id)` index turns redeliveries into no-ops.
- **Self-healing connection.** The consumer reconnects with exponential backoff (1 s to 30 s) and re-declares the topology.
- **Concurrency.** `CONSUMER_CONCURRENCY` workers share one channel with a prefetch of 4 per worker.
- **Tracing.** Trace context is extracted from AMQP headers, so the consumer span joins the sender's trace.

An integration test runs against a real RabbitMQ and checks both paths: a transient failure is redelivered and then succeeds, and a poison message lands in the DLQ.

Inbox entries expire after 90 days (MongoDB TTL index).

## gRPC API

`ListNotifications` (optionally unread only) · `MarkRead` (ids or all) · `UnreadCount`

## Run locally

```sh
docker run -d -p 27017:27017 mongo:8.0
docker run -d -p 6379:6379 redis:8-alpine
docker run -d -p 5672:5672 -p 15672:15672 rabbitmq:4-management-alpine
go run ./cmd/notifications       # needs courier-user on USER_ADDR for @mentions
```

| Env | Default |
| --- | --- |
| `GRPC_ADDR` | `:50053` |
| `MONGO_URI` / `MONGO_DB` | `mongodb://localhost:27017` / `courier_notifications` |
| `REDIS_URL` | `redis://localhost:6379/0` |
| `RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` |
| `USER_ADDR` | `localhost:50051` |
| `CONSUMER_CONCURRENCY` | `4` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | (off) |

## Test

```sh
go test -race ./...
TEST_MONGO_URI=mongodb://localhost:27017 TEST_RABBITMQ_URL=amqp://guest:guest@localhost:5672/ go test -race ./...
```

## License

MIT
