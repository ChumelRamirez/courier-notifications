// Command notifications runs the Courier notifications service: a RabbitMQ
// consumer that builds inboxes, plus a gRPC API to read them.
package main

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"time"

	notificationsv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/notifications/v1"
	userv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/user/v1"
	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ChumelRamirez/courier-notifications/internal/consumer"
	"github.com/ChumelRamirez/courier-notifications/internal/platform"
	"github.com/ChumelRamirez/courier-notifications/internal/presence"
	"github.com/ChumelRamirez/courier-notifications/internal/processor"
	"github.com/ChumelRamirez/courier-notifications/internal/server"
	"github.com/ChumelRamirez/courier-notifications/internal/store"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	log := platform.NewLogger("notifications")
	ctx := context.Background()
	shutdownTracing, err := platform.InitTracing(ctx, "courier-notifications")
	if err != nil {
		return err
	}
	startCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	client, err := mongo.Connect(options.Client().ApplyURI(platform.Env("MONGO_URI", "mongodb://localhost:27017")))
	if err != nil {
		return err
	}
	if err := client.Ping(startCtx, nil); err != nil {
		return err
	}
	st, err := store.NewMongo(startCtx, client.Database(platform.Env("MONGO_DB", "courier_notifications")))
	if err != nil {
		return err
	}

	opts, err := redis.ParseURL(platform.Env("REDIS_URL", "redis://localhost:6379/0"))
	if err != nil {
		return err
	}
	rdb := redis.NewClient(opts)
	_ = redisotel.InstrumentTracing(rdb)
	if err := rdb.Ping(startCtx).Err(); err != nil {
		return err
	}

	userConn, err := grpc.NewClient(platform.Env("USER_ADDR", "localhost:50051"),
		append(platform.DialOptions(), grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		return err
	}

	proc := processor.New(st, userv1.NewUserServiceClient(userConn), presence.NewRedis(rdb), processor.NewRedisPusher(rdb))
	concurrency, _ := strconv.Atoi(platform.Env("CONSUMER_CONCURRENCY", "4"))
	cons := consumer.New(platform.Env("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"), proc.Handle, concurrency, log)

	consumeCtx, stopConsuming := context.WithCancel(ctx)
	consumerDone := make(chan struct{})
	go func() { cons.Run(consumeCtx); close(consumerDone) }()

	srv, hs := platform.NewGRPCServer(log)
	notificationsv1.RegisterNotificationServiceServer(srv, server.New(st))
	return platform.ServeGRPC(log, srv, hs, platform.Env("GRPC_ADDR", ":50053"),
		func(context.Context) error { stopConsuming(); <-consumerDone; return nil },
		func(context.Context) error { return userConn.Close() },
		func(context.Context) error { return rdb.Close() },
		client.Disconnect,
		shutdownTracing,
	)
}
