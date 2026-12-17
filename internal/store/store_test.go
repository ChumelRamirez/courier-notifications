package store

import (
	"context"
	"errors"
	"os"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMemoryStore(t *testing.T) { testStore(t, NewMemory()) }

// Integration test: runs only when TEST_MONGO_URI is set (CI sets it).
func TestMongoStore(t *testing.T) {
	uri := os.Getenv("TEST_MONGO_URI")
	if uri == "" {
		t.Skip("TEST_MONGO_URI not set")
	}
	ctx := context.Background()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	db := client.Database("courier_notifications_test_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { _ = db.Drop(ctx); _ = client.Disconnect(ctx) })
	s, err := NewMongo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	testStore(t, s)
}

func testStore(t *testing.T, s Store) {
	ctx := context.Background()
	var ids []string
	for _, msg := range []string{"m1", "m2", "m3"} {
		n := &Notification{ID: bson.NewObjectID().Hex(), UserID: "ana", MessageID: msg, Kind: KindMessage}
		if err := s.Insert(ctx, n); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, n.ID)
	}
	if err := s.Insert(ctx, &Notification{ID: bson.NewObjectID().Hex(), UserID: "ana", MessageID: "m1"}); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("want ErrDuplicate, got %v", err)
	}
	if err := s.Insert(ctx, &Notification{ID: bson.NewObjectID().Hex(), UserID: "bob", MessageID: "m1"}); err != nil {
		t.Fatalf("other user, same message: %v", err)
	}
	if c, _ := s.UnreadCount(ctx, "ana"); c != 3 {
		t.Fatalf("unread = %d", c)
	}
	if n, _ := s.MarkRead(ctx, "ana", []string{ids[0]}, false); n != 1 {
		t.Fatalf("marked %d", n)
	}
	if l, _ := s.List(ctx, "ana", true, 10); len(l) != 2 || l[0].ID != ids[2] {
		t.Fatalf("unread list wrong: %v", l)
	}
	if n, _ := s.MarkRead(ctx, "ana", nil, true); n != 2 {
		t.Fatalf("mark all marked %d", n)
	}
	if c, _ := s.UnreadCount(ctx, "bob"); c != 1 {
		t.Fatalf("bob unread = %d", c)
	}
}
