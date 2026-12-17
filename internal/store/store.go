// Package store persists notifications.
package store

import (
	"context"
	"errors"
	"time"
)

// ErrDuplicate means the user already has a notification for the message.
var ErrDuplicate = errors.New("duplicate notification")

// Kind mirrors courier.notifications.v1.NotificationKind.
type Kind int32

const (
	KindMessage Kind = 1
	KindMention Kind = 2
)

type Notification struct {
	ID        string    `bson:"_id"`
	UserID    string    `bson:"user_id"`
	Kind      Kind      `bson:"kind"`
	RoomID    string    `bson:"room_id"`
	MessageID string    `bson:"message_id"`
	ActorID   string    `bson:"actor_id"`
	Preview   string    `bson:"preview"`
	Read      bool      `bson:"read"`
	CreatedAt time.Time `bson:"created_at"`
}

type Store interface {
	// Insert returns ErrDuplicate for a second (user, message) pair, which
	// makes redelivered queue messages harmless.
	Insert(ctx context.Context, n *Notification) error
	List(ctx context.Context, userID string, unreadOnly bool, limit int) ([]*Notification, error)
	MarkRead(ctx context.Context, userID string, ids []string, all bool) (int64, error)
	UnreadCount(ctx context.Context, userID string) (int64, error)
}
