// Package processor turns MessageSent events into notifications.
//
// Rules, per recipient other than the sender:
//   - @mentioned            -> MENTION notification (online or not)
//   - offline, not mentioned -> MESSAGE notification
//   - online, not mentioned  -> nothing; they already saw it live
package processor

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"
	"unicode/utf8"

	eventsv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/events/v1"
	notificationsv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/notifications/v1"
	userv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/user/v1"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ChumelRamirez/courier-notifications/internal/presence"
	"github.com/ChumelRamirez/courier-notifications/internal/store"
)

const previewRunes = 140

// UserResolver maps usernames to user ids. *userv1.UserServiceClient fits.
type UserResolver interface {
	BatchGetUsers(ctx context.Context, in *userv1.BatchGetUsersRequest, opts ...grpc.CallOption) (*userv1.BatchGetUsersResponse, error)
}

// Pusher sends a live event to a user. The gateway forwards it to the
// user's open WebSockets.
type Pusher interface {
	Push(ctx context.Context, userID, typ string, data []byte) error
}

type Processor struct {
	store    store.Store
	users    UserResolver
	presence presence.Checker
	pusher   Pusher
	now      func() time.Time
}

func New(s store.Store, users UserResolver, p presence.Checker, push Pusher) *Processor {
	return &Processor{store: s, users: users, presence: p, pusher: push, now: time.Now}
}

// Handle processes one event. It is safe to call more than once for the
// same event: duplicates are dropped by the store's unique index.
func (p *Processor) Handle(ctx context.Context, evt *eventsv1.MessageSent) error {
	msg := evt.GetMessage()
	if msg == nil {
		return errors.New("event has no message")
	}
	var recipients []string
	for _, id := range evt.GetRecipientIds() {
		if id != msg.GetSenderId() && !slices.Contains(recipients, id) {
			recipients = append(recipients, id)
		}
	}
	if len(recipients) == 0 {
		return nil
	}

	mentioned := map[string]bool{}
	if len(msg.GetMentions()) > 0 {
		resp, err := p.users.BatchGetUsers(ctx, &userv1.BatchGetUsersRequest{Usernames: msg.GetMentions()})
		if err != nil {
			return err
		}
		for _, u := range resp.GetUsers() {
			mentioned[u.GetId()] = true
		}
	}
	online, err := p.presence.Online(ctx, recipients)
	if err != nil {
		return err
	}

	preview := evt.GetRoomName() + ": " + msg.GetBody()
	if utf8.RuneCountInString(preview) > previewRunes {
		preview = string([]rune(preview)[:previewRunes-1]) + "…"
	}
	for _, uid := range recipients {
		var kind store.Kind
		switch {
		case mentioned[uid]:
			kind = store.KindMention
		case !online[uid]:
			kind = store.KindMessage
		default:
			continue
		}
		n := &store.Notification{
			ID:        bson.NewObjectID().Hex(),
			UserID:    uid,
			Kind:      kind,
			RoomID:    msg.GetRoomId(),
			MessageID: msg.GetId(),
			ActorID:   msg.GetSenderId(),
			Preview:   preview,
			CreatedAt: p.now().UTC().Truncate(time.Millisecond),
		}
		err := p.store.Insert(ctx, n)
		if errors.Is(err, store.ErrDuplicate) {
			continue
		}
		if err != nil {
			return err
		}
		if online[uid] {
			data, _ := protojson.MarshalOptions{UseProtoNames: true}.Marshal(ToProto(n))
			// Best effort: the inbox has it either way.
			_ = p.pusher.Push(ctx, uid, "notification", data)
		}
	}
	return nil
}

// ToProto converts a stored notification.
func ToProto(n *store.Notification) *notificationsv1.Notification {
	return &notificationsv1.Notification{
		Id:        n.ID,
		UserId:    n.UserID,
		Kind:      notificationsv1.NotificationKind(n.Kind),
		RoomId:    n.RoomID,
		MessageId: n.MessageID,
		ActorId:   n.ActorID,
		Preview:   n.Preview,
		Read:      n.Read,
		CreatedAt: timestamppb.New(n.CreatedAt),
	}
}

// RedisPusher publishes on the same per-user channel the chat service uses.
type RedisPusher struct{ rdb redis.UniversalClient }

func NewRedisPusher(rdb redis.UniversalClient) *RedisPusher { return &RedisPusher{rdb: rdb} }

func (r *RedisPusher) Push(ctx context.Context, userID, typ string, data []byte) error {
	payload, err := json.Marshal(struct {
		Type string          `json:"type"`
		Data json.RawMessage `json:"data"`
	}{typ, data})
	if err != nil {
		return err
	}
	return r.rdb.Publish(ctx, "courier:user:"+userID, payload).Err()
}
