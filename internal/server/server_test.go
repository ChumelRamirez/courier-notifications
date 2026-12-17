package server

import (
	"context"
	"testing"

	notificationsv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/notifications/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ChumelRamirez/courier-notifications/internal/store"
)

func TestInbox(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	for _, id := range []string{"n1", "n2"} {
		_ = st.Insert(ctx, &store.Notification{ID: id, UserID: "ana", MessageID: id, Kind: store.KindMention})
	}
	s := New(st)

	list, err := s.ListNotifications(ctx, &notificationsv1.ListNotificationsRequest{UserId: "ana"})
	if err != nil || len(list.Notifications) != 2 || list.Notifications[0].Kind != notificationsv1.NotificationKind_NOTIFICATION_KIND_MENTION {
		t.Fatalf("list: %v %v", list, err)
	}
	if r, _ := s.MarkRead(ctx, &notificationsv1.MarkReadRequest{UserId: "ana", Ids: []string{"n1"}}); r.Updated != 1 {
		t.Fatalf("updated %d", r.Updated)
	}
	if c, _ := s.UnreadCount(ctx, &notificationsv1.UnreadCountRequest{UserId: "ana"}); c.Count != 1 {
		t.Fatalf("count %d", c.Count)
	}
	if r, _ := s.MarkRead(ctx, &notificationsv1.MarkReadRequest{UserId: "ana", All: true}); r.Updated != 1 {
		t.Fatalf("all updated %d", r.Updated)
	}
	if _, err := s.UnreadCount(ctx, &notificationsv1.UnreadCountRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing user: %v", err)
	}
}
