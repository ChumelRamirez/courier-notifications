package processor

import (
	"context"
	"testing"

	chatv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/chat/v1"
	eventsv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/events/v1"
	userv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/user/v1"
	"google.golang.org/grpc"

	"github.com/ChumelRamirez/courier-notifications/internal/store"
)

type fakeUsers map[string]string // username -> id

func (f fakeUsers) BatchGetUsers(_ context.Context, in *userv1.BatchGetUsersRequest, _ ...grpc.CallOption) (*userv1.BatchGetUsersResponse, error) {
	var out []*userv1.User
	for _, n := range in.Usernames {
		if id, ok := f[n]; ok {
			out = append(out, &userv1.User{Id: id, Username: n})
		}
	}
	return &userv1.BatchGetUsersResponse{Users: out}, nil
}

type fakePresence map[string]bool

func (f fakePresence) Online(_ context.Context, ids []string) (map[string]bool, error) {
	out := map[string]bool{}
	for _, id := range ids {
		out[id] = f[id]
	}
	return out, nil
}

type fakePusher struct{ pushed []string }

func (f *fakePusher) Push(_ context.Context, uid, _ string, _ []byte) error {
	f.pushed = append(f.pushed, uid)
	return nil
}

func TestHandle(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	push := &fakePusher{}
	// ana sends; bob is online and mentioned; cy is online; dee is offline.
	p := New(st, fakeUsers{"bob": "B"}, fakePresence{"B": true, "C": true}, push)

	evt := &eventsv1.MessageSent{
		EventId:      "m1",
		RoomName:     "general",
		RecipientIds: []string{"A", "B", "C", "D"},
		Message:      &chatv1.Message{Id: "m1", RoomId: "r1", SenderId: "A", Body: "hi @bob", Mentions: []string{"bob"}},
	}
	if err := p.Handle(ctx, evt); err != nil {
		t.Fatal(err)
	}
	// Redelivery must not create duplicates.
	if err := p.Handle(ctx, evt); err != nil {
		t.Fatal(err)
	}

	check := func(uid string, want int, kind store.Kind) {
		t.Helper()
		l, _ := st.List(ctx, uid, false, 10)
		if len(l) != want {
			t.Fatalf("%s: %d notifications, want %d", uid, len(l), want)
		}
		if want > 0 && l[0].Kind != kind {
			t.Fatalf("%s: kind %v, want %v", uid, l[0].Kind, kind)
		}
	}
	check("A", 0, 0)
	check("B", 1, store.KindMention)
	check("C", 0, 0)
	check("D", 1, store.KindMessage)

	if len(push.pushed) != 1 || push.pushed[0] != "B" {
		t.Fatalf("pushed to %v, want only the online mentioned user", push.pushed)
	}
	l, _ := st.List(ctx, "D", false, 1)
	if l[0].Preview != "general: hi @bob" {
		t.Fatalf("preview = %q", l[0].Preview)
	}
}

func TestHandleRejectsEmptyEvent(t *testing.T) {
	p := New(store.NewMemory(), fakeUsers{}, fakePresence{}, &fakePusher{})
	if err := p.Handle(context.Background(), &eventsv1.MessageSent{}); err == nil {
		t.Fatal("want error")
	}
}
