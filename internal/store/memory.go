package store

import (
	"context"
	"slices"
	"sync"
)

type Memory struct {
	mu    sync.Mutex
	items []*Notification
}

func NewMemory() *Memory { return &Memory{} }

func (m *Memory) Insert(_ context.Context, n *Notification) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.items {
		if e.UserID == n.UserID && e.MessageID == n.MessageID {
			return ErrDuplicate
		}
	}
	c := *n
	m.items = append(m.items, &c)
	return nil
}

func (m *Memory) List(_ context.Context, userID string, unreadOnly bool, limit int) ([]*Notification, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*Notification
	for i := len(m.items) - 1; i >= 0 && len(out) < limit; i-- {
		e := m.items[i]
		if e.UserID == userID && (!unreadOnly || !e.Read) {
			c := *e
			out = append(out, &c)
		}
	}
	return out, nil
}

func (m *Memory) MarkRead(_ context.Context, userID string, ids []string, all bool) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for _, e := range m.items {
		if e.UserID == userID && !e.Read && (all || slices.Contains(ids, e.ID)) {
			e.Read = true
			n++
		}
	}
	return n, nil
}

func (m *Memory) UnreadCount(_ context.Context, userID string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for _, e := range m.items {
		if e.UserID == userID && !e.Read {
			n++
		}
	}
	return n, nil
}
