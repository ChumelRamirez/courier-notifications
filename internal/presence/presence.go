// Package presence reads who is online. The gateway writes presence: one
// Redis hash per user, "courier:presence:<user id>", with a field per open
// WebSocket and a short TTL that heartbeats keep alive.
package presence

import (
	"context"

	"github.com/redis/go-redis/v9"
)

func Key(userID string) string { return "courier:presence:" + userID }

type Checker interface {
	Online(ctx context.Context, userIDs []string) (map[string]bool, error)
}

type Redis struct{ rdb redis.UniversalClient }

func NewRedis(rdb redis.UniversalClient) *Redis { return &Redis{rdb: rdb} }

func (r *Redis) Online(ctx context.Context, ids []string) (map[string]bool, error) {
	pipe := r.rdb.Pipeline()
	cmds := make([]*redis.IntCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.Exists(ctx, Key(id))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(ids))
	for i, id := range ids {
		out[id] = cmds[i].Val() > 0
	}
	return out, nil
}
