package store

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type Mongo struct{ col *mongo.Collection }

func NewMongo(ctx context.Context, db *mongo.Database) (*Mongo, error) {
	col := db.Collection("notifications")
	_, err := col.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "user_id", Value: 1}, {Key: "message_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "user_id", Value: 1}, {Key: "read", Value: 1}, {Key: "_id", Value: -1}}},
		// Inbox entries expire after 90 days.
		{Keys: bson.D{{Key: "created_at", Value: 1}}, Options: options.Index().SetExpireAfterSeconds(90 * 24 * 3600)},
	})
	if err != nil {
		return nil, err
	}
	return &Mongo{col: col}, nil
}

func (m *Mongo) Insert(ctx context.Context, n *Notification) error {
	_, err := m.col.InsertOne(ctx, n)
	if mongo.IsDuplicateKeyError(err) {
		return ErrDuplicate
	}
	return err
}

func (m *Mongo) List(ctx context.Context, userID string, unreadOnly bool, limit int) ([]*Notification, error) {
	filter := bson.M{"user_id": userID}
	if unreadOnly {
		filter["read"] = false
	}
	cur, err := m.col.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: -1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, err
	}
	var out []*Notification
	return out, cur.All(ctx, &out)
}

func (m *Mongo) MarkRead(ctx context.Context, userID string, ids []string, all bool) (int64, error) {
	filter := bson.M{"user_id": userID, "read": false}
	if !all {
		filter["_id"] = bson.M{"$in": ids}
	}
	res, err := m.col.UpdateMany(ctx, filter, bson.M{"$set": bson.M{"read": true}})
	if err != nil {
		return 0, err
	}
	return res.ModifiedCount, nil
}

func (m *Mongo) UnreadCount(ctx context.Context, userID string) (int64, error) {
	return m.col.CountDocuments(ctx, bson.M{"user_id": userID, "read": false})
}
