// Package server implements courier.notifications.v1.NotificationService.
package server

import (
	"context"

	notificationsv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/notifications/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ChumelRamirez/courier-notifications/internal/processor"
	"github.com/ChumelRamirez/courier-notifications/internal/store"
)

const (
	defaultLimit = 50
	maxLimit     = 200
	maxMarkIDs   = 500
)

type Server struct {
	notificationsv1.UnimplementedNotificationServiceServer
	store store.Store
}

func New(s store.Store) *Server { return &Server{store: s} }

func (s *Server) ListNotifications(ctx context.Context, req *notificationsv1.ListNotificationsRequest) (*notificationsv1.ListNotificationsResponse, error) {
	if req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = defaultLimit
	}
	items, err := s.store.List(ctx, req.GetUserId(), req.GetUnreadOnly(), min(limit, maxLimit))
	if err != nil {
		return nil, status.Error(codes.Internal, "listing notifications")
	}
	out := make([]*notificationsv1.Notification, len(items))
	for i, n := range items {
		out[i] = processor.ToProto(n)
	}
	return &notificationsv1.ListNotificationsResponse{Notifications: out}, nil
}

func (s *Server) MarkRead(ctx context.Context, req *notificationsv1.MarkReadRequest) (*notificationsv1.MarkReadResponse, error) {
	if req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	if !req.GetAll() && len(req.GetIds()) == 0 {
		return &notificationsv1.MarkReadResponse{}, nil
	}
	if len(req.GetIds()) > maxMarkIDs {
		return nil, status.Errorf(codes.InvalidArgument, "at most %d ids per call", maxMarkIDs)
	}
	n, err := s.store.MarkRead(ctx, req.GetUserId(), req.GetIds(), req.GetAll())
	if err != nil {
		return nil, status.Error(codes.Internal, "marking read")
	}
	return &notificationsv1.MarkReadResponse{Updated: n}, nil
}

func (s *Server) UnreadCount(ctx context.Context, req *notificationsv1.UnreadCountRequest) (*notificationsv1.UnreadCountResponse, error) {
	if req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	n, err := s.store.UnreadCount(ctx, req.GetUserId())
	if err != nil {
		return nil, status.Error(codes.Internal, "counting")
	}
	return &notificationsv1.UnreadCountResponse{Count: n}, nil
}
