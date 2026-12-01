package server

import (
	"context"
	"errors"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/broker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxMsgSize = 256 << 10 // 256kb, this isn't meant for big payloads

type Server struct {
	brokerpb.UnimplementedBrokerServer
	b *broker.Broker
}

func New(b *broker.Broker) *Server {
	return &Server{b: b}
}

func (s *Server) Publish(ctx context.Context, req *brokerpb.PublishRequest) (*brokerpb.PublishResponse, error) {
	if req.GetTopic() == "" {
		return nil, status.Error(codes.InvalidArgument, "topic is required")
	}
	if len(req.GetData()) > maxMsgSize {
		return nil, status.Error(codes.InvalidArgument, "message too big")
	}

	msg, delivered, dropped, err := s.b.Publish(req.GetTopic(), req.GetData())
	if errors.Is(err, broker.ErrWildcardInPub) || errors.Is(err, broker.ErrBadSubject) {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if errors.Is(err, broker.ErrClosed) {
		return nil, status.Error(codes.Unavailable, "shutting down")
	}
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &brokerpb.PublishResponse{
		Id:        msg.ID,
		Delivered: int32(delivered),
		Dropped:   int32(dropped),
		Offset:    msg.Offset,
		Persisted: msg.Persisted,
	}, nil
}

func (s *Server) Subscribe(req *brokerpb.SubscribeRequest, stream brokerpb.Broker_SubscribeServer) error {
	if req.GetTopic() == "" {
		return status.Error(codes.InvalidArgument, "topic is required")
	}

	var sub *broker.Subscription
	var err error
	if req.FromOffset != nil {
		// catch up from disk, sending as we read, then go live
		sub, err = s.b.SubscribeFrom(req.GetTopic(), req.GetFromOffset(), func(m broker.Message) error {
			return stream.Send(toPB(m))
		})
	} else {
		sub, err = s.b.SubscribeReplay(req.GetTopic(), int(req.GetReplayLast()))
	}
	switch {
	case err == nil:
	case errors.Is(err, broker.ErrBadPattern):
		return status.Error(codes.InvalidArgument, "bad pattern, wildcards (* or >) must be whole tokens and > only at the end")
	case errors.Is(err, broker.ErrBadSubject), errors.Is(err, broker.ErrFromPattern):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, broker.ErrNotPersistent):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, broker.ErrClosed):
		return status.Error(codes.Unavailable, "shutting down")
	case status.Code(err) != codes.Unknown:
		return err // already a grpc status, e.g. the client went away mid catch-up
	default:
		return status.Error(codes.Internal, err.Error())
	}
	defer sub.Close()

	for {
		select {
		case <-stream.Context().Done():
			// client went away
			return nil
		case m, ok := <-sub.C():
			if !ok {
				if sub.Kicked() {
					return status.Error(codes.ResourceExhausted, "subscriber too slow, disconnected")
				}
				return status.Error(codes.Unavailable, "broker shutting down")
			}
			if err := stream.Send(toPB(m)); err != nil {
				return err
			}
		}
	}
}

func (s *Server) ListTopics(ctx context.Context, _ *brokerpb.ListTopicsRequest) (*brokerpb.ListTopicsResponse, error) {
	resp := &brokerpb.ListTopicsResponse{}
	for _, t := range s.b.Topics() {
		resp.Topics = append(resp.Topics, &brokerpb.TopicInfo{
			Name:        t.Name,
			Subscribers: int32(t.Subscribers),
		})
	}
	return resp, nil
}

func toPB(m broker.Message) *brokerpb.Message {
	return &brokerpb.Message{
		Id:                m.ID,
		Topic:             m.Topic,
		Data:              m.Data,
		PublishedAtUnixMs: m.PublishedAt.UnixMilli(),
		Replayed:          m.Replayed,
		Offset:            m.Offset,
		Persisted:         m.Persisted,
	}
}
