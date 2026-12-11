package server

import (
	"context"
	"errors"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/acks"
	"github.com/BilalWarraich/minibroker/internal/broker"
	"github.com/BilalWarraich/minibroker/internal/offsets"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxMsgSize = 256 << 10 // 256kb, this isn't meant for big payloads

type Server struct {
	brokerpb.UnimplementedBrokerServer
	b *broker.Broker
	// Offsets stores consumer group positions, nil when running in memory
	Offsets *offsets.Store
	// Acks tracks followers. With AcksAll, a publish is only acknowledged
	// once every connected follower has the record on disk.
	Acks    *acks.Tracker
	AcksAll bool
	// Epoch is this leader's epoch (see internal/epoch). Followers that have
	// already seen a newer one are refused: this broker is a stale leader.
	Epoch uint64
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

	// with acks=all the broker waits for the followers before it counts the
	// record as acknowledged (and before counting who it was delivered to)
	var wait func(broker.Message) error
	var ackErr error
	if s.AcksAll {
		wait = func(m broker.Message) error {
			ackErr = s.Acks.WaitFor(ctx, req.GetTopic(), m.Offset)
			return ackErr
		}
	}
	msg, delivered, dropped, err := s.b.PublishWait(req.GetTopic(), req.GetData(), wait)
	if ackErr != nil {
		// note the record is already on the leader at this point, so an
		// error here means "not confirmed on the followers", not "not written".
		// A client retrying can create a duplicate (consumers dedupe by content
		// or an idempotency key, the classic ambiguity of a failed ack)
		switch {
		case errors.Is(ackErr, acks.ErrNoFollowers):
			return nil, status.Errorf(codes.Unavailable, "%v (written on the leader at offset %d)", ackErr, msg.Offset)
		case errors.Is(ackErr, acks.ErrTimeout):
			return nil, status.Errorf(codes.DeadlineExceeded, "%v (written on the leader at offset %d)", ackErr, msg.Offset)
		default:
			return nil, status.FromContextError(ackErr).Err()
		}
	}
	if errors.Is(err, broker.ErrReadOnly) {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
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
	if req.GetGroup() != "" && req.FromOffset == nil {
		// resume where the group left off
		if s.Offsets == nil {
			return status.Error(codes.FailedPrecondition, "consumer groups need the broker to run with -data-dir")
		}
		next, _, gerr := s.Offsets.Get(req.GetGroup(), req.GetTopic())
		if errors.Is(gerr, offsets.ErrBadName) {
			return status.Error(codes.InvalidArgument, gerr.Error())
		}
		if gerr != nil {
			return status.Error(codes.Internal, gerr.Error())
		}
		req.FromOffset = &next
	}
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

func (s *Server) Ack(ctx context.Context, req *brokerpb.AckRequest) (*brokerpb.AckResponse, error) {
	if s.Offsets == nil {
		return nil, status.Error(codes.FailedPrecondition, "consumer groups need the broker to run with -data-dir")
	}
	next := req.GetOffset() + 1
	err := s.Offsets.Commit(req.GetGroup(), req.GetTopic(), next)
	if errors.Is(err, offsets.ErrBadName) {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	cur, _, err := s.Offsets.Get(req.GetGroup(), req.GetTopic())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &brokerpb.AckResponse{Next: cur}, nil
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
