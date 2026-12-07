package server

import (
	"context"
	"errors"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/broker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Replicate is what a follower connects to. It sends every record of a subject
// from from_offset on, exactly once and in order, and then keeps going live.
//
// Live delivery is the normal subscription, which drops messages for a slow
// reader instead of blocking the publisher. For a follower a drop would be a
// hole in its log, so after every live message we also send whatever else is
// already in the log on disk. That's enough to never miss anything: a message
// is only dropped when the buffer is full, i.e. some older message is still
// waiting in it, and when that one is handled the catch-up reads to the end of
// the log, which already contains the dropped one (records are written before
// they're delivered).
func (s *Server) Replicate(req *brokerpb.ReplicateRequest, stream brokerpb.Broker_ReplicateServer) error {
	topic, next := req.GetTopic(), req.GetFromOffset()

	end, err := s.b.NextOffset(topic)
	switch {
	case errors.Is(err, broker.ErrNotPersistent):
		return status.Error(codes.FailedPrecondition, "replication needs the leader to run with -data-dir")
	case errors.Is(err, broker.ErrBadSubject):
		return status.Error(codes.InvalidArgument, err.Error())
	case err != nil:
		return status.Error(codes.Internal, err.Error())
	}
	if id := req.GetFollowerId(); id != "" && s.Acks != nil {
		s.Acks.StreamOpened(id, topic)
		defer s.Acks.StreamClosed(id, topic)
	}
	if next > end {
		// the follower has records the leader doesn't: the logs have diverged
		return status.Errorf(codes.FailedPrecondition, "follower is at offset %d but %s only goes to %d", next, topic, end)
	}

	send := func(m broker.Message) error {
		if m.Offset != next {
			// SubscribeFrom skips ahead when retention already deleted what
			// the follower needs, it can't catch up by replaying anymore
			return status.Errorf(codes.OutOfRange, "offset %d of %s is gone from the leader (retention), got %d", next, topic, m.Offset)
		}
		next++
		return stream.Send(&brokerpb.Record{
			Offset: m.Offset, TimeUnixNano: m.PublishedAt.UnixNano(), Data: m.Data,
		})
	}

	sub, err := s.b.SubscribeFrom(topic, next, send)
	if err != nil {
		if status.Code(err) != codes.Unknown {
			return err
		}
		return status.Error(codes.Internal, err.Error())
	}
	defer sub.Close()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case m, ok := <-sub.C():
			if !ok {
				if sub.Kicked() {
					return status.Error(codes.ResourceExhausted, "follower too slow, disconnected")
				}
				return status.Error(codes.Unavailable, "broker shutting down")
			}
			if m.Offset >= next {
				// fill anything dropped before this one, then send it
				if err := s.sendFromDisk(topic, &next, m.Offset, send); err != nil {
					return err
				}
				if err := send(m); err != nil {
					return err
				}
			}
			// and anything dropped after it (see the comment at the top)
			end, err := s.b.NextOffset(topic)
			if err != nil {
				return status.Error(codes.Internal, err.Error())
			}
			if err := s.sendFromDisk(topic, &next, end, send); err != nil {
				return err
			}
		}
	}
}

// sendFromDisk sends offsets [*next, upto) read from the log.
func (s *Server) sendFromDisk(topic string, next *uint64, upto uint64, send func(broker.Message) error) error {
	for *next < upto {
		m, err := s.b.ReadLog(topic, *next)
		if err != nil {
			return status.Errorf(codes.Internal, "reading %s@%d to fill a gap: %v", topic, *next, err)
		}
		if err := send(m); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) ListLogs(ctx context.Context, _ *brokerpb.ListLogsRequest) (*brokerpb.ListLogsResponse, error) {
	logs, err := s.b.Logs()
	if errors.Is(err, broker.ErrNotPersistent) {
		return nil, status.Error(codes.FailedPrecondition, "replication needs the leader to run with -data-dir")
	}
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	resp := &brokerpb.ListLogsResponse{}
	for _, l := range logs {
		resp.Logs = append(resp.Logs, &brokerpb.LogInfo{Topic: l.Topic, NextOffset: l.NextOffset})
	}
	return resp, nil
}

func (s *Server) ReportOffset(ctx context.Context, req *brokerpb.ReportOffsetRequest) (*brokerpb.ReportOffsetResponse, error) {
	if s.Acks != nil && req.GetFollowerId() != "" {
		s.Acks.Report(req.GetFollowerId(), req.GetTopic(), req.GetDurableNext())
	}
	return &brokerpb.ReportOffsetResponse{}, nil
}

// FollowerSession just stays open until the follower goes away; while it's
// open the follower counts as connected for acks=all. A killed follower's
// connection drops and this returns right away. (A silent network partition
// would only show up via grpc keepalives, which aren't tuned here.)
func (s *Server) FollowerSession(req *brokerpb.FollowerSessionRequest, stream brokerpb.Broker_FollowerSessionServer) error {
	if req.GetFollowerId() == "" {
		return status.Error(codes.InvalidArgument, "follower_id is required")
	}
	if s.Acks != nil {
		s.Acks.SessionOpened(req.GetFollowerId())
		defer s.Acks.SessionClosed(req.GetFollowerId())
	}
	<-stream.Context().Done()
	return nil
}
