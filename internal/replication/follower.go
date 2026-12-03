// Package replication makes a broker a follower of another one: it copies the
// leader's subject logs record by record, with the same offsets.
package replication

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/broker"
	"google.golang.org/grpc/metadata"
)

type Follower struct {
	Leader brokerpb.BrokerClient
	Broker *broker.Broker
	Topics []string
	// Token is sent to the leader like mbctl does, empty = no auth
	Token string

	MinBackoff, MaxBackoff time.Duration
}

// Run follows every topic until ctx is cancelled. Each topic gets its own
// goroutine and its own stream, so one slow or broken subject doesn't hold up
// the others.
func (f *Follower) Run(ctx context.Context) {
	if f.MinBackoff <= 0 {
		f.MinBackoff = 200 * time.Millisecond
	}
	if f.MaxBackoff <= 0 {
		f.MaxBackoff = 10 * time.Second
	}
	if f.Token != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+f.Token)
	}
	var wg sync.WaitGroup
	for _, t := range f.Topics {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f.follow(ctx, t)
		}()
	}
	wg.Wait()
}

func (f *Follower) follow(ctx context.Context, topic string) {
	backoff := f.MinBackoff
	for {
		progressed, err := f.once(ctx, topic)
		if ctx.Err() != nil {
			return
		}
		if progressed {
			backoff = f.MinBackoff
		}
		log.Printf("replication: %s: %v (retrying in %v)", topic, err, backoff)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		backoff = min(backoff*2, f.MaxBackoff)
	}
}

// once streams from wherever the local log ends. Every (re)connect starts at
// the local NextOffset, so a restart or a dropped connection just carries on.
func (f *Follower) once(ctx context.Context, topic string) (progressed bool, err error) {
	from, err := f.Broker.NextOffset(topic)
	if err != nil {
		return false, err
	}
	stream, err := f.Leader.Replicate(ctx, &brokerpb.ReplicateRequest{Topic: topic, FromOffset: from})
	if err != nil {
		return false, err
	}
	for {
		rec, err := stream.Recv()
		if err != nil {
			return progressed, err
		}
		// WriteAtOffset underneath refuses anything that isn't exactly the
		// next offset, so a bug here shows up as an error, not a shifted log
		err = f.Broker.ApplyReplicated(topic, rec.GetOffset(), time.Unix(0, rec.GetTimeUnixNano()), rec.GetData())
		if err != nil {
			return progressed, err
		}
		progressed = true
	}
}
