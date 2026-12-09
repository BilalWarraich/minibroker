// Package replication makes a broker a follower of another one: it copies the
// leader's subject logs record by record, with the same offsets.
package replication

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"log"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/broker"
	"github.com/BilalWarraich/minibroker/internal/epoch"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Follower struct {
	Leader brokerpb.BrokerClient
	Broker *broker.Broker
	// Topics to follow. Empty = follow everything the leader has, including
	// subjects created later (found by polling ListLogs).
	Topics []string
	// Token is sent to the leader like mbctl does, empty = no auth
	Token string
	// ID identifies this follower to the leader (for acks=all). Default: random.
	ID string
	// Epoch remembers the newest leader epoch seen, it's sent with every call
	// so a stale leader refuses us. nil = don't care (tests, epoch 0).
	Epoch *epoch.Store

	MinBackoff, MaxBackoff time.Duration
	// how often to ask the leader for its subjects and offsets (discovery + lag)
	PollEvery time.Duration

	mu      sync.Mutex
	stats   Stats
	started map[string]bool
}

// Stats is what the follower knows about how far behind it is. Lag is
// measured on each poll, so it's at most PollEvery old.
type Stats struct {
	Subjects        int    // subjects being followed
	SubjectsBehind  int    // of those, how many the leader has more records for
	LagRecords      uint64 // sum over subjects of leader next offset - local next offset
	LeaderReachable bool   // last ListLogs call worked
	StaleLeader     bool   // the leader refused us: it's older than an epoch we've seen
	LastPoll        time.Time
}

func (f *Follower) Stats() Stats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats
}

// Run follows until ctx is cancelled. Each subject gets its own goroutine and
// stream, so one slow or broken subject doesn't hold up the others.
func (f *Follower) Run(ctx context.Context) {
	if f.MinBackoff <= 0 {
		f.MinBackoff = 200 * time.Millisecond
	}
	if f.MaxBackoff <= 0 {
		f.MaxBackoff = 10 * time.Second
	}
	if f.PollEvery <= 0 {
		f.PollEvery = 2 * time.Second
	}
	if f.ID == "" {
		var b [6]byte
		_, _ = crand.Read(b[:])
		f.ID = "follower-" + hex.EncodeToString(b[:])
	}
	if f.Token != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+f.Token)
	}
	f.mu.Lock()
	f.started = make(map[string]bool)
	f.mu.Unlock()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		f.session(ctx)
	}()

	start := func(topic string) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.started[topic] {
			return
		}
		f.started[topic] = true
		f.stats.Subjects = len(f.started)
		wg.Add(1)
		go func() {
			defer wg.Done()
			f.follow(ctx, topic)
		}()
	}
	for _, t := range f.Topics {
		start(t)
	}

	// discovery and lag both come from the same poll
	t := time.NewTicker(f.PollEvery)
	defer t.Stop()
	for {
		f.poll(ctx, start)
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case <-t.C:
		}
	}
}

func (f *Follower) epoch() uint64 {
	if f.Epoch == nil {
		return 0
	}
	return f.Epoch.Get().Epoch
}

// adopt takes on the leader's epoch when it's newer than ours (the leader we
// follow was promoted after we last saw one).
func (f *Follower) adopt(leaderEpoch uint64) {
	if f.Epoch == nil {
		return
	}
	changed, err := f.Epoch.Raise(leaderEpoch)
	if err != nil {
		log.Printf("replication: saving epoch %d: %v", leaderEpoch, err)
	} else if changed {
		log.Printf("replication: leader is at epoch %d, adopted it", leaderEpoch)
	}
}

func isStale(err error) bool {
	return status.Code(err) == codes.FailedPrecondition && strings.Contains(status.Convert(err).Message(), "stale leader")
}

func (f *Follower) poll(ctx context.Context, start func(string)) {
	resp, err := f.Leader.ListLogs(ctx, &brokerpb.ListLogsRequest{Epoch: f.epoch()})
	if err != nil {
		stale := isStale(err)
		if stale {
			log.Printf("replication: %v", status.Convert(err).Message())
		}
		f.mu.Lock()
		f.stats.LeaderReachable = false
		f.stats.StaleLeader = stale
		f.mu.Unlock()
		return
	}
	f.adopt(resp.GetEpoch())
	if len(f.Topics) == 0 {
		for _, l := range resp.GetLogs() {
			start(l.GetTopic())
		}
	}

	var lag uint64
	behind := 0
	for _, l := range resp.GetLogs() {
		f.mu.Lock()
		following := f.started[l.GetTopic()]
		f.mu.Unlock()
		if !following {
			continue
		}
		local, err := f.Broker.NextOffset(l.GetTopic())
		if err != nil {
			continue
		}
		if l.GetNextOffset() > local {
			lag += l.GetNextOffset() - local
			behind++
		}
	}
	f.mu.Lock()
	f.stats.LeaderReachable = true
	f.stats.StaleLeader = false
	f.stats.LagRecords = lag
	f.stats.SubjectsBehind = behind
	f.stats.LastPoll = time.Now()
	f.mu.Unlock()
}

// session keeps a FollowerSession open with the leader, reconnecting with the
// same backoff as the streams. That's how the leader knows we exist.
func (f *Follower) session(ctx context.Context) {
	backoff := f.MinBackoff
	for {
		stream, err := f.Leader.FollowerSession(ctx, &brokerpb.FollowerSessionRequest{FollowerId: f.ID, Epoch: f.epoch()})
		if err == nil {
			var ev *brokerpb.FollowerSessionEvent
			for err == nil {
				ev, err = stream.Recv() // first one has the leader's epoch, then blocks until the connection goes away
				if err == nil {
					backoff = f.MinBackoff
					f.adopt(ev.GetEpoch())
				}
			}
		}
		if ctx.Err() != nil {
			return
		}
		select {
		case <-time.After(time.Duration(rand.Int64N(int64(backoff)) + 1)):
		case <-ctx.Done():
			return
		}
		backoff = min(backoff*2, f.MaxBackoff)
	}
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
		// full jitter: sleep a random time up to the backoff, so a lot of
		// followers (or subjects) losing the leader at once don't all come
		// back at the same instant and hammer it
		sleep := time.Duration(rand.Int64N(int64(backoff)) + 1)
		log.Printf("replication: %s: %v (retrying in %v)", topic, err, sleep.Round(time.Millisecond))
		select {
		case <-time.After(sleep):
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
	stream, err := f.Leader.Replicate(ctx, &brokerpb.ReplicateRequest{Topic: topic, FromOffset: from, FollowerId: f.ID, Epoch: f.epoch()})
	if err != nil {
		return false, err
	}

	// tell the leader where we are, in the background so applying records
	// never waits on it. Under load reports coalesce: the reporter only ever
	// sends the latest offset, not one call per record.
	rctx, stopReporter := context.WithCancel(ctx)
	defer stopReporter()
	rep := newReporter()
	go rep.run(rctx, func(next uint64) {
		_, err := f.Leader.ReportOffset(rctx, &brokerpb.ReportOffsetRequest{FollowerId: f.ID, Topic: topic, DurableNext: next})
		if err != nil && rctx.Err() == nil {
			log.Printf("replication: report %s@%d: %v", topic, next, err)
		}
	})
	rep.set(from) // so the leader knows our position even before anything new arrives

	for {
		rec, err := stream.Recv()
		if err != nil {
			return progressed, err
		}
		// WriteAtOffset underneath refuses anything that isn't exactly the
		// next offset, so a bug here shows up as an error, not a shifted log.
		// ApplyReplicated returns once the record is as durable as this
		// follower's -sync policy makes it, only then do we report it.
		err = f.Broker.ApplyReplicated(topic, rec.GetOffset(), time.Unix(0, rec.GetTimeUnixNano()), rec.GetData())
		if err != nil {
			return progressed, err
		}
		rep.set(rec.GetOffset() + 1)
		progressed = true
	}
}

// reporter keeps the latest value and a 1-slot wakeup channel: set never
// blocks, and however many sets happen while a report is in flight, the next
// report just sends the newest one.
type reporter struct {
	mu     sync.Mutex
	latest uint64
	sent   uint64
	has    bool
	wake   chan struct{}
}

func newReporter() *reporter { return &reporter{wake: make(chan struct{}, 1)} }

func (r *reporter) set(next uint64) {
	r.mu.Lock()
	r.latest, r.has = next, true
	r.mu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default: // a wakeup is already pending, it'll pick up the latest
	}
}

func (r *reporter) run(ctx context.Context, send func(uint64)) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		}
		r.mu.Lock()
		next, has := r.latest, r.has
		r.mu.Unlock()
		if !has || (next == r.sent && r.sent != 0) {
			continue
		}
		send(next)
		r.sent = next
	}
}
