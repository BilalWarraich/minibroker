// Package acks is the leader's side of acks=all: it knows which followers are
// connected, which subjects each one is streaming, and how far each one has
// durably written, and lets a publish wait until every follower has its record.
package acks

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	// ErrNoFollowers: acks=all was asked for but no follower is connected at
	// all. We fail straight away rather than quietly acking with only the
	// leader's copy (durability over availability, like Kafka's
	// NotEnoughReplicas with min.insync.replicas).
	ErrNoFollowers = errors.New("acks=all: no follower connected")
	// ErrTimeout: followers are connected but didn't confirm in time. The
	// record IS on the leader, it just isn't known to be on the followers.
	ErrTimeout = errors.New("acks=all: followers didn't confirm in time")
)

type Tracker struct {
	Timeout time.Duration // how long a publish waits for followers, default 5s

	mu   sync.Mutex
	cond *sync.Cond
	// follower id -> open FollowerSession streams. A follower counts as
	// connected while it has one, whether or not it streams any subject yet.
	sessions map[string]int
	// follower id -> topic -> number of open Replicate streams for it
	streams map[string]map[string]int
	// follower id -> topic -> next offset it has durably written
	durable map[string]map[string]uint64
}

func New(timeout time.Duration) *Tracker {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	t := &Tracker{
		Timeout:  timeout,
		sessions: make(map[string]int),
		streams:  make(map[string]map[string]int),
		durable:  make(map[string]map[string]uint64),
	}
	t.cond = sync.NewCond(&t.mu)
	return t
}

// SessionOpened / SessionClosed are called by the leader's FollowerSession
// handler: that's what "connected" means.
func (t *Tracker) SessionOpened(follower string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sessions[follower]++
	t.cond.Broadcast()
}

func (t *Tracker) SessionClosed(follower string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sessions[follower]--
	if t.sessions[follower] <= 0 {
		delete(t.sessions, follower)
	}
	t.forgetIfGoneLocked(follower)
	t.cond.Broadcast()
}

// StreamOpened / StreamClosed are called by the leader's Replicate handler.
func (t *Tracker) StreamOpened(follower, topic string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.streams[follower] == nil {
		t.streams[follower] = make(map[string]int)
	}
	t.streams[follower][topic]++
	t.cond.Broadcast()
}

func (t *Tracker) StreamClosed(follower, topic string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.streams[follower] == nil {
		return
	}
	t.streams[follower][topic]--
	if t.streams[follower][topic] <= 0 {
		delete(t.streams[follower], topic)
	}
	if len(t.streams[follower]) == 0 {
		delete(t.streams, follower)
	}
	t.forgetIfGoneLocked(follower)
	// someone may be waiting on just this follower, re-check without it
	t.cond.Broadcast()
}

func (t *Tracker) forgetIfGoneLocked(follower string) {
	if t.sessions[follower] == 0 && len(t.streams[follower]) == 0 {
		delete(t.durable, follower) // a reconnect reports its position again
	}
}

// connectedLocked is everyone with a session or a stream open.
func (t *Tracker) connectedLocked() map[string]bool {
	out := make(map[string]bool, len(t.sessions)+len(t.streams))
	for f := range t.sessions {
		out[f] = true
	}
	for f := range t.streams {
		out[f] = true
	}
	return out
}

// Report records that follower has durably written everything below next.
func (t *Tracker) Report(follower, topic string, next uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.durable[follower] == nil {
		t.durable[follower] = make(map[string]uint64)
	}
	if next > t.durable[follower][topic] {
		t.durable[follower][topic] = next
		t.cond.Broadcast()
	}
}

// Connected is how many followers are connected.
func (t *Tracker) Connected() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.connectedLocked())
}

// WaitFor blocks until every connected follower has durably written topic@off.
// A follower that's connected but not streaming this topic yet (a brand new
// subject, found by its next discovery poll) is waited for too, up to Timeout.
func (t *Tracker) WaitFor(ctx context.Context, topic string, off uint64) error {
	ctx, cancel := context.WithTimeout(ctx, t.Timeout)
	defer cancel()
	// sync.Cond has no timeout, so wake the waiters when ctx ends
	stop := context.AfterFunc(ctx, func() {
		t.mu.Lock()
		t.cond.Broadcast()
		t.mu.Unlock()
	})
	defer stop()

	t.mu.Lock()
	defer t.mu.Unlock()
	for {
		if len(t.connectedLocked()) == 0 {
			return ErrNoFollowers
		}
		if t.allHaveLocked(topic, off) {
			return nil
		}
		if ctx.Err() != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return ErrTimeout
			}
			return ctx.Err()
		}
		t.cond.Wait()
	}
}

func (t *Tracker) allHaveLocked(topic string, off uint64) bool {
	for f := range t.connectedLocked() {
		if t.durable[f][topic] <= off {
			return false
		}
	}
	return true
}

// CommittedNext is the watermark limit for acks=all: every connected
// follower has durably written everything below it. With nobody connected
// it's 0, nothing new is committed: a record that exists on one machine only
// isn't handed to subscribers (the same call WaitFor makes for publishers).
func (t *Tracker) CommittedNext(topic string) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	conn := t.connectedLocked()
	if len(conn) == 0 {
		return 0
	}
	first := true
	var lowest uint64
	for f := range conn {
		d := t.durable[f][topic]
		if first || d < lowest {
			lowest, first = d, false
		}
	}
	return lowest
}
