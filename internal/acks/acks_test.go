package acks

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestNoFollowersFailsFast(t *testing.T) {
	tr := New(time.Second)
	start := time.Now()
	if err := tr.WaitFor(context.Background(), "t", 0); !errors.Is(err, ErrNoFollowers) {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("should fail straight away, not wait for the timeout")
	}
}

func TestWaitsForEveryFollower(t *testing.T) {
	tr := New(5 * time.Second)
	tr.StreamOpened("f1", "t")
	tr.StreamOpened("f2", "t")

	done := make(chan error, 1)
	go func() { done <- tr.WaitFor(context.Background(), "t", 9) }()

	tr.Report("f1", "t", 10)
	select {
	case <-done:
		t.Fatal("returned with only one of two followers")
	case <-time.After(50 * time.Millisecond):
	}
	tr.Report("f2", "t", 10)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestTimeout(t *testing.T) {
	tr := New(50 * time.Millisecond)
	tr.StreamOpened("f1", "t")
	if err := tr.WaitFor(context.Background(), "t", 0); !errors.Is(err, ErrTimeout) {
		t.Fatalf("got %v", err)
	}
}

// a follower that disconnects mid-wait no longer counts
func TestDisconnectWhileWaiting(t *testing.T) {
	tr := New(5 * time.Second)
	tr.StreamOpened("fast", "t")
	tr.StreamOpened("dead", "t")
	tr.Report("fast", "t", 1)

	done := make(chan error, 1)
	go func() { done <- tr.WaitFor(context.Background(), "t", 0) }()
	time.Sleep(20 * time.Millisecond)
	tr.StreamClosed("dead", "t")
	if err := <-done; err != nil {
		t.Fatalf("should succeed with the remaining follower: %v", err)
	}

	// and when the last one goes, it's ErrNoFollowers again
	tr.StreamClosed("fast", "t")
	if err := tr.WaitFor(context.Background(), "t", 5); !errors.Is(err, ErrNoFollowers) {
		t.Fatalf("got %v", err)
	}
}

// connected, but not streaming this subject yet: waits for it
func TestWaitsForFollowerToPickUpNewTopic(t *testing.T) {
	tr := New(5 * time.Second)
	tr.StreamOpened("f1", "old")

	done := make(chan error, 1)
	go func() { done <- tr.WaitFor(context.Background(), "new", 0) }()
	time.Sleep(20 * time.Millisecond)
	tr.StreamOpened("f1", "new")
	tr.Report("f1", "new", 1)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// connected through a session but not streaming anything yet (fresh leader,
// first publish to a new subject): waits instead of failing
func TestSessionCountsAsConnected(t *testing.T) {
	tr := New(5 * time.Second)
	tr.SessionOpened("f1")

	done := make(chan error, 1)
	go func() { done <- tr.WaitFor(context.Background(), "brand.new", 0) }()
	time.Sleep(20 * time.Millisecond)
	tr.StreamOpened("f1", "brand.new")
	tr.Report("f1", "brand.new", 1)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	tr.StreamClosed("f1", "brand.new")
	tr.SessionClosed("f1")
	if tr.Connected() != 0 {
		t.Fatal("should be gone")
	}
}
