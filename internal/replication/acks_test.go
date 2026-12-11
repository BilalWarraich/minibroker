package replication

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/acks"
	"github.com/BilalWarraich/minibroker/internal/broker"
	"github.com/BilalWarraich/minibroker/internal/commitlog"
	"github.com/BilalWarraich/minibroker/internal/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// leaderAcks is a leader on a real loopback port, with acks=all or not
func leaderAcks(tb testing.TB, all bool, timeout time.Duration, sync commitlog.SyncPolicy) (*acks.Tracker, brokerpb.BrokerClient) {
	tb.Helper()
	tr, _, c := leaderAcksBroker(tb, all, timeout, sync)
	return tr, c
}

// same, plus the leader's broker. Wired like main: with acks=all the
// watermark is capped at what the followers have.
func leaderAcksBroker(tb testing.TB, all bool, timeout time.Duration, sync commitlog.SyncPolicy) (*acks.Tracker, *broker.Broker, brokerpb.BrokerClient) {
	tb.Helper()
	tr := acks.New(timeout)
	opts := broker.Options{DataDir: tb.TempDir(), Log: commitlog.Options{Sync: sync}}
	if all {
		opts.CommitLimit = tr.CommittedNext
	}
	b := broker.New(opts)
	tb.Cleanup(b.Close)
	srv := server.New(b)
	srv.Acks = tr
	srv.AcksAll = all

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	gs := grpc.NewServer()
	brokerpb.RegisterBrokerServer(gs, srv)
	go gs.Serve(lis)
	tb.Cleanup(gs.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { conn.Close() })
	return tr, b, brokerpb.NewBrokerClient(conn)
}

func waitConnected(tb testing.TB, tr *acks.Tracker) {
	tb.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for tr.Connected() == 0 {
		if time.Now().After(deadline) {
			tb.Fatal("follower never connected")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func followerOf(tb testing.TB, client brokerpb.BrokerClient, sync commitlog.SyncPolicy) (*broker.Broker, func()) {
	tb.Helper()
	fb := broker.New(broker.Options{DataDir: tb.TempDir(), Log: commitlog.Options{Sync: sync}})
	f := &Follower{Leader: client, Broker: fb, PollEvery: 10 * time.Millisecond, MinBackoff: 10 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		f.Run(ctx)
		close(done)
	}()
	return fb, func() {
		cancel()
		<-done
		fb.Close()
	}
}

func TestAcksAllWaitsForFollower(t *testing.T) {
	tr, client := leaderAcks(t, true, 5*time.Second, commitlog.SyncInterval)
	fb, stop := followerOf(t, client, commitlog.SyncInterval)
	defer stop()
	waitConnected(t, tr)

	for i := 0; i < 50; i++ {
		resp, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "payments", Data: []byte(fmt.Sprint(i))})
		if err != nil {
			t.Fatal(err)
		}
		// the ack means the follower already has it, check right away
		if n, _ := fb.NextOffset("payments"); n <= resp.Offset {
			t.Fatalf("publish of offset %d returned but the follower only has %d records", resp.Offset, n)
		}
	}
}

func TestAcksAllNoFollowerFailsFast(t *testing.T) {
	_, client := leaderAcks(t, true, 5*time.Second, commitlog.SyncInterval)
	start := time.Now()
	_, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "t", Data: []byte("x")})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("should fail fast, not wait for the 5s timeout")
	}
}

func TestAcksAllFollowerGoesAway(t *testing.T) {
	tr, client := leaderAcks(t, true, 5*time.Second, commitlog.SyncInterval)
	_, stop := followerOf(t, client, commitlog.SyncInterval)
	waitConnected(t, tr)
	if _, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "t", Data: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	stop()
	waitFor(t, "a publish to be refused once the follower is gone", func() bool {
		_, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "t", Data: []byte("2")})
		return status.Code(err) == codes.Unavailable
	})
}

// a follower that's connected but never confirms: the publish times out
type noReports struct{ brokerpb.BrokerClient }

func (noReports) ReportOffset(context.Context, *brokerpb.ReportOffsetRequest, ...grpc.CallOption) (*brokerpb.ReportOffsetResponse, error) {
	return &brokerpb.ReportOffsetResponse{}, nil // pretend, never reaches the leader
}

func TestAcksAllTimesOut(t *testing.T) {
	_, client := leaderAcks(t, true, 200*time.Millisecond, commitlog.SyncInterval)
	fb := broker.New(broker.Options{DataDir: t.TempDir()})
	defer fb.Close()
	stop := runFollower(t, &Follower{Leader: noReports{client}, Broker: fb, Topics: []string{"t"}, MinBackoff: 10 * time.Millisecond})
	defer stop()
	waitFor(t, "the follower stream", func() bool {
		_, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "t", Data: []byte("x")})
		return status.Code(err) == codes.DeadlineExceeded
	})
}

// latency of one publish at a time, the case acks=all hurts most
func BenchmarkPublishAcks(b *testing.B) {
	for _, sync := range []commitlog.SyncPolicy{commitlog.SyncInterval, commitlog.SyncAlways} {
		for _, all := range []bool{false, true} {
			name := fmt.Sprintf("sync=%s/acks=leader", sync)
			if all {
				name = fmt.Sprintf("sync=%s/acks=all", sync)
			}
			b.Run(name, func(b *testing.B) {
				tr, client := leaderAcks(b, all, 5*time.Second, sync)
				_, stop := followerOf(b, client, sync)
				defer stop()
				waitConnected(b, tr)
				payload := make([]byte, 256)
				// warm up so the follower is streaming the topic
				for i := 0; i < 20; i++ {
					if _, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "bench", Data: payload}); err != nil {
						b.Fatal(err)
					}
				}
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "bench", Data: payload}); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// with acks=all a subscriber on the leader only gets a record once the
// follower has it: a leader crash right after can't take back what was read
func TestAcksAllSubscribersSeeOnlyReplicated(t *testing.T) {
	tr, lb, client := leaderAcksBroker(t, true, 5*time.Second, commitlog.SyncInterval)
	fb, stop := followerOf(t, client, commitlog.SyncInterval)
	defer stop()
	waitConnected(t, tr)
	sub, err := lb.Subscribe("payments")
	if err != nil {
		t.Fatal(err)
	}

	const n = 100
	errs := make(chan error, 1)
	go func() {
		for want := uint64(0); want < n; want++ {
			m, ok := <-sub.C()
			if !ok {
				errs <- fmt.Errorf("subscription closed at %d", want)
				return
			}
			if m.Offset != want {
				errs <- fmt.Errorf("got offset %d, want %d", m.Offset, want)
				return
			}
			if have, _ := fb.NextOffset("payments"); have <= m.Offset {
				errs <- fmt.Errorf("leader subscriber got offset %d, follower only has %d records", m.Offset, have)
				return
			}
		}
		errs <- nil
	}()
	for i := 0; i < n; i++ {
		if _, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "payments", Data: []byte(fmt.Sprint(i))}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case err := <-errs:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("subscriber stuck")
	}
}

// the follower never confirms: the publish fails and leader subscribers never
// see the record, also not after the follower leaves
func TestAcksAllUnconfirmedNeverDelivered(t *testing.T) {
	_, lb, client := leaderAcksBroker(t, true, 200*time.Millisecond, commitlog.SyncInterval)
	sub, _ := lb.Subscribe("t")
	fb := broker.New(broker.Options{DataDir: t.TempDir()})
	defer fb.Close()
	stop := runFollower(t, &Follower{Leader: noReports{client}, Broker: fb, Topics: []string{"t"}, MinBackoff: 10 * time.Millisecond})
	waitFor(t, "a publish to time out", func() bool {
		_, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "t", Data: []byte("x")})
		return status.Code(err) == codes.DeadlineExceeded
	})
	stop()
	select {
	case m := <-sub.C():
		t.Fatalf("subscriber got unconfirmed offset %d", m.Offset)
	case <-time.After(200 * time.Millisecond):
	}
	if hw, _ := lb.Watermark("t"); hw != 0 {
		t.Fatalf("watermark %d", hw)
	}
}
