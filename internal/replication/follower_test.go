package replication

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/broker"
	"github.com/BilalWarraich/minibroker/internal/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// leader starts a persistent broker behind an in-memory grpc server
func leader(t *testing.T, opts broker.Options) (*broker.Broker, brokerpb.BrokerClient) {
	t.Helper()
	opts.DataDir = t.TempDir()
	b := broker.New(opts)
	t.Cleanup(b.Close)
	return leaderWith(t, b)
}

// leaderWith serves an existing broker over an in-memory grpc connection
func leaderWith(t *testing.T, b *broker.Broker) (*broker.Broker, brokerpb.BrokerClient) {
	t.Helper()

	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	brokerpb.RegisterBrokerServer(gs, server.New(b))
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return b, brokerpb.NewBrokerClient(conn)
}

func startFollower(t *testing.T, client brokerpb.BrokerClient, dir string, topics ...string) (*broker.Broker, func()) {
	t.Helper()
	fb := broker.New(broker.Options{DataDir: dir})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	f := &Follower{Leader: client, Broker: fb, Topics: topics, MinBackoff: 10 * time.Millisecond}
	go func() {
		f.Run(ctx)
		close(done)
	}()
	stop := func() {
		cancel()
		<-done
		fb.Close()
	}
	return fb, stop
}

func waitForOffset(t *testing.T, b *broker.Broker, topic string, want uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if n, _ := b.NextOffset(topic); n >= want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	n, _ := b.NextOffset(topic)
	t.Fatalf("follower stuck at %d, want %d", n, want)
}

// the follower's log has to be an exact copy: same offsets, same data, same times
func sameLog(t *testing.T, lb, fb *broker.Broker, topic string, n uint64) {
	t.Helper()
	for off := uint64(0); off < n; off++ {
		lm, err := lb.ReadLog(topic, off)
		if err != nil {
			t.Fatal(err)
		}
		fm, err := fb.ReadLog(topic, off)
		if err != nil {
			t.Fatalf("follower missing offset %d: %v", off, err)
		}
		if string(lm.Data) != string(fm.Data) || !lm.PublishedAt.Equal(fm.PublishedAt) {
			t.Fatalf("offset %d differs: leader %q@%v follower %q@%v", off, lm.Data, lm.PublishedAt, fm.Data, fm.PublishedAt)
		}
	}
}

func TestFollowerCopiesLog(t *testing.T) {
	lb, client := leader(t, broker.Options{})
	// some history before the follower exists, some after
	for i := 0; i < 100; i++ {
		lb.Publish("orders.created", []byte(fmt.Sprintf("order-%d", i)))
	}
	fb, stop := startFollower(t, client, t.TempDir(), "orders.created")
	defer stop()
	for i := 100; i < 200; i++ {
		lb.Publish("orders.created", []byte(fmt.Sprintf("order-%d", i)))
	}
	waitForOffset(t, fb, "orders.created", 200)
	sameLog(t, lb, fb, "orders.created", 200)
}

func TestFollowerResumesAfterRestart(t *testing.T) {
	lb, client := leader(t, broker.Options{})
	dir := t.TempDir()

	for i := 0; i < 50; i++ {
		lb.Publish("t", []byte(fmt.Sprint(i)))
	}
	fb, stop := startFollower(t, client, dir, "t")
	waitForOffset(t, fb, "t", 50)
	stop()

	// leader keeps going while the follower is down
	for i := 50; i < 120; i++ {
		lb.Publish("t", []byte(fmt.Sprint(i)))
	}

	fb, stop = startFollower(t, client, dir, "t")
	defer stop()
	waitForOffset(t, fb, "t", 120)
	if n, _ := fb.NextOffset("t"); n != 120 {
		t.Fatalf("follower has %d records, want exactly 120 (duplicates?)", n)
	}
	sameLog(t, lb, fb, "t", 120)
}

// subscribers on the follower see replicated messages, with the leader's offsets
func TestFollowerDeliversToItsSubscribers(t *testing.T) {
	lb, client := leader(t, broker.Options{})
	fb, stop := startFollower(t, client, t.TempDir(), "news")
	defer stop()

	sub, err := fb.Subscribe("news")
	if err != nil {
		t.Fatal(err)
	}
	lb.Publish("news", []byte("hello"))
	select {
	case m := <-sub.C():
		if string(m.Data) != "hello" || m.Offset != 0 {
			t.Fatalf("got %+v", m)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("follower subscriber got nothing")
	}
}

// with a tiny per-subscriber buffer the leader's live subscription drops
// messages; Replicate has to fill those from disk so the stream has no holes
func TestReplicateStreamHasNoGaps(t *testing.T) {
	lb, client := leader(t, broker.Options{BufferSize: 1, MaxDrops: 1 << 30})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := client.Replicate(ctx, &brokerpb.ReplicateRequest{Topic: "t"})
	if err != nil {
		t.Fatal(err)
	}
	// make sure the stream is live before flooding it
	lb.Publish("t", []byte("first"))
	if r, err := stream.Recv(); err != nil || r.Offset != 0 {
		t.Fatalf("first record: %v %v", r, err)
	}
	for i := 1; i < 2000; i++ {
		lb.Publish("t", nil)
	}
	for want := uint64(1); want < 2000; want++ {
		r, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if r.Offset != want {
			t.Fatalf("got offset %d, want %d", r.Offset, want)
		}
	}
	// otherwise this test isn't testing the gap filling at all
	if lb.Stats().Dropped == 0 {
		t.Fatal("expected the live subscription to drop messages")
	}
	t.Logf("live subscription dropped %d, all filled from disk", lb.Stats().Dropped)
}

// a follower that claims to be ahead of the leader has diverged
func TestReplicateRefusesFollowerAhead(t *testing.T) {
	lb, client := leader(t, broker.Options{})
	lb.Publish("t", nil)
	stream, err := client.Replicate(context.Background(), &brokerpb.ReplicateRequest{Topic: "t", FromOffset: 5})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("got %v", err)
	}
}
