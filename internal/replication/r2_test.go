package replication

import (
	"context"
	"errors"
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
)

func runFollower(t *testing.T, f *Follower) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		f.Run(ctx)
		close(done)
	}()
	return func() {
		cancel()
		<-done
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestFollowerDiscoversNewSubjects(t *testing.T) {
	lb, client := leader(t, broker.Options{})
	lb.Publish("orders.created", []byte("before the follower existed"))

	fb := broker.New(broker.Options{DataDir: t.TempDir()})
	defer fb.Close()
	f := &Follower{Leader: client, Broker: fb, PollEvery: 20 * time.Millisecond, MinBackoff: 10 * time.Millisecond}
	stop := runFollower(t, f)
	defer stop()

	// a subject that only shows up after the follower started
	lb.Publish("payments.captured", []byte("new subject"))
	lb.Publish("payments.captured", []byte("another"))

	waitFor(t, "both subjects on the follower", func() bool {
		a, _ := fb.NextOffset("orders.created")
		b, _ := fb.NextOffset("payments.captured")
		return a == 1 && b == 2
	})
	sameLog(t, lb, fb, "payments.captured", 2)
}

// leader on a real port so it can go away and come back on the same address
type tcpLeader struct {
	addr, dir string
	b         *broker.Broker
	gs        *grpc.Server
}

func (l *tcpLeader) start(t *testing.T) {
	t.Helper()
	l.b = broker.New(broker.Options{DataDir: l.dir})
	lis, err := net.Listen("tcp", l.addr)
	if err != nil {
		t.Fatal(err)
	}
	l.addr = lis.Addr().String()
	l.gs = grpc.NewServer()
	brokerpb.RegisterBrokerServer(l.gs, server.New(l.b))
	go l.gs.Serve(lis)
}

func (l *tcpLeader) stop() {
	l.gs.Stop() // cuts the follower's streams like a crash would
	l.b.Close()
}

func TestFollowerSurvivesLeaderRestart(t *testing.T) {
	ld := &tcpLeader{addr: "127.0.0.1:0", dir: t.TempDir()}
	ld.start(t)

	conn, err := grpc.NewClient(ld.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	fb := broker.New(broker.Options{DataDir: t.TempDir()})
	defer fb.Close()
	f := &Follower{Leader: brokerpb.NewBrokerClient(conn), Broker: fb, Topics: []string{"t"},
		PollEvery: 20 * time.Millisecond, MinBackoff: 10 * time.Millisecond, MaxBackoff: 100 * time.Millisecond}
	stop := runFollower(t, f)
	defer stop()

	for i := 0; i < 100; i++ {
		ld.b.Publish("t", []byte(fmt.Sprint(i)))
	}
	waitFor(t, "first 100", func() bool { n, _ := fb.NextOffset("t"); return n == 100 })

	ld.stop()
	time.Sleep(50 * time.Millisecond) // follower is now retrying against nothing
	ld.start(t)                       // same data, same address
	defer ld.stop()
	for i := 100; i < 250; i++ {
		ld.b.Publish("t", []byte(fmt.Sprint(i)))
	}

	waitFor(t, "all 250 after the restart", func() bool { n, _ := fb.NextOffset("t"); return n == 250 })
	sameLog(t, ld.b, fb, "t", 250)
}

func TestFollowerIsReadOnly(t *testing.T) {
	fb := broker.New(broker.Options{DataDir: t.TempDir(), ReadOnlyFollowerOf: "leader:50051"})
	defer fb.Close()
	if _, _, _, err := fb.Publish("t", []byte("x")); !errors.Is(err, broker.ErrReadOnly) {
		t.Fatalf("got %v", err)
	}

	// and over grpc it's a FailedPrecondition that says where to publish
	_, client := leaderWith(t, fb)
	_, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "t", Data: []byte("x")})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("got %v", err)
	}
	// reads still work
	if _, err := fb.NextOffset("t"); err != nil {
		t.Fatal(err)
	}
}

// a leader client whose Replicate always fails, so the follower can see the
// leader's offsets but never catch up
type noReplicate struct{ brokerpb.BrokerClient }

func (noReplicate) Replicate(context.Context, *brokerpb.ReplicateRequest, ...grpc.CallOption) (brokerpb.Broker_ReplicateClient, error) {
	return nil, status.Error(codes.Unavailable, "nope")
}

func TestLagStats(t *testing.T) {
	lb, client := leader(t, broker.Options{})
	for i := 0; i < 30; i++ {
		lb.Publish("a", nil)
	}
	for i := 0; i < 20; i++ {
		lb.Publish("b", nil)
	}

	// stuck follower: lag is everything
	stuck := broker.New(broker.Options{DataDir: t.TempDir()})
	defer stuck.Close()
	fs := &Follower{Leader: noReplicate{client}, Broker: stuck, PollEvery: 20 * time.Millisecond, MinBackoff: 10 * time.Millisecond}
	stop := runFollower(t, fs)
	waitFor(t, "lag of a stuck follower", func() bool {
		st := fs.Stats()
		return st.LagRecords == 50 && st.SubjectsBehind == 2 && st.Subjects == 2 && st.LeaderReachable
	})
	stop()

	// healthy follower: catches up to zero
	fb := broker.New(broker.Options{DataDir: t.TempDir()})
	defer fb.Close()
	fh := &Follower{Leader: client, Broker: fb, PollEvery: 20 * time.Millisecond, MinBackoff: 10 * time.Millisecond}
	stop = runFollower(t, fh)
	defer stop()
	waitFor(t, "a healthy follower to reach zero lag", func() bool {
		st := fh.Stats()
		return st.LagRecords == 0 && st.SubjectsBehind == 0 && st.Subjects == 2 && st.LeaderReachable
	})
}
