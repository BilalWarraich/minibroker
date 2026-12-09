package replication

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/acks"
	"github.com/BilalWarraich/minibroker/internal/broker"
	"github.com/BilalWarraich/minibroker/internal/commitlog"
	"github.com/BilalWarraich/minibroker/internal/epoch"
	"github.com/BilalWarraich/minibroker/internal/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// leaderAtEpoch: acks=all leader on loopback serving the given epoch
func leaderAtEpoch(t *testing.T, e uint64) (*acks.Tracker, brokerpb.BrokerClient) {
	t.Helper()
	b := broker.New(broker.Options{DataDir: t.TempDir(), Log: commitlog.Options{Sync: commitlog.SyncInterval}})
	t.Cleanup(b.Close)
	srv := server.New(b)
	srv.Acks = acks.New(time.Second)
	srv.AcksAll = true
	srv.Epoch = e

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	brokerpb.RegisterBrokerServer(gs, srv)
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return srv.Acks, brokerpb.NewBrokerClient(conn)
}

func followerAtEpoch(t *testing.T, client brokerpb.BrokerClient, e uint64) (*Follower, *broker.Broker, *epoch.Store) {
	t.Helper()
	dir := t.TempDir()
	ep, err := epoch.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := ep.Set(epoch.State{Epoch: e, Role: epoch.Follower}); err != nil {
		t.Fatal(err)
	}
	fb := broker.New(broker.Options{DataDir: dir})
	t.Cleanup(fb.Close)
	f := &Follower{Leader: client, Broker: fb, Epoch: ep, PollEvery: 10 * time.Millisecond, MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond}
	stop := runFollower(t, f)
	t.Cleanup(stop)
	return f, fb, ep
}

// after a failover the follower meets a newer leader and remembers its epoch
func TestFollowerAdoptsLeaderEpoch(t *testing.T) {
	tr, client := leaderAtEpoch(t, 3)
	_, _, ep := followerAtEpoch(t, client, 1)
	waitConnected(t, tr)
	waitFor(t, "epoch 3", func() bool { return ep.Get().Epoch == 3 })
	if ep.Get().Role != epoch.Follower {
		t.Fatalf("role changed: %v", ep.Get())
	}
}

// the old leader comes back after someone else got promoted: a follower that
// has seen the newer epoch won't follow it, so with acks=all it can't ack
// anything and clients can't fork the log through it
func TestStaleLeaderIsFenced(t *testing.T) {
	tr, client := leaderAtEpoch(t, 1)
	f, fb, ep := followerAtEpoch(t, client, 2)

	waitFor(t, "follower to notice the stale leader", func() bool { return f.Stats().StaleLeader })
	if n := tr.Connected(); n != 0 {
		t.Fatalf("stale leader counts %d followers", n)
	}
	_, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "orders", Data: []byte("forked?")})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("publish on a fenced leader: %v, want UNAVAILABLE", err)
	}

	// give discovery a few polls, nothing may get copied
	time.Sleep(100 * time.Millisecond)
	if logs, _ := fb.Logs(); len(logs) != 0 {
		t.Fatalf("follower copied from a stale leader: %v", logs)
	}
	if ep.Get().Epoch != 2 {
		t.Fatalf("epoch went backwards: %v", ep.Get())
	}

	// and the leader says why
	_, err = client.ListLogs(context.Background(), &brokerpb.ListLogsRequest{Epoch: 2})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ListLogs from a newer follower: %v", err)
	}
}
