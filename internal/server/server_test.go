package server

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/broker"
	"github.com/BilalWarraich/minibroker/internal/offsets"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func startServer(t *testing.T, b *broker.Broker, token string) brokerpb.BrokerClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)

	auth := Auth{Token: token}
	gs := grpc.NewServer(
		grpc.ChainUnaryInterceptor(auth.Unary),
		grpc.ChainStreamInterceptor(auth.Stream),
	)
	brokerpb.RegisterBrokerServer(gs, New(b))
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return brokerpb.NewBrokerClient(conn)
}

// waitForSubs polls until the topic has n subscribers, since Subscribe returning
// on the client doesn't mean the server has registered it yet
func waitForSubs(t *testing.T, c brokerpb.BrokerClient, topic string, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := c.ListTopics(context.Background(), &brokerpb.ListTopicsRequest{})
		if err == nil {
			for _, tp := range resp.Topics {
				if tp.Name == topic && int(tp.Subscribers) == n {
					return
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("topic %s never got %d subscribers", topic, n)
}

func TestPublishSubscribe(t *testing.T) {
	c := startServer(t, broker.New(broker.Options{}), "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := c.Subscribe(ctx, &brokerpb.SubscribeRequest{Topic: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	waitForSubs(t, c, "orders", 1)

	resp, err := c.Publish(ctx, &brokerpb.PublishRequest{Topic: "orders", Data: []byte("order #1")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Delivered != 1 {
		t.Fatalf("delivered = %d", resp.Delivered)
	}

	msg, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if string(msg.Data) != "order #1" || msg.Id != resp.Id {
		t.Fatalf("got %+v", msg)
	}
}

func TestValidation(t *testing.T) {
	c := startServer(t, broker.New(broker.Options{}), "")
	_, err := c.Publish(context.Background(), &brokerpb.PublishRequest{Topic: ""})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got %v", err)
	}
}

func TestAuth(t *testing.T) {
	c := startServer(t, broker.New(broker.Options{}), "s3cret")

	_, err := c.ListTopics(context.Background(), &brokerpb.ListTopicsRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}

	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer s3cret")
	if _, err := c.ListTopics(ctx, &brokerpb.ListTopicsRequest{}); err != nil {
		t.Fatal(err)
	}
}

func TestSubscriberDisconnectCleansUp(t *testing.T) {
	c := startServer(t, broker.New(broker.Options{}), "")

	ctx, cancel := context.WithCancel(context.Background())
	_, err := c.Subscribe(ctx, &brokerpb.SubscribeRequest{Topic: "tmp"})
	if err != nil {
		t.Fatal(err)
	}
	waitForSubs(t, c, "tmp", 1)
	cancel()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		resp, _ := c.ListTopics(context.Background(), &brokerpb.ListTopicsRequest{})
		if len(resp.GetTopics()) == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("subscription was not cleaned up after client cancelled")
}

func TestSubscribeReplay(t *testing.T) {
	c := startServer(t, broker.New(broker.Options{ReplaySize: 5}), "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for _, d := range []string{"one", "two"} {
		if _, err := c.Publish(ctx, &brokerpb.PublishRequest{Topic: "news", Data: []byte(d)}); err != nil {
			t.Fatal(err)
		}
	}

	stream, err := c.Subscribe(ctx, &brokerpb.SubscribeRequest{Topic: "news", ReplayLast: 5})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"one", "two"} {
		m, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if string(m.Data) != want || !m.Replayed {
			t.Fatalf("got %q replayed=%v", m.Data, m.Replayed)
		}
	}
}

func TestSubscribeFromOffset(t *testing.T) {
	b := broker.New(broker.Options{DataDir: t.TempDir()})
	t.Cleanup(b.Close)
	c := startServer(t, b, "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for _, d := range []string{"a", "b", "c"} {
		resp, err := c.Publish(ctx, &brokerpb.PublishRequest{Topic: "events", Data: []byte(d)})
		if err != nil {
			t.Fatal(err)
		}
		if !resp.Persisted {
			t.Fatal("expected a persisted publish")
		}
	}

	from := uint64(1)
	stream, err := c.Subscribe(ctx, &brokerpb.SubscribeRequest{Topic: "events", FromOffset: &from})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"b", "c"} {
		m, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if string(m.Data) != want || m.Offset != uint64(i+1) || !m.Replayed {
			t.Fatalf("got %q offset=%d replayed=%v", m.Data, m.Offset, m.Replayed)
		}
	}

	// then live
	waitForSubs(t, c, "events", 1)
	c.Publish(ctx, &brokerpb.PublishRequest{Topic: "events", Data: []byte("d")})
	m, err := stream.Recv()
	if err != nil || string(m.Data) != "d" || m.Offset != 3 || m.Replayed {
		t.Fatalf("live: %+v %v", m, err)
	}
}

func TestSubscribeFromErrors(t *testing.T) {
	c := startServer(t, broker.New(broker.Options{}), "") // no data dir
	from := uint64(0)
	stream, _ := c.Subscribe(context.Background(), &brokerpb.SubscribeRequest{Topic: "x", FromOffset: &from})
	if _, err := stream.Recv(); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("no data dir: got %v", err)
	}

	_, err := c.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "../etc", Data: []byte("x")})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad subject: got %v", err)
	}
}

// at-least-once: whatever a group received but didn't ack comes back on reconnect
func TestConsumerGroupResumesAfterLastAck(t *testing.T) {
	dir := t.TempDir()
	b := broker.New(broker.Options{DataDir: dir})
	t.Cleanup(b.Close)
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	srv := New(b)
	store, err := offsets.Open(filepath.Join(dir, "consumers"), broker.ValidSubject)
	if err != nil {
		t.Fatal(err)
	}
	srv.Offsets = store
	brokerpb.RegisterBrokerServer(gs, srv)
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)
	conn, _ := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	t.Cleanup(func() { conn.Close() })
	c := brokerpb.NewBrokerClient(conn)

	for i := 0; i < 5; i++ {
		c.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "jobs", Data: []byte{byte('0' + i)}})
	}

	consume := func(n int, ackUpTo int64) []uint64 {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel() // the "crash": stream just goes away
		stream, err := c.Subscribe(ctx, &brokerpb.SubscribeRequest{Topic: "jobs", Group: "workers"})
		if err != nil {
			t.Fatal(err)
		}
		var got []uint64
		for len(got) < n {
			m, err := stream.Recv()
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, m.Offset)
			if int64(m.Offset) <= ackUpTo {
				if _, err := c.Ack(context.Background(), &brokerpb.AckRequest{Group: "workers", Topic: "jobs", Offset: m.Offset}); err != nil {
					t.Fatal(err)
				}
			}
		}
		return got
	}

	first := consume(5, 2) // gets 0..4, only acks 0..2
	if fmt.Sprint(first) != "[0 1 2 3 4]" {
		t.Fatalf("first run got %v", first)
	}
	second := consume(2, 4) // reconnect: 3 and 4 again
	if fmt.Sprint(second) != "[3 4]" {
		t.Fatalf("after reconnect got %v, want [3 4]", second)
	}
}

func TestAckNeedsDataDir(t *testing.T) {
	c := startServer(t, broker.New(broker.Options{}), "")
	_, err := c.Ack(context.Background(), &brokerpb.AckRequest{Group: "g", Topic: "t", Offset: 1})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("got %v", err)
	}
}
