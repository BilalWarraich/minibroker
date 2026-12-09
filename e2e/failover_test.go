package e2e

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func stopBroker(cmd *exec.Cmd, sig syscall.Signal) {
	cmd.Process.Signal(sig)
	cmd.Wait()
}

func nextOffset(t *testing.T, c brokerpb.BrokerClient, topic string) uint64 {
	t.Helper()
	resp, err := c.ListLogs(context.Background(), &brokerpb.ListLogsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range resp.GetLogs() {
		if l.GetTopic() == topic {
			return l.GetNextOffset()
		}
	}
	return 0
}

func epochFile(t *testing.T, dir string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "epoch"))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

// The whole failover story with real processes:
//  1. leader (-acks all, -sync always) + follower, 4 clients publishing
//  2. kill -9 the leader: every publish it acknowledged must be on the follower
//  3. promote the follower, it carries on at the right offset
//  4. the old leader's data dir refuses to become a follower (it'd fork the log)
//  5. the old leader started again as a leader is fenced: a follower that has
//     seen the new epoch won't follow it, so it can't ack anything
func TestFailover(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real processes")
	}
	const topic = "payments.captured"
	leaderAddr, leaderDir := freePort(t), t.TempDir()
	followerAddr, followerDir := freePort(t), t.TempDir()

	leader := startBroker(t, leaderAddr, leaderDir, "-acks", "all", "-acks-timeout", "2s")
	follower := startBroker(t, followerAddr, followerDir, "-follow", leaderAddr, "-follower-id", "replica-1")
	// a closure, follower gets replaced by the promoted process further down
	defer func() { stopBroker(follower, syscall.SIGKILL) }()
	lc := client(t, leaderAddr)

	// --- 1+2: publish, kill -9 the leader ---
	type ack struct {
		off  uint64
		data string
	}
	var (
		mu    sync.Mutex
		acked []ack
		wg    sync.WaitGroup
	)
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				data := fmt.Sprintf("w%d-%d", w, i)
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				resp, err := lc.Publish(ctx, &brokerpb.PublishRequest{Topic: topic, Data: []byte(data)})
				cancel()
				if err != nil {
					// UNAVAILABLE until the follower has connected, and after
					// the kill. Either way not acked, so not our problem.
					time.Sleep(10 * time.Millisecond)
					continue
				}
				mu.Lock()
				acked = append(acked, ack{resp.Offset, data})
				mu.Unlock()
			}
		}()
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		mu.Lock()
		n := len(acked)
		mu.Unlock()
		if n >= 300 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d publishes acked in 20s", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	stopBroker(leader, syscall.SIGKILL)
	close(stop)
	wg.Wait()

	var maxAcked uint64
	want := map[uint64]string{}
	for _, a := range acked {
		want[a.off] = a.data
		maxAcked = max(maxAcked, a.off)
	}

	fc := client(t, followerAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	from := uint64(0)
	stream, err := fc.Subscribe(ctx, &brokerpb.SubscribeRequest{Topic: topic, FromOffset: &from})
	if err != nil {
		t.Fatal(err)
	}
	for next := uint64(0); next <= maxAcked; next++ {
		m, err := stream.Recv()
		if err != nil {
			t.Fatalf("follower: reading offset %d: %v (max acked %d)", next, err, maxAcked)
		}
		if m.Offset != next {
			t.Fatalf("follower: expected offset %d, got %d", next, m.Offset)
		}
		if d, ok := want[next]; ok && string(m.Data) != d {
			t.Fatalf("follower: offset %d is %q, the leader acked %q", next, m.Data, d)
		}
	}
	cancel()
	t.Logf("leader killed after %d acks (max offset %d), all on the follower", len(acked), maxAcked)

	// --- 3: promote the follower ---
	end := nextOffset(t, fc, topic) // may be past maxAcked: written, never acked
	stopBroker(follower, syscall.SIGTERM)
	follower = startBroker(t, followerAddr, followerDir, "-promote", "-acks", "leader")
	if got := epochFile(t, followerDir); got != "2 leader" {
		t.Fatalf("promoted epoch file: %q", got)
	}
	nc := client(t, followerAddr)
	resp, err := nc.Publish(context.Background(), &brokerpb.PublishRequest{Topic: topic, Data: []byte("after failover")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Offset != end {
		t.Fatalf("new leader wrote at offset %d, its log ended at %d", resp.Offset, end)
	}

	// --- 4: the old leader's data can't just follow the new leader ---
	cmd := exec.Command(binary, "-addr", freePort(t), "-metrics-addr=", "-data-dir", leaderDir, "-follow", followerAddr)
	var out bytes.Buffer
	cmd.Stderr = &out
	done := make(chan error, 1)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(out.String(), "was a leader's data dir") {
			t.Fatalf("old leader as follower: err=%v, log:\n%s", err, out.String())
		}
	case <-time.After(10 * time.Second):
		cmd.Process.Kill()
		t.Fatal("old leader's data dir started following the new leader")
	}

	// --- 5: old leader comes back as a leader (say a supervisor restarted it) ---
	stale := startBroker(t, leaderAddr, leaderDir, "-acks", "all", "-acks-timeout", "1s")
	defer stopBroker(stale, syscall.SIGKILL)
	if got := epochFile(t, leaderDir); got != "1 leader" {
		t.Fatalf("old leader epoch file: %q", got)
	}
	// a follower that has met the new leader (epoch 2)...
	f2Addr, f2Dir := freePort(t), t.TempDir()
	f2 := startBroker(t, f2Addr, f2Dir, "-follow", followerAddr)
	waitUntil(t, "follower to adopt epoch 2", func() bool {
		b, _ := os.ReadFile(filepath.Join(f2Dir, "epoch"))
		return strings.TrimSpace(string(b)) == "2 follower"
	})
	stopBroker(f2, syscall.SIGTERM)
	// ...gets pointed at the old leader by mistake
	f2 = startBroker(t, f2Addr, f2Dir, "-follow", leaderAddr)
	defer stopBroker(f2, syscall.SIGKILL)

	sc := client(t, leaderAddr)
	time.Sleep(500 * time.Millisecond) // a few chances to (wrongly) connect
	_, err = sc.Publish(context.Background(), &brokerpb.PublishRequest{Topic: topic, Data: []byte("fork")})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("stale leader acked a publish: %v", err)
	}
	t.Logf("stale leader refused: %v", status.Convert(err).Message())
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
