// Package e2e runs the real minibroker binary and kills it.
package e2e

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var binary string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "minibroker-e2e")
	if err != nil {
		panic(err)
	}
	binary = filepath.Join(dir, "minibroker")
	build := exec.Command("go", "build", "-o", binary, "../cmd/minibroker")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		panic(err)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func freePort(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func startBroker(t *testing.T, addr, dataDir string, extra ...string) *exec.Cmd {
	t.Helper()
	args := append([]string{"-addr", addr, "-metrics-addr=", "-data-dir", dataDir, "-sync", "always"}, extra...)
	cmd := exec.Command(binary, args...)
	// keep its log around for when a test fails
	logf, err := os.Create(filepath.Join(t.TempDir(), "broker.log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = logf
	t.Cleanup(func() {
		logf.Close()
		if t.Failed() {
			b, _ := os.ReadFile(logf.Name())
			t.Logf("log of broker %s %v:\n%s", addr, extra, b)
		}
	})
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// wait until it accepts connections
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.Dial("tcp", addr); err == nil {
			c.Close()
			return cmd
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("broker didn't start")
	return nil
}

func client(t *testing.T, addr string) brokerpb.BrokerClient {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return brokerpb.NewBrokerClient(conn)
}

// with -sync always, a publish the broker acknowledged must survive kill -9
func TestKill9KeepsAckedMessages(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real processes")
	}
	addr, dataDir := freePort(t), t.TempDir()
	broker := startBroker(t, addr, dataDir)
	c := client(t, addr)

	// publish from a few goroutines (so group commit kicks in) until we've
	// got enough acks, then pull the plug
	acked := make(chan uint64, 10000)
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		go func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				resp, err := c.Publish(context.Background(), &brokerpb.PublishRequest{
					Topic: "payments.captured", Data: []byte(fmt.Sprintf("payment-%d", i)),
				})
				if err != nil {
					return // broker is gone
				}
				acked <- resp.Offset
			}
		}()
	}
	var ackedOffsets []uint64
	for len(ackedOffsets) < 300 {
		ackedOffsets = append(ackedOffsets, <-acked)
	}
	broker.Process.Signal(syscall.SIGKILL)
	broker.Wait()
	close(stop)
	for len(acked) > 0 {
		ackedOffsets = append(ackedOffsets, <-acked)
	}
	var maxAcked uint64
	for _, o := range ackedOffsets {
		maxAcked = max(maxAcked, o)
	}

	// restart on the same data and read everything back
	broker = startBroker(t, addr, dataDir)
	defer func() { broker.Process.Kill(); broker.Wait() }()
	// new variable, the old publisher goroutines may still be holding c
	c2 := client(t, addr)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	from := uint64(0)
	stream, err := c2.Subscribe(ctx, &brokerpb.SubscribeRequest{Topic: "payments.captured", FromOffset: &from})
	if err != nil {
		t.Fatal(err)
	}
	have := map[uint64]bool{}
	for next := uint64(0); next <= maxAcked; next++ {
		m, err := stream.Recv()
		if err != nil {
			t.Fatalf("reading back offset %d: %v", next, err)
		}
		if m.Offset != next {
			t.Fatalf("expected offset %d, got %d", next, m.Offset)
		}
		have[m.Offset] = true
	}
	for _, o := range ackedOffsets {
		if !have[o] {
			t.Fatalf("acked offset %d lost after kill -9", o)
		}
	}
	t.Logf("killed after %d acked publishes (max offset %d), all of them came back", len(ackedOffsets), maxAcked)
}
