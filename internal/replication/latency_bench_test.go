package replication

import (
	"context"
	"testing"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/commitlog"
)

// acks=all: how long until a subscriber on the leader has a message, one
// publish at a time. With the watermark that's after the follower confirmed.
func BenchmarkAcksAllToSubscriber(b *testing.B) {
	tr, lb, client := leaderAcksBroker(b, true, 5*time.Second, commitlog.SyncInterval)
	_, stop := followerOf(b, client, commitlog.SyncInterval)
	defer stop()
	waitConnected(b, tr)
	sub, _ := lb.Subscribe("t")
	data := make([]byte, 256)
	// the first one creates the subject, the follower has to discover it
	for {
		if _, err := client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "t", Data: data}); err == nil {
			break
		}
	}
	<-sub.C()

	done := make(chan struct{})
	var total time.Duration
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		go func() {
			client.Publish(context.Background(), &brokerpb.PublishRequest{Topic: "t", Data: data})
			done <- struct{}{}
		}()
		<-sub.C()
		total += time.Since(start)
		<-done
	}
	b.ReportMetric(float64(total.Microseconds())/float64(b.N), "µs-to-subscriber")
}
