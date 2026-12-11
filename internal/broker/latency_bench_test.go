package broker

import (
	"testing"
	"time"

	"github.com/BilalWarraich/minibroker/internal/commitlog"
)

// how long until a live subscriber has a message, one publish at a time.
// With the high watermark that's after the fsync for sync=always.
func BenchmarkPublishToSubscriber(b *testing.B) {
	for _, sync := range []commitlog.SyncPolicy{commitlog.SyncInterval, commitlog.SyncAlways} {
		b.Run("sync="+sync.String(), func(b *testing.B) {
			br := New(Options{DataDir: b.TempDir(), Log: commitlog.Options{Sync: sync}})
			defer br.Close()
			sub, err := br.Subscribe("t")
			if err != nil {
				b.Fatal(err)
			}
			data := make([]byte, 256)
			done := make(chan struct{})
			var total time.Duration
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := time.Now()
				go func() {
					br.Publish("t", data)
					done <- struct{}{}
				}()
				<-sub.C()
				total += time.Since(start)
				<-done
			}
			b.ReportMetric(float64(total.Microseconds())/float64(b.N), "µs-to-subscriber")
		})
	}
}
