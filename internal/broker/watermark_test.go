package broker

import (
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/BilalWarraich/minibroker/internal/commitlog"
)

// gatedDisk is an fsync that can be held up (or made to fail) from a test
type gatedDisk struct {
	hold atomic.Bool
	gate chan struct{}
	fail atomic.Bool
}

func newGatedDisk() *gatedDisk { return &gatedDisk{gate: make(chan struct{})} }

func (g *gatedDisk) sync(f *os.File) error {
	if g.hold.Load() {
		<-g.gate
	}
	if g.fail.Load() {
		return syscall.EIO
	}
	return f.Sync()
}

func gotNothing(t *testing.T, ch <-chan Message, what string) {
	t.Helper()
	select {
	case m := <-ch:
		t.Fatalf("%s got offset %d before it was durable", what, m.Offset)
	case <-time.After(100 * time.Millisecond):
	}
}

// the fsync is stuck: the record is written but nobody gets it, not live
// subscribers, not ones catching up from the log. Once the fsync finishes
// both get it.
func TestNothingDeliveredBeforeFsync(t *testing.T) {
	disk := newGatedDisk()
	b := New(Options{DataDir: t.TempDir(), Log: commitlog.Options{Sync: commitlog.SyncAlways, SyncFunc: disk.sync}})
	defer b.Close()
	live, err := b.Subscribe("orders")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Watermark("orders"); err != nil { // opens the log while the disk is still fast
		t.Fatal(err)
	}
	disk.hold.Store(true)

	type result struct {
		delivered int
		err       error
	}
	done := make(chan result)
	go func() {
		_, d, _, err := b.Publish("orders", []byte("o1"))
		done <- result{d, err}
	}()

	gotNothing(t, live.C(), "live subscriber")
	if hw, _ := b.Watermark("orders"); hw != 0 {
		t.Fatalf("watermark %d before the fsync", hw)
	}
	var caughtUp []uint64
	from, err := b.SubscribeFrom("orders", 0, func(m Message) error {
		caughtUp = append(caughtUp, m.Offset)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(caughtUp) != 0 {
		t.Fatalf("catch-up read an unsynced record: %v", caughtUp)
	}
	gotNothing(t, from.C(), "subscriber from offset 0")

	close(disk.gate) // fsync finishes
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	for _, ch := range []<-chan Message{live.C(), from.C()} {
		select {
		case m := <-ch:
			if m.Offset != 0 || string(m.Data) != "o1" {
				t.Fatalf("got %+v", m)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("not delivered after the fsync")
		}
	}
	if r.delivered != 2 {
		t.Fatalf("publish says delivered to %d, want 2", r.delivered)
	}
}

// a failed fsync means the record may not be on disk: nobody ever gets it
func TestFailedFsyncNeverDelivered(t *testing.T) {
	disk := newGatedDisk()
	b := New(Options{DataDir: t.TempDir(), Log: commitlog.Options{Sync: commitlog.SyncAlways, SyncFunc: disk.sync}})
	defer b.Close()
	sub, _ := b.Subscribe("orders")
	b.Watermark("orders")
	disk.fail.Store(true)

	if _, _, _, err := b.Publish("orders", []byte("lost?")); err == nil {
		t.Fatal("publish succeeded with a failing fsync")
	}
	gotNothing(t, sub.C(), "subscriber")
	if hw, _ := b.Watermark("orders"); hw != 0 {
		t.Fatalf("watermark moved past a failed fsync: %d", hw)
	}
}

// lots of publishers and a disk with random fsync times: subscribers get every
// offset once, in order, and never one that isn't durable yet. Also a
// subscriber joining from offset 0 halfway through.
func TestWatermarkUnderLoad(t *testing.T) {
	b := New(Options{
		DataDir: t.TempDir(), BufferSize: 5000,
		Log: commitlog.Options{Sync: commitlog.SyncAlways, SyncFunc: func(f *os.File) error {
			time.Sleep(time.Duration(rand.IntN(500)) * time.Microsecond)
			return f.Sync()
		}},
	})
	defer b.Close()
	sl, err := b.subjectLog("orders")
	if err != nil {
		t.Fatal(err)
	}

	const publishers, each = 8, 150
	const total = publishers * each

	// checks one subscriber: in order, no gaps, never above what's durable
	check := func(name string, ch <-chan Message, start uint64, errs chan<- error) {
		next := start
		for next < total {
			m, ok := <-ch
			if !ok {
				errs <- fmt.Errorf("%s: channel closed at %d", name, next)
				return
			}
			if durable := sl.log.DurableNext(); m.Offset >= durable {
				errs <- fmt.Errorf("%s: got offset %d, durable only below %d", name, m.Offset, durable)
				return
			}
			if m.Offset != next {
				errs <- fmt.Errorf("%s: got offset %d, want %d", name, m.Offset, next)
				return
			}
			next++
		}
		errs <- nil
	}

	live, _ := b.Subscribe("orders")
	pat, _ := b.Subscribe("orders.>")
	_ = pat // different subject tree, just has to not break anything
	errs := make(chan error, 3)
	go check("live", live.C(), 0, errs)

	var wg sync.WaitGroup
	var published atomic.Int64
	for p := 0; p < publishers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, _, _, err := b.Publish("orders", []byte("x")); err != nil {
					t.Error(err)
					return
				}
				published.Add(1)
			}
		}()
	}

	// join from offset 0 once things are going
	for published.Load() < total/3 {
		time.Sleep(time.Millisecond)
	}
	var mu sync.Mutex
	var caught []uint64
	late, err := b.SubscribeFrom("orders", 0, func(m Message) error {
		if durable := sl.log.DurableNext(); m.Offset >= durable {
			t.Errorf("catch-up got %d, durable only below %d", m.Offset, durable)
		}
		mu.Lock()
		caught = append(caught, m.Offset)
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	for i, o := range caught {
		if o != uint64(i) {
			t.Fatalf("catch-up: position %d has offset %d", i, o)
		}
	}
	start := uint64(len(caught))
	mu.Unlock()
	go check("late", late.C(), start, errs)

	wg.Wait()
	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("subscriber stuck")
		}
	}
	if hw, _ := b.Watermark("orders"); hw != total {
		t.Fatalf("watermark %d, want %d", hw, total)
	}
}

// CommitLimit (what acks=all uses) holds records back until it moves, more
// than maxPending of them included (those are read back from disk), while
// replication readers get everything straight away
func TestCommitLimitHoldsBack(t *testing.T) {
	var limit atomic.Uint64
	b := New(Options{
		DataDir: t.TempDir(), BufferSize: maxPending + 1000,
		CommitLimit: func(string) uint64 { return limit.Load() },
	})
	defer b.Close()
	sub, _ := b.Subscribe("orders")
	var rawGot atomic.Int64
	follower, err := b.SubscribeUncommitted("orders", 0, func(Message) error { rawGot.Add(1); return nil })
	if err != nil {
		t.Fatal(err)
	}

	const n = maxPending + 500
	for i := 0; i < n; i++ {
		if _, _, _, err := b.Publish("orders", []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(follower.C()); got != n {
		t.Fatalf("replication reader has %d of %d", got, n)
	}
	gotNothing(t, sub.C(), "subscriber")

	limit.Store(10)
	b.Advance("orders")
	if got := len(sub.C()); got != 10 {
		t.Fatalf("limit 10: subscriber has %d", got)
	}
	limit.Store(n)
	b.Advance("orders")
	for want := uint64(0); want < n; want++ {
		m := <-sub.C()
		if m.Offset != want || m.Data[0] != byte(want) {
			t.Fatalf("got offset %d (data %d), want %d", m.Offset, m.Data[0], want)
		}
	}
}
