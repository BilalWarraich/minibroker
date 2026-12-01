package broker

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/BilalWarraich/minibroker/internal/commitlog"
)

func persistent(t *testing.T, dir string) *Broker {
	t.Helper()
	b := New(Options{DataDir: dir, BufferSize: 4096, MaxDrops: 1 << 30})
	t.Cleanup(b.Close)
	return b
}

func TestPersistSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	b := New(Options{DataDir: dir})
	for i := 0; i < 5; i++ {
		msg, _, _, err := b.Publish("orders.created", []byte(fmt.Sprint(i)))
		if err != nil {
			t.Fatal(err)
		}
		if !msg.Persisted || msg.Offset != uint64(i) {
			t.Fatalf("got offset %d persisted=%v", msg.Offset, msg.Persisted)
		}
	}
	b.Close()

	// "restart": a brand new broker on the same dir
	b = persistent(t, dir)
	var got []string
	sub, err := b.SubscribeFrom("orders.created", 2, func(m Message) error {
		got = append(got, string(m.Data))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != "[2 3 4]" {
		t.Fatalf("catch-up got %v", got)
	}

	// and new publishes continue at offset 5, delivered live
	msg, _, _, _ := b.Publish("orders.created", []byte("5"))
	if msg.Offset != 5 {
		t.Fatalf("offset after restart = %d", msg.Offset)
	}
	if m := recv(t, sub); string(m.Data) != "5" || m.Offset != 5 || m.Replayed {
		t.Fatalf("live message wrong: %+v", m)
	}
}

// subscribe from 0 while publishers keep going: every offset exactly once, in order
func TestSubscribeFromNoGapsNoDupes(t *testing.T) {
	b := persistent(t, t.TempDir())
	const before, during = 500, 2000

	for i := 0; i < before; i++ {
		b.Publish("t", nil)
	}

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < during/4; i++ {
				if _, _, _, err := b.Publish("t", nil); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}

	var seen []uint64
	sub, err := b.SubscribeFrom("t", 0, func(m Message) error {
		seen = append(seen, m.Offset)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	for len(seen) < before+during {
		seen = append(seen, recv(t, sub).Offset)
	}
	for i, off := range seen {
		if off != uint64(i) {
			t.Fatalf("position %d has offset %d (gap, duplicate or out of order)", i, off)
		}
	}
}

// concurrent publishers to one subject: a live subscriber must see increasing offsets
func TestLiveOffsetsInOrder(t *testing.T) {
	b := persistent(t, t.TempDir())
	sub, _ := b.Subscribe("t")

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				b.Publish("t", nil)
			}
		}()
	}
	wg.Wait()
	for i := 0; i < 800; i++ {
		if m := recv(t, sub); m.Offset != uint64(i) {
			t.Fatalf("message %d has offset %d", i, m.Offset)
		}
	}
}

func TestSubscribeFromRetention(t *testing.T) {
	b := New(Options{DataDir: t.TempDir(), BufferSize: 4096,
		Log: commitlog.Options{SegmentBytes: 300, RetentionBytes: 1000}})
	t.Cleanup(b.Close)
	for i := 0; i < 200; i++ {
		b.Publish("t", []byte("some payload"))
	}
	var first uint64 = 1 << 63
	_, err := b.SubscribeFrom("t", 0, func(m Message) error {
		first = min(first, m.Offset)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if first == 0 {
		t.Fatal("offset 0 should have been deleted by retention")
	}
}

func TestSubscribeFromErrors(t *testing.T) {
	mem := New(Options{})
	if _, err := mem.SubscribeFrom("t", 0, nil); !errors.Is(err, ErrNotPersistent) {
		t.Fatalf("got %v", err)
	}
	b := persistent(t, t.TempDir())
	if _, err := b.SubscribeFrom("orders.*", 0, nil); !errors.Is(err, ErrFromPattern) {
		t.Fatalf("got %v", err)
	}
}

// a subject turns into a directory name, it must not be able to escape the data dir
func TestBadSubjectsRejected(t *testing.T) {
	b := persistent(t, t.TempDir())
	for _, s := range []string{"../../etc", "a/b", "a..b", ".hidden", "with space", ""} {
		if _, _, _, err := b.Publish(s, nil); !errors.Is(err, ErrBadSubject) {
			t.Errorf("Publish(%q) = %v, want ErrBadSubject", s, err)
		}
	}
	if _, _, _, err := b.Publish("orders.eu-west_1.created", nil); err != nil {
		t.Errorf("valid subject rejected: %v", err)
	}
}

func TestPersistentSyncAlways(t *testing.T) {
	b := New(Options{DataDir: t.TempDir(), Log: commitlog.Options{Sync: commitlog.SyncAlways}})
	t.Cleanup(b.Close)
	start := time.Now()
	for i := 0; i < 20; i++ {
		if _, _, _, err := b.Publish("t", nil); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("20 fsynced publishes took %v", time.Since(start))
}
