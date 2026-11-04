package broker

import (
	"sync"
	"testing"
	"time"
)

func recv(t *testing.T, s *Subscription) Message {
	t.Helper()
	select {
	case m, ok := <-s.C():
		if !ok {
			t.Fatal("channel closed")
		}
		return m
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for message")
	}
	return Message{}
}

func TestPubSub(t *testing.T) {
	b := New(Options{})
	s1, _ := b.Subscribe("news")
	s2, _ := b.Subscribe("news")
	other, _ := b.Subscribe("sports")

	_, delivered, _, err := b.Publish("news", []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if delivered != 2 {
		t.Fatalf("delivered=%d", delivered)
	}

	if string(recv(t, s1).Data) != "hello" || string(recv(t, s2).Data) != "hello" {
		t.Fatal("wrong data")
	}
	select {
	case <-other.C():
		t.Fatal("sports subscriber should not get news")
	default:
	}
}

func TestSlowSubscriberGetsKicked(t *testing.T) {
	b := New(Options{BufferSize: 2, MaxDrops: 3})
	slow, _ := b.Subscribe("t")
	fast, _ := b.Subscribe("t")

	go func() {
		for range fast.C() {
		}
	}()

	// 2 fill the buffer, 3 more get dropped -> kicked
	for i := 0; i < 5; i++ {
		b.Publish("t", []byte("x"))
		time.Sleep(time.Millisecond) // give fast a chance to read
	}

	// drain what's buffered, then channel should be closed
	n := 0
	for range slow.C() {
		n++
	}
	if n != 2 {
		t.Fatalf("expected 2 buffered msgs, got %d", n)
	}
	if !slow.Kicked() {
		t.Fatal("expected slow sub to be kicked")
	}
	if fast.Kicked() {
		t.Fatal("fast sub should still be around")
	}
}

func TestCloseSubscription(t *testing.T) {
	b := New(Options{})
	s, _ := b.Subscribe("t")
	s.Close()
	s.Close() // shouldn't panic

	if _, ok := <-s.C(); ok {
		t.Fatal("expected closed channel")
	}
	if len(b.Topics()) != 0 {
		t.Fatal("topic should be cleaned up")
	}
}

func TestBrokerClose(t *testing.T) {
	b := New(Options{})
	s, _ := b.Subscribe("t")
	b.Close()

	if _, ok := <-s.C(); ok {
		t.Fatal("expected closed")
	}
	if _, err := b.Subscribe("t"); err != ErrClosed {
		t.Fatalf("got %v", err)
	}
	if _, _, _, err := b.Publish("t", nil); err != ErrClosed {
		t.Fatalf("got %v", err)
	}
}

// mostly here to give the race detector something to chew on
func TestConcurrentPublishSubscribe(t *testing.T) {
	b := New(Options{BufferSize: 8, MaxDrops: 1000})
	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := b.Subscribe("load")
			if err != nil {
				return
			}
			n := 0
			for range s.C() {
				n++
				if n == 20 {
					s.Close()
				}
			}
		}()
	}
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				b.Publish("load", []byte("x"))
			}
		}()
	}

	time.Sleep(100 * time.Millisecond)
	b.Close()
	wg.Wait()
}

func TestWildcardSubscribe(t *testing.T) {
	b := New(Options{})
	one, _ := b.Subscribe("orders.*")
	all, _ := b.Subscribe("orders.>")
	exact, _ := b.Subscribe("orders.created")

	_, delivered, _, err := b.Publish("orders.created", []byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	if delivered != 3 {
		t.Fatalf("orders.created should reach all 3 subs, delivered=%d", delivered)
	}
	recv(t, one)
	recv(t, all)
	recv(t, exact)

	// two levels deep: only the > subscription matches
	_, delivered, _, _ = b.Publish("orders.eu.created", []byte("b"))
	if delivered != 1 {
		t.Fatalf("delivered=%d, want 1", delivered)
	}
	if string(recv(t, all).Data) != "b" {
		t.Fatal("wrong message")
	}
	select {
	case <-one.C():
		t.Fatal("orders.* shouldn't match orders.eu.created")
	default:
	}
}

func TestWildcardErrors(t *testing.T) {
	b := New(Options{})
	if _, err := b.Subscribe("orders.>.x"); err != ErrBadPattern {
		t.Fatalf("got %v", err)
	}
	if _, _, _, err := b.Publish("orders.*", nil); err != ErrWildcardInPub {
		t.Fatalf("got %v", err)
	}
}

func TestWildcardCloseCleansUp(t *testing.T) {
	b := New(Options{})
	s, _ := b.Subscribe("orders.*")
	if len(b.Topics()) != 1 {
		t.Fatal("pattern should show up in Topics")
	}
	s.Close()
	if len(b.Topics()) != 0 {
		t.Fatal("pattern should be gone after Close")
	}
}

func TestReplay(t *testing.T) {
	b := New(Options{ReplaySize: 3})
	for _, d := range []string{"1", "2", "3", "4"} {
		b.Publish("orders.created", []byte(d))
	}

	s, err := b.SubscribeReplay("orders.created", 10) // asks for more than we keep
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"2", "3", "4"} {
		m := recv(t, s)
		if string(m.Data) != want || !m.Replayed {
			t.Fatalf("got %q replayed=%v, want %q", m.Data, m.Replayed, want)
		}
	}

	// live messages come after the replayed ones and aren't marked
	b.Publish("orders.created", []byte("5"))
	if m := recv(t, s); string(m.Data) != "5" || m.Replayed {
		t.Fatalf("live message wrong: %q replayed=%v", m.Data, m.Replayed)
	}
}

func TestReplayWildcardMergesInOrder(t *testing.T) {
	b := New(Options{ReplaySize: 10})
	b.Publish("orders.created", []byte("a"))
	b.Publish("payments.done", []byte("x"))
	b.Publish("orders.paid", []byte("b"))
	b.Publish("orders.created", []byte("c"))

	s, _ := b.SubscribeReplay("orders.*", 2)
	for _, want := range []string{"b", "c"} {
		if m := recv(t, s); string(m.Data) != want {
			t.Fatalf("got %q want %q", m.Data, want)
		}
	}
}

func TestReplayOff(t *testing.T) {
	b := New(Options{}) // ReplaySize 0
	b.Publish("t", []byte("old"))
	s, _ := b.SubscribeReplay("t", 5)
	select {
	case m := <-s.C():
		t.Fatalf("replay is off but got %q", m.Data)
	default:
	}
}

// publishing while subscribing: every message must show up exactly once,
// either as a replay or live
func TestReplayNoGapsNoDupes(t *testing.T) {
	const total = 2000
	b := New(Options{ReplaySize: 64, BufferSize: 4096, MaxDrops: 1 << 30})

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < total; i++ {
			b.Publish("t", nil)
		}
	}()

	// subscribe somewhere in the middle of the stream
	for b.nextMsgID.Load() < total/2 {
	}
	s, _ := b.SubscribeReplay("t", 64)
	<-done

	var got []uint64
	for len(got) == 0 || got[len(got)-1] < total {
		got = append(got, recv(t, s).ID)
	}
	for i := 1; i < len(got); i++ {
		if got[i] != got[i-1]+1 {
			t.Fatalf("gap or duplicate between %d and %d", got[i-1], got[i])
		}
	}
}

func TestStats(t *testing.T) {
	b := New(Options{BufferSize: 1, MaxDrops: 2})
	fast, _ := b.Subscribe("t")
	b.Subscribe("t") // never reads, gets kicked

	b.Publish("t", nil) // both get it (buffer 1)
	<-fast.C()
	b.Publish("t", nil) // fast gets it, slow drops (1)
	<-fast.C()
	b.Publish("t", nil) // fast gets it, slow drops (2) -> kicked
	<-fast.C()

	st := b.Stats()
	want := Stats{Published: 3, Delivered: 4, Dropped: 2, Kicked: 1, Subscribers: 1}
	if st != want {
		t.Fatalf("got %+v\nwant %+v", st, want)
	}
}

// counters must never go down, even when a topic is removed (prometheus counters
// that decrease look like a restart and mess up rate())
func TestStatsSurviveTopicRemoval(t *testing.T) {
	b := New(Options{})
	s, _ := b.Subscribe("tmp")
	b.Publish("tmp", nil)
	<-s.C()
	s.Close() // last sub, topic gets removed

	if st := b.Stats(); st.Delivered != 1 || st.Subscribers != 0 {
		t.Fatalf("got %+v", st)
	}
}
