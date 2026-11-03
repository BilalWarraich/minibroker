package broker

import "sync"

// ring keeps the last N messages for one subject so new subscribers can ask
// for a bit of history. Fixed size, oldest gets overwritten.
type ring struct {
	mu   sync.Mutex
	buf  []Message
	next int
	full bool
}

func newRing(n int) *ring {
	return &ring{buf: make([]Message, n)}
}

func (r *ring) add(m Message) {
	r.mu.Lock()
	r.buf[r.next] = m
	r.next = (r.next + 1) % len(r.buf)
	if r.next == 0 {
		r.full = true
	}
	r.mu.Unlock()
}

// snapshot returns the stored messages, oldest first
func (r *ring) snapshot() []Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.full {
		return append([]Message(nil), r.buf[:r.next]...)
	}
	out := make([]Message, 0, len(r.buf))
	out = append(out, r.buf[r.next:]...)
	return append(out, r.buf[:r.next]...)
}
