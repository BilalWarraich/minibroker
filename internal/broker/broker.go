// Package broker is the in-memory pub/sub part, no grpc in here.
package broker

import (
	"cmp"
	"errors"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var ErrClosed = errors.New("broker closed")

type Message struct {
	ID          uint64
	Topic       string
	Data        []byte
	PublishedAt time.Time
	Replayed    bool
}

type Options struct {
	// buffer per subscriber
	BufferSize int
	// how many messages in a row a subscriber can miss before we kick it
	MaxDrops int
	// how many recent messages to keep per subject for replay, 0 = off.
	// note this is per subject and subjects are whatever clients publish to,
	// so memory grows with the number of distinct subjects
	ReplaySize int
}

// Locking:
//   - b.mu guards the topics map and closed. Publish only takes it for reading,
//     so publishers on different topics don't block each other.
//   - topic.mu guards that topic's subscribers (and their drops/kicked).
//   - always lock b.mu before topic.mu, never the other way around.
type Broker struct {
	opts Options

	mu     sync.RWMutex
	topics map[string]*topic
	// wildcard subscriptions ("orders.*"), keyed by pattern. Publish has to check
	// every one of these, fine for a handful, wouldn't scale to thousands
	patterns map[string]*topic
	closed   bool

	nextSubID atomic.Uint64
	nextMsgID atomic.Uint64 // doubles as the "published" counter

	// counts from topics that have been removed, so Stats() totals never go
	// backwards. guarded by b.mu (write)
	retired counts

	// subject -> *ring. sync.Map because it's written from Publish, which only
	// holds b.mu for reading, and keys are mostly added, rarely removed
	history sync.Map
}

type topic struct {
	mu   sync.Mutex
	subs map[uint64]*Subscription
	// stats live here, under the topic lock deliver already holds. A shared
	// atomic counter for these made the many-topics benchmark ~17% slower
	// (every core writing the same cache line), this costs nothing extra.
	counts counts
}

type counts struct {
	delivered, dropped, kicked uint64
}

func (c *counts) add(o counts) {
	c.delivered += o.delivered
	c.dropped += o.dropped
	c.kicked += o.kicked
}

func New(opts Options) *Broker {
	if opts.BufferSize <= 0 {
		opts.BufferSize = 64
	}
	if opts.MaxDrops <= 0 {
		opts.MaxDrops = 100
	}
	return &Broker{
		opts:     opts,
		topics:   make(map[string]*topic),
		patterns: make(map[string]*topic),
	}
}

type Subscription struct {
	id     uint64
	topic  string
	t      *topic
	ch     chan Message
	b      *Broker
	wild   bool // lives in b.patterns instead of b.topics
	drops  int  // consecutive, guarded by t.mu
	kicked bool
	once   sync.Once
}

// C is closed when the subscription ends, either because Close was called,
// the broker shut down, or the subscriber was too slow.
func (s *Subscription) C() <-chan Message { return s.ch }

// Kicked reports whether we got dropped for being slow.
// Only meaningful after C is closed.
func (s *Subscription) Kicked() bool {
	s.t.mu.Lock()
	defer s.t.mu.Unlock()
	return s.kicked
}

func (s *Subscription) Close() {
	b := s.b
	b.mu.Lock()
	defer b.mu.Unlock()

	s.t.mu.Lock()
	s.t.remove(s)
	empty := len(s.t.subs) == 0
	s.t.mu.Unlock()

	// only drop the topic if it's still the one we belong to
	m := b.topicMap(s.wild)
	if empty && m[s.topic] == s.t {
		b.retireTopic(m, s.topic, s.t)
	}
}

func (b *Broker) topicMap(wild bool) map[string]*topic {
	if wild {
		return b.patterns
	}
	return b.topics
}

// Subscribe to an exact subject ("orders.created") or a pattern ("orders.*", "orders.>").
func (b *Broker) Subscribe(name string) (*Subscription, error) {
	return b.SubscribeReplay(name, 0)
}

// SubscribeReplay is Subscribe, but the channel starts with up to `replay` of the
// most recent messages that matched, oldest first, marked Replayed.
func (b *Broker) SubscribeReplay(name string, replay int) (*Subscription, error) {
	wild := isPattern(name)
	if wild && !validPattern(name) {
		return nil, ErrBadPattern
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	m := b.topicMap(wild)
	t := m[name]
	if t == nil {
		t = &topic{subs: make(map[uint64]*Subscription)}
		m[name] = t
	}
	s := &Subscription{
		id:    b.nextSubID.Add(1),
		topic: name,
		t:     t,
		ch:    make(chan Message, b.opts.BufferSize),
		b:     b,
		wild:  wild,
	}
	// we hold b.mu for writing, and every Publish holds it for reading the whole
	// time, so no publish can sneak in between taking the history and registering
	// the sub: each message is either replayed or delivered live, never both or neither
	for _, m := range b.recent(name, wild, replay) {
		m.Replayed = true
		s.ch <- m // fits, recent() never returns more than the buffer size
	}

	t.mu.Lock()
	t.subs[s.id] = s
	t.mu.Unlock()
	return s, nil
}

// recent returns the last n stored messages for a subject or pattern, oldest first.
// needs b.mu held.
func (b *Broker) recent(name string, wild bool, n int) []Message {
	n = min(n, b.opts.ReplaySize, b.opts.BufferSize)
	if n <= 0 {
		return nil
	}
	var msgs []Message
	if !wild {
		if r, ok := b.history.Load(name); ok {
			msgs = r.(*ring).snapshot()
		}
	} else {
		// pattern: merge every matching subject's history, ids give the global order
		b.history.Range(func(k, v any) bool {
			if match(name, k.(string)) {
				msgs = append(msgs, v.(*ring).snapshot()...)
			}
			return true
		})
		slices.SortFunc(msgs, func(a, b Message) int { return cmp.Compare(a.ID, b.ID) })
	}
	if len(msgs) > n {
		msgs = msgs[len(msgs)-n:]
	}
	return msgs
}

// remove needs t.mu held
func (t *topic) remove(s *Subscription) {
	delete(t.subs, s.id)
	s.once.Do(func() { close(s.ch) })
}

// Publish never blocks on a slow subscriber. If a subscriber's buffer is full the
// message is dropped for that subscriber only.
func (b *Broker) Publish(name string, data []byte) (msg Message, delivered, dropped int, err error) {
	if isPattern(name) {
		return msg, 0, 0, ErrWildcardInPub
	}
	msg = Message{
		ID:          b.nextMsgID.Add(1),
		Topic:       name,
		Data:        data,
		PublishedAt: time.Now(),
	}

	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return msg, 0, 0, ErrClosed
	}

	if b.opts.ReplaySize > 0 {
		r, ok := b.history.Load(name)
		if !ok {
			r, _ = b.history.LoadOrStore(name, newRing(b.opts.ReplaySize))
		}
		r.(*ring).add(msg)
	}

	if t := b.topics[name]; t != nil {
		d, dr := t.deliver(msg, b.opts.MaxDrops)
		delivered += d
		dropped += dr
	}
	for pattern, t := range b.patterns {
		if match(pattern, name) {
			d, dr := t.deliver(msg, b.opts.MaxDrops)
			delivered += d
			dropped += dr
		}
	}
	return msg, delivered, dropped, nil
}

// retireTopic removes a topic and keeps its counts. needs b.mu held for writing,
// which also means no Publish is touching t right now.
func (b *Broker) retireTopic(m map[string]*topic, name string, t *topic) {
	t.mu.Lock()
	b.retired.add(t.counts)
	t.mu.Unlock()
	delete(m, name)
}

// deliver does a non-blocking send to every subscriber of t.
// A kicked subscriber can leave t empty, it stays in the map until the next
// Close cleans it up, Topics() just skips it. Not worth the write lock here.
func (t *topic) deliver(msg Message, maxDrops int) (delivered, dropped int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, s := range t.subs {
		select {
		case s.ch <- msg:
			s.drops = 0
			delivered++
		default:
			s.drops++
			dropped++
			if s.drops >= maxDrops {
				// deleting from a map while ranging over it is fine in go
				s.kicked = true
				t.remove(s)
				t.counts.kicked++
			}
		}
	}
	t.counts.delivered += uint64(delivered)
	t.counts.dropped += uint64(dropped)
	return delivered, dropped
}

// Stats is a snapshot of the broker's counters, for metrics.
type Stats struct {
	Published   uint64
	Delivered   uint64 // counts once per subscriber that got it
	Dropped     uint64 // same, once per subscriber whose buffer was full
	Kicked      uint64
	Subscribers int
}

// Stats adds up every topic, so it's O(topics). Fine for a scrape every few
// seconds, don't call it on a hot path.
func (b *Broker) Stats() Stats {
	b.mu.RLock()
	defer b.mu.RUnlock()

	total := b.retired
	subs := 0
	for _, m := range []map[string]*topic{b.topics, b.patterns} {
		for _, t := range m {
			t.mu.Lock()
			total.add(t.counts)
			subs += len(t.subs)
			t.mu.Unlock()
		}
	}
	return Stats{
		Published:   b.nextMsgID.Load(),
		Delivered:   total.delivered,
		Dropped:     total.dropped,
		Kicked:      total.kicked,
		Subscribers: subs,
	}
}

type TopicInfo struct {
	Name        string
	Subscribers int
}

func (b *Broker) Topics() []TopicInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]TopicInfo, 0, len(b.topics)+len(b.patterns))
	for _, m := range []map[string]*topic{b.topics, b.patterns} {
		for name, t := range m {
			t.mu.Lock()
			n := len(t.subs)
			t.mu.Unlock()
			if n > 0 {
				out = append(out, TopicInfo{name, n})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Close ends all subscriptions.
func (b *Broker) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	for _, m := range []map[string]*topic{b.topics, b.patterns} {
		for name, t := range m {
			t.mu.Lock()
			for _, s := range t.subs {
				t.remove(s)
			}
			t.mu.Unlock()
			b.retireTopic(m, name, t)
		}
	}
}
