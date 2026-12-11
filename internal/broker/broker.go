// Package broker is the in-memory pub/sub part, no grpc in here.
package broker

import (
	"cmp"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BilalWarraich/minibroker/internal/commitlog"
)

var (
	ErrClosed        = errors.New("broker closed")
	ErrNotPersistent = errors.New("subscribing from an offset needs the broker to run with a data dir")
	ErrFromPattern   = errors.New("subscribing from an offset only works on an exact subject, not a pattern")
	ErrReadOnly      = errors.New("read-only follower")
)

type Message struct {
	ID          uint64 // in-memory counter, starts over when the broker restarts
	Topic       string
	Data        []byte
	PublishedAt time.Time
	Replayed    bool
	// Offset is the position in the subject's on-disk log, only set (and
	// Persisted true) when the broker runs with a DataDir. Unlike ID it
	// survives restarts and is what consumers should keep track of.
	Offset    uint64
	Persisted bool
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
	// DataDir turns on persistence: every subject gets a commitlog under
	// DataDir/topics/<subject>. Empty = in memory only, like before.
	DataDir string
	Log     commitlog.Options
	// ReadOnlyFollowerOf is the leader's address when this broker is a
	// follower. Publish is refused then: the follower's logs must only ever
	// get records from the leader, or the offsets would fork.
	ReadOnlyFollowerOf string
	// CommitLimit, when set, caps the high watermark of a subject: subscribers
	// only get records below it. The server sets it with acks=all to "what
	// every connected follower has", so readers never see a record that a
	// leader crash could still take away.
	CommitLimit func(subject string) uint64
}

// Locking:
//   - b.mu guards the topics map and closed. Publish only takes it for reading,
//     so publishers on different topics don't block each other.
//   - topic.mu guards that topic's subscribers (and their drops/kicked).
//   - with persistence, subjectLog.mu serializes write+deliver for one subject
//     so subscribers see offsets in order.
//   - lock order: b.mu, then subjectLog.mu, then topic.mu. Never the other way.
//
// High watermark (only with persistence): a record is written to the log
// right away but subscribers only get it once it's safe, i.e. below the
// subject's watermark = min(fsynced, CommitLimit). Until then it waits in
// subjectLog.pending. Followers are the exception, they read "raw" (b.raw):
// with acks=all the watermark waits for them, so they can't wait for it.
type Broker struct {
	opts Options

	mu     sync.RWMutex
	topics map[string]*topic
	// wildcard subscriptions ("orders.*"), keyed by pattern. Publish has to check
	// every one of these, fine for a handful, wouldn't scale to thousands
	patterns map[string]*topic
	// replication streams: get records as soon as they're written, not when
	// they're committed. keyed by subject
	raw    map[string]*topic
	closed bool

	nextSubID atomic.Uint64
	nextMsgID atomic.Uint64 // doubles as the "published" counter

	// counts from topics that have been removed, so Stats() totals never go
	// backwards. guarded by b.mu (write)
	retired counts

	// subject -> *ring. sync.Map because it's written from Publish, which only
	// holds b.mu for reading, and keys are mostly added, rarely removed
	history sync.Map

	// subject -> *subjectLog, only with DataDir. Same sync.Map reasoning.
	logs   sync.Map
	openMu sync.Mutex // so two publishers don't open the same log twice
}

type subjectLog struct {
	mu  sync.Mutex
	log *commitlog.Log
	// hw: the high watermark. Every offset below it has been handed to
	// subscribers, nothing at or above it has. Only goes up.
	hw uint64
	// records written but not below hw yet, offsets hw, hw+1, ... in order.
	// Capped (a follower outage with acks=all can stall hw for a while), past
	// the cap they're read back from disk when hw moves.
	pending []Message
	// publishers waiting to hear how many subscribers got their record
	waiting map[uint64]*counts
}

const maxPending = 4096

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
		raw:      make(map[string]*topic),
	}
}

type subKind int

const (
	exact   subKind = iota // b.topics
	pattern                // b.patterns
	raw                    // b.raw, replication
)

type Subscription struct {
	id     uint64
	topic  string
	t      *topic
	ch     chan Message
	b      *Broker
	kind   subKind
	drops  int // consecutive, guarded by t.mu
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
	m := b.topicMap(s.kind)
	if empty && m[s.topic] == s.t {
		b.retireTopic(m, s.topic, s.t)
	}
}

func (b *Broker) topicMap(k subKind) map[string]*topic {
	switch k {
	case pattern:
		return b.patterns
	case raw:
		return b.raw
	}
	return b.topics
}

func kindOf(wild bool) subKind {
	if wild {
		return pattern
	}
	return exact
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
	if !wild && !validSubject(name) {
		return nil, ErrBadSubject
	}
	s := b.newSubLocked(name, kindOf(wild))
	// we hold b.mu for writing, and every Publish holds it for reading the whole
	// time, so no publish can sneak in between taking the history and registering
	// the sub: each message is either replayed or delivered live, never both or neither
	for _, m := range b.recent(name, wild, replay) {
		m.Replayed = true
		s.ch <- m // fits, recent() never returns more than the buffer size
	}
	b.registerLocked(s)
	return s, nil
}

// newSubLocked makes a subscription and its topic entry, not registered yet.
// needs b.mu held for writing.
func (b *Broker) newSubLocked(name string, k subKind) *Subscription {
	m := b.topicMap(k)
	t := m[name]
	if t == nil {
		t = &topic{subs: make(map[uint64]*Subscription)}
		m[name] = t
	}
	return &Subscription{
		id:    b.nextSubID.Add(1),
		topic: name,
		t:     t,
		ch:    make(chan Message, b.opts.BufferSize),
		b:     b,
		kind:  k,
	}
}

func (b *Broker) registerLocked(s *Subscription) {
	s.t.mu.Lock()
	s.t.subs[s.id] = s
	s.t.mu.Unlock()
}

// SubscribeFrom reads the subject's log from `from` and hands each record to
// deliver, then switches to live delivery with no gap and no duplicate.
//
// Catching up happens without any broker lock (it can take a while). When the
// reader thinks it's at the end it takes b.mu for writing, which no publish can
// hold at the same time, and checks again: if nothing new was written it
// registers the live subscription right there, otherwise it lets go, reads the
// few new records and tries again.
//
// Only committed records (below the high watermark) are handed out, the
// catch-up reads up to hw and live delivery continues from there.
//
// A `from` older than what retention kept starts at the oldest record; one
// past the watermark just starts live from the watermark.
func (b *Broker) SubscribeFrom(name string, from uint64, deliver func(Message) error) (*Subscription, error) {
	return b.subscribeFrom(name, from, deliver, false)
}

// SubscribeUncommitted is SubscribeFrom for replication: it reads up to the
// end of the log and then gets records as soon as they're written, before
// they're committed. Followers have to, with acks=all the watermark is waiting
// for them.
func (b *Broker) SubscribeUncommitted(name string, from uint64, deliver func(Message) error) (*Subscription, error) {
	return b.subscribeFrom(name, from, deliver, true)
}

func (b *Broker) subscribeFrom(name string, from uint64, deliver func(Message) error, uncommitted bool) (*Subscription, error) {
	if b.opts.DataDir == "" {
		return nil, ErrNotPersistent
	}
	if isPattern(name) {
		return nil, ErrFromPattern
	}
	if !validSubject(name) {
		return nil, ErrBadSubject
	}
	sl, err := b.subjectLog(name)
	if err != nil {
		return nil, err
	}

	// where reading has to stop: the end of the log for followers, the
	// watermark for everyone else
	limit := func() uint64 {
		if uncommitted {
			return sl.log.NextOffset()
		}
		sl.mu.Lock()
		defer sl.mu.Unlock()
		return sl.hw
	}
	kind := exact
	if uncommitted {
		kind = raw
	}

	next := from
	for {
		if oldest := sl.log.OldestOffset(); next < oldest {
			next = oldest
		}
		end := limit()
		if next > end {
			next = end
		}
		for next < end {
			r, err := sl.log.Read(next)
			if errors.Is(err, commitlog.ErrOutOfRange) {
				// retention deleted it while we were reading, skip ahead
				next = sl.log.OldestOffset()
				continue
			}
			if err != nil {
				return nil, err
			}
			err = deliver(Message{
				Topic: name, Data: r.Data, PublishedAt: r.Time,
				Offset: r.Offset, Persisted: true, Replayed: true,
			})
			if err != nil {
				return nil, err
			}
			next++
		}

		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return nil, ErrClosed
		}
		// publishes write and advance the watermark under b.mu's read lock,
		// so with the write lock neither can move: no gap, no duplicate
		if limit() == next {
			s := b.newSubLocked(name, kind)
			b.registerLocked(s)
			b.mu.Unlock()
			return s, nil
		}
		b.mu.Unlock()
	}
}

// subjectLog opens the log for a subject the first time it's used.
func (b *Broker) subjectLog(name string) (*subjectLog, error) {
	if v, ok := b.logs.Load(name); ok {
		return v.(*subjectLog), nil
	}
	b.openMu.Lock()
	defer b.openMu.Unlock()
	if v, ok := b.logs.Load(name); ok {
		return v.(*subjectLog), nil
	}
	// validSubject already made sure the name can't escape the data dir
	l, err := commitlog.Open(filepath.Join(b.opts.DataDir, "topics", name), b.opts.Log)
	if err != nil {
		return nil, fmt.Errorf("open log for %q: %w", name, err)
	}
	// what's already in the log when we open it counts as committed (there's
	// no watermark checkpoint file, after a restart all of it is readable)
	sl := &subjectLog{log: l, hw: l.DurableNext(), waiting: make(map[uint64]*counts)}
	b.logs.Store(name, sl)
	return sl, nil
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
	return b.PublishWait(name, data, nil)
}

// PublishWait is Publish with one more thing to wait for before the record
// counts as acknowledged: the server passes the acks=all wait for followers.
// It runs without any broker lock held. delivered/dropped are for this
// record, counted when the watermark passed it (0 if that hasn't happened by
// the time we return, e.g. the wait failed).
func (b *Broker) PublishWait(name string, data []byte, wait func(Message) error) (msg Message, delivered, dropped int, err error) {
	if isPattern(name) {
		return msg, 0, 0, ErrWildcardInPub
	}
	if !validSubject(name) {
		return msg, 0, 0, ErrBadSubject
	}
	if b.opts.ReadOnlyFollowerOf != "" {
		return msg, 0, 0, fmt.Errorf("%w of %s, publish there", ErrReadOnly, b.opts.ReadOnlyFollowerOf)
	}
	msg = Message{
		ID:          b.nextMsgID.Add(1),
		Topic:       name,
		Data:        data,
		PublishedAt: time.Now(),
	}

	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return msg, 0, 0, ErrClosed
	}
	if b.opts.DataDir == "" {
		delivered, dropped = b.deliverAll(name, msg)
		b.mu.RUnlock()
		return msg, delivered, dropped, nil
	}

	sl, err := b.subjectLog(name)
	if err != nil {
		b.mu.RUnlock()
		return msg, 0, 0, err
	}
	// write under the subject's lock so offsets and pending stay in order.
	// followers get it now, subscribers once it's committed
	sl.mu.Lock()
	off, err := sl.log.Write(data, msg.PublishedAt)
	if err != nil {
		sl.mu.Unlock()
		b.mu.RUnlock()
		return msg, 0, 0, err
	}
	msg.Offset, msg.Persisted = off, true
	b.deliverRaw(name, msg)
	sl.queueLocked(msg)
	c := &counts{}
	sl.waiting[off] = c
	sl.mu.Unlock()
	b.mu.RUnlock()

	// wait for the disk (and followers) without holding any broker lock, so
	// subscribing and other publishes don't line up behind an fsync. Other
	// publishers to this subject share the fsync (group commit).
	err = sl.log.WaitDurable(off)
	if err == nil && wait != nil {
		err = wait(msg)
	}
	b.mu.RLock()
	if !b.closed {
		b.advanceLocked(name, sl)
	}
	sl.mu.Lock()
	delete(sl.waiting, off)
	delivered, dropped = int(c.delivered), int(c.dropped)
	sl.mu.Unlock()
	b.mu.RUnlock()
	return msg, delivered, dropped, err
}

// queueLocked keeps a just-written record until the watermark passes it.
// needs sl.mu.
func (sl *subjectLog) queueLocked(msg Message) {
	if len(sl.pending) < maxPending && msg.Offset == sl.hw+uint64(len(sl.pending)) {
		sl.pending = append(sl.pending, msg)
	}
	// else it's read back from disk in advanceLocked
}

// Advance recomputes a subject's watermark and delivers whatever is now
// committed. The server calls it when a follower reports progress.
func (b *Broker) Advance(name string) {
	if b.opts.DataDir == "" || !validSubject(name) {
		return
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return
	}
	if v, ok := b.logs.Load(name); ok {
		b.advanceLocked(name, v.(*subjectLog))
	}
}

// AdvanceAll is Advance for every open subject, for when the set of
// followers changed (one leaving can let the watermark move).
func (b *Broker) AdvanceAll() {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return
	}
	b.logs.Range(func(k, v any) bool {
		b.advanceLocked(k.(string), v.(*subjectLog))
		return true
	})
}

// advanceLocked moves hw up to min(durable, CommitLimit) and delivers
// everything it passes, in offset order. needs b.mu held for reading.
func (b *Broker) advanceLocked(name string, sl *subjectLog) {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	target := sl.log.DurableNext()
	if b.opts.CommitLimit != nil {
		target = min(target, b.opts.CommitLimit(name))
	}
	for sl.hw < target {
		var msg Message
		if len(sl.pending) > 0 {
			msg = sl.pending[0]
			sl.pending[0] = Message{} // let the data go
			sl.pending = sl.pending[1:]
		} else {
			// went past maxPending, read it back
			r, err := sl.log.Read(sl.hw)
			if err != nil {
				log.Printf("broker: %s@%d: reading back for delivery: %v", name, sl.hw, err)
				return // try again next time
			}
			msg = Message{ID: b.nextMsgID.Load(), Topic: name, Data: r.Data, PublishedAt: r.Time, Offset: r.Offset, Persisted: true}
		}
		d, dr := b.deliverAll(name, msg)
		if c := sl.waiting[msg.Offset]; c != nil {
			c.delivered, c.dropped = uint64(d), uint64(dr)
		}
		sl.hw++
	}
}

// Watermark is the subject's high watermark: subscribers have every offset
// below it and none above.
func (b *Broker) Watermark(name string) (uint64, error) {
	if b.opts.DataDir == "" {
		return 0, ErrNotPersistent
	}
	if !validSubject(name) {
		return 0, ErrBadSubject
	}
	sl, err := b.subjectLog(name)
	if err != nil {
		return 0, err
	}
	sl.mu.Lock()
	defer sl.mu.Unlock()
	return sl.hw, nil
}

// ApplyReplicated is Publish for a follower: the record already has an offset
// and a time from the leader, and it has to land at exactly that offset
// (commitlog.ErrWrongOffset otherwise). Local subscribers get it once it's
// durable here, like any other message.
func (b *Broker) ApplyReplicated(name string, off uint64, t time.Time, data []byte) error {
	if b.opts.DataDir == "" {
		return ErrNotPersistent
	}
	if !validSubject(name) {
		return ErrBadSubject
	}
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return ErrClosed
	}
	sl, err := b.subjectLog(name)
	if err != nil {
		b.mu.RUnlock()
		return err
	}

	sl.mu.Lock()
	if err := sl.log.WriteAtOffset(off, data, t); err != nil {
		sl.mu.Unlock()
		b.mu.RUnlock()
		return err
	}
	msg := Message{
		ID: b.nextMsgID.Add(1), Topic: name, Data: data, PublishedAt: t,
		Offset: off, Persisted: true,
	}
	b.deliverRaw(name, msg)
	sl.queueLocked(msg)
	sl.mu.Unlock()
	b.mu.RUnlock()

	err = sl.log.WaitDurable(off)
	b.mu.RLock()
	if !b.closed {
		b.advanceLocked(name, sl)
	}
	b.mu.RUnlock()
	return err
}

type LogInfo struct {
	Topic      string
	NextOffset uint64
}

// Logs lists every subject that has a log on disk, sorted, with its next
// offset. That's what a follower uses to find subjects it doesn't have yet.
func (b *Broker) Logs() ([]LogInfo, error) {
	if b.opts.DataDir == "" {
		return nil, ErrNotPersistent
	}
	entries, err := os.ReadDir(filepath.Join(b.opts.DataDir, "topics"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []LogInfo
	for _, e := range entries {
		if !e.IsDir() || !validSubject(e.Name()) {
			continue
		}
		next, err := b.NextOffset(e.Name())
		if err != nil {
			return nil, err
		}
		out = append(out, LogInfo{Topic: e.Name(), NextOffset: next})
	}
	return out, nil // ReadDir is already sorted by name
}

// NextOffset is the offset the next record on this subject will get.
func (b *Broker) NextOffset(name string) (uint64, error) {
	if b.opts.DataDir == "" {
		return 0, ErrNotPersistent
	}
	if !validSubject(name) {
		return 0, ErrBadSubject
	}
	sl, err := b.subjectLog(name)
	if err != nil {
		return 0, err
	}
	return sl.log.NextOffset(), nil
}

// ReadLog reads one record of a subject's log.
func (b *Broker) ReadLog(name string, off uint64) (Message, error) {
	if b.opts.DataDir == "" {
		return Message{}, ErrNotPersistent
	}
	if !validSubject(name) {
		return Message{}, ErrBadSubject
	}
	sl, err := b.subjectLog(name)
	if err != nil {
		return Message{}, err
	}
	r, err := sl.log.Read(off)
	if err != nil {
		return Message{}, err
	}
	return Message{Topic: name, Data: r.Data, PublishedAt: r.Time, Offset: r.Offset, Persisted: true}, nil
}

// deliverAll hands msg to the ring buffer and every matching subscription.
// needs b.mu held (read is enough).
func (b *Broker) deliverAll(name string, msg Message) (delivered, dropped int) {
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
	return delivered, dropped
}

// deliverRaw is for replication streams, right when a record is written.
// needs b.mu held (read is enough).
func (b *Broker) deliverRaw(name string, msg Message) {
	if t := b.raw[name]; t != nil {
		t.deliver(msg, b.opts.MaxDrops)
	}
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
	// replication streams count too, like they did when they were ordinary subscriptions
	for _, m := range []map[string]*topic{b.topics, b.patterns, b.raw} {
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

// Close ends all subscriptions and closes (and syncs) the logs.
func (b *Broker) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	// no publish can be running, they all hold b.mu for reading
	b.logs.Range(func(_, v any) bool {
		_ = v.(*subjectLog).log.Close()
		return true
	})
	for _, m := range []map[string]*topic{b.topics, b.patterns, b.raw} {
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
