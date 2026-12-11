// Package commitlog is an append-only log on disk, one per topic. It's the
// same basic idea as a Kafka partition: records get consecutive offsets, they
// are never modified, and the log is split into segment files so old data can
// be deleted cheaply.
//
// On disk, a log is a directory of segments. Each segment is two files named
// after the offset of its first record:
//
//	00000000000000000000.log   the records, back to back
//	00000000000000000000.idx   4 bytes per record: its byte position in .log
//
// Record layout (big endian), 24 byte header + payload:
//
//	| crc32 | length | offset | unix nanos | payload ... |
//	   4        4        8          8          length
//
// The crc covers everything after itself, so a torn or corrupted record is
// detected on read and on recovery.
package commitlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	headerSize = 24
	// MaxRecordSize also stops a garbage length field (from a torn write) from
	// making recovery try to allocate gigabytes
	MaxRecordSize = 4 << 20
)

var (
	ErrOutOfRange = errors.New("commitlog: offset out of range")
	ErrCorrupt    = errors.New("commitlog: corrupt record")
	ErrTooBig     = errors.New("commitlog: record too big")
	ErrClosed     = errors.New("commitlog: closed")
	// ErrWrongOffset is what a follower gets when a replicated record isn't
	// the very next one: a gap or a duplicate. The log never accepts either.
	ErrWrongOffset = errors.New("commitlog: record is not the next offset")
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// syncFile is how data gets fsynced. A var so tests can make it fail like a
// dying disk would.
var syncFile = func(f *os.File) error { return f.Sync() }

// SyncPolicy says when appended data is fsynced, i.e. actually on the disk and
// not just in the OS page cache. This is the durability vs throughput knob.
type SyncPolicy int

const (
	// SyncInterval fsyncs in the background every SyncEvery. A crash of the
	// process loses nothing (the OS still has the data), a power cut can lose
	// up to SyncEvery worth of records.
	SyncInterval SyncPolicy = iota
	// SyncAlways fsyncs before Append returns. Nothing acknowledged is ever
	// lost, but every append waits for the disk.
	SyncAlways
	// SyncNever leaves it to the OS. Fastest, weakest.
	SyncNever
)

func (p SyncPolicy) String() string {
	switch p {
	case SyncAlways:
		return "always"
	case SyncNever:
		return "never"
	}
	return "interval"
}

func ParseSyncPolicy(s string) (SyncPolicy, error) {
	switch s {
	case "always":
		return SyncAlways, nil
	case "interval", "":
		return SyncInterval, nil
	case "never":
		return SyncNever, nil
	}
	return 0, fmt.Errorf("unknown sync policy %q (always, interval, never)", s)
}

type Options struct {
	SegmentBytes   int64 // start a new segment past this size (default 16MB)
	RetentionBytes int64 // delete oldest segments to stay under this, 0 = keep everything
	Sync           SyncPolicy
	SyncEvery      time.Duration // for SyncInterval, default 100ms
	// SyncFunc replaces f.Sync(), nil = the real thing. It's for tests that
	// want a slow or failing disk (the broker's watermark tests use it).
	SyncFunc func(f *os.File) error
}

type Record struct {
	Offset uint64
	Time   time.Time
	Data   []byte
}

// RecoveryInfo says what Open had to fix in the last segment.
type RecoveryInfo struct {
	TruncatedBytes int64 // bytes of a torn/corrupt tail that were cut off
}

type Log struct {
	dir  string
	opts Options

	// Append takes mu for writing, Read for reading. ReadAt on a file is safe
	// to call while another goroutine writes further along the same file.
	mu       sync.RWMutex
	segments []*segment // sorted by base offset, last one is active
	dirty    bool       // appended since the last fsync
	closed   bool
	failed   error // set when an fsync fails, after that the log refuses writes
	Recovery RecoveryInfo

	gc groupCommit

	stop chan struct{}
	wg   sync.WaitGroup
}

type segment struct {
	base      uint64
	log       *os.File
	idx       *os.File
	positions []uint32 // positions[i] = byte position of record base+i
	size      int64
}

func (s *segment) next() uint64 { return s.base + uint64(len(s.positions)) }

// Open opens (or creates) the log in dir. The last segment is always scanned
// and anything after the last complete, checksum-valid record is truncated:
// that's what a crash in the middle of a write leaves behind.
func Open(dir string, opts Options) (*Log, error) {
	if opts.SegmentBytes <= 0 {
		opts.SegmentBytes = 16 << 20
	}
	// positions in the index are uint32
	opts.SegmentBytes = min(opts.SegmentBytes, 1<<31)
	if opts.SyncEvery <= 0 {
		opts.SyncEvery = 100 * time.Millisecond
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	bases, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	l := &Log{dir: dir, opts: opts, stop: make(chan struct{})}
	l.gc.cond = sync.NewCond(&l.gc.mu)
	for i, base := range bases {
		last := i == len(bases)-1
		s, truncated, err := openSegment(dir, base, last)
		if err != nil {
			l.closeFiles()
			return nil, err
		}
		l.Recovery.TruncatedBytes += truncated
		l.segments = append(l.segments, s)
	}
	if len(l.segments) == 0 {
		s, err := createSegment(dir, 0)
		if err != nil {
			return nil, err
		}
		l.segments = append(l.segments, s)
	}

	// segments must line up: each one starts where the previous ended
	for i := 1; i < len(l.segments); i++ {
		if prev := l.segments[i-1]; prev.next() != l.segments[i].base {
			l.closeFiles()
			return nil, fmt.Errorf("commitlog: gap between segments %d and %d in %s", prev.base, l.segments[i].base, dir)
		}
	}

	// whatever recovery found counts as durable from here on, make it true.
	// otherwise DurableNext would say 0 until the first new append is synced
	if err := l.sync(l.active().log); err != nil {
		l.closeFiles()
		return nil, err
	}
	l.gc.synced = l.active().next()

	if opts.Sync == SyncInterval {
		l.wg.Add(1)
		go l.syncLoop()
	}
	return l, nil
}

func listSegments(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var bases []uint64
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".log")
		if !ok {
			continue
		}
		base, err := strconv.ParseUint(name, 10, 64)
		if err != nil {
			continue // not one of ours
		}
		bases = append(bases, base)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	return bases, nil
}

func segmentPaths(dir string, base uint64) (string, string) {
	name := fmt.Sprintf("%020d", base)
	return filepath.Join(dir, name+".log"), filepath.Join(dir, name+".idx")
}

func createSegment(dir string, base uint64) (*segment, error) {
	logPath, idxPath := segmentPaths(dir, base)
	lf, err := os.OpenFile(logPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	xf, err := os.OpenFile(idxPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		lf.Close()
		return nil, err
	}
	// a new file only survives a power cut once its directory entry is synced
	if err := syncDir(dir); err != nil {
		lf.Close()
		xf.Close()
		return nil, err
	}
	return &segment{base: base, log: lf, idx: xf}, nil
}

func openSegment(dir string, base uint64, last bool) (*segment, int64, error) {
	logPath, idxPath := segmentPaths(dir, base)
	lf, err := os.OpenFile(logPath, os.O_RDWR, 0o644)
	if err != nil {
		return nil, 0, err
	}
	xf, err := os.OpenFile(idxPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		lf.Close()
		return nil, 0, err
	}
	st, err := lf.Stat()
	if err != nil {
		lf.Close()
		xf.Close()
		return nil, 0, err
	}
	s := &segment{base: base, log: lf, idx: xf, size: st.Size()}

	if !last {
		// sealed segments were fsynced when we rolled past them, trust the
		// index (records are still crc-checked on every read)
		if err := s.loadIndex(); err == nil {
			return s, 0, nil
		}
		// index missing or broken: rebuild it, but don't cut anything off a
		// sealed segment, data loss in the middle of the log is an error
		valid, err := s.rebuildIndex()
		if err != nil {
			s.close()
			return nil, 0, err
		}
		if valid != s.size {
			s.close()
			return nil, 0, fmt.Errorf("commitlog: sealed segment %s is corrupt at byte %d", logPath, valid)
		}
		return s, 0, nil
	}

	// active segment: always rescan, the index might be behind and the tail
	// might be a half-written record
	valid, err := s.rebuildIndex()
	if err != nil {
		s.close()
		return nil, 0, err
	}
	truncated := s.size - valid
	if truncated > 0 {
		log.Printf("commitlog: %s had a torn tail, truncating %d bytes", logPath, truncated)
		if err := lf.Truncate(valid); err != nil {
			s.close()
			return nil, 0, err
		}
		s.size = valid
		if err := lf.Sync(); err != nil {
			s.close()
			return nil, 0, err
		}
	}
	return s, truncated, nil
}

func (s *segment) loadIndex() error {
	b, err := io.ReadAll(io.NewSectionReader(s.idx, 0, 1<<40))
	if err != nil {
		return err
	}
	if len(b)%4 != 0 {
		return errors.New("index size not a multiple of 4")
	}
	pos := make([]uint32, len(b)/4)
	for i := range pos {
		pos[i] = binary.BigEndian.Uint32(b[i*4:])
	}
	if len(pos) > 0 {
		lastPos := int64(pos[len(pos)-1])
		if lastPos+headerSize > s.size {
			return errors.New("index points past the end of the log")
		}
	}
	s.positions = pos
	return nil
}

// rebuildIndex scans the log from the start and rewrites the index. It returns
// the byte position just after the last good record.
func (s *segment) rebuildIndex() (int64, error) {
	s.positions = s.positions[:0]
	var pos int64
	hdr := make([]byte, headerSize)
	for {
		if _, err := s.log.ReadAt(hdr, pos); err != nil {
			break // EOF or a partial header: the end of the valid data
		}
		n := int64(binary.BigEndian.Uint32(hdr[4:]))
		off := binary.BigEndian.Uint64(hdr[8:])
		if n > MaxRecordSize || off != s.next() || pos+headerSize+n > s.size {
			break
		}
		payload := make([]byte, n)
		if _, err := s.log.ReadAt(payload, pos+headerSize); err != nil {
			break
		}
		if checksum(hdr[4:], payload) != binary.BigEndian.Uint32(hdr) {
			break
		}
		s.positions = append(s.positions, uint32(pos))
		pos += headerSize + n
	}

	buf := make([]byte, 4*len(s.positions))
	for i, p := range s.positions {
		binary.BigEndian.PutUint32(buf[i*4:], p)
	}
	if err := s.idx.Truncate(0); err != nil {
		return 0, err
	}
	if _, err := s.idx.WriteAt(buf, 0); err != nil {
		return 0, err
	}
	return pos, s.idx.Sync()
}

func checksum(headerRest, payload []byte) uint32 {
	c := crc32.Update(0, crcTable, headerRest)
	return crc32.Update(c, crcTable, payload)
}

func (s *segment) close() {
	s.log.Close()
	s.idx.Close()
}

// Append writes a record and returns its offset. With SyncAlways it only
// returns once the record is on disk.
func (l *Log) Append(data []byte, t time.Time) (uint64, error) {
	off, err := l.Write(data, t)
	if err != nil {
		return 0, err
	}
	return off, l.WaitDurable(off)
}

// Write is Append without waiting for the disk. Callers that need to do
// something between writing and acknowledging (the broker delivers to live
// subscribers) call Write, then WaitDurable.
func (l *Log) Write(data []byte, t time.Time) (uint64, error) {
	if len(data) > MaxRecordSize {
		return 0, ErrTooBig
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.appendLocked(data, t)
}

// WriteAtOffset is Write for a follower copying another log: the record must
// land at exactly off, which has to be this log's next offset. That's what
// keeps a follower's offsets identical to the leader's, a gap or a duplicate
// is refused instead of quietly shifting every offset after it.
func (l *Log) WriteAtOffset(off uint64, data []byte, t time.Time) error {
	if len(data) > MaxRecordSize {
		return ErrTooBig
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if next := l.active().next(); off != next {
		return fmt.Errorf("%w: got %d, next is %d", ErrWrongOffset, off, next)
	}
	_, err := l.appendLocked(data, t)
	return err
}

// WaitDurable blocks until off is on disk. Only SyncAlways waits; with the
// other policies there's nothing to wait for. Waiting happens without holding
// l.mu, so other appends can line up behind the same fsync (group commit).
func (l *Log) WaitDurable(off uint64) error {
	if l.opts.Sync != SyncAlways {
		return nil
	}
	return l.waitDurable(off + 1)
}

func (l *Log) sync(f *os.File) error {
	if l.opts.SyncFunc != nil {
		return l.opts.SyncFunc(f)
	}
	return syncFile(f)
}

// DurableNext: every offset below it is as durable as the sync policy
// promises, i.e. WaitDurable for it would return right away. With
// SyncAlways that's what's been fsynced, otherwise it's everything written.
// The broker's high watermark starts from this.
func (l *Log) DurableNext() uint64 {
	if l.opts.Sync != SyncAlways {
		return l.NextOffset()
	}
	l.gc.mu.Lock()
	defer l.gc.mu.Unlock()
	return l.gc.synced
}

func (l *Log) appendLocked(data []byte, t time.Time) (uint64, error) {
	if l.closed {
		return 0, ErrClosed
	}
	if l.failed != nil {
		return 0, l.failed
	}

	s := l.active()
	recSize := int64(headerSize + len(data))
	if s.size+recSize > l.opts.SegmentBytes && len(s.positions) > 0 {
		if err := l.roll(); err != nil {
			return 0, err
		}
		s = l.active()
	}

	off := s.next()
	buf := make([]byte, recSize)
	binary.BigEndian.PutUint32(buf[4:], uint32(len(data)))
	binary.BigEndian.PutUint64(buf[8:], off)
	binary.BigEndian.PutUint64(buf[16:], uint64(t.UnixNano()))
	copy(buf[headerSize:], data)
	binary.BigEndian.PutUint32(buf, checksum(buf[4:headerSize], data))

	if _, err := s.log.WriteAt(buf, s.size); err != nil {
		// don't leave half a record behind for the next append to land after
		_ = s.log.Truncate(s.size)
		return 0, err
	}
	var ib [4]byte
	binary.BigEndian.PutUint32(ib[:], uint32(s.size))
	// the active index isn't fsynced, it's rebuilt from the log on recovery
	if _, err := s.idx.WriteAt(ib[:], int64(len(s.positions))*4); err != nil {
		_ = s.log.Truncate(s.size)
		return 0, err
	}
	s.positions = append(s.positions, uint32(s.size))
	s.size += recSize
	l.dirty = true
	return off, nil
}

// groupCommit lets concurrent SyncAlways appends share fsyncs. Whoever finds
// no fsync running starts one, covering everything written so far; everyone
// who arrives meanwhile waits for the next one. Under load that's one fsync
// per batch instead of one per record, with the same guarantee: Append doesn't
// return until its record is on disk.
type groupCommit struct {
	mu      sync.Mutex
	cond    *sync.Cond
	synced  uint64 // every offset below this is on disk
	syncing bool
	err     error
}

func (l *Log) waitDurable(target uint64) error {
	gc := &l.gc
	gc.mu.Lock()
	defer gc.mu.Unlock()
	for gc.synced < target {
		if gc.err != nil {
			return gc.err
		}
		if gc.syncing {
			gc.cond.Wait()
			continue
		}
		gc.syncing = true
		gc.mu.Unlock()
		upto, err := l.syncActive()
		gc.mu.Lock()
		gc.syncing = false
		if err != nil {
			gc.err = err
		} else if upto > gc.synced {
			gc.synced = upto
		}
		gc.cond.Broadcast()
	}
	return nil
}

// syncActive fsyncs the active segment and returns the offset everything below
// which is now durable. Older segments were fsynced when they were rolled.
func (l *Log) syncActive() (uint64, error) {
	l.mu.RLock()
	s := l.active()
	upto := s.next()
	closed := l.closed
	l.mu.RUnlock()
	if closed {
		return 0, ErrClosed
	}
	if err := l.sync(s.log); err != nil {
		l.fail(err)
		return 0, l.failedErr()
	}
	return upto, nil
}

// fail marks the log as broken. After a failed fsync Linux may already have
// dropped the dirty pages, so retrying and reporting success could lie about
// data that's gone (the postgres "fsyncgate" problem). Safer to stop writing
// and make someone look at the disk.
func (l *Log) fail(err error) {
	l.mu.Lock()
	if l.failed == nil {
		l.failed = fmt.Errorf("commitlog: fsync failed, refusing writes: %w", err)
		log.Print(l.failed)
	}
	l.mu.Unlock()
}

func (l *Log) failedErr() error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.failed
}

// roll seals the active segment and starts a new one. Needs l.mu held.
func (l *Log) roll() error {
	old := l.active()
	if err := l.sync(old.log); err != nil {
		return err
	}
	if err := old.idx.Sync(); err != nil {
		return err
	}
	s, err := createSegment(l.dir, old.next())
	if err != nil {
		return err
	}
	l.segments = append(l.segments, s)
	return l.applyRetention()
}

// applyRetention deletes the oldest segments while the log is over
// RetentionBytes. The active segment is never deleted. Needs l.mu held.
func (l *Log) applyRetention() error {
	if l.opts.RetentionBytes <= 0 {
		return nil
	}
	var total int64
	for _, s := range l.segments {
		total += s.size
	}
	for len(l.segments) > 1 && total > l.opts.RetentionBytes {
		s := l.segments[0]
		s.close()
		logPath, idxPath := segmentPaths(l.dir, s.base)
		if err := os.Remove(logPath); err != nil {
			return err
		}
		_ = os.Remove(idxPath)
		total -= s.size
		l.segments = l.segments[1:]
	}
	return nil
}

func (l *Log) active() *segment { return l.segments[len(l.segments)-1] }

// Read returns the record at off.
func (l *Log) Read(off uint64) (Record, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return Record{}, ErrClosed
	}
	if off < l.segments[0].base || off >= l.active().next() {
		return Record{}, ErrOutOfRange
	}
	i := sort.Search(len(l.segments), func(i int) bool { return l.segments[i].next() > off })
	s := l.segments[i]
	pos := int64(s.positions[off-s.base])

	hdr := make([]byte, headerSize)
	if _, err := s.log.ReadAt(hdr, pos); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	n := binary.BigEndian.Uint32(hdr[4:])
	if n > MaxRecordSize || binary.BigEndian.Uint64(hdr[8:]) != off {
		return Record{}, ErrCorrupt
	}
	data := make([]byte, n)
	if _, err := s.log.ReadAt(data, pos+headerSize); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	if checksum(hdr[4:], data) != binary.BigEndian.Uint32(hdr) {
		return Record{}, ErrCorrupt
	}
	return Record{
		Offset: off,
		Time:   time.Unix(0, int64(binary.BigEndian.Uint64(hdr[16:]))),
		Data:   data,
	}, nil
}

// NextOffset is the offset the next Append will get.
func (l *Log) NextOffset() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.active().next()
}

// OldestOffset is the first offset still on disk (it moves up with retention).
func (l *Log) OldestOffset() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segments[0].base
}

// Size is the total bytes on disk across segments.
func (l *Log) Size() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var total int64
	for _, s := range l.segments {
		total += s.size
	}
	return total
}

// Sync fsyncs the active segment.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.syncLocked()
}

func (l *Log) syncLocked() error {
	if l.closed || !l.dirty {
		return nil
	}
	if err := l.sync(l.active().log); err != nil {
		if l.failed == nil {
			l.failed = fmt.Errorf("commitlog: fsync failed, refusing writes: %w", err)
			log.Print(l.failed)
		}
		return l.failed
	}
	l.dirty = false
	return nil
}

func (l *Log) syncLoop() {
	defer l.wg.Done()
	t := time.NewTicker(l.opts.SyncEvery)
	defer t.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-t.C:
			if err := l.Sync(); err != nil {
				log.Printf("commitlog: background sync of %s: %v", l.dir, err)
			}
		}
	}
}

// Close syncs and closes the log.
func (l *Log) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	err := l.syncLocked()
	l.closed = true
	l.mu.Unlock()

	close(l.stop)
	l.wg.Wait()
	l.closeFiles()
	return err
}

func (l *Log) closeFiles() {
	for _, s := range l.segments {
		s.close()
	}
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
