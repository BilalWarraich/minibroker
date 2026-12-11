package commitlog

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func mustOpen(t *testing.T, dir string, opts Options) *Log {
	t.Helper()
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func appendN(t *testing.T, l *Log, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := l.Append([]byte(fmt.Sprintf("msg-%d", i)), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
}

func checkAll(t *testing.T, l *Log, from, to uint64) {
	t.Helper()
	for off := from; off < to; off++ {
		r, err := l.Read(off)
		if err != nil {
			t.Fatalf("read %d: %v", off, err)
		}
		if want := fmt.Sprintf("msg-%d", off); string(r.Data) != want {
			t.Fatalf("offset %d: got %q want %q", off, r.Data, want)
		}
	}
}

func TestAppendRead(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{})
	appendN(t, l, 100)
	if l.NextOffset() != 100 {
		t.Fatalf("next = %d", l.NextOffset())
	}
	checkAll(t, l, 0, 100)
	if _, err := l.Read(100); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("got %v", err)
	}
}

func TestReopen(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{})
	appendN(t, l, 50)
	l.Close()

	l = mustOpen(t, dir, Options{})
	if l.NextOffset() != 50 || l.Recovery.TruncatedBytes != 0 {
		t.Fatalf("next=%d recovery=%+v", l.NextOffset(), l.Recovery)
	}
	checkAll(t, l, 0, 50)
}

func TestSegmentsRollAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentBytes: 300} // a handful of records per segment
	l, _ := Open(dir, opts)
	appendN(t, l, 200)
	l.Close()

	logs, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	if len(logs) < 10 {
		t.Fatalf("expected lots of segments, got %d", len(logs))
	}
	l = mustOpen(t, dir, opts)
	checkAll(t, l, 0, 200)
	appendN(t, l, 1) // still appendable after reopen
}

func TestRetention(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{SegmentBytes: 300, RetentionBytes: 1000})
	appendN(t, l, 200)

	if l.Size() > 1000+300 {
		t.Fatalf("size %d way over retention", l.Size())
	}
	oldest := l.OldestOffset()
	if oldest == 0 {
		t.Fatal("nothing was deleted")
	}
	if _, err := l.Read(oldest - 1); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("deleted offset should be out of range, got %v", err)
	}
	checkAll(t, l, oldest, 200)
}

// what a crash in the middle of a write leaves behind: part of a record
func TestTornTailIsTruncated(t *testing.T) {
	cases := map[string]func(full []byte) []byte{
		"partial header":  func(full []byte) []byte { return full[:10] },
		"partial payload": func(full []byte) []byte { return full[:len(full)-3] },
		"garbage":         func([]byte) []byte { return bytes.Repeat([]byte{0xff}, 40) },
	}
	for name, tail := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			l, _ := Open(dir, Options{})
			appendN(t, l, 10)
			l.Close()

			// build a real 11th record, then only write part of it
			scratch, _ := Open(t.TempDir(), Options{})
			for i := 0; i <= 10; i++ {
				scratch.Append([]byte(fmt.Sprintf("msg-%d", i)), time.Now())
			}
			full := lastRecordBytes(t, scratch)
			scratch.Close()

			f, _ := os.OpenFile(filepath.Join(dir, fmt.Sprintf("%020d.log", 0)), os.O_WRONLY|os.O_APPEND, 0)
			f.Write(tail(full))
			f.Close()

			l = mustOpen(t, dir, Options{})
			if l.NextOffset() != 10 {
				t.Fatalf("next = %d, want 10", l.NextOffset())
			}
			if l.Recovery.TruncatedBytes == 0 {
				t.Fatal("expected some bytes to be truncated")
			}
			checkAll(t, l, 0, 10)
			// and the next append lands cleanly at offset 10
			off, err := l.Append([]byte("msg-10"), time.Now())
			if err != nil || off != 10 {
				t.Fatalf("append after recovery: off=%d err=%v", off, err)
			}
			checkAll(t, l, 0, 11)
		})
	}
}

func lastRecordBytes(t *testing.T, l *Log) []byte {
	t.Helper()
	s := l.active()
	pos := int64(s.positions[len(s.positions)-1])
	buf := make([]byte, s.size-pos)
	if _, err := s.log.ReadAt(buf, pos); err != nil {
		t.Fatal(err)
	}
	return buf
}

func flipLastByte(t *testing.T, path string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-1] ^= 0xff
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestCorruptLastRecordIsTruncated(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{})
	appendN(t, l, 10)
	l.Close()
	flipLastByte(t, filepath.Join(dir, fmt.Sprintf("%020d.log", 0)))

	l = mustOpen(t, dir, Options{})
	if l.NextOffset() != 9 {
		t.Fatalf("crc should catch the flipped bit, next = %d", l.NextOffset())
	}
}

// a sealed segment isn't silently cut short, the bad record errors on read
func TestCorruptSealedSegmentFailsRead(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{SegmentBytes: 300})
	appendN(t, l, 50)
	l.Close()
	flipLastByte(t, filepath.Join(dir, fmt.Sprintf("%020d.log", 0)))

	l = mustOpen(t, dir, Options{SegmentBytes: 300})
	first := l.segments[0]
	bad := first.next() - 1
	if _, err := l.Read(bad); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt for offset %d, got %v", bad, err)
	}
	checkAll(t, l, first.next(), 50) // the rest of the log is fine
}

func TestConcurrentAppendRead(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{SegmentBytes: 4096})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 250; i++ {
				if _, err := l.Append([]byte("x"), time.Now()); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			if n := l.NextOffset(); n > 0 {
				if _, err := l.Read(n - 1); err != nil {
					t.Error(err)
					return
				}
			}
		}
	}()
	wg.Wait()
	if l.NextOffset() != 1000 {
		t.Fatalf("next = %d", l.NextOffset())
	}
}

// The real thing: a child process appends with SyncAlways and prints each
// offset only after Append returned (so after fsync). We SIGKILL it at a
// random point, reopen, and every printed offset has to be there, intact.
func TestCrashRecovery(t *testing.T) {
	if os.Getenv("COMMITLOG_CRASH_CHILD") != "" {
		crashChild()
		return
	}
	if testing.Short() {
		t.Skip("spawns a process")
	}
	for round := 0; round < 3; round++ {
		dir := t.TempDir()
		cmd := exec.Command(os.Args[0], "-test.run=^TestCrashRecovery$")
		cmd.Env = append(os.Environ(), "COMMITLOG_CRASH_CHILD="+dir)
		out, _ := cmd.StdoutPipe()
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}

		sc := bufio.NewScanner(out)
		var acked int64 = -1
		killAt := int64(200 + round*300)
		for sc.Scan() {
			if n, err := strconv.ParseInt(sc.Text(), 10, 64); err == nil {
				acked = n
			}
			if acked >= killAt {
				cmd.Process.Signal(syscall.SIGKILL) // no chance to clean up
				break
			}
		}
		cmd.Wait()

		l, err := Open(dir, Options{SegmentBytes: 8 << 10})
		if err != nil {
			t.Fatalf("reopen after crash: %v", err)
		}
		next := l.NextOffset()
		if int64(next) <= acked {
			t.Fatalf("lost acknowledged data: child confirmed offset %d, log ends at %d", acked, next)
		}
		for off := uint64(0); off < next; off++ {
			r, err := l.Read(off)
			if err != nil || string(r.Data) != fmt.Sprintf("record-%d", off) {
				t.Fatalf("offset %d after crash: %q %v", off, r.Data, err)
			}
		}
		t.Logf("round %d: killed after ack %d, recovered %d records, truncated %d bytes",
			round, acked, next, l.Recovery.TruncatedBytes)
		l.Close()
	}
}

func crashChild() {
	l, err := Open(os.Getenv("COMMITLOG_CRASH_CHILD"), Options{Sync: SyncAlways, SegmentBytes: 8 << 10})
	if err != nil {
		fmt.Println("open:", err)
		os.Exit(1)
	}
	w := bufio.NewWriter(os.Stdout)
	for i := 0; ; i++ {
		off, err := l.Append([]byte(fmt.Sprintf("record-%d", i)), time.Now())
		if err != nil {
			os.Exit(1)
		}
		fmt.Fprintln(w, off)
		w.Flush()
	}
}

func BenchmarkAppend(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 256)
	for _, p := range []SyncPolicy{SyncNever, SyncInterval, SyncAlways} {
		b.Run("sync="+p.String(), func(b *testing.B) {
			l, err := Open(b.TempDir(), Options{Sync: p})
			if err != nil {
				b.Fatal(err)
			}
			defer l.Close()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := l.Append(payload, time.Now()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkRead(b *testing.B) {
	l, _ := Open(b.TempDir(), Options{Sync: SyncNever})
	defer l.Close()
	payload := bytes.Repeat([]byte("x"), 256)
	for i := 0; i < 10000; i++ {
		l.Append(payload, time.Now())
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := l.Read(uint64(i % 10000)); err != nil {
			b.Fatal(err)
		}
	}
}

// many goroutines appending to one log at once, which is what happens when
// lots of producers publish to the same topic
func BenchmarkAppendParallel(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 256)
	for _, p := range []SyncPolicy{SyncNever, SyncAlways} {
		b.Run("sync="+p.String(), func(b *testing.B) {
			l, err := Open(b.TempDir(), Options{Sync: p})
			if err != nil {
				b.Fatal(err)
			}
			defer l.Close()
			b.SetBytes(int64(len(payload)))
			b.SetParallelism(8) // 8 goroutines per core
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := l.Append(payload, time.Now()); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}

// with SyncAlways, every Append that returned has to be durable, also when
// lots of them share fsyncs
func TestGroupCommitConcurrent(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{Sync: SyncAlways})
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				off, err := l.Append([]byte("x"), time.Now())
				if err != nil {
					t.Error(err)
					return
				}
				l.gc.mu.Lock()
				synced := l.gc.synced
				l.gc.mu.Unlock()
				if synced <= off {
					t.Errorf("Append(%d) returned before it was synced (synced=%d)", off, synced)
				}
			}
		}()
	}
	wg.Wait()
	l.Close()
	l = mustOpen(t, dir, Options{})
	if l.NextOffset() != 800 {
		t.Fatalf("next = %d", l.NextOffset())
	}
}

func TestFsyncFailureStopsWrites(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{Sync: SyncAlways})
	appendN(t, l, 3)

	// the disk starts failing fsyncs
	orig := syncFile
	syncFile = func(*os.File) error { return syscall.EIO }
	if _, err := l.Append([]byte("x"), time.Now()); !errors.Is(err, syscall.EIO) {
		t.Fatalf("expected EIO, got %v", err)
	}
	// even once the disk "recovers", the log must not pretend all is well
	syncFile = orig
	_, err := l.Append([]byte("y"), time.Now())
	if err == nil || !strings.Contains(err.Error(), "refusing writes") {
		t.Fatalf("after a failed fsync writes must be refused, got %v", err)
	}
}

func TestWriteAtOffset(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{})
	ts := time.Unix(1700000000, 42)
	for off := uint64(0); off < 3; off++ {
		if err := l.WriteAtOffset(off, []byte(fmt.Sprintf("msg-%d", off)), ts); err != nil {
			t.Fatal(err)
		}
	}
	// a gap and a duplicate are both refused
	for _, bad := range []uint64{5, 1} {
		if err := l.WriteAtOffset(bad, []byte("x"), ts); !errors.Is(err, ErrWrongOffset) {
			t.Fatalf("WriteAtOffset(%d) = %v, want ErrWrongOffset", bad, err)
		}
	}
	checkAll(t, l, 0, 3)
	// the timestamp is kept as given, so a follower's copy matches the leader's exactly
	if r, _ := l.Read(1); !r.Time.Equal(ts) {
		t.Fatalf("time = %v, want %v", r.Time, ts)
	}
}

// DurableNext only moves once the fsync is done, and a reopened log counts
// everything it recovered as durable
func TestDurableNext(t *testing.T) {
	dir := t.TempDir()
	slow := make(chan struct{}, 1)
	var hold atomic.Bool
	l, err := Open(dir, Options{Sync: SyncAlways, SyncFunc: func(f *os.File) error {
		if hold.Load() {
			<-slow
		}
		return f.Sync()
	}})
	if err != nil {
		t.Fatal(err)
	}
	hold.Store(true)
	off, err := l.Write([]byte("a"), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if got := l.DurableNext(); got != 0 {
		t.Fatalf("durable before the fsync: %d", got)
	}
	done := make(chan error)
	go func() { done <- l.WaitDurable(off) }()
	time.Sleep(20 * time.Millisecond)
	if got := l.DurableNext(); got != 0 {
		t.Fatalf("durable while the fsync is still running: %d", got)
	}
	slow <- struct{}{}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := l.DurableNext(); got != 1 {
		t.Fatalf("after the fsync: %d", got)
	}
	hold.Store(false)
	l.Write([]byte("b"), time.Now()) // written, never waited for
	l.Close()

	l2, err := Open(dir, Options{Sync: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if got := l2.DurableNext(); got != 2 {
		t.Fatalf("reopened: durable next %d, want 2", got)
	}
}
