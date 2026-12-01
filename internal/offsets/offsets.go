// Package offsets remembers how far each consumer group got in each subject,
// so a consumer that disconnects (or crashes) picks up where it left off.
//
// The value stored is the next offset to deliver, so "acked offset 41" stores
// 42. One small file per (group, subject):
//
//	<dir>/<group>/<subject>    8 bytes: next offset, big endian
//
// Every commit replaces the file atomically: write a temp file, fsync it,
// rename it over the old one, fsync the directory. A crash at any point leaves
// either the old value or the new one, never half a file.
package offsets

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

var ErrBadName = errors.New("offsets: bad group or subject name")

type Store struct {
	dir string
	// valid is how names are checked. The broker passes its subject check in,
	// names become paths so this is what keeps them inside dir.
	valid func(string) bool

	mu    sync.Mutex
	cache map[string]uint64
}

func Open(dir string, valid func(string) bool) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Store{dir: dir, valid: valid, cache: make(map[string]uint64)}, nil
}

func (s *Store) path(group, subject string) (string, error) {
	if !s.valid(group) || !s.valid(subject) {
		return "", ErrBadName
	}
	return filepath.Join(s.dir, group, subject), nil
}

// Get returns the next offset the group should read, ok=false if the group has
// never committed anything for this subject.
func (s *Store) Get(group, subject string) (uint64, bool, error) {
	p, err := s.path(group, subject)
	if err != nil {
		return 0, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.cache[p]; ok {
		return v, true, nil
	}
	b, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if len(b) != 8 {
		return 0, false, fmt.Errorf("offsets: %s is %d bytes, expected 8", p, len(b))
	}
	v := binary.BigEndian.Uint64(b)
	s.cache[p] = v
	return v, true, nil
}

// Commit records that the group processed everything before next. Commits
// never move backwards: acks can arrive out of order and an old one mustn't
// undo a newer one.
func (s *Store) Commit(group, subject string, next uint64) error {
	p, err := s.path(group, subject)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.cache[p]; ok && next <= cur {
		return nil
	}
	if err := writeAtomic(p, next); err != nil {
		return err
	}
	s.cache[p] = next
	return nil
}

func writeAtomic(path string, v uint64) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // no-op once renamed

	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	if _, err := tmp.Write(b[:]); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	// rename is atomic on posix filesystems: readers see the old file or the new one
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync() // makes the rename itself survive a power cut
}
