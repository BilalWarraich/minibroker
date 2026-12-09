// Package epoch stores which "term" of leadership a data dir belongs to.
//
// Every time a follower is promoted to leader the epoch goes up by one. Followers
// remember the highest epoch they've seen and the leader refuses followers
// that have seen a newer one than its own, which is how an old leader coming
// back after a failover gets fenced off: nobody follows it, so with acks=all
// it can't acknowledge anything.
//
// The file is one line, "<epoch> <role>", replaced atomically like the
// consumer offsets (temp file, fsync, rename, fsync the dir).
package epoch

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const (
	Leader   = "leader"
	Follower = "follower"
)

type State struct {
	Epoch uint64
	Role  string // Leader, Follower, or "" for a data dir from before epochs existed
}

func (s State) String() string { return fmt.Sprintf("epoch %d (%s)", s.Epoch, s.Role) }

type Store struct {
	path string

	mu sync.Mutex
	st State
}

// Open reads <dir>/epoch. A missing file is epoch 0 with no role.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{path: filepath.Join(dir, "epoch")}
	b, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	var st State
	if _, err := fmt.Sscanf(strings.TrimSpace(string(b)), "%d %s", &st.Epoch, &st.Role); err != nil {
		return nil, fmt.Errorf("epoch: can't parse %s: %q", s.path, b)
	}
	if st.Role != Leader && st.Role != Follower {
		return nil, fmt.Errorf("epoch: unknown role %q in %s", st.Role, s.path)
	}
	s.st = st
	return s, nil
}

func (s *Store) Get() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st
}

func (s *Store) Set(st State) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := write(s.path, st); err != nil {
		return err
	}
	s.st = st
	return nil
}

// Raise is for followers: adopt the leader's epoch if it's newer. Epochs
// never go down. Returns whether anything changed.
func (s *Store) Raise(e uint64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e <= s.st.Epoch {
		return false, nil
	}
	st := State{Epoch: e, Role: s.st.Role}
	if err := write(s.path, st); err != nil {
		return false, err
	}
	s.st = st
	return true, nil
}

func write(path string, st State) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".epoch-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := fmt.Fprintf(tmp, "%d %s\n", st.Epoch, st.Role); err != nil {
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
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
