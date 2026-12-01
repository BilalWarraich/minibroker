package offsets

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func valid(s string) bool { return s != "" && !strings.ContainsAny(s, "/.") || s == "orders.created" }

func TestCommitAndReopen(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir, valid)
	if _, ok, _ := s.Get("billing", "orders.created"); ok {
		t.Fatal("nothing committed yet")
	}
	if err := s.Commit("billing", "orders.created", 42); err != nil {
		t.Fatal(err)
	}

	s2, _ := Open(dir, valid) // fresh store, reads from disk
	v, ok, err := s2.Get("billing", "orders.created")
	if err != nil || !ok || v != 42 {
		t.Fatalf("got %d %v %v", v, ok, err)
	}
}

func TestCommitNeverGoesBack(t *testing.T) {
	s, _ := Open(t.TempDir(), valid)
	s.Commit("g", "orders.created", 10)
	s.Commit("g", "orders.created", 7) // late ack for an older message
	if v, _, _ := s.Get("g", "orders.created"); v != 10 {
		t.Fatalf("got %d, want 10", v)
	}
}

func TestNoTempFilesLeft(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir, valid)
	for i := uint64(1); i <= 20; i++ {
		s.Commit("g", "orders.created", i)
	}
	entries, _ := os.ReadDir(filepath.Join(dir, "g"))
	if len(entries) != 1 {
		t.Fatalf("expected just the offset file, got %v", entries)
	}
}

func TestBadNames(t *testing.T) {
	s, _ := Open(t.TempDir(), valid)
	if err := s.Commit("../evil", "orders.created", 1); !errors.Is(err, ErrBadName) {
		t.Fatalf("got %v", err)
	}
}
