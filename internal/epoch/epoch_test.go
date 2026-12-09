package epoch

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMissingFileIsZero(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if got := s.Get(); got != (State{}) {
		t.Fatalf("got %v", got)
	}
}

func TestSetSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir)
	if err := s.Set(State{Epoch: 3, Role: Leader}); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := s2.Get(); got != (State{3, Leader}) {
		t.Fatalf("got %v", got)
	}
}

func TestRaiseOnlyGoesUp(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir)
	_ = s.Set(State{Epoch: 2, Role: Follower})
	if changed, _ := s.Raise(1); changed {
		t.Fatal("went down")
	}
	if changed, _ := s.Raise(2); changed {
		t.Fatal("same epoch counted as a change")
	}
	if changed, err := s.Raise(5); !changed || err != nil {
		t.Fatal(changed, err)
	}
	s2, _ := Open(dir)
	if got := s2.Get(); got != (State{5, Follower}) {
		t.Fatalf("role or epoch lost: %v", got)
	}
}

func TestGarbageFileIsAnError(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "epoch"), []byte("three leader\n"), 0o644)
	if _, err := Open(dir); err == nil {
		t.Fatal("expected an error")
	}
	os.WriteFile(filepath.Join(dir, "epoch"), []byte("3 boss\n"), 0o644)
	if _, err := Open(dir); err == nil {
		t.Fatal("expected an error for an unknown role")
	}
}
