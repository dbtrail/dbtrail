package console

import (
	"os"
	"testing"
	"time"
)

// #3585: a router reports itself not ready when the files it follows were
// not read in full lately. FollowedFilesReadAt moves with a good reading of
// both files, and does not move while either cannot be read.
func TestFollowedFilesReadAt_3585(t *testing.T) {
	_, srv, _, portFile := followerServer(t)
	if !srv.FollowedFilesReadAt().IsZero() {
		t.Fatal("read before any reading")
	}
	srv.RefreshFollowedFiles()
	first := srv.FollowedFilesReadAt()
	if first.IsZero() {
		t.Fatal("a good reading of both files left no time")
	}

	// The registry cannot be read: the time stays.
	path := srv.cm.reg.path
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("servers: [\n\t{{{"), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	srv.RefreshFollowedFiles()
	if got := srv.FollowedFilesReadAt(); !got.Equal(first) {
		t.Fatalf("an unreadable registry moved the time to %v", got)
	}
	if err := os.WriteFile(path, good, 0o600); err != nil {
		t.Fatal(err)
	}

	// The port's setting cannot be read: the time stays too.
	if err := os.WriteFile(portFile, []byte("enabled: [\n{{{"), 0o600); err != nil {
		t.Fatal(err)
	}
	srv.RefreshFollowedFiles()
	if got := srv.FollowedFilesReadAt(); !got.Equal(first) {
		t.Fatalf("an unreadable port setting moved the time to %v", got)
	}

	// Both readable again: it moves.
	if err := os.Remove(portFile); err != nil {
		t.Fatal(err)
	}
	srv.RefreshFollowedFiles()
	if got := srv.FollowedFilesReadAt(); !got.After(first) {
		t.Fatalf("a good reading after the trouble left the time at %v (first %v)", got, first)
	}
}
