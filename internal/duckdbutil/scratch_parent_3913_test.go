package duckdbutil

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// WithScratchParent moves a session's spill directory and the process's
// working files under the folder it names (#3913), in a directory only this
// process's user can enter; without it, or when the folder cannot take one,
// they stay where they were.

func TestWithScratchParent_sessionSpillsUnderTheFolder(t *testing.T) {
	parent := t.TempDir()
	ctx := WithScratchParent(context.Background(), parent)

	root := ScratchDirFor(ctx)
	if filepath.Dir(root) != parent {
		t.Fatalf("scratch dir %s is not directly under %s", root, parent)
	}
	if fi, err := os.Stat(root); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("scratch dir %s: %v, mode %v, want 0700", root, err, fi.Mode().Perm())
	}
	if again := ScratchDirFor(ctx); again != root {
		t.Fatalf("second call made another directory: %s, then %s", root, again)
	}

	db := openDuckDB(t)
	SetTempDirectory(ctx, db)
	if got := currentSetting(t, db, "temp_directory"); filepath.Dir(got) != root {
		t.Fatalf("session spills at %s, want a directory under %s", got, root)
	}
	// Two sessions never share one (#2387).
	db2 := openDuckDB(t)
	SetTempDirectory(ctx, db2)
	if a, b := currentSetting(t, db, "temp_directory"), currentSetting(t, db2, "temp_directory"); a == b {
		t.Fatalf("two sessions spill into %s", a)
	}
}

func TestWithScratchParent_withoutOneNothingChanges(t *testing.T) {
	if got := WithScratchParent(context.Background(), ""); got != context.Background() {
		t.Fatal("an empty folder changed the context")
	}
	if got, want := ScratchDirFor(context.Background()), ScratchDir(); got != want {
		t.Fatalf("ScratchDirFor = %s, want ScratchDir %s", got, want)
	}
	db := openDuckDB(t)
	SetTempDirectory(context.Background(), db)
	if got := currentSetting(t, db, "temp_directory"); filepath.Dir(got) != ScratchDir() {
		t.Fatalf("session spills at %s, want under %s", got, ScratchDir())
	}
}

// A folder that cannot take the directory (it does not exist) is not an
// error: the work goes where it went before.
func TestWithScratchParent_unusableFolderFallsBack(t *testing.T) {
	ctx := WithScratchParent(context.Background(), filepath.Join(t.TempDir(), "not", "there"))
	if got, want := ScratchDirFor(ctx), ScratchDir(); got != want {
		t.Fatalf("ScratchDirFor = %s, want the fallback %s", got, want)
	}
	db := openDuckDB(t)
	SetTempDirectory(ctx, db)
	if got := currentSetting(t, db, "temp_directory"); filepath.Dir(got) != ScratchDir() {
		t.Fatalf("session spills at %s, want under %s", got, ScratchDir())
	}
}

// What a killed process of this host left in the folder is removed when
// this process makes its own; another host's is not.
func TestWithScratchParent_removesDeadDirectories(t *testing.T) {
	parent := t.TempDir()
	dead := filepath.Join(parent, fmt.Sprintf("%s%s-%d-abc", spillDirPrefix, spillHost(), 2147483646))
	other := filepath.Join(parent, spillDirPrefix+"some-other-host-12-abc")
	keep := filepath.Join(parent, "dump-of-a-read")
	for _, d := range []string{dead, other, keep} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	root := ScratchDirFor(WithScratchParent(context.Background(), parent))
	if !strings.HasPrefix(root, parent) {
		t.Fatalf("scratch dir %s not under %s", root, parent)
	}
	if _, err := os.Stat(dead); !os.IsNotExist(err) {
		t.Errorf("the dead process's directory is still there: %v", err)
	}
	for _, d := range []string{other, keep} {
		if _, err := os.Stat(d); err != nil {
			t.Errorf("%s was removed: %v", d, err)
		}
	}
}

// The directory is made again if something removed it (a sweep of the
// working folder, an operator).
func TestWithScratchParent_remadeAfterRemoval(t *testing.T) {
	ctx := WithScratchParent(context.Background(), t.TempDir())
	first := ScratchDirFor(ctx)
	if err := os.RemoveAll(first); err != nil {
		t.Fatal(err)
	}
	second := ScratchDirFor(ctx)
	if _, err := os.Stat(second); err != nil {
		t.Fatalf("scratch dir after removal: %v", err)
	}
}

// A run that held the folder leaves nothing of its own there when it ends;
// the directory stays while another run still holds the folder, and while
// it has anything in it.
func TestHoldScratchParent_removedWhenTheLastRunEnds(t *testing.T) {
	parent := t.TempDir()
	ctx := WithScratchParent(context.Background(), parent)

	first, second := HoldScratchParent(parent), HoldScratchParent(parent)
	root := ScratchDirFor(ctx)
	first()
	first() // a second call of the same release does nothing
	if _, err := os.Stat(root); err != nil {
		t.Fatalf("removed while another run holds the folder: %v", err)
	}
	second()
	if left, _ := os.ReadDir(parent); len(left) != 0 {
		t.Fatalf("the folder keeps %d entries after the last run", len(left))
	}

	// With something in it, it is left alone, and found again.
	release := HoldScratchParent(parent)
	root = ScratchDirFor(ctx)
	if err := os.WriteFile(filepath.Join(root, "in-use"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	release()
	if _, err := os.Stat(filepath.Join(root, "in-use")); err != nil {
		t.Fatalf("a directory with a file in it was removed: %v", err)
	}
	if again := ScratchDirFor(ctx); again != root {
		t.Fatalf("after a release that removed nothing: %s, want the same directory %s", again, root)
	}
}
