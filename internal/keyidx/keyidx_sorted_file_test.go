package keyidx

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbutil"
)

// Build has DuckDB write the sorted records to a working file and reads the
// file back, so that a table's records are never all in memory as one result
// set. These pin what that adds: the file goes away however the build ends,
// and a key column named as one of the statement's own aliases is still the
// column.

func sortedFilesIn(t *testing.T, dir string) []string {
	t.Helper()
	found, err := filepath.Glob(filepath.Join(dir, "keyidx-sorted-*"))
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func TestBuild_sortedFileIsRemoved(t *testing.T) {
	prev := spillDir
	t.Cleanup(func() { spillDir = prev })
	spill := t.TempDir()
	spillDir = func(context.Context) string { return spill }

	base := writeBase(t, "SELECT (i * 7919 % 10007)::INTEGER AS id FROM range(10000) r(i) ORDER BY hash(i)", 1000)
	seen := 0
	blockHook = func() { seen += len(sortedFilesIn(t, spill)) }
	t.Cleanup(func() { blockHook = nil })
	checkIndex(t, base, []string{"id"})
	if seen == 0 {
		t.Fatal("no working file was in the spill directory while the index was written: the build did not read from one")
	}
	if left := sortedFilesIn(t, spill); len(left) != 0 {
		t.Fatalf("a finished build left %v", left)
	}

	// A build that fails while reading the file back.
	withNull := writeBase(t, "SELECT CASE WHEN i = 7000 THEN NULL ELSE i::INTEGER END AS id FROM range(10000) r(i)", 1000)
	if _, err := Build(context.Background(), withNull, []string{"id"}, duckdbutil.DefaultTuning()); err == nil || !strings.Contains(err.Error(), "holds NULL") {
		t.Fatalf("err = %v, want the NULL key refused", err)
	}
	if left := sortedFilesIn(t, spill); len(left) != 0 {
		t.Fatalf("a failed build left %v", left)
	}

	// A build cancelled between two blocks.
	ctx, cancel := context.WithCancel(context.Background())
	blockHook = cancel
	if _, err := Build(ctx, base, []string{"id"}, duckdbutil.DefaultTuning()); err == nil {
		t.Fatal("a cancelled build returned no error")
	}
	if left := sortedFilesIn(t, spill); len(left) != 0 {
		t.Fatalf("a cancelled build left %v", left)
	}
	if _, err := os.Stat(PathFor(base) + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("a cancelled build left its .tmp (%v)", err)
	}
}

func TestBuild_keyColumnsNamedAsTheAliases(t *testing.T) {
	base := writeBase(t, "SELECT (i % 7)::INTEGER AS rownum, (i % 5)::BIGINT AS k1, (i % 3)::INTEGER AS k0, i AS file_row FROM range(500) r(i) ORDER BY hash(i)", 100)
	checkIndex(t, base, []string{"k1", "rownum", "k0"})
}
