package reconstruct

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

// Erased rows leave every kept file, and none written later has them again
// from the history. The same key deleted once more after that is another row.
func TestEraseKeptRows_3935(t *testing.T) {
	ctx, root := context.Background(), t.TempDir()
	at := func(sec int) time.Time { return foldBase.Add(time.Duration(sec) * time.Second) }
	commit := func(sec int, rows ...query.ResultRow) {
		t.Helper()
		snap := snapshotdir.Name(at(sec))
		stage3935(t, root, snap, rows)
		if _, err := CommitKeptRows(ctx, root, snap); err != nil {
			t.Fatal(err)
		}
	}
	ids := func() string {
		t.Helper()
		var out []string
		for _, r := range readKept3935(t, root) {
			out = append(out, r.v)
		}
		return strings.Join(out, " ")
	}
	commit(100, deleteEvent3935(1, 50, 1, "a"), deleteEvent3935(2, 51, 2, "b"))
	commit(200, deleteEvent3935(3, 150, 3, "b"))
	commit(300, deleteEvent3935(4, 250, 4, "d"), deleteEvent3935(5, 251, 5, "e"))

	for _, bad := range []KeptErase{{}, {Keys: []string{"1"}, Match: map[string]string{"v": "a"}},
		{Match: map[string]string{"nope": "a"}}, {Match: map[string]string{"bintrail_pk": "1"}}} {
		if _, err := EraseKeptRows(ctx, root, "mydb", "orders", bad, false); !errors.Is(err, ErrKeptEraseInput) {
			t.Errorf("%+v: %v, want it refused", bad, err)
		}
	}
	// A value with a quote is a value.
	if n, err := EraseKeptRows(ctx, root, "mydb", "orders", KeptErase{Match: map[string]string{"v": "' OR 1=1 --"}}, false); err != nil || n != 0 {
		t.Fatalf("a value nothing has: %d, %v", n, err)
	}
	byValue := KeptErase{Match: map[string]string{"V": "b"}}
	if n, err := EraseKeptRows(ctx, root, "mydb", "orders", byValue, true); err != nil || n != 2 {
		t.Fatalf("count: %d, %v; want 2", n, err)
	}
	if got := ids(); got != "a b b d e" {
		t.Fatalf("counting changed the rows: %s", got)
	}
	if n, err := EraseKeptRows(ctx, root, "mydb", "orders", byValue, false); err != nil || n != 2 {
		t.Fatalf("erase: %d, %v; want 2", n, err)
	}
	// Key 9 has no kept row yet.
	if n, err := EraseKeptRows(ctx, root, "mydb", "orders", KeptErase{Keys: []string{"5", "9"}}, false); err != nil || n != 1 {
		t.Fatalf("erase by key: %d, %v; want 1", n, err)
	}
	if got := ids(); got != "a d" {
		t.Fatalf("kept rows after the erase: %s", got)
	}
	dir := baseline.KeptTableDir(root, "mydb", "orders")
	list, err := os.ReadFile(filepath.Join(dir, baseline.KeptErasedFileName))
	if err != nil || strings.Count(string(list), "\n") != 4 {
		t.Fatalf("the list of erased keys: %q, %v", list, err)
	}
	names, err := baseline.KeptFileNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, replaced := baseline.CurrentKeptFiles(names); len(names) != 2 || len(replaced) != 0 {
		t.Fatalf("files %v, of them replaced %v; want the two with rows left", names, replaced)
	}

	// The history has the erased deletes still: neither a refresh nor a step
	// of the older rows brings them back. Key 2 deleted again is kept.
	later := deleteEvent3935(20, 0, 2, "b again")
	later.EventTimestamp = time.Now().Add(time.Hour)
	commit(400, deleteEvent3935(3, 150, 3, "b"), deleteEvent3935(6, 350, 9, "nine"), later)
	commit(500, deleteEvent3935(5, 251, 5, "e"))
	if got := ids(); got != "a b again d" {
		t.Fatalf("kept rows after the history was read again: %s", got)
	}
}
