package reconstruct

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/query"
)

// pgPairTestChanges is a window's changes over a table (id, note): rows,
// deletions, a change with no row after it, a NULL, an empty value, a value
// over two lines, a key with a pipe, and keys whose text sorts unlike
// their number.
func pgPairTestChanges() map[string]*query.ResultRow {
	m := map[string]*query.ResultRow{}
	put := func(k string, note any) {
		m[k] = &query.ResultRow{EventType: event.EventUpdate, PKValues: k, RowAfter: map[string]any{"id": k, "note": note}}
	}
	for i := range 300 {
		k := fmt.Sprint(i)
		switch i % 7 {
		case 0:
			m[k] = &query.ResultRow{EventType: event.EventDelete, PKValues: k}
		case 1:
			m[k] = &query.ResultRow{EventType: event.EventUpdate, PKValues: k}
		case 2:
			put(k, nil)
		case 3:
			put(k, "")
		case 4:
			put(k, "two\nlines")
		default:
			put(k, fmt.Sprintf("n%d é", i))
		}
	}
	m[`x\|y`] = &query.ResultRow{EventType: event.EventInsert, PKValues: `x\|y`, RowAfter: map[string]any{"id": "x|y", "note": "piped"}}
	return m
}

// pgPairSpillOf writes changes to disk as a fold over its budget does, limit
// keys a pass.
func pgPairSpillOf(t *testing.T, changes map[string]*query.ResultRow, limit int64) *changeSpill {
	t.Helper()
	s, err := newChangeSpill(limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.remove() })
	if err := s.drain(changes); err != nil {
		t.Fatal(err)
	}
	if err := s.finish(); err != nil {
		t.Fatal(err)
	}
	return s
}

func collectPGPairChanges(t *testing.T, c *pgPairChanges) []pgdelta.Change {
	t.Helper()
	var out []pgdelta.Change
	if err := c.each(func(ch pgdelta.Change) error {
		out = append(out, ch)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// A fold written to disk gives a pair the same keys, the same deletions and
// the same rows, in the same order, as the fold held in memory: the pair
// written from either is the same pair.
func TestPGPairChanges_spilledAsInMemory(t *testing.T) {
	cols := []string{"id", "note"}
	changes := pgPairTestChanges()
	mem := pgPairChangesInMemory(changes, cols, nil)
	s := pgPairSpillOf(t, pgPairTestChanges(), 40)
	passes := 0
	disk, err := pgPairChangesFromSpill(context.Background(), s, cols, func(map[string]*query.ResultRow) error {
		passes++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer disk.close()
	if passes < 2 || len(disk.runs) != passes {
		t.Fatalf("%d passes and %d sorted files; want several, one file each", passes, len(disk.runs))
	}
	if len(mem.keys) != len(changes) || !reflect.DeepEqual(mem.keys, disk.keys) || !reflect.DeepEqual(mem.del, disk.del) {
		t.Fatalf("keys or deletions differ:\nmemory %v %v\ndisk   %v %v", mem.keys, mem.del, disk.keys, disk.del)
	}
	want, got := collectPGPairChanges(t, mem), collectPGPairChanges(t, disk)
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("the changes differ:\nmemory %v\ndisk   %v", want, got)
	}
	// Read twice, as a pair whose write is retried would.
	if again := collectPGPairChanges(t, disk); !reflect.DeepEqual(want, again) {
		t.Fatal("the changes read a second time differ")
	}
	runs := disk.runs
	disk.close()
	for _, r := range runs {
		if _, err := os.Stat(r); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s is still there after close: %v", r, err)
		}
	}
}

// The check the merge runs on each pass of a spilled fold runs on each one
// here too, and its refusal is the result.
func TestPGPairChanges_spilledPassesAreChecked(t *testing.T) {
	s := pgPairSpillOf(t, pgPairTestChanges(), 40)
	refusal := errors.New("a column added after the file")
	calls := 0
	_, err := pgPairChangesFromSpill(context.Background(), s, []string{"id", "note"}, func(m map[string]*query.ResultRow) error {
		if calls++; calls == 2 {
			return refusal
		}
		return nil
	})
	if !errors.Is(err, refusal) {
		t.Fatalf("got %v, want the second pass's refusal", err)
	}
	// What the failed read wrote is removed.
	entries, rerr := os.ReadDir(s.dir)
	if rerr != nil {
		t.Fatal(rerr)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "pgpair-") {
			t.Fatalf("%s left in %s", e.Name(), s.dir)
		}
	}
}

// A row with no value for a column of the file is refused, from disk as
// from memory.
func TestPGPairChanges_spilledRowMissingAColumn(t *testing.T) {
	changes := map[string]*query.ResultRow{"1": {EventType: event.EventInsert, PKValues: "1", RowAfter: map[string]any{"id": "1"}}}
	s := pgPairSpillOf(t, changes, 0)
	_, err := pgPairChangesFromSpill(context.Background(), s, []string{"id", "note"}, nil)
	if err == nil || !strings.Contains(err.Error(), "has no column note") {
		t.Fatalf("got %v, want the missing column", err)
	}
}

// A sorted file cut short is an error, never a pair missing its last rows:
// cut inside a row, and cut between two rows, which reads as a whole file.
func TestPGPairChanges_sortedFileCutShort(t *testing.T) {
	cols := []string{"id", "note"}
	for _, between := range []bool{false, true} {
		t.Run(fmt.Sprintf("between rows %v", between), func(t *testing.T) {
			s := pgPairSpillOf(t, pgPairTestChanges(), 40)
			disk, err := pgPairChangesFromSpill(context.Background(), s, cols, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer disk.close()
			// The file that holds the window's last key: what it loses is
			// the end of the changes, which no later row stands after.
			var run string
			for _, r := range disk.runs {
				if err := mergePGRuns([]string{r}, len(cols), func(c pgdelta.Change) error {
					if c.Key == disk.keys[len(disk.keys)-1] {
						run = r
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			fi, err := os.Stat(run)
			if err != nil {
				t.Fatal(err)
			}
			cut := fi.Size() - 1
			if between {
				// The file less its last row: what it would be had the
				// write stopped there.
				var last pgdelta.Change
				if err := mergePGRuns([]string{run}, len(cols), func(c pgdelta.Change) error { last = c; return nil }); err != nil {
					t.Fatal(err)
				}
				f, err := os.CreateTemp(t.TempDir(), "row")
				if err != nil {
					t.Fatal(err)
				}
				w := bufio.NewWriter(f)
				if err := writePGRunChange(w, last); err != nil || w.Flush() != nil {
					t.Fatal(err)
				}
				st, _ := f.Stat()
				f.Close()
				cut = fi.Size() - st.Size()
			}
			if err := os.Truncate(run, cut); err != nil {
				t.Fatal(err)
			}
			if err := disk.each(func(pgdelta.Change) error { return nil }); err == nil {
				t.Fatal("a sorted file cut short was read as whole")
			}
		})
	}
}
