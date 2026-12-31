package reconstruct

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

// A file of older rows never gets a name that says it is replaced (inside
// what a joined file covers) or removed.
func TestKeptFillName_3935(t *testing.T) {
	start := time.Date(2026, 1, 5, 10, 0, 0, 0, time.UTC)
	name := func(d time.Duration) string { return snapshotdir.Name(start.Add(d)) }
	for _, c := range []struct {
		title, want    string
		files, removed []string
	}{
		{title: "no files", want: name(0)},
		{title: "newer files only", want: name(0), files: []string{name(time.Hour) + ".kept"}},
		{title: "the same name", want: name(-time.Second), files: []string{name(0) + ".kept"}},
		{title: "a joined file around it", want: name(-time.Hour - time.Second),
			files: []string{name(-time.Hour) + "_" + name(time.Hour) + ".kept", name(2*time.Hour) + ".kept"}},
		{title: "a file written again", want: name(-time.Second), files: []string{name(0) + "~" + name(time.Hour) + ".kept"}},
		{title: "a removed file", want: name(-time.Minute - time.Second), removed: []string{name(-time.Minute) + ".kept"}},
	} {
		dir := t.TempDir()
		for _, f := range c.files {
			if err := os.WriteFile(filepath.Join(dir, f), nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if len(c.removed) > 0 {
			if err := os.WriteFile(filepath.Join(dir, baseline.KeptRemovedFileName), []byte(strings.Join(c.removed, "\n")+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		got, err := keptFillName(dir, start)
		if err != nil || got != c.want {
			t.Errorf("%s: %q, %v; want %q", c.title, got, err, c.want)
		}
		names := append([]string{got + ".kept"}, c.files...)
		current, _ := baseline.CurrentKeptFiles(names)
		if !strings.Contains(strings.Join(current, " ")+" ", got+".kept ") {
			t.Errorf("%s: %s counts as replaced among %v", c.title, got, names)
		}
	}
}

// A step's rows go beside the kept ones, one row per key whatever the ages:
// a key kept by a later delete stays as it is, one that an older file has
// from an earlier delete is taken out of it, and the record reaches back to
// the step's start. A table whose columns changed meanwhile moves nothing.
func TestCommitKeptFill_3935(t *testing.T) {
	root := t.TempDir()
	at := func(sec int) time.Time { return foldBase.Add(time.Duration(sec) * time.Second) }
	commit := func(snap string, rows ...query.ResultRow) {
		t.Helper()
		stage3935(t, root, snap, rows)
		if _, err := CommitKeptRows(context.Background(), root, snap); err != nil {
			t.Fatal(err)
		}
	}
	// From before a gap: 1 and 2. After it: 3.
	commit(snapshotdir.Name(at(100)), deleteEvent3935(1, 50, 1, "old"), deleteEvent3935(2, 51, 2, "old"))
	commit(snapshotdir.Name(at(400)), deleteEvent3935(9, 350, 3, "new"))
	from := at(300)
	if err := baseline.WriteKeptCoverage(root, baseline.KeptCoverage{From: from, Through: at(400), Mark: "m"}); err != nil {
		t.Fatal(err)
	}
	fill := func(created string, rows ...query.ResultRow) (int64, error) {
		t.Helper()
		work := filepath.Join(baseline.KeptRoot(root), baseline.KeptFillingDirName)
		sink := newKeptSink(work, "mydb", "orders", keptCreate3935, []metadata.ColumnMeta{{Name: "id"}})
		sink.seq = keptHistorySeq
		for i := range rows {
			if err := sink.add(&rows[i]); err != nil {
				t.Fatal(err)
			}
		}
		// A rename the older files got with the refresh that saw it.
		sink.renamedBefore = []renamedColumn{{From: "v", To: "w"}}
		if err := sink.close(); err != nil {
			t.Fatal(err)
		}
		return commitKeptFill(context.Background(), root, work, at(100), from, map[string]string{"mydb.orders": created})
	}
	page := []query.ResultRow{deleteEvent3935(4, 150, 1, "again"), deleteEvent3935(5, 151, 3, "before"), deleteEvent3935(6, 152, 4, "gap")}
	if _, err := fill("another table", page...); err == nil {
		t.Fatal("rows of a table that has other columns now were moved")
	}
	if cov, _ := baseline.ReadKeptCoverage(root); !cov.From.Equal(from) {
		t.Fatalf("the record moved to %v with nothing kept", cov.From)
	}
	n, err := fill("", page...)
	if err != nil || n != 2 {
		t.Fatalf("commitKeptFill = %d, %v; want 2 rows", n, err)
	}
	names, err := baseline.KeptFileNames(baseline.KeptTableDir(root, "mydb", "orders"))
	if err != nil {
		t.Fatal(err)
	}
	if _, replaced := baseline.CurrentKeptFiles(names); len(replaced) != 0 {
		t.Fatalf("files count as replaced: %v of %v", replaced, names)
	}
	want := []keptRow3935{{1, "again", at(150).Unix()}, {2, "old", at(51).Unix()}, {3, "new", at(350).Unix()}, {4, "gap", at(152).Unix()}}
	if got := readKept3935(t, root); !slices.Equal(got, want) {
		t.Fatalf("kept rows: %+v\nwant %+v", got, want)
	}
	cov, err := baseline.ReadKeptCoverage(root)
	if err != nil || !cov.From.Equal(at(100)) || !cov.Through.Equal(at(400)) || cov.Mark != "m" {
		t.Fatalf("the record after the step: %+v, %v", cov, err)
	}
	if _, err := fill(""); err == nil {
		t.Fatal("a step whose record started again meanwhile was accepted")
	}
}
