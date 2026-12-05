package console

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/dbtrail/dbtrail/internal/views"
)

// sameFileChainSource is a PostgreSQL-like source for pgSameFloorStands: it
// says two files never descend from one read, so only the file rule can make
// a tail stand.
type sameFileChainSource struct{ tailSource }

func (sameFileChainSource) KeepsChainOver(old, t views.BaselineTable) bool { return false }

// sameFileOtherSource is any other source (MySQL's): no KeepsChainOver.
type sameFileOtherSource struct{ tailSource }

// A tail read over one file stands for a newer snapshot at the same floor
// when that snapshot's file is the same file, by the identity recorded with
// the tail, whatever became of the older snapshot's name; never for another
// file, a missing one, a tail with no identity, or a source that is not
// PostgreSQL's.
func TestPGSameFloorStands_sameFile(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	first := write("snap1/public/item.parquet", "rows")
	linked := filepath.Join(dir, "snap2", "public", "item.parquet")
	if err := os.MkdirAll(filepath.Dir(linked), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(first, linked); err != nil {
		t.Fatal(err)
	}
	copied := write("snap3/public/item.parquet", "rows")
	pg := &tailKeeper{src: sameFileChainSource{}}
	other := &tailKeeper{src: sameFileOtherSource{}}
	table := func(p string) views.BaselineTable {
		return views.BaselineTable{Schema: "public", Table: "item", Path: p}
	}
	recorded := pg.pgFileOf(table(first))
	if recorded == "" {
		t.Fatal("no identity for a regular file")
	}
	if got := other.pgFileOf(table(first)); got != "" {
		t.Fatalf("another source's tail recorded an identity: %q", got)
	}
	floor := tailFloor{}
	for _, c := range []struct {
		name string
		k    *tailKeeper
		file string
		to   string
		want bool
	}{
		{"the same file under the newer snapshot's name", pg, recorded, linked, true},
		{"the same name", pg, recorded, first, true},
		{"a copy with the same bytes", pg, recorded, copied, false},
		{"a newer name with no file", pg, recorded, filepath.Join(dir, "missing.parquet"), false},
		{"no identity recorded, and the newer file missing", pg, "", filepath.Join(dir, "missing.parquet"), false},
		{"no identity recorded", pg, "", linked, false},
		{"not a PostgreSQL source", other, recorded, linked, false},
	} {
		e := &tailEntry{table: table(first), pgFile: c.file}
		if got := c.k.pgSameFloorStands(e, table(c.to), floor); got != c.want {
			t.Errorf("%s: pgSameFloorStands = %v, want %v", c.name, got, c.want)
		}
	}
	// The older snapshot's name removed (its folder cleaned up): the file
	// lives on through the newer link, and the recorded identity still says
	// it is the same.
	if err := os.Remove(first); err != nil {
		t.Fatal(err)
	}
	if !pg.pgSameFloorStands(&tailEntry{table: table(first), pgFile: recorded}, table(linked), floor) {
		t.Error("the older name removed: the tail no longer stands for the same file")
	}
}
