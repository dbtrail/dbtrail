package views

import (
	"slices"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// viewFileLiterals is every absolute path a generated script names in a
// string literal, outside its comment lines, as the file it names
// (globLiteral undone): what the views read, from the views themselves.
func viewFileLiterals(t *testing.T, script string) []string {
	t.Helper()
	var out []string
	for line := range strings.SplitSeq(script, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "--") {
			continue
		}
		for i := 0; i < len(line); i++ {
			if line[i] != '\'' {
				continue
			}
			var lit strings.Builder
			j := i + 1
			for ; j < len(line); j++ {
				if line[j] == '\'' {
					if j+1 < len(line) && line[j+1] == '\'' {
						lit.WriteByte('\'')
						j++
						continue
					}
					break
				}
				lit.WriteByte(line[j])
			}
			i = j
			if s := lit.String(); strings.HasPrefix(s, "/") {
				out = append(out, unGlob(s))
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// unGlob undoes globLiteral.
func unGlob(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '[' && i+2 < len(s) && s[i+2] == ']' && strings.ContainsRune("[*?{", rune(s[i+1])) {
			b.WriteByte(s[i+1])
			i += 2
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// #3643: StateFiles names every file the pinned state view reads, in each
// shape writeStateBody writes one, read back out of the generated view: a
// shape that comes to read one more file fails here before a reader that
// remembers what the view found keeps answering after that file changed.
func TestStateFiles_matchTheView_3643(t *testing.T) {
	const dir = "/snap/2026-12-19T17-35-11Z/shop/"
	pair := func(seq int) baseline.TableDeltaFile {
		p, u := baseline.TableDeltaPaths(dir+"orders.parquet", seq)
		return baseline.TableDeltaFile{Seq: seq, SeqLo: seq, Posdel: p, Upserts: u}
	}
	resolved := baseline.TableDeltaFile{SeqLo: 0, Seq: 2, Posdel: "/snap/.resolved/x/shop/orders.000000-000002.posdel",
		Upserts: "/snap/.resolved/x/shop/orders.000000-000002.upserts"}
	table := func(name string, edit func(*BaselineTable)) BaselineTable {
		bt := BaselineTable{Schema: "shop", Table: name, Path: dir + name + ".parquet", SchemaKnown: true,
			Columns: []string{"id", "country"}, Text: []baseline.TextColumn{{Name: "country"}}}
		if edit != nil {
			edit(&bt)
		}
		return bt
	}
	for _, c := range []struct {
		name string
		t    BaselineTable
	}{
		{"the file alone", table("orders", nil)},
		{"a name with every glob character", table("o[r]*?{s}", nil)},
		{"a chain of one pair", table("orders", func(bt *BaselineTable) { bt.Delta, bt.DeltaFiles = true, []baseline.TableDeltaFile{pair(0)} })},
		{"a chain of one pair with no dead row", table("orders", func(bt *BaselineTable) {
			bt.Delta, bt.DeltaFiles, bt.DeltaNoDead = true, []baseline.TableDeltaFile{pair(0)}, true
		})},
		{"a chain of one pair with its dead rows in a range", table("orders", func(bt *BaselineTable) {
			bt.Delta, bt.DeltaFiles = true, []baseline.TableDeltaFile{pair(0)}
			bt.DeltaDeadRange = &baseline.TableDeltaDeadRange{Lo: 3, Hi: 9}
		})},
		{"a chain of three pairs", table("orders", func(bt *BaselineTable) {
			bt.Delta, bt.DeltaFiles = true, []baseline.TableDeltaFile{pair(0), pair(1), pair(2)}
		})},
		{"a chain read through its resolved pair", table("orders", func(bt *BaselineTable) {
			bt.Delta, bt.DeltaFiles, bt.DeltaResolved = true, []baseline.TableDeltaFile{pair(0), pair(1), pair(2)}, &resolved
		})},
		{"a tail over the file alone", table("orders", func(bt *BaselineTable) {
			bt.Tail = &TableTail{Paths: []string{"/tails/a.upserts", "/tails/b.upserts"}, PK: []string{"id"}}
		})},
		{"a tail over a chain", table("orders", func(bt *BaselineTable) {
			bt.Delta, bt.DeltaFiles = true, []baseline.TableDeltaFile{pair(0), pair(1)}
			bt.Tail = &TableTail{Paths: []string{"/tails/a.upserts"}, PK: []string{"id"}}
		})},
	} {
		t.Run(c.name, func(t *testing.T) {
			in := Input{Baselines: []BaselineTable{c.t}}
			files, ok := in.StateFiles(c.t)
			if !ok {
				t.Fatalf("StateFiles refused a pinned view that names its files")
			}
			script := Generate(in)
			if !strings.Contains(script, "CREATE OR REPLACE VIEW") {
				t.Fatalf("no view generated:\n%s", script)
			}
			got := slices.Clone(files)
			slices.Sort(got)
			if want := viewFileLiterals(t, script); !slices.Equal(got, want) {
				t.Errorf("StateFiles = %q\nthe view reads %q\n%s", got, want, script)
			}
		})
	}
}

// #3643: the views StateFiles does not answer for, so a reader reads again.
func TestStateFiles_refused_3643(t *testing.T) {
	plain := BaselineTable{Schema: "shop", Table: "orders", Path: "/snap/s/shop/orders.parquet", SchemaKnown: true}
	for _, c := range []struct {
		name   string
		in     Input
		edit   func(*BaselineTable)
		follow FollowMode
	}{
		{name: "a view that follows the newest snapshot", follow: FollowNewest},
		{name: "a view that follows the pointer", follow: FollowPointer},
		{name: "a chain not listed, read through a glob", edit: func(bt *BaselineTable) { bt.Delta = true }},
		{name: "a v0.83.0 pair", edit: func(bt *BaselineTable) {
			bt.Delta, bt.DeltaLegacy = true, true
		}},
		{name: "a table whose definition is not known", edit: func(bt *BaselineTable) { bt.SchemaKnown = false }},
		{name: "a file on S3", edit: func(bt *BaselineTable) { bt.Path = "s3://b/snap/s/shop/orders.parquet" }},
		{name: "a relative path", edit: func(bt *BaselineTable) { bt.Path = "snap/s/shop/orders.parquet" }},
		{name: "a tail on S3", edit: func(bt *BaselineTable) { bt.Tail = &TableTail{Paths: []string{"s3://b/t.upserts"}} }},
		{name: "a PostgreSQL file whose stored columns cannot be read", edit: func(bt *BaselineTable) { bt.PGTypedUnusable = "x" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			bt := plain
			if c.edit != nil {
				c.edit(&bt)
			}
			in := Input{Baselines: []BaselineTable{bt}, Follow: c.follow}
			if files, ok := in.StateFiles(bt); ok {
				t.Errorf("StateFiles = %q, want it refused", files)
			}
		})
	}
}
