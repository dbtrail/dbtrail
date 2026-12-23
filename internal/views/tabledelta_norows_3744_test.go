package views

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// #3744: a pinned view over one pair that holds no row reads the table's
// file alone. The UNION ALL with an upserts file of no row added nothing and
// kept DuckDB from answering a count(*) from the file's footer. unionMark is
// that union in the generated SQL.
const unionMark = "UNION ALL"

// writePairOf writes pair 0 beside base with the columns of createSQL, no
// dead row and no upsert.
func writePairOf(t *testing.T, base, createSQL string) {
	t.Helper()
	cols, err := baseline.ParseSchemaText(createSQL)
	if err != nil {
		t.Fatal(err)
	}
	if err := baseline.WriteTableDeltaPair(base, 0, cols, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
}

// failsAsReplaced runs q over the views and wants the statement to fail the
// way a pair replaced under the view does.
func failsAsReplaced(t *testing.T, sqlText, q string) {
	t.Helper()
	db := execViews(t, sqlText)
	rows, err := db.Query(q)
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		rows.Close()
	}
	if err == nil || !strings.Contains(err.Error(), baseline.TableDeltaPosdelChangedError) {
		t.Fatalf("%s read on over a pair that gained a row: err = %v", q, err)
	}
}

// TestStateView_pairWithoutRowsReadsTheTableFileAlone: only a pair with no
// row in either file drops the union, and the view without it returns the
// rows of the view with it.
func TestStateView_pairWithoutRowsReadsTheTableFileAlone(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	cases := []struct {
		name      string
		dead      []int64
		upserts   [][3]string
		wantUnion bool
		want      []string
	}{
		{"the empty pair that starts a chain", nil, nil, false, []string{"1=a", "2=b", "3=c"}},
		{"one insert", nil, [][3]string{{"9", "new", "u"}}, true, []string{"1=a", "2=b", "3=c", "9=new"}},
		{"a tombstone alone", nil, [][3]string{{"7", "", "d"}}, true, []string{"1=a", "2=b", "3=c"}},
		{"a dead row and no upsert (a delete)", []int64{1}, [][3]string{{"2", "", "d"}}, true, []string{"1=a", "3=c"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			base := writeSnapshot(t, root, stamp, true, "a", "b", "c")
			writeDeltaPair(t, base, 0, c.dead, c.upserts)
			tables := onePairTables(base)
			sqlText := generatePinnedMarked(t, root, tables, true)
			if got := tables[0].DeltaNoRows; got == c.wantUnion {
				t.Fatalf("DeltaNoRows = %v", got)
			}
			if got := strings.Contains(sqlText, unionMark); got != c.wantUnion {
				t.Fatalf("the view reads through the union = %v, want %v\n%s", got, c.wantUnion, sqlText)
			}
			got := stateRows(t, sqlText)
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("state view = %v, want %v", got, c.want)
			}
			if before := stateRows(t, generatePinnedMarked(t, root, onePairTables(base), false)); !reflect.DeepEqual(got, before) {
				t.Fatalf("rows changed: %v with the mark, %v without", got, before)
			}
			var n int
			if err := execViews(t, sqlText).QueryRow(`SELECT count(*) FROM shop.orders`).Scan(&n); err != nil || n != len(c.want) {
				t.Fatalf("count(*) = %d, %v; want %d", n, err, len(c.want))
			}
		})
	}
}

// TestStateView_emptyUpsertsOfAnotherShapeKeepTheUnion: an upserts file with
// no row still gives the state its columns through the union. One that has a
// column the table's file lacks, or one of another type, is not a pair that
// adds nothing, and the view over it must be the one it was.
func TestStateView_emptyUpsertsOfAnotherShapeKeepTheUnion(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	cases := []struct{ name, create string }{
		{"a column the file lacks", "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  `note` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"},
		{"a column of another type", "CREATE TABLE `orders` (\n  `id` bigint NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			base := writeSnapshot(t, root, stamp, true, "a", "b", "c")
			writePairOf(t, base, c.create)
			tables := onePairTables(base)
			sqlText := generatePinnedMarked(t, root, tables, true)
			if !tables[0].DeltaNoDead {
				t.Fatal("the case needs a pair with an empty posdel")
			}
			if tables[0].DeltaNoRows || !strings.Contains(sqlText, unionMark) {
				t.Fatalf("the view dropped the union (DeltaNoRows=%v)\n%s", tables[0].DeltaNoRows, sqlText)
			}
		})
	}
	// The control: the same writer with the file's own columns is marked.
	root := t.TempDir()
	base := writeSnapshot(t, root, stamp, true, "a", "b", "c")
	writePairOf(t, base, "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n")
	tables := onePairTables(base)
	generatePinnedMarked(t, root, tables, true)
	if !tables[0].DeltaNoRows {
		t.Fatal("a pair of the file's own columns with no row was not marked")
	}
}

// TestStateView_pairReplacedAfterTheNoRowsMarkFailsTheStatement: either file
// of the pair gains a row under the same name after the view was generated.
// The view reads the table's file alone, so it must fail, whatever the
// statement asks of it, and not show the table as it was.
func TestStateView_pairReplacedAfterTheNoRowsMarkFailsTheStatement(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	cases := []struct {
		name    string
		dead    []int64
		upserts [][3]string
	}{
		{"the upserts gain a row", nil, [][3]string{{"9", "new", "u"}}},
		{"the upserts gain a tombstone", nil, [][3]string{{"7", "", "d"}}},
		{"both gain a row", []int64{0}, [][3]string{{"1", "changed", "u"}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			base := writeSnapshot(t, root, stamp, true, "a", "b", "c")
			writeDeltaPair(t, base, 0, nil, nil)
			tables := onePairTables(base)
			sqlText := generatePinnedMarked(t, root, tables, true)
			if !tables[0].DeltaNoRows || strings.Contains(sqlText, unionMark) {
				t.Fatalf("the case needs a view generated without the union\n%s", sqlText)
			}
			writeDeltaPair(t, base, 0, c.dead, c.upserts)
			for _, q := range []string{
				`SELECT id::VARCHAR || '=' || status FROM shop.orders ORDER BY id`,
				`SELECT count(*) FROM shop.orders`,
				`SELECT id FROM shop.orders LIMIT 1`,
				`SELECT id FROM shop.orders WHERE id = 2`,
				`SELECT count(*) FROM shop.orders WHERE id > 100`,
			} {
				failsAsReplaced(t, sqlText, q)
			}
		})
	}
}

// TestStateView_posdelAloneReplacedAfterTheNoRowsMarkFailsTheStatement: the
// posdel gains a row and the upserts stay empty (a file written by hand: no
// writer of a pair deletes a row without its tombstone). The view checks the
// two files apart, so this fails too.
func TestStateView_posdelAloneReplacedAfterTheNoRowsMarkFailsTheStatement(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	root := t.TempDir()
	base := writeSnapshot(t, root, stamp, true, "a", "b", "c")
	writeDeltaPair(t, base, 0, nil, nil)
	tables := onePairTables(base)
	sqlText := generatePinnedMarked(t, root, tables, true)
	if !tables[0].DeltaNoRows {
		t.Fatal("the case needs a marked table")
	}
	posdel, _ := baseline.TableDeltaPaths(base, 0)
	if _, err := baseline.WritePosdel(posdel, nil, []int64{0}); err != nil {
		t.Fatal(err)
	}
	failsAsReplaced(t, sqlText, `SELECT count(*) FROM shop.orders`)
}

// TestMarkTableDeltaDeadRows_unreadableUpsertsKeepTheUnion: an upserts file
// that is not Parquet is not taken for empty.
func TestMarkTableDeltaDeadRows_unreadableUpsertsKeepTheUnion(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	root := t.TempDir()
	base := writeSnapshot(t, root, stamp, true, "a", "b", "c")
	writeDeltaPair(t, base, 0, nil, nil)
	_, upserts := baseline.TableDeltaPaths(base, 0)
	if err := os.WriteFile(upserts, []byte("not parquet"), 0o644); err != nil {
		t.Fatal(err)
	}
	tables := onePairTables(base)
	sqlText := generatePinnedMarked(t, root, tables, true)
	if !tables[0].DeltaNoDead || tables[0].DeltaNoRows || !strings.Contains(sqlText, unionMark) {
		t.Fatalf("NoDead=%v NoRows=%v\n%s", tables[0].DeltaNoDead, tables[0].DeltaNoRows, sqlText)
	}
}

// TestMarkTableDeltas_resetsTheNoRowsMark: the mark belongs to one listing,
// as DeltaNoDead does.
func TestMarkTableDeltas_resetsTheNoRowsMark(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	root := t.TempDir()
	base := writeSnapshot(t, root, stamp, true, "a", "b", "c")
	writeDeltaPair(t, base, 0, nil, nil)
	tables := onePairTables(base)
	generatePinnedMarked(t, root, tables, true)
	if !tables[0].DeltaNoRows {
		t.Fatal("the case needs a marked table")
	}
	if err := MarkTableDeltas(context.Background(), tables); err != nil {
		t.Fatal(err)
	}
	if tables[0].DeltaNoRows {
		t.Fatal("MarkTableDeltas kept the mark of the listing before")
	}
	tables[0].DeltaNoRows = true
	MarkResolvedTableDeltas(tables)
	if tables[0].DeltaNoRows {
		t.Fatal("MarkResolvedTableDeltas kept a mark made for another pair")
	}
	// The pair gains an insert: marked again, it keeps NoDead and loses NoRows.
	writeDeltaPair(t, base, 0, nil, [][3]string{{"9", "new", "u"}})
	tables[0].DeltaNoRows = true
	MarkTableDeltaDeadRows(tables)
	if !tables[0].DeltaNoDead || tables[0].DeltaNoRows {
		t.Fatalf("after an insert: NoDead=%v NoRows=%v", tables[0].DeltaNoDead, tables[0].DeltaNoRows)
	}
}

// TestStateView_followingViewIgnoresTheNoRowsMark: a following view outlives
// the files it was generated against, so it keeps the union.
func TestStateView_followingViewIgnoresTheNoRowsMark(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	for _, mode := range followModes {
		if mode.follow == FollowNone {
			continue
		}
		t.Run(mode.name, func(t *testing.T) {
			root := t.TempDir()
			base := writeSnapshot(t, root, stamp, true, "a", "b", "c")
			writeDeltaPair(t, base, 0, nil, nil)
			tables := onePairTables(base)
			if err := MarkTableDeltas(context.Background(), tables); err != nil {
				t.Fatal(err)
			}
			MarkTableDeltaDeadRows(tables)
			if !tables[0].DeltaNoRows {
				t.Fatal("the case needs a marked table")
			}
			if mode.follow == FollowPointer {
				if err := os.Symlink(stamp, filepath.Join(root, baseline.CurrentLinkName)); err != nil {
					t.Fatal(err)
				}
				tables[0].Path = filepath.Join(root, baseline.CurrentLinkName, "shop", "orders.parquet")
			}
			if sqlText := generateMarked(root, mode.follow, tables); !strings.Contains(sqlText, unionMark) {
				t.Fatalf("a following view dropped the union\n%s", sqlText)
			}
		})
	}
}

// TestStateView_tailOverAPairWithoutRows: fresh mode lays a table's tail over
// its published state. Over a state that is the table's file alone the tail
// still replaces, removes and adds its keys.
func TestStateView_tailOverAPairWithoutRows(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	root := t.TempDir()
	base := writeSnapshot(t, root, stamp, true, "a", "b", "c")
	writeDeltaPair(t, base, 0, nil, nil)
	// A tail file has the layout of an upserts file, with the key's typed
	// value on a tombstone too (reconstruct.Tail): one is written as the
	// pair of a table of its own.
	tailBase := filepath.Join(t.TempDir(), "tail.parquet")
	cols, err := baseline.ParseSchema(writeSchemaFile(t))
	if err != nil {
		t.Fatal(err)
	}
	err = baseline.WriteTableDeltaPair(tailBase, 0, cols, nil, nil, func(emit func([]string, []bool) error) error {
		for _, r := range []struct {
			vals  []string
			nulls []bool
		}{
			{[]string{"1", "changed", "1", "u"}, []bool{false, false, false, false}},
			{[]string{"2", "", "2", "d"}, []bool{false, true, false, false}},
			{[]string{"9", "new", "9", "u"}, []bool{false, false, false, false}},
		} {
			if err := emit(r.vals, r.nulls); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	_, tail := baseline.TableDeltaPaths(tailBase, 0)
	tables := onePairTables(base)
	if err := MarkTableDeltas(context.Background(), tables); err != nil {
		t.Fatal(err)
	}
	MarkResolvedTableDeltas(tables)
	MarkTableDeltaDeadRows(tables)
	if !tables[0].DeltaNoRows {
		t.Fatal("the case needs a marked table")
	}
	tables[0].Tail = &TableTail{Paths: []string{tail}, PK: []string{"id"}}
	got := stateRows(t, generateMarked(root, FollowNone, tables))
	if want := []string{"1=changed", "3=c", "9=new"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("state view under a tail = %v, want %v", got, want)
	}
}
