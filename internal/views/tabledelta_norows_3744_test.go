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
			// That DuckDB evaluates the check when the statement's own
			// filter leaves no row (the last one below) is its behaviour,
			// not a contract: this is the case that says so when the
			// engine is upgraded and it no longer does.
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

// TestStateView_emptyTableKeepsTheUnion: the check the view makes in the
// statement is a filter on the table file's rows, and a file of no row gives
// DuckDB none to filter. Such a table keeps the union, which always reads
// the upserts: a pair that gains a row under the view is then shown.
func TestStateView_emptyTableKeepsTheUnion(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	root := t.TempDir()
	base := writeSnapshot(t, root, stamp, true)
	writeDeltaPair(t, base, 0, nil, nil)
	tables := onePairTables(base)
	sqlText := generatePinnedMarked(t, root, tables, true)
	if !tables[0].DeltaNoDead || tables[0].DeltaNoRows || !strings.Contains(sqlText, unionMark) {
		t.Fatalf("NoDead=%v NoRows=%v\n%s", tables[0].DeltaNoDead, tables[0].DeltaNoRows, sqlText)
	}
	if got := stateRows(t, sqlText); len(got) != 0 {
		t.Fatalf("an empty table reads %v", got)
	}
	writeDeltaPair(t, base, 0, nil, [][3]string{{"9", "new", "u"}})
	if got, want := stateRows(t, sqlText), []string{"9=new"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the pair gained a row: state view = %v, want %v", got, want)
	}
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

// TestStateView_resolvedPairDecidesTheUnion: with a resolved pair beside the
// snapshots the pair the view reads is that one, not the chain's, so it is
// that one's rows that decide.
func TestStateView_resolvedPairDecidesTheUnion(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	for _, c := range []struct {
		name      string
		chain     [2][][3]string
		resolved  [][3]string
		wantUnion bool
		want      []string
	}{
		{"the chain holds rows, the pair none (an insert and its delete)",
			[2][][3]string{{{"8", "first", "u"}}, {{"8", "", "d"}}}, nil, false, []string{"1=a", "2=b", "3=c"}},
		{"the chain holds none, the pair one", [2][][3]string{}, [][3]string{{"9", "resolved", "u"}}, true,
			[]string{"1=a", "2=b", "3=c", "9=resolved"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			base := writeSnapshot(t, root, stamp, true, "a", "b", "c")
			writeDeltaPair(t, base, 0, nil, c.chain[0])
			writeDeltaPair(t, base, 1, nil, c.chain[1])
			tables := onePairTables(base)
			if err := MarkTableDeltas(context.Background(), tables); err != nil {
				t.Fatal(err)
			}
			want, ok := baseline.ResolvedTableDeltaPaths(base, tables[0].DeltaFiles)
			if !ok {
				t.Fatal("a chain of two pairs has no place for a resolved pair")
			}
			stage := filepath.Join(filepath.Dir(want.Upserts), "orders.parquet")
			writeDeltaPairAt(t, stage, 7, nil, c.resolved)
			posdel, upserts := baseline.TableDeltaPaths(stage, 7)
			for _, mv := range [][2]string{{posdel, want.Posdel}, {upserts, want.Upserts}} {
				if err := os.Rename(mv[0], mv[1]); err != nil {
					t.Fatal(err)
				}
			}
			sqlText := generatePinnedMarked(t, root, tables, true)
			if tables[0].DeltaResolved == nil {
				t.Fatal("the resolved pair was not marked")
			}
			if tables[0].DeltaNoRows == c.wantUnion {
				t.Fatalf("DeltaNoRows = %v", tables[0].DeltaNoRows)
			}
			if got := strings.Contains(sqlText, unionMark); got != c.wantUnion {
				t.Fatalf("the view reads through the union = %v, want %v\n%s", got, c.wantUnion, sqlText)
			}
			if got := stateRows(t, sqlText); !reflect.DeepEqual(got, c.want) {
				t.Fatalf("state view = %v, want %v", got, c.want)
			}
		})
	}
}

// TestStateView_pairWithoutRowsKeepsTheCastsAndTheOrder: the table's file
// read alone still goes through what the view lays over its columns, as a
// REPLACE list when the table's column order is not known and as the select
// list when it is, and fails in both once the pair gains a row. The file
// holds the amounts as text in its status column.
func TestStateView_pairWithoutRowsKeepsTheCastsAndTheOrder(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	for _, c := range []struct {
		name    string
		columns []string
	}{
		{"a REPLACE list", nil},
		{"the table's column order", []string{"status", "id"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			base := writeSnapshot(t, root, stamp, true, "1.50", "2.25")
			writeDeltaPair(t, base, 0, nil, nil)
			tables := onePairTables(base)
			tables[0].Decimals = []DecimalColumn{{Name: "status", Precision: 10, Scale: 2}}
			tables[0].Columns = c.columns
			sqlText := generatePinnedMarked(t, root, tables, true)
			if !tables[0].DeltaNoRows || strings.Contains(sqlText, unionMark) {
				t.Fatalf("the case needs a view generated without the union\n%s", sqlText)
			}
			if got := strings.Contains(sqlText, "REPLACE ("); got != (c.columns == nil) {
				t.Fatalf("the view carries a REPLACE list = %v\n%s", got, sqlText)
			}
			db := execViews(t, sqlText)
			var typ, sum string
			if err := db.QueryRow(`SELECT typeof(any_value(status)), sum(status)::VARCHAR FROM shop.orders`).Scan(&typ, &sum); err != nil {
				t.Fatalf("%v\n%s", err, sqlText)
			}
			if typ != "DECIMAL(10,2)" || sum != "3.75" {
				t.Fatalf("status reads as %s summing %s, want DECIMAL(10,2) summing 3.75\n%s", typ, sum, sqlText)
			}
			if c.columns != nil {
				cols, err := db.Query(`SELECT * FROM shop.orders LIMIT 0`)
				if err != nil {
					t.Fatal(err)
				}
				names, _ := cols.Columns()
				cols.Close()
				if !reflect.DeepEqual(names, c.columns) {
					t.Fatalf("SELECT * returns %v, want %v", names, c.columns)
				}
			}
			writeDeltaPair(t, base, 0, nil, [][3]string{{"9", "4.00", "u"}})
			failsAsReplaced(t, sqlText, `SELECT count(*) FROM shop.orders`)
			failsAsReplaced(t, sqlText, `SELECT sum(status) FROM shop.orders`)
		})
	}
}

// TestMarkTableDeltaDeadRows_dropsTheNoRowsMarkOnEveryWayOut: a table marked
// before keeps no mark when the pair now has dead rows, or a posdel that
// cannot be read: the two ways out that never reach the upserts.
func TestMarkTableDeltaDeadRows_dropsTheNoRowsMarkOnEveryWayOut(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	for _, c := range []struct {
		name  string
		after func(t *testing.T, base string)
	}{
		{"the pair gained a dead row", func(t *testing.T, base string) {
			writeDeltaPair(t, base, 0, []int64{1}, [][3]string{{"2", "", "d"}})
		}},
		{"the posdel is not Parquet", func(t *testing.T, base string) {
			posdel, _ := baseline.TableDeltaPaths(base, 0)
			if err := os.WriteFile(posdel, []byte("not parquet"), 0o644); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			base := writeSnapshot(t, root, stamp, true, "a", "b", "c")
			writeDeltaPair(t, base, 0, nil, nil)
			tables := onePairTables(base)
			generatePinnedMarked(t, root, tables, true)
			if !tables[0].DeltaNoRows {
				t.Fatal("the case needs a marked table")
			}
			c.after(t, base)
			MarkTableDeltaDeadRows(tables)
			if tables[0].DeltaNoRows || tables[0].DeltaNoDead {
				t.Fatalf("NoDead=%v NoRows=%v", tables[0].DeltaNoDead, tables[0].DeltaNoRows)
			}
		})
	}
}

// TestTableDeltaPairAddsNothing_tellsColumnTypesApart: two columns of one
// name are the same column only when the two files hold them as one type.
// The base and the pair are written from two CREATE TABLEs that differ in
// one column's type.
func TestTableDeltaPairAddsNothing_tellsColumnTypesApart(t *testing.T) {
	create := func(typ string) string {
		return "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `v` " + typ + " DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"
	}
	for _, c := range []struct {
		name, base, pair string
		want             bool
	}{
		{"the same type", "bigint", "bigint", true},
		{"another width", "int", "bigint", false},
		{"signed and unsigned", "bigint", "bigint unsigned", false},
		{"a number and a text", "int", "varchar(32)", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "orders.parquet")
			cols, err := baseline.ParseSchemaText(create(c.base))
			if err != nil {
				t.Fatal(err)
			}
			w, err := baseline.NewWriter(base, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 100})
			if err != nil {
				t.Fatal(err)
			}
			if err := w.WriteRow([]string{"1", ""}, []bool{false, true}); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			writePairOf(t, base, create(c.pair))
			_, upserts := baseline.TableDeltaPaths(base, 0)
			got, err := baseline.TableDeltaPairAddsNothing(base, upserts)
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Fatalf("TableDeltaPairAddsNothing = %v, want %v", got, c.want)
			}
		})
	}
}

// TestTableDeltaPairAddsNothing_followsTheFiles: the answer is kept per file
// as it is, not per path. A pair replaced under its name by one of another
// shape, and then by one of the first, is answered for as each; and an
// answer already given is given again without the table file being opened.
func TestTableDeltaPairAddsNothing_followsTheFiles(t *testing.T) {
	const stamp = "2026-04-30T03-00-00Z"
	same := "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"
	wider := "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  `note` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"
	base := writeSnapshot(t, t.TempDir(), stamp, true, "a", "b", "c")
	_, upserts := baseline.TableDeltaPaths(base, 0)
	for i, c := range []struct {
		create string
		want   bool
	}{{same, true}, {wider, false}, {same, true}} {
		writePairOf(t, base, c.create)
		got, err := baseline.TableDeltaPairAddsNothing(base, upserts)
		if err != nil || got != c.want {
			t.Fatalf("pair %d: TableDeltaPairAddsNothing = %v, %v; want %v", i, got, err, c.want)
		}
	}
	if os.Geteuid() == 0 {
		t.Skip("root reads a file of mode 000")
	}
	// Mode 000 changes neither the size nor the modification time.
	if err := os.Chmod(base, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(base, 0o644) })
	if got, err := baseline.TableDeltaPairAddsNothing(base, upserts); err != nil || !got {
		t.Fatalf("asked again: %v, %v; the table file was opened a second time", got, err)
	}
	// And a pair it has not answered for does open it.
	writePairOf(t, base, wider)
	if _, err := baseline.TableDeltaPairAddsNothing(base, upserts); err == nil {
		t.Fatal("a pair not answered for before was answered for without reading the table file")
	}
}
