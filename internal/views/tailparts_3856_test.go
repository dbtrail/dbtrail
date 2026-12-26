package views

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
)

// tailPartsCase writes a table's snapshot file and its tail's files with
// DuckDB itself, and opens a session with the table's pinned view installed.
type tailPartsCase struct {
	db    *sql.DB
	in    Input
	table BaselineTable
}

// newTailPartsCase: base is the snapshot's rows, "(id, 'status')" each; every
// entry of segs is one file of the tail, oldest first, its rows
// "(id, 'status', 'u')" or "(id, NULL, 'd')" for a deleted row.
func newTailPartsCase(t *testing.T, base string, segs ...string) tailPartsCase {
	t.Helper()
	dir := t.TempDir()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	path := filepath.Join(dir, "orders.parquet")
	exec(fmt.Sprintf(`COPY (SELECT * FROM (VALUES %s) v(id, status, hidden)) TO '%s' (FORMAT parquet)`, base, path))
	c := tailPartsCase{db: db, table: BaselineTable{Schema: "shop", Table: "orders", Path: path, SchemaKnown: true,
		Columns: []string{"id", "status", "hidden"}, Tail: &TableTail{PK: []string{"id"}}}}
	for i, rows := range segs {
		p := filepath.Join(dir, fmt.Sprintf("%d-shop.orders.parquet", i+1))
		exec(fmt.Sprintf(`COPY (SELECT id, status, hidden, CAST(id AS VARCHAR) AS bintrail_pk, op AS bintrail_op FROM (VALUES %s) v(id, status, hidden, op)) TO '%s' (FORMAT parquet)`, rows, p))
		c.table.Tail.Paths = append(c.table.Tail.Paths, p)
	}
	c.in = Input{Baselines: []BaselineTable{c.table}}
	exec(Generate(c.in))
	return c
}

func (c tailPartsCase) strings(t *testing.T, q string) []string {
	t.Helper()
	rows, err := c.db.Query(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	return out
}

// #3856: the two parts of a tailed view hold every row the view returns, the
// tail's part holds no row the view does not return, and a row of the
// snapshot the tail replaced or deleted is in the snapshot's part alone. What
// a reader that remembers the snapshot's part relies on: no value in either
// part means none in the view, and a value in the tail's part means one in
// the view.
func TestTailParts_rowsOfTheView_3856(t *testing.T) {
	// The text check's own condition (console.sqlTextPrintable).
	const bad = `regexp_matches(CAST("status" AS VARCHAR), '[^A-Za-z0-9 ]| $')`
	cases := []struct {
		name            string
		base            string
		segs            []string
		view            []string
		inView, inState bool
		inTail          bool
	}{
		{name: "no value anywhere",
			base: "(1, 'new', 'x'), (2, 'paid', 'x')", segs: []string{"(2, 'sent', 'x', 'u')"},
			view: []string{"1=new", "2=sent"}},
		{name: "a value in a snapshot row the tail does not touch",
			base: "(1, 'Perú', 'x'), (2, 'paid', 'x')", segs: []string{"(2, 'sent', 'x', 'u')"},
			view: []string{"1=Perú", "2=sent"}, inView: true, inState: true},
		{name: "a value in a snapshot row the tail replaced",
			base: "(1, 'Perú', 'x'), (2, 'paid', 'x')", segs: []string{"(1, 'Peru', 'x', 'u')"},
			view: []string{"1=Peru", "2=paid"}, inState: true},
		{name: "a value in a snapshot row the tail deleted",
			base: "(1, 'Perú', 'x'), (2, 'paid', 'x')", segs: []string{"(1, NULL, NULL, 'd')"},
			view: []string{"2=paid"}, inState: true},
		{name: "a value in a row the tail added",
			base: "(1, 'new', 'x')", segs: []string{"(3, 'a_b', 'x', 'u')"},
			view: []string{"1=new", "3=a_b"}, inView: true, inTail: true},
		{name: "a value in a row the tail changed",
			base: "(1, 'new', 'x')", segs: []string{"(1, 'new ', 'x', 'u')"},
			view: []string{"1=new "}, inView: true, inTail: true},
		{name: "a value in an older tail file, replaced in a newer one",
			base: "(1, 'new', 'x')", segs: []string{"(1, 'Perú', 'x', 'u')", "(1, 'Peru', 'x', 'u')"},
			view: []string{"1=Peru"}},
		{name: "a value in an older tail file, deleted in a newer one",
			base: "(1, 'new', 'x'), (2, 'paid', 'x')", segs: []string{"(1, 'Perú', 'x', 'u')", "(1, NULL, NULL, 'd')"},
			view: []string{"2=paid"}},
		{name: "a value in the newest of three tail files",
			base: "(1, 'new', 'x'), (2, 'paid', 'x')", segs: []string{"(1, 'a', 'x', 'u')", "(2, 'b', 'x', 'u')", "(1, 'é', 'x', 'u')"},
			view: []string{"1=é", "2=b"}, inView: true, inTail: true},
		{name: "a value in the snapshot and another in the tail",
			base: "(1, 'Perú', 'x'), (2, 'paid', 'x')", segs: []string{"(2, 'a-b', 'x', 'u')"},
			view: []string{"1=Perú", "2=a-b"}, inView: true, inState: true, inTail: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTailPartsCase(t, tc.base, tc.segs...)
			state, tail, ok := c.in.TailParts(c.table)
			if !ok {
				t.Fatal("TailParts: not ok for a pinned view over a tail of local files")
			}
			const row = `SELECT CAST(id AS VARCHAR) || '=' || status FROM %s ORDER BY id`
			view := c.strings(t, fmt.Sprintf(row, `"shop"."orders"`))
			if !reflect.DeepEqual(view, tc.view) {
				t.Fatalf("the view returns %q, the case says %q", view, tc.view)
			}
			// The view's rows, from the parts: the snapshot's rows whose key
			// no row of any tail file carries, and the tail's rows.
			keys := "SELECT id FROM read_parquet([" + quoteAll(c.table.Tail.Paths) + "])"
			fromParts := c.strings(t, fmt.Sprintf(`SELECT CAST(id AS VARCHAR) || '=' || status FROM (
				SELECT id, status FROM (%s) WHERE id NOT IN (%s) UNION ALL SELECT id, status FROM (%s)) ORDER BY id`, state, keys, tail))
			if !reflect.DeepEqual(fromParts, view) {
				t.Errorf("the parts give %q, the view %q", fromParts, view)
			}
			exists := func(from string) bool {
				return c.strings(t, "SELECT CAST(EXISTS (SELECT 1 FROM "+from+" WHERE "+bad+") AS VARCHAR)")[0] == "true"
			}
			inView, inState, inTail := exists(`"shop"."orders"`), exists("("+state+") AS p"), exists("("+tail+") AS p")
			if inView != tc.inView || inState != tc.inState || inTail != tc.inTail {
				t.Errorf("a value: in the view %v, in the snapshot's part %v, in the tail's part %v; want %v, %v, %v",
					inView, inState, inTail, tc.inView, tc.inState, tc.inTail)
			}
			if inView && !inState && !inTail {
				t.Error("a value in the view and in neither part: a reader of the parts would answer for a row it did not read")
			}
			if inTail && !inView {
				t.Error("a value in the tail's part and not in the view: the tail's part holds a row the view does not return")
			}
		})
	}
}

func quoteAll(paths []string) string {
	q := make([]string, len(paths))
	for i, p := range paths {
		q[i] = sqlString(p)
	}
	return strings.Join(q, ", ")
}

// #3856: the parts keep the view's columns: a hidden column is in neither,
// and both list the others as the view does.
func TestTailParts_columnsOfTheView_3856(t *testing.T) {
	c := newTailPartsCase(t, "(1, 'new', 'secret')", "(2, 'paid', 'secret', 'u')")
	tbl := c.table
	tbl.HiddenColumns = []string{"hidden"}
	in := Input{Baselines: []BaselineTable{tbl}}
	state, tail, ok := in.TailParts(tbl)
	if !ok {
		t.Fatal("TailParts: not ok")
	}
	for name, part := range map[string]string{"snapshot": state, "tail": tail} {
		rows, err := c.db.Query("SELECT * FROM (" + part + ") AS p")
		if err != nil {
			t.Fatalf("the %s part: %v", name, err)
		}
		cols, _ := rows.Columns()
		rows.Close()
		if !reflect.DeepEqual(cols, []string{"id", "status"}) {
			t.Errorf("the %s part has the columns %q, want id and status", name, cols)
		}
	}
}

// #3856: no parts for a view that is not the pinned one over a tail, or that
// reads a file a reader cannot look at.
func TestTailParts_notSplit_3856(t *testing.T) {
	tail := &TableTail{Paths: []string{"/tails/1-shop.orders.parquet"}, PK: []string{"id"}}
	base := BaselineTable{Schema: "shop", Table: "orders", Path: "/snap/shop/orders.parquet", SchemaKnown: true, Tail: tail}
	if _, _, ok := (Input{Baselines: []BaselineTable{base}}).TailParts(base); !ok {
		t.Fatal("the pinned view over a tail of local files is not split: the cases below prove nothing")
	}
	noTail, s3, s3Tail, notMySQL, relative, empty := base, base, base, base, base, base
	noTail.Tail = nil
	s3.Path = "s3://bucket/snap/shop/orders.parquet"
	s3Tail.Tail = &TableTail{Paths: []string{"s3://bucket/tails/1.parquet"}, PK: []string{"id"}}
	notMySQL.SchemaKnown = false
	relative.Path = "shop/orders.parquet"
	empty.Tail = &TableTail{PK: []string{"id"}}
	for name, tbl := range map[string]BaselineTable{"no tail": noTail, "a snapshot on S3": s3, "a tail on S3": s3Tail,
		"a table not known to be MySQL's": notMySQL, "a relative path": relative, "a tail with no file": empty} {
		if _, _, ok := (Input{Baselines: []BaselineTable{tbl}}).TailParts(tbl); ok {
			t.Errorf("%s: split", name)
		}
	}
	if _, _, ok := (Input{Baselines: []BaselineTable{base}, Follow: FollowNewest}).TailParts(base); ok {
		t.Error("a following view: split")
	}
}
