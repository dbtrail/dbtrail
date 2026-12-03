package shim

import (
	"reflect"
	"testing"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// copyOnlyNamesHandler is a port with the copy and no router, as a
// <server>@copy connection is: the copy answers alone, under its own names.
func copyOnlyNamesHandler(cols ...string) (*Handler, *fakeFreeSQL) {
	res := sqlsandbox.Result{Rows: [][]any{make([]any, len(cols))}}
	for i, c := range cols {
		res.Columns = append(res.Columns, sqlsandbox.Column{Name: c, Type: "VARCHAR"})
		res.Rows[0][i] = "v"
	}
	f := &fakeFreeSQL{res: res}
	h := NewHandler(nil, nil)
	h.BindFreeSQL(f)
	return h, f
}

// #3451: the Quick Start's first statement over <server>@copy. MySQL 8.0.46
// and 8.4.13 head the second column count(*); the copy's engine calls it
// count_star(). The client reads MySQL's name.
func TestCopyOnly_quickStartCountIsNamedAsMySQLNamesIt(t *testing.T) {
	h, f := copyOnlyNamesHandler("status", "count_star()")
	const stmt = "SELECT status, count(*) FROM orders GROUP BY status"
	res, err := h.HandleQuery(stmt)
	if err != nil {
		t.Fatal(err)
	}
	if f.calls != 1 {
		t.Fatalf("the copy ran %d times, want once", f.calls)
	}
	if got, want := resultFieldNames(res.Resultset), []string{"status", "count(*)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("columns = %q, want MySQL's %q", got, want)
	}
	if _, stale := res.FieldNames["count_star()"]; stale {
		t.Error("the result still finds a column under the copy's name")
	}
}

// A prepared statement on <server>@copy: MySQL heads a column by the
// statement as it was prepared (?+1, measured on 8.0.46 and 8.4.13), not
// with the argument written in.
func TestCopyOnly_preparedColumnIsNamedByItsTemplate(t *testing.T) {
	h, _ := copyOnlyNamesHandler("(5 + 1)", "count_star()")
	_, _, ctx, err := h.HandleStmtPrepare("SELECT ?+1, count(*) FROM orders")
	if err != nil {
		t.Fatal(err)
	}
	res, err := h.HandleStmtExecute(ctx, "", []any{int64(5)})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := resultFieldNames(res.Resultset), []string{"?+1", "count(*)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("columns = %q, want MySQL's %q", got, want)
	}
	// The template is the execution's alone: the next text statement is
	// named by its own text.
	f := h.freeSQL.(*fakeFreeSQL)
	f.res.Columns[0].Name, f.res.Columns[1].Name = "(n + 2)", "sum(x)"
	res, err = h.HandleQuery("SELECT n+2, sum(x) FROM orders")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := resultFieldNames(res.Resultset), []string{"n+2", "sum(x)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("after the execution: columns = %q, want %q", got, want)
	}
}

// What the copy names as MySQL does stays as it is: an alias, a bare column,
// and every column of a statement whose list does not line up with the
// answer (a star).
func TestCopyOnly_namesMySQLAgreesWithStay(t *testing.T) {
	for _, c := range []struct {
		stmt string
		cols []string
		want []string
	}{
		{"SELECT status, count(*) AS n FROM orders GROUP BY status", []string{"status", "n"}, []string{"status", "n"}},
		{"SELECT count(*) n, sum(x) `total` FROM orders", []string{"n", "total"}, []string{"n", "total"}},
		{"SELECT *, count(*) FROM orders", []string{"id", "status", "count_star()"}, []string{"id", "status", "count_star()"}},
		{"SELECT o.*, count(*) FROM orders o", []string{"id", "count_star()"}, []string{"id", "count_star()"}},
	} {
		h, _ := copyOnlyNamesHandler(c.cols...)
		res, err := h.HandleQuery(c.stmt)
		if err != nil {
			t.Fatalf("%s: %v", c.stmt, err)
		}
		if got := resultFieldNames(res.Resultset); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: columns = %q, want %q", c.stmt, got, c.want)
		}
	}
}

// A statement the copy reads otherwise than MySQL (copyReadsOtherwise):
// MySQL reads --1 as minus minus one and heads the column count(*) --1
// (measured on 8.0.46 and 8.4.13); the copy reads a comment and answers
// count(*). The copy's name stays: MySQL's would head another value.
func TestCopyOnly_aStatementTheCopyReadsOtherwiseKeepsTheCopysNames(t *testing.T) {
	h, _ := copyOnlyNamesHandler("count_star()")
	res, err := h.HandleQuery("SELECT count(*) --1\nFROM orders")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := resultFieldNames(res.Resultset), []string{"count_star()"}; !reflect.DeepEqual(got, want) {
		t.Errorf("columns = %q, want the copy's %q", got, want)
	}
}
