package shim

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// avgRefusingFreeSQL is a copy that refuses the exact average with refusal,
// as the copy refuses AVG of text, and answers the rest.
type avgRefusingFreeSQL struct {
	*fakeFreeSQL
	refusal string
	ran     []string
}

func (f *avgRefusingFreeSQL) Run(ctx context.Context, statement, schema string, sess sqlsandbox.Session) (sqlsandbox.Result, error) {
	if strings.HasPrefix(statement, copyZoneProbePrefix) {
		return f.fakeFreeSQL.Run(ctx, statement, schema, sess)
	}
	f.ran = append(f.ran, statement)
	if strings.Contains(statement, "_bintrail_avg") {
		return sqlsandbox.Result{}, errors.New(f.refusal)
	}
	return f.fakeFreeSQL.Run(ctx, statement, schema, sess)
}

// #3515: a port the copy answers alone (no forwarding account) writes AVG as
// the routing ladder does, the copy's exact average, and ROUND of one as the
// copy's rounded average, as text and prepared. The copy's own avg is a
// DOUBLE: ROUND(AVG(amount), 2) of a DECIMAL(10,2) printed 255.3 where MySQL
// prints 255.30.
func TestUnrouted_avg_3515(t *testing.T) {
	f := &fakeFreeSQL{res: oneCell("n", "INTEGER", json.Number("1"))}
	h := NewHandler(nil, nil)
	h.BindFreeSQL(f)
	for stmt, want := range map[string]string{
		"SELECT ROUND(AVG(amount), 2) FROM t":                                  "SELECT ROUND(_bintrail_avg_round(amount, 2), 2) FROM t",
		"SELECT ROUND(AVG(amount)) AS a FROM `t`":                              `SELECT ROUND(_bintrail_avg_round(amount, 0)) AS a FROM "t"`,
		"SELECT AVG(amount), AVG(DISTINCT k) FROM t":                           "SELECT _bintrail_avg(amount), _bintrail_avg_distinct(k) FROM t",
		"SELECT ROUND(100 * AVG(amount), 2) FROM t":                            "SELECT ROUND(100 * _bintrail_avg(amount), 2) FROM t",
		"SELECT DATE_FORMAT(d, '%Y-%m') m, ROUND(AVG(a), 2) FROM t GROUP BY m": "SELECT strftime(d, '%Y-%m') m, ROUND(_bintrail_avg_round(a, 2), 2) FROM t GROUP BY m",
		"SELECT ROUND(AVG(a), 2) FROM t LIMIT 1, 2":                            "SELECT ROUND(_bintrail_avg_round(a, 2), 2) FROM t LIMIT 2 OFFSET 1",
		// An AVG the rewrite cannot write as the macro: every AVG as written,
		// the rest still rewritten.
		"SELECT AVG/**/(a), DATE_FORMAT(d, '%Y') FROM t": "SELECT AVG/**/(a), strftime(d, '%Y') FROM t",
		// No rewrite at all where the copy reads the text otherwise.
		"SELECT AVG(a) FROM t WHERE b = '$x$'": "SELECT AVG(a) FROM t WHERE b = '$x$'",
		"SELECT avg_k FROM t":                  "SELECT avg_k FROM t",
	} {
		if _, err := h.HandleQuery(stmt); err != nil {
			t.Errorf("%q: %v", stmt, err)
			continue
		}
		if f.gotStmt != want {
			t.Errorf("%q: the copy ran %q, want %q", stmt, f.gotStmt, want)
		}
	}

	// Prepared, the arguments are written into the text, which is run as a
	// statement sent as text is: the same columns either way.
	_, _, ctx, err := h.HandleStmtPrepare("SELECT ROUND(AVG(amount), 2) FROM t WHERE id > ?")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.HandleStmtExecute(ctx, "", []any{int64(0)}); err != nil {
		t.Fatalf("prepared: %v", err)
	}
	if want := "SELECT ROUND(_bintrail_avg_round(amount, 2), 2) FROM t WHERE id >  0 "; f.gotStmt != want {
		t.Errorf("prepared: the copy ran %q, want %q", f.gotStmt, want)
	}
}

// An AVG the copy refuses to average as MySQL does, or does not take as the
// macro where it stands (a window, a FILTER), is answered as before, by the
// copy's own avg: there is no MySQL to send it to. Only those refusals are
// run again, once.
func TestUnrouted_avgRefused_3515(t *testing.T) {
	for _, refusal := range []string{
		"Conversion Error: Could not convert string '" + sqlsandbox.AvgRefusal + ": its argument is of a type the copy does not average' to INT32",
		"Invalid Input Error: " + sqlsandbox.AvgRefusalDigits,
		"Binder Error: Window function macros must be functions",
		`Invalid Input Error: Function "_bintrail_avg_int" is a Macro Function. "DISTINCT", "FILTER", and "ORDER BY" are only applicable to aggregate functions.`,
		`Parser Error: syntax error at or near "("`,
		"Catalog Error: Scalar Function with name _bintrail_avg does not exist!",
	} {
		f := &avgRefusingFreeSQL{fakeFreeSQL: &fakeFreeSQL{res: oneCell("n", "INTEGER", json.Number("1"))}, refusal: refusal}
		h := NewHandler(nil, nil)
		h.BindFreeSQL(f)
		if _, err := h.HandleQuery("SELECT DATE_FORMAT(d, '%Y') m, ROUND(AVG(s), 2) FROM t GROUP BY m"); err != nil {
			t.Errorf("%s: %v, want the copy's own avg's answer", refusal, err)
		}
		want := []string{"SELECT strftime(d, '%Y') m, ROUND(_bintrail_avg_round(s, 2), 2) FROM t GROUP BY m", "SELECT strftime(d, '%Y') m, ROUND(AVG(s), 2) FROM t GROUP BY m"}
		if strings.Join(f.ran, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s: the copy ran %q, want %q", refusal, f.ran, want)
		}
	}

	// Another error of the macro's statement is its own, run once.
	f := &avgRefusingFreeSQL{fakeFreeSQL: &fakeFreeSQL{res: oneCell("n", "INTEGER", json.Number("1"))}, refusal: "Out of Memory Error: could not allocate"}
	h := NewHandler(nil, nil)
	h.BindFreeSQL(f)
	if _, err := h.HandleQuery("SELECT AVG(s) FROM t"); err == nil || !strings.Contains(err.Error(), "Out of Memory") {
		t.Errorf("an error after the copy took the macro: %v, want it", err)
	}
	if len(f.ran) != 1 {
		t.Errorf("the copy ran %q, want the statement once", f.ran)
	}

	// An error of a statement with no AVG written is its own, run once.
	f = &avgRefusingFreeSQL{fakeFreeSQL: &fakeFreeSQL{res: oneCell("n", "INTEGER", json.Number("1")), err: errors.New("Binder Error: no such column")}}
	h = NewHandler(nil, nil)
	h.BindFreeSQL(f)
	if _, err := h.HandleQuery("SELECT k FROM t"); err == nil {
		t.Error("an error of the copy: answered, want the error")
	}
	if len(f.ran) != 1 {
		t.Errorf("the copy ran %q, want the statement once", f.ran)
	}
}
