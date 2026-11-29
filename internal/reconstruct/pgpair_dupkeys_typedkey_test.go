package reconstruct

import (
	"strconv"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// dupIntKeys says whether every key value of rows is a whole number written
// as PostgreSQL writes one, so a file can store the key columns as BIGINT.
func dupIntKeys(cols, keyCols []string, rows []dupRow) bool {
	at := map[string]int{}
	for i, c := range cols {
		at[c] = i
	}
	if len(rows) == 0 {
		return false
	}
	for _, r := range rows {
		for _, k := range keyCols {
			v := r[at[k]]
			if v == nil {
				return false
			}
			n, err := strconv.ParseInt(*v, 10, 64)
			if err != nil || strconv.FormatInt(n, 10) != *v {
				return false
			}
		}
	}
	return true
}

// writeDupBaseKeyTyped writes a table file whose key columns are stored as
// BIGINT and every other column as text.
func writeDupBaseKeyTyped(t *testing.T, path string, cols, keyCols []string, rows ...dupRow) {
	t.Helper()
	typed := map[string]string{}
	for _, k := range keyCols {
		typed[k] = "BIGINT"
	}
	w, err := baseline.NewPGWriter(path, cols, typed, baseline.WriterConfig{Compression: "none", RowGroupSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		vals, nulls := make([]string, len(r)), make([]bool, len(r))
		for i, v := range r {
			if v == nil {
				nulls[i] = true
			} else {
				vals[i] = *v
			}
		}
		if err := w.WriteRow(vals, nulls); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// dupIntKeys takes keys as PostgreSQL writes a whole number, and nothing
// else: a key it took that the writer would refuse would fail the case.
func TestDupIntKeys(t *testing.T) {
	one := func(s string) *string { return &s }
	if !dupIntKeys([]string{"id", "v"}, []string{"id"}, []dupRow{{one("1"), one("a")}, {one("-9223372036854775808"), nil}}) {
		t.Fatal("whole number keys are not taken")
	}
	for _, v := range []string{"01", "+1", " 1", "a|b", "1.0"} {
		if dupIntKeys([]string{"id"}, []string{"id"}, []dupRow{{one(v)}}) {
			t.Fatalf("%q is taken as a whole number key", v)
		}
	}
}
