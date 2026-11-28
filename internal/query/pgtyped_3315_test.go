package query_test

import (
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/query"
)

// The footer key a snapshot read looks for is the one the writer writes,
// and it reads a file's columns as text with baseline's own expression.
func TestPGTypedColumnsKeyIsBaselines(t *testing.T) {
	if query.PGTypedColumnsKey != baseline.MetaKeyPGTypedColumns {
		t.Fatalf("%q is not %q", query.PGTypedColumnsKey, baseline.MetaKeyPGTypedColumns)
	}
	if query.PGAllTextSQL != baseline.PGAllTextSQL("") {
		t.Fatalf("%q is not %q", query.PGAllTextSQL, baseline.PGAllTextSQL(""))
	}
}
