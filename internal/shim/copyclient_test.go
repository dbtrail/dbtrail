package shim

import (
	"log/slog"
	"testing"
)

// A connection the copy alone answers takes the transaction statements a
// client library sends and runs nothing (#3957); what is not one of them, or
// carries more, is not answered here with an OK.
func TestCopyOnly_transactionStatements(t *testing.T) {
	for stmt, local := range map[string]bool{
		"BEGIN": true, "begin work;": true, "START TRANSACTION": true, "START TRANSACTION READ ONLY": true,
		"start transaction with consistent snapshot, read only": true, "COMMIT": true, "ROLLBACK": true, " rollback work ; ": true,
		"/* app */ COMMIT": true, "COMMIT AND NO CHAIN": true,
		"ROLLBACK TO SAVEPOINT a": false, "COMMIT RELEASE": false, "BEGIN; DELETE FROM t": false, "/*!50000 x */ COMMIT": false,
		"BEGINNING": false,
	} {
		f := &fakeFreeSQL{}
		h := &Handler{logger: slog.Default()}
		h.BindFreeSQL(f)
		res, err := h.HandleQuery(stmt)
		if local && (err != nil || res.Resultset != nil || f.calls != 0) {
			t.Errorf("%q: %+v, %v, %d statements run; want OK and none", stmt, res, err, f.calls)
		}
		if !local && f.calls != 1 && err == nil {
			t.Errorf("%q got OK and never reached the copy", stmt)
		}
	}
}
