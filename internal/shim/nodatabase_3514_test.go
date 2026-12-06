package shim

import (
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// The copy's catalog error for a table written with no database, on a
// connection with none (#3514), reaches the client as MySQL's own answer:
// ERROR 1046 (3D000): No database selected. The copy's words do not.
// Without the mark, the same text keeps today's 1105.
func TestFreeSQL_noDatabaseSelected_3514(t *testing.T) {
	const catalog = "Catalog Error: Table with name orders does not exist!\nDid you mean \"shop.orders\"?"

	h := NewHandler(nil, nil)
	f := &fakeFreeSQL{err: &sqlsandbox.QueryError{Message: catalog, NoDatabase: true}}
	h.BindFreeSQL(f)
	_, err := h.HandleQuery("SELECT COUNT(*) FROM orders")
	me := wantMyError(t, err, mysql.ER_NO_DB_ERROR)
	if me.Message != "No database selected" || me.State != "3D000" {
		t.Errorf("answer = %d (%s): %q, want 1046 (3D000): No database selected", me.Code, me.State, me.Message)
	}
	if f.gotSchema != "" {
		t.Errorf("the statement ran under %q, want no database", f.gotSchema)
	}

	plain := NewHandler(nil, nil)
	plain.BindFreeSQL(&fakeFreeSQL{err: &sqlsandbox.QueryError{Message: catalog}})
	_, err = plain.HandleQuery("SELECT COUNT(*) FROM orders")
	wantMyError(t, err, mysql.ER_UNKNOWN_ERROR, "Table with name orders")
}
