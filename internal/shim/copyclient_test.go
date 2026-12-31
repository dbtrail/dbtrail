package shim

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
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

// SHOW CREATE TABLE on a connection the copy alone answers (#3958): the
// copy's columns with the types this port sends, and the source's primary
// key and NOT NULL.
func TestCopyOnly_showCreateTable(t *testing.T) {
	described := sqlsandbox.Result{
		Columns: []sqlsandbox.Column{{Name: "column_name", Type: "VARCHAR"}, {Name: "column_type", Type: "VARCHAR"}, {Name: "null", Type: "VARCHAR"}},
		Rows: [][]any{{"id", "INTEGER", "YES"}, {"line`s", "UBIGINT", "YES"}, {"note", "VARCHAR", "YES"}, {"price", "DECIMAL(12, 3)", "YES"},
			{"at", "TIMESTAMP", "YES"}, {"ts", "TIMESTAMP WITH TIME ZONE", "YES"}, {"j", "JSON", "YES"}, {"b", "BLOB", "YES"}, {"big", "HUGEINT", "YES"}},
	}
	key := []string{"id", "line`s"}
	h := &Handler{logger: slog.Default(), resolverFn: func() (*metadata.Resolver, error) {
		return metadata.NewResolverFromTables(1, map[string]*metadata.TableMeta{"shop.orders": {Schema: "shop", Table: "orders", PKColumns: key, Columns: []metadata.ColumnMeta{
			{Name: "id", IsPK: true}, {Name: "line`s", IsPK: true}, {Name: "note", IsNullable: "YES"}, {Name: "price", IsNullable: "NO"}, {Name: "hidden", IsNullable: "NO"}}}}), nil
	}}
	f := &fakeFreeSQL{res: described}
	h.BindFreeSQL(f)
	const columns = "  `id` int NOT NULL,\n  `line``s` bigint unsigned NOT NULL,\n  `note` longtext NULL DEFAULT NULL,\n  `price` decimal(12,3) NOT NULL,\n" +
		"  `at` datetime(6) NULL DEFAULT NULL,\n  `ts` datetime(6) NULL DEFAULT NULL,\n  `j` json NULL DEFAULT NULL,\n  `b` longblob NULL DEFAULT NULL,\n  `big` decimal(38,0) NULL DEFAULT NULL"
	show := func(stmt string) string {
		t.Helper()
		res, err := h.HandleQuery(stmt)
		if err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
		vals, err := res.RowDatas[0].ParseText(res.Fields, nil)
		if err != nil || len(vals) != 2 || string(vals[0].AsString()) != "orders" {
			t.Fatalf("%s: %v, %v", stmt, vals, err)
		}
		return string(vals[1].AsString())
	}
	want := "CREATE TABLE `orders` (\n" + columns + ",\n  PRIMARY KEY (`id`,`line``s`)\n)"
	for _, stmt := range []string{"SHOW CREATE TABLE `shop`.`orders`", "show create table shop.orders;", "/* app */ SHOW CREATE TABLE shop . `orders`"} {
		if got := show(stmt); got != want {
			t.Errorf("%s\n%s\nwant\n%s", stmt, got, want)
		}
		if f.gotStmt != `DESCRIBE "shop"."orders"` {
			t.Errorf("%s ran %s", stmt, f.gotStmt)
		}
	}
	// A key with a hidden column in it is not shown, nor the column's name.
	key = []string{"id", "hidden"}
	h.resolverCache = resolverCache{}
	if got := show("SHOW CREATE TABLE shop.orders"); strings.Contains(got, "PRIMARY") || strings.Contains(got, "hidden") {
		t.Errorf("a hidden key column shows: %s", got)
	}
	// A group's table has no key, and is asked for by its name alone.
	h.BindTimeTravelGroup(func(context.Context) ([]GroupMember, error) { return nil, nil })
	f.res.Rows = append([][]any{{"dbtrail_server", "VARCHAR", "YES"}}, described.Rows...)
	got := show("SHOW CREATE TABLE shop.orders")
	if strings.Contains(got, "PRIMARY") || !strings.Contains(got, "`dbtrail_server` longtext NOT NULL,\n  `id` int NULL DEFAULT NULL") {
		t.Errorf("a group's table: %s", got)
	}
	if f.gotStmt != `DESCRIBE "orders"` || f.gotSchema != "shop" {
		t.Errorf("a group's table: ran %s in %s", f.gotStmt, f.gotSchema)
	}
}

// A table that is not there is MySQL's 1146 to every statement that
// describes one, which is how a client learns that it does not exist; any
// other failure keeps its own error.
func TestCopyOnly_describeMissingTable(t *testing.T) {
	missing := &sqlsandbox.QueryError{Message: "Catalog Error: Table with name nope does not exist!\nDid you mean \"orders\"?"}
	f := &fakeFreeSQL{err: missing}
	h := &Handler{logger: slog.Default()}
	h.BindFreeSQL(f)
	for _, stmt := range []string{"DESCRIBE `shop`.`nope`", "desc shop.nope", "SHOW COLUMNS FROM nope FROM shop", "show fields in shop.nope", "SHOW CREATE TABLE shop.nope"} {
		_, err := h.HandleQuery(stmt)
		wantMyError(t, err, mysql.ER_NO_SUCH_TABLE, "Table 'shop.nope' doesn't exist")
	}
	_, err := h.HandleQuery("SELECT * FROM shop.nope")
	wantMyError(t, err, mysql.ER_UNKNOWN_ERROR, "Table with name nope")
	f.err = &sqlsandbox.UnavailableError{Reason: "no copy yet"}
	_, err = h.HandleQuery("SHOW CREATE TABLE shop.nope")
	wantMyError(t, err, mysql.ER_UNKNOWN_ERROR, "no copy yet")
}
