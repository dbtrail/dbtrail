package sqlsandbox

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// A connection with no database: MySQL answers a statement that names a
// table without its database with "No database selected" (1046). The copy
// looks such a name up in main, where the copy's tables are not, and fails
// with its own catalog error. The worker marks that error (#3514), and only
// that one: a qualified name, a name a WITH or an alias binds, a statement
// that names no table, a database in force, and the PostgreSQL rules all
// keep what they answer today. The copy's own objects in main (events) keep
// working with no database, as before.
func TestRun_noDatabaseMarksTheUnqualifiedTable_3514(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	run := func(schema, sqlText string, pg bool) (Result, error) {
		j := f.job(sqlText)
		j.Schema = schema
		j.Session.PostgresRules = pg
		return r.Run(context.Background(), j)
	}

	marked := []string{
		"SELECT COUNT(*) FROM orders",
		"SELECT COUNT(*) FROM ORDERS",
		`SELECT COUNT(*) FROM "orders"`,
		"SELECT COUNT(*)\n  FROM\n    orders\n  WHERE id > 0",
		"SELECT o.id FROM orders AS o",
		"WITH t AS (SELECT * FROM orders) SELECT * FROM t",
		"SELECT 1 AS one WHERE EXISTS (SELECT 1 FROM orders)",
		"SELECT * FROM (SELECT id FROM orders) AS d",
		"DESCRIBE orders",
	}
	for _, q := range marked {
		_, err := run("", q, false)
		var qerr *QueryError
		if !errors.As(err, &qerr) {
			t.Errorf("%q with no database: err = %v (%T), want a *QueryError", q, err, err)
			continue
		}
		if !qerr.NoDatabase {
			t.Errorf("%q with no database: NoDatabase = false, want true (message %q)", q, qerr.Message)
		}
		// The text stays the copy's: the web interface, MCP and the
		// PostgreSQL port read it as they always did.
		if !strings.Contains(qerr.Message, "does not exist") {
			t.Errorf("%q: message %q lost the copy's own words", q, qerr.Message)
		}
	}

	// Statements that run today, and still do.
	runs := []string{
		"SELECT 1 AS one",
		"SELECT now() AS t",
		"SELECT count(*) AS n FROM shop.orders",
		"WITH t AS (SELECT 1 AS x) SELECT * FROM t",
		"WITH orders AS (SELECT 1 AS id) SELECT * FROM orders",
		"SELECT * FROM (SELECT 1 AS x) AS orders",
		"SELECT count(*) AS n FROM events",
		"SELECT count(*) AS n FROM information_schema.tables",
	}
	for _, q := range runs {
		if _, err := run("", q, false); err != nil {
			t.Errorf("%q with no database: %v, want it to run", q, err)
		}
	}

	// Errors that are not "no database": not marked.
	notMarked := []struct {
		schema, q string
		pg        bool
	}{
		{"", "SELECT * FROM shop.nope", false},
		{"", "SELECT * FROM nosuchdb.orders", false},
		{"", "SELECT * FROM mysql.user", false},
		{"", "SELECT * FROM performance_schema.threads", false},
		{"", "SELECT nocol FROM events", false},
		{"", "SELECT 'x'::INTEGER AS boom", false},
		// MySQL's DUAL names no table: whatever the copy says of it, not 1046.
		{"", "SELECT 1 AS one FROM DUAL", false},
		// A database in force: a missing table is a missing table.
		{"shop", "SELECT * FROM nope", false},
		// A database the copy lacks keeps its own hint.
		{"shopp", "SELECT id FROM orders", false},
		// The PostgreSQL rules: unchanged.
		{"", "SELECT count(*) FROM orders", true},
	}
	for _, c := range notMarked {
		_, err := run(c.schema, c.q, c.pg)
		var qerr *QueryError
		if !errors.As(err, &qerr) {
			t.Errorf("%q (schema %q, pg %v): err = %v (%T), want a *QueryError", c.q, c.schema, c.pg, err, err)
			continue
		}
		if qerr.NoDatabase {
			t.Errorf("%q (schema %q, pg %v): NoDatabase = true, want false (message %q)", c.q, c.schema, c.pg, qerr.Message)
		}
	}

	// USE shop, then the same statement: it runs.
	if _, err := run("shop", "SELECT COUNT(*) FROM orders", false); err != nil {
		t.Errorf("SELECT COUNT(*) FROM orders under shop: %v", err)
	}
}

// noDatabaseTable is the rule on its own: the copy's catalog error names a
// table the statement wrote with no database.
func TestNoDatabaseTable_3514(t *testing.T) {
	unq := func(name string) TableRef { return TableRef{Name: name} }
	cases := []struct {
		name string
		msg  string
		refs []TableRef
		want bool
	}{
		{"plain", "Catalog Error: Table with name orders does not exist!\nDid you mean \"shop.orders\"?", []TableRef{unq("orders")}, true},
		{"case differs", "Catalog Error: Table with name ORDERS does not exist!", []TableRef{unq("orders")}, true},
		{"name with a space", "Catalog Error: Table with name my orders does not exist!", []TableRef{unq("my orders")}, true},
		{"qualified only", "Catalog Error: Table with name nope does not exist!", []TableRef{{Schema: "shop", Name: "nope"}}, false},
		{"catalog qualified", "Catalog Error: Table with name nope does not exist!", []TableRef{{Catalog: "memory", Name: "nope"}}, false},
		{"another table named", "Catalog Error: Table with name nope does not exist!", []TableRef{{Schema: "shop", Name: "nope"}, unq("orders")}, false},
		{"prefix of another name", "Catalog Error: Table with name orders_old does not exist!", []TableRef{unq("orders")}, false},
		{"not a catalog error", "Binder Error: Referenced column \"orders\" not found", []TableRef{unq("orders")}, false},
		{"no refs", "Catalog Error: Table with name orders does not exist!", nil, false},
		{"empty message", "", []TableRef{unq("orders")}, false},
		{"dual", "Catalog Error: Table with name DUAL does not exist!", []TableRef{unq("DUAL")}, false},
	}
	for _, c := range cases {
		if got := noDatabaseTable(c.msg, c.refs); got != c.want {
			t.Errorf("%s: noDatabaseTable = %v, want %v", c.name, got, c.want)
		}
	}
}
