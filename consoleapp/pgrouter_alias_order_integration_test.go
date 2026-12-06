//go:build integration

package consoleapp

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// The main ORDER BY of a char(n) column on a server that sends nothing to its
// source, against a real PostgreSQL and the snapshot of it the port serves.
// PostgreSQL sorts text by the database's collation (a, ab, B) and the copy
// by bytes (B, a, ab), so where the copy's answer would be the only one, a
// statement that sorts by the column is refused (trimmed.go). Sorting by a
// name the select list gives the column, or by its position, sorts by the
// column too, and is refused the same.

func pgAliasOrderSetup(table string) []string {
	return []string{
		"CREATE TABLE " + table + " (id int PRIMARY KEY, code char(3), label text)",
		"INSERT INTO " + table + " VALUES (1, 'B', 'one'), (2, 'a', 'two'), (3, 'ab', 'three'), (4, 'á', 'four'), (5, 'Z', 'five')",
	}
}

func TestIntegrationPGRouterAliasOrderNoSource(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	const table = "pgao_alone"
	env := startPGPortFor(t, ctx, nil, pgPortFixture{table: table, slot: "pgao_alone_slot", pub: "pgao_alone_pub", copyOnly: true, setup: pgAliasOrderSetup(table)})
	source, err := pgconn.Connect(ctx, env.sourceDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { source.Close(context.Background()) })
	c := pgClient(t, ctx, env.portDSN(), nil)
	if got := pgRows(t, source, "SELECT code FROM "+table+" ORDER BY code"); got != "a  \ná  \nab \nB  \nZ  " {
		t.Fatalf("PostgreSQL itself sorts the codes %q, want a, á, ab, B, Z: the test's premise", got)
	}
	// Sorted by the column, by a name given to it, or by its position: the
	// copy's order of text, refused.
	for _, stmt := range []string{
		"SELECT id, code FROM " + table + " ORDER BY code, id",
		"SELECT id, code AS x FROM " + table + " ORDER BY x, id",
		"SELECT id, code x FROM " + table + " ORDER BY x, id",
		"SELECT id, t.code AS x FROM " + table + " t ORDER BY x DESC, id",
		`SELECT id, code AS "X" FROM ` + table + ` ORDER BY "X", id`,
		"SELECT id, substr(code, 1, 2) AS x FROM " + table + " ORDER BY x, id",
		"SELECT id, code FROM " + table + " ORDER BY 2, 1",
		"SELECT * FROM " + table + " ORDER BY 2, 1",
		"SELECT id, code AS x FROM " + table + " ORDER BY x DESC NULLS LAST, id",
		// In parentheses.
		"SELECT id, code AS x FROM " + table + " ORDER BY (x), id",
		"SELECT id, code AS x FROM " + table + " ORDER BY ((x)) DESC, id",
		"SELECT id, code FROM " + table + " ORDER BY (2), 1",
		"SELECT * FROM " + table + " ORDER BY (2), 1",
	} {
		got := pgRows(t, c, stmt)
		t.Logf("port: %s -> %q; PostgreSQL: %q", stmt, got, pgRows(t, source, stmt))
		if !strings.HasPrefix(got, "error 0A000") || !strings.Contains(got, "order of text") {
			t.Errorf("%s: %q, want it refused (0A000) for the copy's order of text", stmt, got)
		}
	}
	// Sorted by something else: the copy's answer is PostgreSQL's, the
	// char(n) written without its padding (#3219).
	unpadded := func(rows string) string {
		lines := strings.Split(rows, "\n")
		for i, l := range lines {
			cells := strings.Split(l, "|")
			for j := range cells {
				cells[j] = strings.TrimRight(cells[j], " ")
			}
			lines[i] = strings.Join(cells, "|")
		}
		return strings.Join(lines, "\n")
	}
	for _, stmt := range []string{
		"SELECT id, code AS x FROM " + table + " ORDER BY id",
		"SELECT id, code FROM " + table + " ORDER BY 1",
		"SELECT id AS x, code FROM " + table + " ORDER BY x",
		"SELECT id, code AS x FROM " + table + " WHERE code = 'a' ORDER BY id",
		// A * over the table: its first column is id.
		"SELECT * FROM " + table + " ORDER BY 1",
		// A value that is not the column's text.
		"SELECT count(code) AS n, id FROM " + table + " GROUP BY id ORDER BY n, id",
		"SELECT code IS NULL AS z, id FROM " + table + " ORDER BY z, id",
	} {
		want := unpadded(pgRows(t, source, stmt))
		got := pgRows(t, c, stmt)
		t.Logf("port: %s -> %q; PostgreSQL, unpadded: %q", stmt, got, want)
		if got != want {
			t.Errorf("%s: %q, want PostgreSQL's %q", stmt, got, want)
		}
	}
	// Renamed by a WITH's list of column names and sorted under the new name:
	// refused for the renaming itself.
	withList := "WITH s(i, y) AS (SELECT id, code FROM " + table + ") SELECT i, y FROM s ORDER BY y, i"
	got := pgRows(t, c, withList)
	t.Logf("port: %s -> %q; PostgreSQL: %q", withList, got, pgRows(t, source, withList))
	if !strings.HasPrefix(got, "error 0A000") || !strings.Contains(got, "list of column names") {
		t.Errorf("%s: %q, want it refused (0A000) for the WITH's list", withList, got)
	}
	// A name of the select list inside an expression of an ORDER BY or a
	// window: PostgreSQL refuses it, and so does the port, where the copy
	// would answer.
	for _, stmt := range []string{
		"SELECT id, code AS x FROM " + table + ` ORDER BY x COLLATE "C"`,
		"SELECT id, code AS x FROM " + table + " ORDER BY x || ''",
		"SELECT id, label AS x FROM " + table + " ORDER BY lower(x)",
		"SELECT id, label AS x, row_number() OVER (ORDER BY x) AS n FROM " + table,
	} {
		want := pgRows(t, source, stmt)
		got := pgRows(t, c, stmt)
		t.Logf("port: %s -> %q; PostgreSQL: %q", stmt, got, want)
		if !strings.HasPrefix(want, "error 42703") {
			t.Errorf("%s: PostgreSQL answers %q, want 42703: the test's premise", stmt, want)
		}
		if !strings.HasPrefix(got, "error 0A000") {
			t.Errorf("%s: %q, want it refused (0A000)", stmt, got)
		}
	}
}
