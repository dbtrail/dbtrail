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
		"INSERT INTO " + table + " VALUES (1, 'B', 'one'), (2, 'a', 'two'), (3, 'ab', 'three')",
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
	if got := pgRows(t, source, "SELECT code FROM "+table+" ORDER BY code"); got != "a  \nab \nB  " {
		t.Fatalf("PostgreSQL itself sorts the codes %q, want a, ab, B: the test's premise", got)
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
	} {
		want := unpadded(pgRows(t, source, stmt))
		got := pgRows(t, c, stmt)
		t.Logf("port: %s -> %q; PostgreSQL, unpadded: %q", stmt, got, want)
		if got != want {
			t.Errorf("%s: %q, want PostgreSQL's %q", stmt, got, want)
		}
	}
}
