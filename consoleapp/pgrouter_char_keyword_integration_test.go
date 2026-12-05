//go:build integration

package consoleapp

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/pgshim"
)

// char(n) columns named like words of PostgreSQL's syntax on the PostgreSQL
// port, against a real PostgreSQL and the snapshot of it the port serves.
// The copy holds a char(n) without its padding (#3219), and a statement that
// uses one where the padding counts is the source's, or refused where there
// is no source. ORDER BY, extract(year FROM d) and NULLS FIRST use none of
// them, and the copy answers them (#3390, for the columns of user_types.go).

// pgCharKeywordSetup is the table: by, year, order and first are char(n).
func pgCharKeywordSetup(table string) []string {
	return []string{
		"CREATE TABLE " + table + ` (id int PRIMARY KEY, d date, "by" char(5), "year" char(4), "order" char(3), "first" char(2))`,
		"INSERT INTO " + table + ` VALUES
		(1, '2024-05-01', 'ab', 'x', 'a', 'z'),
		(2, '2025-06-02', 'abc', 'y', 'b', 'y'),
		(3, '2023-01-03', 'ab', 'x', 'c', 'x')`,
	}
}

// pgCharKeywordCopy use none of the columns: the copy answers them, as
// PostgreSQL does.
func pgCharKeywordCopy(table string) []string {
	return []string{
		"SELECT id FROM " + table + " ORDER BY id",
		"SELECT id FROM " + table + " ORDER BY id DESC NULLS FIRST",
		"SELECT id, extract(year FROM d) AS y FROM " + table + " ORDER BY id",
		"SELECT id, count(*) AS n FROM " + table + " GROUP BY id ORDER BY id ASC",
		// A use the copy answers as PostgreSQL does (trimmed.go).
		"SELECT id FROM " + table + ` WHERE "by" = 'ab' ORDER BY id`,
	}
}

// pgCharKeywordUse use a column where its padding counts.
func pgCharKeywordUse(table string) []string {
	return []string{
		"SELECT id FROM " + table + ` WHERE "by" = 'ab ' ORDER BY id`,
		"SELECT id, length(year) AS n FROM " + table + " ORDER BY id",
		"SELECT id, first || '|' AS f FROM " + table + " ORDER BY id",
		"SELECT id FROM " + table + ` WHERE "order" LIKE 'a_' ORDER BY id`,
		// After a dot, order is the column, and by the name given to it.
		"SELECT t.order by, count(*) AS n FROM " + table + " t GROUP BY by, t.order ORDER BY t.order, by",
		// A name given to another value, spelled like the column: it
		// counts as the column, as it always did (a key of GROUP BY written
		// with it is ambiguous on PostgreSQL).
		"SELECT id AS year FROM " + table + " ORDER BY id",
	}
}

func TestIntegrationPGRouterCharKeywordNotColumn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	t.Run("with a forwarding account the copy answers the keywords and the source the uses", func(t *testing.T) {
		const table = "pgckw_fwd"
		env := startPGPortFor(t, ctx, nil, pgPortFixture{table: table, slot: "pgckw_fwd_slot", pub: "pgckw_fwd_pub", setup: pgCharKeywordSetup(table)})
		source, err := pgconn.Connect(ctx, env.sourceDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { source.Close(context.Background()) })
		reasons := func() map[string]uint64 {
			out := map[string]uint64{}
			for k, v := range env.routes.doc("").Servers[env.serverID].Reasons {
				out[k] = v
			}
			return out
		}
		answered := func(c *pgconn.PgConn, stmt string) (rows, reason string) {
			t.Helper()
			before := reasons()
			rows = pgRows(t, c, stmt)
			for range 100 {
				for k, v := range reasons() {
					if v == before[k]+1 {
						return rows, k
					}
				}
				time.Sleep(20 * time.Millisecond)
			}
			t.Fatalf("%s: answered %q, and the port's status counted nothing for it", stmt, rows)
			return "", ""
		}
		// The copy first: once the source answered a connection, the copy's
		// older answers are not given to it (#2985).
		c := pgClient(t, ctx, env.portDSN(), nil)
		for _, stmt := range pgCharKeywordCopy(table) {
			want := pgRows(t, source, stmt)
			got, reason := answered(c, stmt)
			t.Logf("port: %s -> %q (%s); PostgreSQL: %q", stmt, got, reason, want)
			if got != want || reason != pgshim.ReasonAnswersTheSame {
				t.Errorf("%s: %q (%s), want PostgreSQL's %q from the copy", stmt, got, reason, want)
			}
		}
		for _, stmt := range pgCharKeywordUse(table) {
			want := pgRows(t, source, stmt)
			got, reason := answered(c, stmt)
			t.Logf("port: %s -> %q (%s); PostgreSQL: %q", stmt, got, reason, want)
			if got != want || reason != pgshim.ReasonVeto {
				t.Errorf("%s: %q (%s), want PostgreSQL's %q from the source, as a veto", stmt, got, reason, want)
			}
		}
	})

	t.Run("a server that sends nothing to its source answers the keywords and refuses the uses", func(t *testing.T) {
		const table = "pgckw_alone"
		env := startPGPortFor(t, ctx, nil, pgPortFixture{table: table, slot: "pgckw_alone_slot", pub: "pgckw_alone_pub", copyOnly: true, setup: pgCharKeywordSetup(table)})
		source, err := pgconn.Connect(ctx, env.sourceDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { source.Close(context.Background()) })
		c := pgClient(t, ctx, env.portDSN(), nil)
		for _, stmt := range pgCharKeywordCopy(table) {
			want := pgRows(t, source, stmt)
			got := pgRows(t, c, stmt)
			t.Logf("port: %s -> %q; PostgreSQL: %q", stmt, got, want)
			if got != want {
				t.Errorf("%s: %q, want PostgreSQL's %q", stmt, got, want)
			}
		}
		for _, stmt := range pgCharKeywordUse(table) {
			got := pgRows(t, c, stmt)
			t.Logf("port: %s -> %q", stmt, got)
			if !strings.HasPrefix(got, "error 0A000") || !strings.Contains(got, "char(n)") {
				t.Errorf("%s: %q, want it refused (0A000) for the char(n) column", stmt, got)
			}
		}
	})
}
