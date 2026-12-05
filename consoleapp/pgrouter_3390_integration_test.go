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

// Columns named like words of PostgreSQL's syntax on the PostgreSQL port
// (#3390), against a real PostgreSQL and the snapshot of it the port serves.
// The columns are bytea, a type the copy does not compare as PostgreSQL does,
// so a statement that uses one is the source's, or refused where there is no
// source. ORDER BY, extract(year FROM d) and NULLS FIRST use none of them,
// and the copy answers them.

// pgKeywordSetup is the table: by, year, order, asc, first and partition
// are bytea.
func pgKeywordSetup(table string) []string {
	return []string{
		"CREATE TABLE " + table + ` (id int PRIMARY KEY, d date, "by" bytea, "year" bytea, "order" bytea, "asc" bytea, "first" bytea, "partition" bytea)`,
		"INSERT INTO " + table + ` VALUES
		(1, '2024-05-01', '\x01', '\x02', '\x03', '\x04', '\x05', '\x61'),
		(2, '2025-06-02', '\x00', '\x00', '\x00', '\x00', '\x00', '\x62'),
		(3, '2023-01-03', '\x02', '\x01', '\x02', '\x01', '\x02', '\x00')`,
	}
}

// pgKeywordCopy are statements that use none of the columns: the copy
// answers them, as PostgreSQL does.
func pgKeywordCopy(table string) []string {
	return []string{
		"SELECT id FROM " + table + " ORDER BY id",
		"SELECT id FROM " + table + " ORDER BY id DESC NULLS FIRST",
		"SELECT id FROM " + table + " ORDER BY 1",
		"SELECT id, extract(year FROM d) AS y FROM " + table + " ORDER BY id",
		"SELECT id AS by FROM " + table + " ORDER BY id ASC",
		// The column shown whole: the copy writes it as PostgreSQL does.
		`SELECT "by", year FROM ` + table + " WHERE id = 1",
	}
}

// pgKeywordUse are statements that use a column for real: quoted, bare where
// PostgreSQL reads a name, or sorted by.
func pgKeywordUse(table string) []string {
	return []string{
		"SELECT id FROM " + table + ` WHERE "by" = '\x01'`,
		"SELECT id FROM " + table + ` WHERE year = '\x01'`,
		"SELECT id FROM " + table + ` ORDER BY "by", id`,
		"SELECT id FROM " + table + " ORDER BY first, id",
		"SELECT id FROM " + table + ` ORDER BY "order" DESC, id`,
		// A column named partition before by, where no window opens: by is
		// the name given to the comparison.
		"SELECT id, 'a' < partition by FROM " + table + " ORDER BY id",
	}
}

func TestIntegrationPGRouterKeywordNotColumn_3390(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	t.Run("with a forwarding account the copy answers the keywords and the source the uses", func(t *testing.T) {
		const table = "pgkw_fwd"
		env := startPGPortFor(t, ctx, nil, pgPortFixture{table: table, slot: "pgkw_fwd_slot", pub: "pgkw_fwd_pub", setup: pgKeywordSetup(table)})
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
		// answered runs stmt on the port and says which reason the port
		// counted for it.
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
		for _, stmt := range pgKeywordCopy(table) {
			want := pgRows(t, source, stmt)
			got, reason := answered(c, stmt)
			t.Logf("port: %s -> %q (%s); PostgreSQL: %q", stmt, got, reason, want)
			if got != want || reason != pgshim.ReasonAnswersTheSame {
				t.Errorf("%s: %q (%s), want PostgreSQL's %q from the copy", stmt, got, reason, want)
			}
		}
		for _, stmt := range pgKeywordUse(table) {
			want := pgRows(t, source, stmt)
			got, reason := answered(c, stmt)
			t.Logf("port: %s -> %q (%s); PostgreSQL: %q", stmt, got, reason, want)
			if got != want || reason != pgshim.ReasonVeto {
				t.Errorf("%s: %q (%s), want PostgreSQL's %q from the source, as a veto", stmt, got, reason, want)
			}
		}
	})

	// A server that hides tables or columns sends nothing to its source: the
	// copy answers alone, and refuses a real use of the column.
	t.Run("a server that sends nothing to its source answers the keywords and refuses the uses", func(t *testing.T) {
		const table = "pgkw_alone"
		env := startPGPortFor(t, ctx, nil, pgPortFixture{table: table, slot: "pgkw_alone_slot", pub: "pgkw_alone_pub", copyOnly: true, setup: pgKeywordSetup(table)})
		source, err := pgconn.Connect(ctx, env.sourceDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { source.Close(context.Background()) })
		c := pgClient(t, ctx, env.portDSN(), nil)
		for _, stmt := range pgKeywordCopy(table) {
			want := pgRows(t, source, stmt)
			got := pgRows(t, c, stmt)
			t.Logf("port: %s -> %q; PostgreSQL: %q", stmt, got, want)
			if got != want {
				t.Errorf("%s: %q, want PostgreSQL's %q", stmt, got, want)
			}
		}
		// Sent to the source by other rules where it can forward; here, with
		// none, the copy answers them.
		for _, stmt := range []string{
			"SELECT id, row_number() OVER (PARTITION BY d ORDER BY id) AS n FROM " + table + " ORDER BY id",
			"SELECT id FROM " + table + " ORDER BY id FETCH FIRST 2 ROWS ONLY",
		} {
			want := pgRows(t, source, stmt)
			got := pgRows(t, c, stmt)
			t.Logf("port: %s -> %q; PostgreSQL: %q", stmt, got, want)
			if got != want {
				t.Errorf("%s: %q, want PostgreSQL's %q", stmt, got, want)
			}
		}
		for _, stmt := range pgKeywordUse(table) {
			got := pgRows(t, c, stmt)
			t.Logf("port: %s -> %q", stmt, got)
			if !strings.HasPrefix(got, "error 0A000") || !strings.Contains(got, "does not compare as PostgreSQL does") {
				t.Errorf("%s: %q, want it refused (0A000) for the column's type", stmt, got)
			}
		}
	})
}
