//go:build integration

package consoleapp

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/hiderules"
	"github.com/dbtrail/dbtrail/internal/pgshim"
)

// Metabase's sync on the PostgreSQL port (#3579), against a real PostgreSQL
// and the snapshot of it the port serves: each catalog statement Metabase
// 0.57 sends (internal/pgshim/testdata/catalog_3579_metabase.sql) is answered
// by the port from the copy's catalog, on a server whose copy answers alone
// and on one with a forwarding account, and none goes to the source. Where
// the source's answer is the copy's too (the table's columns, its key), the
// two are the same.

const pgMetabaseTable = "m3579_orders"

func pgMetabaseSetup() []string {
	return []string{
		// legacy is dropped: the source then numbers the columns after it
		// with a gap (total is 4), which pgjdbc's lookup by column number
		// must follow.
		"CREATE TABLE " + pgMetabaseTable + " (id bigint PRIMARY KEY, customer int NOT NULL, legacy int, total numeric(10,2) NOT NULL, note text DEFAULT 'x', created timestamptz, ok boolean)",
		"ALTER TABLE " + pgMetabaseTable + " DROP COLUMN legacy",
		"INSERT INTO " + pgMetabaseTable + " VALUES (1, 7, 10.50, 'a', '2025-01-01 00:00:00+00', true)",
	}
}

// metabaseCaptured is the captured statements, each with its table and
// schema arguments pointed at this test's table.
func metabaseCaptured(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile("../internal/pgshim/testdata/catalog_3579_metabase.sql")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for i, block := range strings.Split(string(b), "\n====\n") {
		if i == 0 {
			continue
		}
		if s := strings.TrimSpace(block); s != "" {
			out = append(out, strings.ReplaceAll(s, "'orders'", "'"+pgMetabaseTable+"'"))
		}
	}
	if len(out) != 9 {
		t.Fatalf("%d captured statements, want 9", len(out))
	}
	return out
}

func TestIntegrationPGRouterMetabase_3579(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	for _, tc := range []struct {
		name     string
		copyOnly bool
		slot     string
	}{
		{"a server whose copy answers alone", true, "m3579_alone_slot"},
		{"a server with a forwarding account", false, "m3579_fwd_slot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := startPGPortFor(t, ctx, nil, pgPortFixture{table: pgMetabaseTable, slot: tc.slot, pub: tc.slot + "_pub",
				copyOnly: tc.copyOnly, setup: pgMetabaseSetup()})
			reasons := func() map[string]uint64 {
				out := map[string]uint64{}
				for k, v := range env.routes.doc("").Servers[env.serverID].Reasons {
					out[k] = v
				}
				return out
			}
			before := reasons()
			source, err := pgconn.Connect(ctx, env.sourceDSN)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { source.Close(context.Background()) })
			port := pgClient(t, ctx, env.portDSN(), nil)
			st := metabaseCaptured(t)

			// Every statement is answered, none refused.
			answers := make([]string, len(st))
			for i, q := range st {
				answers[i] = pgRows(t, port, q)
				if strings.HasPrefix(answers[i], "error") {
					t.Errorf("refused: %s\n%s", answers[i], q)
				}
			}
			has := func(i int, row string) {
				t.Helper()
				for _, l := range strings.Split(answers[i], "\n") {
					if l == row {
						return
					}
				}
				t.Errorf("statement %d answered %q, which lacks %q", i, answers[i], row)
			}
			has(0, "public|pgsrv")
			has(1, "NULL|public|"+pgMetabaseTable+"|f|t|f|f")
			has(2, "public|"+pgMetabaseTable+"|TABLE|NULL|NULL")
			if answers[3] != "" || answers[7] != "" {
				t.Errorf("enums %q, foreign keys %q: want none", answers[3], answers[7])
			}

			// As the source answers them, for this table: its columns (the
			// source's comment column is NULL too), getColumns and the key.
			only := func(s string) string {
				var keep []string
				for _, l := range strings.Split(s, "\n") {
					if strings.Contains(l, "|"+pgMetabaseTable+"|") {
						keep = append(keep, l)
					}
				}
				return strings.Join(keep, "\n")
			}
			for _, i := range []int{4, 5, 6} {
				p, s := only(answers[i]), only(pgRows(t, source, st[i]))
				if i != 4 {
					// The database's name: the port's is the server's.
					p, s = dropFirst(p), dropFirst(s)
				}
				if p == "" || p != s {
					t.Errorf("statement %d:\n the port: %q\nthe source: %q", i, p, s)
				}
			}

			// Metabase's table list as pgjdbc sends it, its arguments bound.
			c := pgxConn(t, ctx, env.portDSN(), pgx.QueryExecModeCacheStatement)
			q := strings.NewReplacer(`=  0 `, `= $1`, `!~  '^pg_' `, `!~ $2`, `<>  'information_schema' `, `<> $3`, `IN ( 'public' )`, `IN ($4)`).Replace(st[2])
			rows, err := c.Query(ctx, q, int32(0), "^pg_", "information_schema", "public")
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for rows.Next() {
				vals, err := rows.Values()
				if err != nil {
					t.Fatal(err)
				}
				found = found || vals[1] == pgMetabaseTable
			}
			if rows.Err() != nil || !found {
				t.Errorf("the table list, bound: found %v, %v", found, rows.Err())
			}

			// pgjdbc's lookup of a result's columns, by the table's OID on
			// the source and the columns' numbers there, past the dropped
			// one: as the source answers it.
			oid := pgRows(t, source, "SELECT '"+pgMetabaseTable+"'::regclass::oid")
			lookup := func(attnums ...int) string {
				var vals []string
				for i, n := range attnums {
					if i == 0 {
						vals = append(vals, fmt.Sprintf("SELECT %s AS oid , %d AS attnum", oid, n))
					} else {
						vals = append(vals, fmt.Sprintf("SELECT %s, %d", oid, n))
					}
				}
				return lookupPrefix + strings.Join(vals, " UNION ALL ") + ") vals ON (c.oid = vals.oid AND a.attnum = vals.attnum) where c.oid in (" + oid + ")"
			}
			lq := lookup(1, 2, 4, 5, 7)
			if p, s := pgRows(t, port, lq), pgRows(t, source, lq); p != s || !strings.Contains(p, "|4|total|") {
				t.Errorf("the columns by number:\n the port: %q\nthe source: %q", p, s)
			}

			// Nothing went to the source for the catalog.
			if n := reasons()[pgshim.ReasonCatalogNotOnCopy] - before[pgshim.ReasonCatalogNotOnCopy]; n != 0 {
				t.Errorf("%d catalog statements were sent to the source", n)
			}

			// A column the server hides is in none of the answers.
			rules, err := hiderules.Parse(hiderules.Rules{Columns: []string{"public." + pgMetabaseTable + ".note"}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := env.owner.SetHidden(env.serverID, rules); err != nil {
				t.Fatal(err)
			}
			env.srv.RefreshFollowedFiles()
			hidden := pgClient(t, ctx, env.portDSN(), nil)
			for _, q := range []string{st[4], st[5], lq} {
				if got := pgRows(t, hidden, q); strings.HasPrefix(got, "error") || strings.Contains(got, "|note|") || strings.HasPrefix(got, "note|") {
					t.Errorf("with note hidden: %q\n%s", got, q)
				}
			}
		})
	}
}

// dropFirst is each line without its first cell.
func dropFirst(s string) string {
	lines := strings.Split(s, "\n")
	for i, l := range lines {
		if j := strings.IndexByte(l, '|'); j >= 0 {
			lines[i] = l[j+1:]
		}
	}
	return strings.Join(lines, "\n")
}

// lookupPrefix is pgjdbc's lookup of a result's columns up to its list of
// (OID, column number) pairs.
const lookupPrefix = `SELECT c.oid, a.attnum, a.attname, c.relname, n.nspname, a.attnotnull OR (t.typtype = 'd' AND t.typnotnull), a.attidentity != '' OR pg_catalog.pg_get_expr(d.adbin, d.adrelid) LIKE '%nextval(%' FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON (c.relnamespace = n.oid) JOIN pg_catalog.pg_attribute a ON (c.oid = a.attrelid) JOIN pg_catalog.pg_type t ON (a.atttypid = t.oid) LEFT JOIN pg_catalog.pg_attrdef d ON (d.adrelid = a.attrelid AND d.adnum = a.attnum) JOIN (`
