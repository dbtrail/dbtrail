//go:build integration

package consoleapp

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/pgshim"
)

// Grafana on the PostgreSQL port (#3614), against a real PostgreSQL and the
// snapshot of it the port serves: its "test the connection" is pgx's Ping, a
// comment alone ("-- ping"), and its time macros write the interval of a
// group with an exponent ($__timeGroupAlias(created_at, '30d') is
// floor(extract(epoch from created_at)/2.592e+06)*2.592e+06). Both are
// answered on a server whose copy answers alone, and the copy answers the
// numbers as PostgreSQL does.

const pgGrafanaTable = "g3614_orders"

func pgGrafanaSetup() []string {
	return []string{
		"CREATE TABLE " + pgGrafanaTable + " (id int PRIMARY KEY, created_at timestamptz, total numeric(10,2))",
		"INSERT INTO " + pgGrafanaTable + " VALUES " +
			"(1, '2024-06-03 10:00:00+00', 10.50), (2, '2024-06-20 23:59:59+00', 4.25), (3, '2024-07-01 00:00:00+00', 7.00), " +
			"(4, '2024-08-15 12:30:00+00', 100.10), (5, '2025-01-01 00:00:01+00', 3.33), (6, '2025-03-31 18:00:00+00', 0.01)",
	}
}

// pgGrafanaStatements are what Grafana sends for its time macros, and other
// numbers with an exponent, each beside the same statement with its numbers
// written without one: the port answers the two alike (#3614: a number with
// an exponent is taken like any other number). grafana marks the ones that
// must be answered, not refused, on either kind of server; asSource the
// ones answered as the source answers them wherever the second is answered.
// A division of written decimals is not among those: a copy that answers
// alone writes its quotient with the engine's digits (3.5 for PostgreSQL's
// 3.5000000000000000), written with an exponent or without.
var pgGrafanaStatements = []struct {
	exp, plain string
	grafana    bool
	asSource   bool
}{
	{`SELECT floor(extract(epoch from created_at)/2.592e+06)*2.592e+06 AS "time", count(*) AS n, sum(total) AS revenue FROM ` + pgGrafanaTable + ` GROUP BY 1 ORDER BY 1`,
		`SELECT floor(extract(epoch from created_at)/2592000.)*2592000. AS "time", count(*) AS n, sum(total) AS revenue FROM ` + pgGrafanaTable + ` GROUP BY 1 ORDER BY 1`, true, true},
	{`SELECT floor(extract(epoch from created_at)/6e+04)*6e+04 AS "time", count(*) FROM ` + pgGrafanaTable + ` GROUP BY 1 ORDER BY 1`,
		`SELECT floor(extract(epoch from created_at)/60000.)*60000. AS "time", count(*) FROM ` + pgGrafanaTable + ` GROUP BY 1 ORDER BY 1`, true, true},
	{`SELECT 1.5e-3 * 2, 1e2, 1.50e1, -2.5E-1`, `SELECT 0.0015 * 2, 100., 15.0, -0.25`, false, true},
	{`SELECT 7 / 2e0`, `SELECT 7 / 2.`, false, false},
	{`SELECT id, total * 1e-2 FROM ` + pgGrafanaTable + ` ORDER BY id`, `SELECT id, total * 0.01 FROM ` + pgGrafanaTable + ` ORDER BY id`, false, true},
}

func TestIntegrationPGRouterGrafana_3614(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	for _, tc := range []struct {
		name     string
		copyOnly bool
		slot     string
	}{
		{"a server whose copy answers alone", true, "g3614_alone_slot"},
		{"a server with a forwarding account", false, "g3614_fwd_slot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := startPGPortFor(t, ctx, nil, pgPortFixture{table: pgGrafanaTable, slot: tc.slot, pub: tc.slot + "_pub",
				copyOnly: tc.copyOnly, setup: pgGrafanaSetup()})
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
						if v > before[k] {
							return rows, k
						}
					}
					time.Sleep(20 * time.Millisecond)
				}
				return rows, ""
			}

			// Grafana's "Save & test", by both protocols.
			for name, mode := range map[string]pgx.QueryExecMode{"extended": pgx.QueryExecModeCacheStatement, "simple": pgx.QueryExecModeSimpleProtocol} {
				c := pgxConn(t, ctx, env.portDSN(), mode)
				if err := c.Ping(ctx); err != nil {
					t.Errorf("Ping (%s): %v", name, err)
				}
			}

			source, err := pgconn.Connect(ctx, env.sourceDSN)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { source.Close(context.Background()) })
			port := pgClient(t, ctx, env.portDSN(), nil)
			for _, st := range pgGrafanaStatements {
				want := pgRows(t, source, st.exp)
				got, reason := answered(port, st.exp)
				plain, plainReason := answered(port, st.plain)
				if got != plain || reason != plainReason {
					t.Errorf("%s:\n with the exponent: %q (%s)\n  written without: %q (%s)", st.exp, got, reason, plain, plainReason)
				}
				if st.grafana && strings.HasPrefix(got, "error") {
					t.Errorf("%s: refused: %s", st.exp, got)
				}
				if st.asSource && !strings.HasPrefix(plain, "error") && got != want {
					t.Errorf("%s:\n the port: %q\nthe source: %q", st.exp, got, want)
				}
				// The types the copy announces: the same with the exponent and
				// without, and, with a forwarding account, the source's where the
				// rows are the source's. A copy that answers alone announces its
				// engine's double precision for extract(epoch ...) arithmetic, the
				// same digits as PostgreSQL's numeric, before #3614 as after it.
				if a, b := pgTypeOIDs(t, port, st.exp), pgTypeOIDs(t, port, st.plain); a != b {
					t.Errorf("%s: column types %s, written without the exponent %s", st.exp, a, b)
				} else if src := pgTypeOIDs(t, source, st.exp); !tc.copyOnly && st.asSource && !strings.HasPrefix(plain, "error") && a != src {
					t.Errorf("%s: column types %s on the port, %s on the source", st.exp, a, src)
				}
				if !tc.copyOnly && st.grafana && reason != pgshim.ReasonAnswersTheSame {
					t.Errorf("%s: answered for %q, want the copy (%s)", st.exp, reason, pgshim.ReasonAnswersTheSame)
				}
			}
		})
	}
}

// pgTypeOIDs is the type of each column stmt's answer announces on c, or
// "error <code>".
func pgTypeOIDs(t *testing.T, c *pgconn.PgConn, stmt string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mrr := c.Exec(ctx, stmt)
	var oids []string
	for mrr.NextResult() {
		rr := mrr.ResultReader()
		for _, f := range rr.FieldDescriptions() {
			oids = append(oids, strconv.FormatUint(uint64(f.DataTypeOID), 10))
		}
		_, _ = rr.Close()
	}
	if err := mrr.Close(); err != nil {
		return "error " + pgCode(err)
	}
	return strings.Join(oids, ",")
}
