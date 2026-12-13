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

// Grafana's $__timeFilter on the PostgreSQL port, against a real PostgreSQL
// and the snapshot of it the port serves: Grafana writes the panel's range
// as RFC 3339 strings in UTC (created_at BETWEEN '2024-06-03T10:00:00Z' AND
// ...). A Z is an offset of zero, the same moment whether it is dropped (a
// timestamp column on PostgreSQL) or applied, so the copy answers the panel,
// with PostgreSQL's rows, on a timestamp and on a timestamp with time zone.
// Another offset against a timestamp stays the source's.

const pgTimeFilterTable = "tf_orders"

func pgTimeFilterSetup() []string {
	return []string{
		"CREATE TABLE " + pgTimeFilterTable + " (id int PRIMARY KEY, created_at timestamp, seen_at timestamptz, total numeric(10,2))",
		"INSERT INTO " + pgTimeFilterTable + " VALUES " +
			"(1, '2024-06-03 10:00:00', '2024-06-03 10:00:00+00', 10.50), " +
			"(2, '2024-06-03 09:59:59.999999', '2024-06-03 09:59:59.999999+00', 4.25), " +
			"(3, '2024-06-20 23:59:59', '2024-06-20 23:59:59+00', 7.00), " +
			"(4, '2024-07-01 00:00:00', '2024-07-01 00:00:00+00', 100.10), " +
			"(5, '2024-07-01 00:00:00.000001', '2024-06-30 19:00:00.000001-05', 3.33), " +
			"(6, '2025-03-30 01:30:00', '2025-03-30 01:30:00+01', 0.01)",
	}
}

func TestIntegrationPGRouterGrafanaTimeFilter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	tbl := pgTimeFilterTable
	toCopy := []string{
		// $__timeFilter(created_at) and $__timeFilter(seen_at), as Grafana 13 writes them.
		`SELECT created_at AS "time", total FROM ` + tbl + ` WHERE created_at BETWEEN '2024-06-03T10:00:00Z' AND '2024-07-01T00:00:00Z' ORDER BY 1`,
		`SELECT seen_at AS "time", total FROM ` + tbl + ` WHERE seen_at BETWEEN '2024-06-03T10:00:00Z' AND '2024-07-01T00:00:00Z' ORDER BY 1`,
		`SELECT date_trunc('day', created_at) AS "time", count(*), sum(total) FROM ` + tbl + ` WHERE created_at BETWEEN '2024-06-01T00:00:00.000Z' AND '2024-07-01T00:00:00.000Z' GROUP BY 1 ORDER BY 1`,
		`SELECT floor(extract(epoch from seen_at)/86400)*86400 AS "time", count(*) FROM ` + tbl + ` WHERE seen_at BETWEEN '2024-06-01T00:00:00Z' AND '2025-12-31T23:59:59Z' GROUP BY 1 ORDER BY 1`,
		// The bounds a microsecond either side, and the other spellings of zero.
		`SELECT id FROM ` + tbl + ` WHERE created_at >= '2024-06-03T09:59:59.999999Z' AND created_at < '2024-07-01T00:00:00.000001Z' ORDER BY id`,
		`SELECT id FROM ` + tbl + ` WHERE seen_at > '2024-06-30 23:59:59+00' AND seen_at <= '2024-07-01T00:00:00.000001+00:00' ORDER BY id`,
		`SELECT id FROM ` + tbl + ` WHERE "created_at" BETWEEN '2025-03-30T00:00:00-00:00' AND '2025-03-30T02:00:00+0000' ORDER BY id`,
		`SELECT id FROM ` + tbl + ` WHERE "public"."` + tbl + `"."seen_at" BETWEEN '2025-03-30T00:00:00Z' AND '2025-03-30T01:00:00Z' ORDER BY id`,
	}
	// Another offset against a timestamp: PostgreSQL drops it; the source
	// answers, as it does for a loose date.
	toSource := []string{
		`SELECT id FROM ` + tbl + ` WHERE created_at BETWEEN '2024-06-03T10:00:00+02:00' AND '2024-07-01T00:00:00Z' ORDER BY id`,
		`SELECT id FROM ` + tbl + ` WHERE "created_at" >= '2024-06-03T05:00:00-05:00' ORDER BY id`,
		// A loose date against a timestamp with time zone: the year 2024 on
		// PostgreSQL, 24 on the copy.
		`SELECT id FROM ` + tbl + ` WHERE "seen_at" >= '24-06-21' ORDER BY id`,
	}

	for _, tc := range []struct {
		name     string
		copyOnly bool
		slot     string
	}{
		{"a server whose copy answers alone", true, "tf_alone_slot"},
		{"a server with a forwarding account", false, "tf_fwd_slot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := startPGPortFor(t, ctx, nil, pgPortFixture{table: tbl, slot: tc.slot, pub: tc.slot + "_pub",
				copyOnly: tc.copyOnly, setup: pgTimeFilterSetup()})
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
						if v > before[k] {
							return rows, k
						}
					}
					time.Sleep(20 * time.Millisecond)
				}
				return rows, ""
			}
			source, err := pgconn.Connect(ctx, env.sourceDSN)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { source.Close(context.Background()) })
			port := pgClient(t, ctx, env.portDSN(), nil)

			for _, stmt := range toCopy {
				want := pgRows(t, source, stmt)
				got, reason := answered(port, stmt)
				if strings.HasPrefix(got, "error") || got != want {
					t.Errorf("%s:\n the port: %q (%s)\nthe source: %q", stmt, got, reason, want)
				}
				if !tc.copyOnly && reason != pgshim.ReasonAnswersTheSame {
					t.Errorf("%s: answered for %q, want the copy (%s)", stmt, reason, pgshim.ReasonAnswersTheSame)
				}
			}
			if tc.copyOnly {
				return
			}
			for _, stmt := range toSource {
				want := pgRows(t, source, stmt)
				got, reason := answered(port, stmt)
				if got != want {
					t.Errorf("%s:\n the port: %q (%s)\nthe source: %q", stmt, got, reason, want)
				}
				if reason == pgshim.ReasonAnswersTheSame {
					t.Errorf("%s: answered by the copy, want the source", stmt)
				}
			}
		})
	}
}
