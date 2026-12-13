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

// A prepared statement's argument bound as a loose date ('25-03-30'), as
// text, as unknown or as a timestamp, against a timestamp: PostgreSQL reads
// it its own way, or refuses it, and the copy read it as the year 25 and
// answered no rows. The port sends such an execution to the source, whose
// answer the client gets; a strict date stays the copy's.
func TestIntegrationPGRouterLooseDateArguments(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	tbl := pgTimeFilterTable
	env := startPGPortFor(t, ctx, nil, pgPortFixture{table: tbl, slot: "argloose_slot", pub: "argloose_pub", setup: pgTimeFilterSetup()})
	reasons := func() map[string]uint64 {
		out := map[string]uint64{}
		for k, v := range env.routes.doc("").Servers[env.serverID].Reasons {
			out[k] = v
		}
		return out
	}
	read := func(c *pgconn.PgConn, sql, v string, oid uint32) string {
		res := c.ExecParams(ctx, sql, [][]byte{[]byte(v)}, []uint32{oid}, nil, nil).Read()
		if res.Err != nil {
			if pe, ok := res.Err.(*pgconn.PgError); ok {
				return "error " + pe.Code
			}
			return "error " + res.Err.Error()
		}
		var out []string
		for _, r := range res.Rows {
			out = append(out, string(r[0]))
		}
		return strings.Join(out, ",")
	}
	source, err := pgconn.Connect(ctx, env.sourceDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { source.Close(context.Background()) })

	const (
		unknown   = 0
		timestamp = 1114
	)
	for _, c := range []struct {
		sql    string
		value  string
		oid    uint32
		onCopy bool
	}{
		{`SELECT id FROM ` + tbl + ` WHERE date_trunc('day', created_at) = $1 ORDER BY id`, "25-03-30", unknown, false},
		{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, "25-03-30", unknown, false},
		{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, "25-03-30", timestamp, false},
		{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, "2025-03-30 01:30:00+02", timestamp, false},
		{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, "2025-3-30", unknown, false},
		// The form both sides read alike: the copy's.
		{`SELECT id FROM ` + tbl + ` WHERE date_trunc('day', created_at) = $1 ORDER BY id`, "2025-03-30", unknown, true},
		{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, "2025-03-30 00:00:00", timestamp, true},
	} {
		want := read(source, c.sql, c.value, c.oid)
		// A connection of its own: one the source answered for keeps later
		// reads from an older copy (#2985).
		port := pgClient(t, ctx, env.portDSN(), nil)
		before := reasons()
		got := read(port, c.sql, c.value, c.oid)
		reason := ""
		for range 100 {
			for k, v := range reasons() {
				if v > before[k] {
					reason = k
				}
			}
			if reason != "" {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if got != want {
			t.Errorf("%s with %q (oid %d):\n the port: %q (%s)\nthe source: %q", c.sql, c.value, c.oid, got, reason, want)
		}
		if onCopy := reason == pgshim.ReasonAnswersTheSame; onCopy != c.onCopy {
			t.Errorf("%s with %q (oid %d): answered for %q, want on the copy %v", c.sql, c.value, c.oid, reason, c.onCopy)
		}
	}
}
