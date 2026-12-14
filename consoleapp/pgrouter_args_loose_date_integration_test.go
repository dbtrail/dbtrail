//go:build integration

package consoleapp

import (
	"context"
	"encoding/binary"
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
	const (
		unknown   = 0
		date      = 1082
		timestamp = 1114
	)
	result := func(res *pgconn.ResultReader) string {
		r := res.Read()
		if r.Err != nil {
			if pe, ok := r.Err.(*pgconn.PgError); ok {
				return "error " + pe.Code
			}
			return "error " + r.Err.Error()
		}
		var out []string
		for _, row := range r.Rows {
			out = append(out, string(row[0]))
		}
		return strings.Join(out, ",")
	}
	read := func(c *pgconn.PgConn, sql string, v []byte, oid uint32, format int16) string {
		return result(c.ExecParams(ctx, sql, [][]byte{v}, []uint32{oid}, []int16{format}, nil))
	}
	// days is a date in PostgreSQL's binary form: days since 2000-01-01.
	days := func(y int, m time.Month, d int) []byte {
		b := make([]byte, 4)
		binary.BigEndian.PutUint32(b, uint32(int32(time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Sub(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)).Hours()/24)))
		return b
	}

	t.Run("a server with a forwarding account", func(t *testing.T) {
		env := startPGPortFor(t, ctx, nil, pgPortFixture{table: tbl, slot: "argloose_slot", pub: "argloose_pub", setup: pgTimeFilterSetup()})
		reasons := func() map[string]uint64 {
			out := map[string]uint64{}
			for k, v := range env.routes.doc("").Servers[env.serverID].Reasons {
				out[k] = v
			}
			return out
		}
		// routed is the reason the port counted since before, "" for none.
		routed := func(before map[string]uint64) string {
			for range 100 {
				for k, v := range reasons() {
					if v > before[k] {
						return k
					}
				}
				time.Sleep(20 * time.Millisecond)
			}
			return ""
		}
		source, err := pgconn.Connect(ctx, env.sourceDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { source.Close(context.Background()) })

		for _, c := range []struct {
			sql    string
			value  []byte
			oid    uint32
			format int16
			onCopy bool
		}{
			{`SELECT id FROM ` + tbl + ` WHERE date_trunc('day', created_at) = $1 ORDER BY id`, []byte("25-03-30"), unknown, 0, false},
			{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, []byte("25-03-30"), unknown, 0, false},
			{`SELECT id FROM ` + tbl + ` WHERE created_at >= $01 ORDER BY id`, []byte("25-03-30"), unknown, 0, false},
			{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, []byte("25-03-30"), timestamp, 0, false},
			{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, []byte("2025-03-30 01:30:00+02"), timestamp, 0, false},
			{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, []byte("2025-3-30"), unknown, 0, false},
			{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, []byte("20250330"), unknown, 0, false},
			// A strict form of another type: a time against a timestamp.
			{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, []byte("10:00"), unknown, 0, false},
			// The form both sides read alike: the copy's, as text, as a
			// timestamp, and as a date in binary.
			{`SELECT id FROM ` + tbl + ` WHERE date_trunc('day', created_at) = $1 ORDER BY id`, []byte("2025-03-30"), unknown, 0, true},
			{`SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`, []byte("2025-03-30 00:00:00"), timestamp, 0, true},
			{`SELECT id FROM ` + tbl + ` WHERE date_trunc('day', created_at) = $1 ORDER BY id`, days(2025, 3, 30), date, 1, true},
		} {
			want := read(source, c.sql, c.value, c.oid, c.format)
			// A connection of its own: one the source answered for keeps
			// later reads from an older copy (#2985).
			port := pgClient(t, ctx, env.portDSN(), nil)
			before := reasons()
			got := read(port, c.sql, c.value, c.oid, c.format)
			reason := routed(before)
			if got != want {
				t.Errorf("%s with %q (oid %d):\n the port: %q (%s)\nthe source: %q", c.sql, c.value, c.oid, got, reason, want)
			}
			wantReason := pgshim.ReasonLooseArgument
			if c.onCopy {
				wantReason = pgshim.ReasonAnswersTheSame
			}
			if reason != wantReason {
				t.Errorf("%s with %q (oid %d): answered for %q, want %q", c.sql, c.value, c.oid, reason, wantReason)
			}
		}

		// One named statement on one connection, described first: a loose
		// argument sends that execution to the source, and the next one,
		// strict, is decided again (the reason does not stick to the
		// statement).
		port := pgClient(t, ctx, env.portDSN(), nil)
		sql := `SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`
		if _, err := port.Prepare(ctx, "loose_then_strict", sql, []uint32{unknown}); err != nil {
			t.Fatal(err)
		}
		// The same after a string that names a time zone, refused for
		// another date rule (zonedCompareVeto).
		for i, v := range []string{"25-03-30", "2025-03-30 00:00:00", "2025-03-30 10:00:00+02", "2025-03-30 00:00:00"} {
			want := read(source, sql, []byte(v), unknown, 0)
			before := reasons()
			got := result(port.ExecPrepared(ctx, "loose_then_strict", [][]byte{[]byte(v)}, []int16{0}, nil))
			reason := routed(before)
			if got != want {
				t.Errorf("prepared, %q: the port %q (%s), the source %q", v, got, reason, want)
			}
			switch {
			case i%2 == 0 && reason != pgshim.ReasonLooseArgument:
				t.Errorf("prepared, loose %q: answered for %q, want %q", v, reason, pgshim.ReasonLooseArgument)
			case i%2 == 1 && (reason == "" || reason == pgshim.ReasonLooseArgument || reason == pgshim.ReasonVeto):
				t.Errorf("prepared, strict %q after a loose one: answered for %q, want it decided again", v, reason)
			}
		}
	})

	// Routing by plan on, every plan expensive: the copy answers a
	// statement that is expensive on the source even where it may answer
	// otherwise, a loose literal included (heavy.go), and a loose argument
	// with it (a product decision: an argument is judged as the same value
	// written in the statement). Only that it is not refused is checked:
	// the copy's answer may differ from the source's, by that decision.
	t.Run("an expensive statement", func(t *testing.T) {
		env := startPGPortFor(t, ctx, nil, pgPortFixture{table: tbl, slot: "argloose_heavy_slot", pub: "argloose_heavy_pub",
			cost: &pgshim.CostPolicy{CostThreshold: 0.001, Remember: -1}, setup: pgTimeFilterSetup()})
		sql := `SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`
		port := pgClient(t, ctx, env.portDSN(), nil)
		before := map[string]uint64{}
		for k, v := range env.routes.doc("").Servers[env.serverID].Reasons {
			before[k] = v
		}
		if got := read(port, sql, []byte("25-03-30"), unknown, 0); strings.HasPrefix(got, "error") {
			t.Errorf("an expensive statement with a loose argument: got %q, want the copy's rows", got)
		}
		var reason string
		for range 100 {
			for k, v := range env.routes.doc("").Servers[env.serverID].Reasons {
				if v > before[k] {
					reason = k
				}
			}
			if reason != "" {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if reason != pgshim.ReasonAnswersTheSame && reason != pgshim.ReasonHeavyOnCopy {
			t.Errorf("an expensive statement with a loose argument: answered for %q, want the copy", reason)
		}
	})

	t.Run("a server whose copy answers alone", func(t *testing.T) {
		env := startPGPortFor(t, ctx, nil, pgPortFixture{table: tbl, slot: "argloose_alone_slot", pub: "argloose_alone_pub", copyOnly: true, setup: pgTimeFilterSetup()})
		port := pgClient(t, ctx, env.portDSN(), nil)
		sql := `SELECT id FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`
		if got := read(port, sql, []byte("25-03-30"), unknown, 0); got != "error 0A000" {
			t.Errorf("a loose argument with no source to send it to: got %q, want the refusal (error 0A000)", got)
		}
		if got := read(port, sql, []byte("2025-03-30 00:00:00"), unknown, 0); strings.HasPrefix(got, "error") {
			t.Errorf("a strict argument with no source: got %q, want the copy's rows", got)
		}
		// A statement the screen refuses with its $n already (lower()), or
		// does not read (a dollar-quoted string): the copy runs it on such a
		// server, and a loose argument is refused all the same.
		refused := `SELECT id, lower('X') FROM ` + tbl + ` WHERE created_at >= $1 ORDER BY id`
		if got := read(port, refused, []byte("25-03-30"), unknown, 0); got != "error 0A000" {
			t.Errorf("%s with a loose argument: got %q, want the refusal (error 0A000)", refused, got)
		}
		if got := read(port, refused, []byte("2025-03-30 00:00:00"), unknown, 0); strings.HasPrefix(got, "error") {
			t.Errorf("%s with a strict argument: got %q, want the copy's rows", refused, got)
		}
		dollar := `SELECT id FROM ` + tbl + ` WHERE $$x$$ <> 'y' AND created_at >= $1 ORDER BY id`
		if got := read(port, dollar, []byte("25-03-30"), unknown, 0); got != "error 0A000" {
			t.Errorf("%s with a loose argument: got %q, want the refusal (error 0A000)", dollar, got)
		}
	})
}
