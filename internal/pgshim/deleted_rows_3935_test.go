package pgshim

import (
	"context"
	"strings"
	"testing"
	"time"
)

// A statement that reads <table>_since(...) is the copy's alone: nothing of
// it reaches the source, whatever that would answer, on both protocols and
// inside a transaction block.
func TestDeletedRows_3935_route(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	byCopy := costOutcome{"7", "", RouteCopy, ReasonDeletedRows}
	p := newTablesPort(t)
	for _, stmt := range []string{
		"SELECT sum(n) FROM big_since('2026-01-01')",
		"SELECT sum(n) FROM public.big_since('2026-01-01') b",
		"SELECT sum(b.n) FROM wide w, big_since('2026-01-01') b WHERE b.id = w.id",
		"SELECT sum(b.n) FROM wide w JOIN BIG_SINCE('2026-01-01') b ON b.id = w.id",
		"SELECT n FROM t_since('2026-01-01') WHERE id = 1", // cheap on the source, were it the table
	} {
		if got := costSimple(ctx, costPortConn(t, ctx, p.l), p.l, stmt); got != byCopy {
			t.Errorf("%s: %+v, want %+v", stmt, got, byCopy)
		}
	}
	// A user's own function goes where it went.
	for _, stmt := range []string{"SELECT g FROM my_since('2026-01-01') g", "SELECT big_since(n) FROM t WHERE id = 1"} {
		if got := costSimple(ctx, costPortConn(t, ctx, p.l), p.l, stmt); got.side != RouteSource {
			t.Errorf("%s: %+v, want the source", stmt, got)
		}
	}

	c := costPortConn(t, ctx, p.l)
	if _, err := c.Exec(ctx, "BEGIN").ReadAll(); err != nil {
		t.Fatal(err)
	}
	if got := costSimple(ctx, c, p.l, "SELECT sum(n) FROM big_since('2026-01-01')"); got != byCopy {
		t.Errorf("inside a block: %+v, want %+v", got, byCopy)
	}
	// The connection sends to its source again right after.
	if got := costSimple(ctx, c, p.l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Errorf("the block's next statement: %+v, want the source", got)
	}
	if _, err := c.Exec(ctx, "COMMIT").ReadAll(); err != nil {
		t.Fatal(err)
	}

	res := c.ExecParams(ctx, "SELECT sum(n) FROM big_since($1)", [][]byte{[]byte("2026-01-01")}, nil, nil, nil).Read()
	if n := p.l.last(); res.Err != nil || n.Side != RouteCopy || n.Reason != ReasonDeletedRows {
		t.Errorf("with an argument: %v, %+v", res.Err, n)
	}
	if res := c.ExecParams(ctx, "SELECT n FROM t WHERE id = 1", nil, nil, nil, nil).Read(); res.Err != nil || p.l.last().Side != RouteSource {
		t.Errorf("the next one: %v, %+v, want the source", res.Err, p.l.last())
	}
}

// After an ALTER TABLE the statement is refused, and not sent to the source,
// which does not have the function.
func TestDeletedRows_3935_changedTable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	p, k := newShapePort(t)
	k.edit(addColumn("big"))
	c := costPortConn(t, ctx, p.l)
	_, err := c.Exec(ctx, "SELECT sum(n) FROM big_since('2026-01-01')").ReadAll()
	if err == nil || !strings.Contains(err.Error(), "Only the copy has the deleted rows") || p.l.runs.Load() != 0 {
		t.Fatalf("%v after %d statements on the copy", err, p.l.runs.Load())
	}
}

func TestSinceAsTables_3935(t *testing.T) {
	for in, want := range map[string]string{
		"SELECT n FROM t":                             "SELECT n FROM t",
		"SELECT n FROM t_since('2026-01-01') x":       "SELECT n FROM t x",
		"SELECT n FROM public.T_since(now()), u":      "SELECT n FROM public.t, u",
		"SELECT 1 FROM a_since($1) JOIN b_since((1))": "SELECT 1 FROM a JOIN b",
		"SELECT 'x_since(1)' FROM t":                  "SELECT 'x_since(1)' FROM t",
		"SELECT n FROM t_since('a'":                   "SELECT n FROM t_since('a'",
	} {
		if got := sinceAsTables(in); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
}
