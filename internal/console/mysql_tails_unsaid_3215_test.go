package console

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3215: a MySQL port statement whose tables cannot all have their recent
// changes laid over the snapshot is told so; a PostgreSQL one is left to
// its own port's rule, unchanged.
func TestMySQLTailsUnsaid_3215(t *testing.T) {
	a := views.BaselineTable{Schema: "shop", Table: "orders"}
	b := views.BaselineTable{Schema: "shop", Table: "customers"}
	c := views.BaselineTable{Schema: "shop", Table: "items"}
	three := []views.BaselineTable{a, b, c}
	plain := context.Background()
	pgCtx := WithPGPortStatement(plain)
	mysql := sqlsandbox.Session{}
	routed := sqlsandbox.Session{StrictStar: true}
	pg := sqlsandbox.Session{PostgresRules: true, PostgresNames: true}
	for _, tc := range []struct {
		name       string
		ctx        context.Context
		sess       sqlsandbox.Session
		known      bool
		tail, read []views.BaselineTable
		tailed     bool
		stmt       string
		want       string // a part of the reason; "" for none
	}{
		{"routed, one table without a tail among three", plain, routed, true, three, three, false,
			"SELECT 1 FROM orders JOIN customers USING (id) JOIN items USING (id)", "(shop.orders, shop.customers, shop.items) cannot all be laid over"},
		{"not routed, the same", plain, mysql, true, three, three, false, "SELECT 1 FROM orders", "cannot all be laid over"},
		{"every table with its changes", plain, routed, true, three, three, true, "SELECT 1 FROM orders", ""},
		{"tables not told from the text: unchanged", plain, routed, false, nil, three, false, "SELECT 1 FROM café", ""},
		{"no table of the copy", plain, routed, true, nil, nil, false, "SELECT 1", ""},
		{"the change log", plain, routed, true, three, three, false, "SELECT * FROM events", ""},
		{"a PostgreSQL statement: its own port's rule", pgCtx, pg, true, three, three, false, "SELECT 1 FROM orders", ""},
		{"a PostgreSQL catalog read (rules, no statement mark)", plain, pg, true, three, three, false, "SELECT 1 FROM orders", ""},
		{"a statement marked for the PostgreSQL port", pgCtx, mysql, true, three, three, false, "SELECT 1 FROM orders", ""},
		// Vouched for as unchanged: its tables are the source's, the
		// snapshot is not behind.
		{"a routed statement on tables vouched for as unchanged", plain, sqlsandbox.Session{StrictStar: true, UnchangedWithin: time.Minute}, true, three, three, false, "SELECT 1 FROM orders", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := mysqlTailsUnsaid(tc.ctx, tc.sess, tc.known, tc.tail, tc.read, tc.tailed, tc.stmt)
			if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
				t.Errorf("%q, want %q", got, tc.want)
			}
			if got == "" {
				return
			}
			// The warning the client gets is the PostgreSQL port's, and
			// is counted under its kind.
			note := freshSnapshotNote(got, time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC))
			if PGOlderKind(note) != PGOlderTailsNotReady {
				t.Errorf("note %q is of kind %q, want %q", note, PGOlderKind(note), PGOlderTailsNotReady)
			}
		})
	}
}

// While the index holds no captured change the warning says so, in its own
// words. Asked only when there is a warning to give; on a failed or missing
// answer the warning keeps its reason.
func TestMySQLTailsUnsaidReason_3215(t *testing.T) {
	const unsaid = "the newest captured changes of the tables it reads (shop.orders) cannot all be laid over the snapshot now"
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		unsaid string
		held   bool
		err    error
		nilFn  bool
		want   string
		asked  bool
	}{
		{"nothing captured yet: its own reason", unsaid, false, nil, false, mysqlNothingCapturedReason, true},
		{"a change captured: the reason", unsaid, true, nil, false, unsaid, true},
		{"the index cannot be read: the reason", unsaid, false, errors.New("index down"), false, unsaid, true},
		{"no way to ask: the reason", unsaid, false, nil, true, unsaid, false},
		{"no warning: not asked", "", false, nil, false, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			asked := 0
			holds := func(context.Context) (bool, error) { asked++; return tc.held, tc.err }
			if tc.nilFn {
				holds = nil
			}
			if got := mysqlTailsUnsaidReason(ctx, holds, tc.unsaid); got != tc.want {
				t.Errorf("%q, want %q", got, tc.want)
			}
			if (asked > 0) != tc.asked || asked > 1 {
				t.Errorf("the index was asked %d times, asked=%v wanted", asked, tc.asked)
			}
		})
	}
	// The note the client reads, and its kind: counted as the others.
	note := freshSnapshotNote(mysqlNothingCapturedReason, time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC))
	t.Logf("the note: %s", note)
	if PGOlderKind(note) != PGOlderTailsNotReady {
		t.Errorf("note %q is of kind %q", note, PGOlderKind(note))
	}
}

// Only the base file's missing position marks a snapshot unanchored (#3215):
// a chain's last pair of changes written with none is a fault of the writer,
// which the warning must not hide.
func TestCopyCutUnanchoredOnlyForTheBase_3215(t *testing.T) {
	stamp := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	anchored := baseline.DumpMetadata{BinlogFile: "binlog.000007", BinlogPos: 4200, SnapshotTimestamp: stamp}
	bare := baseline.DumpMetadata{SnapshotTimestamp: stamp}
	footers := func(m map[string]baseline.DumpMetadata) func(string) (baseline.DumpMetadata, error) {
		return func(p string) (baseline.DumpMetadata, error) { return m[p], nil }
	}
	base := views.BaselineTable{Schema: "shop", Table: "orders", Path: "/snap/1/shop/orders.parquet"}
	if c := copyCutOf(base, footers(map[string]baseline.DumpMetadata{base.Path: bare})); c.refusal == "" || !c.unanchored {
		t.Errorf("a base file with no position: refusal %q, unanchored %v", c.refusal, c.unanchored)
	}
	chain := base
	chain.Delta = true
	chain.DeltaFiles = []baseline.TableDeltaFile{{Upserts: "/snap/2/shop/orders.000000.upserts"}}
	c := copyCutOf(chain, footers(map[string]baseline.DumpMetadata{base.Path: anchored, chain.DeltaFiles[0].Upserts: bare}))
	if c.refusal == "" || c.unanchored {
		t.Errorf("a chain whose last pair has no position: refusal %q, unanchored %v", c.refusal, c.unanchored)
	}
}

// The copy's answer with older data is counted under heavy_older_on_copy
// only once the port makes it the answer, and per kind.
func TestRoutingCountsHeavyOlderOnCopy_3215(t *testing.T) {
	s := &Server{routing: newRoutingStats(time.Now(), nil)}
	q := &SQLOnCopy{s: s, id: "prod"}
	run := func(kind, side string) {
		q.noteCopyAnswer(nil, false, time.Now(), time.Time{}, false)
		q.notePendingOlder(kind)
		q.NoteRoute(side)
	}
	run(PGOlderTailsNotReady, "copy")
	run(PGOlderTailsNotReady, "copy")
	run(PGOlderTailsNotReady, "mysql") // thrown away and sent to MySQL: not the copy's answer
	run("", "copy")
	got := s.RouterNumbers().Servers["prod"].HeavyOlderOnCopy
	if len(got) != 1 || got[PGOlderTailsNotReady] != 2 {
		t.Fatalf("heavy_older_on_copy %v, want %s: 2", got, PGOlderTailsNotReady)
	}
	if d := s.routing.snapshot()["prod"].HeavyOlderOnCopy; d[PGOlderTailsNotReady] != 2 {
		t.Fatalf("the flashback document's heavy_older_on_copy %v", d)
	}
	var none *routingStats
	none.heavyOlderOnCopy("prod", PGOlderTailsNotReady) // no stats: nothing, no panic
}
