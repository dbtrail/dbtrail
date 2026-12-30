//go:build integration

package console

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3566: the PostgreSQL port's side of #3547. While the index holds no
// captured change, a statement answered from the snapshot alone carries
// pgNothingCapturedReason unless capture is KNOWN to have indexed every commit
// from each snapshot up to a moment it was caught up; then nothing is missing
// and nothing is said. Anything not known keeps the warning, in its words.

// pgCaughtUp saves a capture position at lsn that capture has indexed
// through (pg_sent_through_lsn, tied to the same save), its caught-up stamp
// ago before the index's clock, and forgets the sample the server kept.
func (r *pgTailRig) pgCaughtUp(lsn uint64, ago time.Duration) {
	r.t.Helper()
	r.position(lsn)
	testutil.MustExec(r.t, r.db, `UPDATE stream_state SET pg_sent_through_lsn = ?, pg_sent_through_at = last_checkpoint,
		caught_up_at = UTC_TIMESTAMP(6) - INTERVAL ? MICROSECOND WHERE id = 1`, lsn, ago.Microseconds())
	r.forgetSample()
}

func (r *pgTailRig) forgetSample() {
	r.s.copyAges.mu.Lock()
	r.s.copyAges.by = nil
	r.s.copyAges.mu.Unlock()
}

// The decision's cases, each applied and undone on one rig, asked of
// pgNothingMissingWhy directly.
func TestIntegrationPGNothingMissingKeeps_3566(t *testing.T) {
	r := newPGTailRig(t)
	r.b.pgSource = true
	tbl := r.table(nil, [2]string{"1", "new"})
	// A full read whose rows are the source as of 0x700, past its floor.
	anchored := r.table(func(md map[string]string) { md[baseline.MetaKeyPGAnchorLSN] = strconv.FormatUint(0x700, 10) }, [2]string{"1", "new"})
	const sent = 0x600
	r.pgCaughtUp(sent, 5*time.Second)
	restamp := func() { r.pgCaughtUp(sent, 5*time.Second) }
	ctx := withTailsFor(context.Background(), bootServerID)
	one := []views.BaselineTable{tbl}
	outside := newTailKeeper(newPGTailSource(r.s, r.b).capturing(func(_, table string) bool { return table != tbl.Table }),
		t.TempDir(), tailBudget{Keys: 1000}, time.Minute, time.Hour)
	t.Cleanup(outside.close)
	unknown := newTailKeeper(newPGTailSource(r.s, r.b), t.TempDir(), tailBudget{Keys: 1000}, time.Minute, time.Hour)
	t.Cleanup(unknown.close)

	if why := r.s.pgNothingMissingWhy(ctx, r.b, r.k, one); why != "" {
		t.Fatalf("before the cases: %q, want nothing missing", why)
	}
	cases := []struct {
		name   string
		ctx    context.Context
		keeper *tailKeeper
		tables []views.BaselineTable
		apply  func() (undo func())
		want   string
	}{
		{name: "statement names no server", ctx: context.Background(), want: "names no server"},
		{name: "which tables capture records not known", keeper: unknown, want: "not known here"},
		{name: "no stamp", apply: func() func() {
			testutil.MustExec(r.t, r.db, "UPDATE stream_state SET caught_up_at = NULL WHERE id = 1")
			r.forgetSample()
			return restamp
		}, want: "not known to be caught up"},
		{name: "stamp older than the window (capture cut or behind)", apply: func() func() {
			r.pgCaughtUp(sent, 3*caughtUpWindow)
			return restamp
		}, want: "not known to be caught up"},
		{name: "no position capture indexed through", apply: func() func() {
			testutil.MustExec(r.t, r.db, "UPDATE stream_state SET pg_sent_through_lsn = NULL WHERE id = 1")
			return restamp
		}, want: "does not record how far capture has indexed"},
		{name: "capture behind the snapshot's floor", apply: func() func() {
			r.pgCaughtUp(0x400, 5*time.Second)
			return restamp
		}, want: "before the snapshot of"},
		{name: "capture started after the snapshot (#3915)", apply: func() func() {
			testutil.MustExec(r.t, r.db, "UPDATE stream_state SET pg_capture_from_lsn = ? WHERE id = 1", 0x5F0)
			return func() { testutil.MustExec(r.t, r.db, "UPDATE stream_state SET pg_capture_from_lsn = NULL WHERE id = 1") }
		}, want: "capture started reading the source at 0/5F0, after the snapshot of"},
		{name: "full read past what capture indexed", tables: []views.BaselineTable{tbl, anchored}, want: "was read at 0/700"},
		{name: "table outside what capture records", keeper: outside, want: "outside what capture records"},
		{name: "table entered capture after its snapshot", apply: func() func() {
			testutil.MustExec(r.t, r.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query) VALUES (UTC_TIMESTAMP(), '0/550', ?, 'public', ?, ?, ?)`,
				0x550, tbl.Table, string(event.DDLAlterPublication), event.InferredDDLPrefix+" */ ALTER PUBLICATION p ADD TABLE "+tbl.Table)
			return func() { testutil.MustExec(r.t, r.db, "DELETE FROM schema_changes") }
		}, want: "entered capture"},
		{name: "a change captured after the caller saw an empty index", apply: func() func() {
			r.change(tbl.Table, event.EventUpdate, "1", "paid", 0x550, 20*time.Minute)
			return func() { testutil.MustExec(r.t, r.db, "DELETE FROM binlog_events") }
		}, want: "a change was captured"},
		{name: "capture lost events since the snapshot", apply: func() func() {
			// After the snapshot's rows were read (r.at, which can be ahead
			// of the clock: the rig's snapshot is ten minutes into the hour).
			testutil.MustExec(r.t, r.db, "UPDATE stream_state SET gap_lost_at = ? WHERE id = 1", r.at.Add(time.Minute))
			return func() { testutil.MustExec(r.t, r.db, "UPDATE stream_state SET gap_lost_at = NULL WHERE id = 1") }
		}, want: "lost events"},
		{name: "no capture state", apply: func() func() {
			testutil.MustExec(r.t, r.db, "DELETE FROM stream_state")
			r.forgetSample()
			return restamp
		}, want: "not known to be caught up"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			undo := func() {}
			if c.apply != nil {
				undo = c.apply()
			}
			defer undo()
			cctx, k, tables := ctx, r.k, one
			if c.ctx != nil {
				cctx = c.ctx
			}
			if c.keeper != nil {
				k = c.keeper
			}
			if c.tables != nil {
				tables = c.tables
			}
			why := r.s.pgNothingMissingWhy(cctx, r.b, k, tables)
			t.Logf("%s: %q", c.name, why)
			if !strings.Contains(why, c.want) {
				t.Errorf("reason %q, want it to say %q", why, c.want)
			}
		})
	}
	if why := r.s.pgNothingMissingWhy(ctx, r.b, r.k, one); why != "" {
		t.Fatalf("after the cases: %q, want nothing missing", why)
	}
}

// A real statement of the PostgreSQL port: with no stamp, the
// nothing-captured warning; once capture is known caught up past the
// snapshot, the same answer with no warning, and a statement marked to be
// refused when its changes are missing is answered by the copy.
func TestIntegrationPGNothingCapturedSilent_3566(t *testing.T) {
	t.Setenv("BINTRAIL_SQL_TAILS", "on")
	EnablePostgresTails(true)
	t.Cleanup(func() { EnablePostgresTails(false) })
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	r := newPGTailRig(t)
	r.b.pgSource = true
	r.s.sqlRunner = sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, Limits: sqlsandbox.Limits{Timeout: 60 * time.Second}})}
	r.s.sqlLimits = resolveSQLLimits(sqlsandbox.Limits{})
	r.b.baselineConfigured = true
	r.s.tailCapturesHook = func(string) (func(string, string) bool, bool) { return nil, true }
	tbl := r.table(nil, [2]string{"1", "new"})
	stmt := "SELECT id || '=' || status FROM public." + tbl.Table + " ORDER BY id"
	sess := sqlsandbox.Session{PostgresRules: true, PostgresNames: true}
	run := func(ctx context.Context) (string, string, error) {
		t.Helper()
		q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
		limit := time.Now().Add(60 * time.Second)
		for {
			res, err := q.Run(ctx, stmt, "", sess)
			if err != nil {
				return "", "", err
			}
			var rows []string
			for _, row := range res.Rows {
				rows = append(rows, row[0].(string))
			}
			if !strings.Contains(res.Note, "not ready yet") || time.Now().After(limit) {
				return strings.Join(rows, ","), res.Note, nil
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	// A position saved, no stamp: the warning, in its words.
	r.position(0x600)
	rows, note, err := run(WithPGPortStatement(context.Background()))
	t.Logf("no stamp: rows %q, note %q", rows, note)
	if err != nil || rows != "1=new" || !strings.Contains(note, pgNothingCapturedReason) {
		t.Fatalf("no stamp: rows %q, note %q, err %v; want 1=new with the nothing-captured warning", rows, note, err)
	}

	// Caught up past the snapshot: nothing missing, nothing said.
	r.pgCaughtUp(0x600, 5*time.Second)
	rows, note, err = run(WithPGPortStatement(context.Background()))
	t.Logf("caught up: rows %q, note %q", rows, note)
	if err != nil || rows != "1=new" || note != "" {
		t.Fatalf("caught up: rows %q, note %q, err %v; want 1=new with no warning", rows, note, err)
	}
	// A statement the port marks to be sent to the source when its changes
	// are missing: none are, so the copy answers it.
	rows, note, err = run(WithPGNeedTails(WithPGPortStatement(context.Background())))
	t.Logf("caught up, marked: rows %q, note %q, err %v", rows, note, err)
	if err != nil || rows != "1=new" || note != "" {
		t.Fatalf("caught up, marked: rows %q, note %q, err %v; want the copy's 1=new with no warning", rows, note, err)
	}
}
