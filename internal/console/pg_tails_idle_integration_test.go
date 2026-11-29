//go:build integration

package console

import (
	"context"
	"errors"
	"fmt"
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

// A PostgreSQL server whose source had no write since its snapshot (a
// `snapshot run` on a quiet database): nothing was captured after the
// snapshot, so there is nothing to lay over it, and a statement on the copy
// is answered from it with no note and no refusal. The note "cannot all be
// laid over the snapshot now" stays for what it is about: captured changes
// newer than the snapshot that the answer does not hold, and a capture that
// has not shown it read the source past the snapshot.

// sentThrough records, as a capture's save does, that every commit of the
// source below lsn is in the index (pg_sent_through_lsn, trusted only with
// the save's own stamp).
func (r *pgTailRig) sentThrough(lsn uint64) {
	r.t.Helper()
	testutil.MustExec(r.t, r.db, fmt.Sprintf(`UPDATE stream_state SET pg_sent_through_lsn = %d, pg_sent_through_at = last_checkpoint WHERE id = 1`, lsn))
}

// pgIdleAnswer is one statement's outcome on the PostgreSQL port's copy.
type pgIdleAnswer struct {
	rows    string
	note    string
	refusal string
	err     error
}

// pgIdleRun runs stmt as the PostgreSQL port runs a client's statement:
// light (its source can answer it: marked to be refused) or heavy (the copy
// answers, with a note). It waits out the first look, while the table is on
// its way.
func pgIdleRun(t *testing.T, r *pgTailRig, stmt string, light bool) pgIdleAnswer {
	t.Helper()
	ctx := func() context.Context {
		c := WithPGPortStatement(context.Background())
		if light {
			c = WithPGNoOlderTails(WithPGNeedTails(c))
		}
		return c
	}
	q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
	limit := time.Now().Add(30 * time.Second)
	for {
		res, err := q.Run(ctx(), stmt, "", sqlsandbox.Session{PostgresRules: true, PostgresNames: true})
		var changed *sqlsandbox.MayHaveChangedError
		pending := errors.As(err, &changed) && strings.Contains(changed.Reason, "not ready yet") ||
			err == nil && strings.Contains(res.Note, "not ready yet")
		if !pending || time.Now().After(limit) {
			a := pgIdleAnswer{rows: fmt.Sprint(res.Rows), note: res.Note, err: err}
			if errors.As(err, &changed) {
				a.refusal, a.err = changed.Reason, nil
			}
			return a
		}
		r.s.tails.mu.Lock()
		k := r.s.tails.by[bootServerID]
		r.s.tails.mu.Unlock()
		if k != nil {
			k.followOnce(context.Background(), time.Minute)
			k.settle()
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func newPGIdleRig(t *testing.T, captured bool) *pgTailRig {
	t.Helper()
	t.Setenv("BINTRAIL_SQL_TAILS", "on")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	r := newPGTailRig(t)
	r.b.pgSource = true
	r.s.sqlRunner = sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, Limits: sqlsandbox.Limits{Timeout: 60 * time.Second}})}
	r.s.sqlLimits = resolveSQLLimits(sqlsandbox.Limits{})
	r.b.baselineConfigured = true
	r.s.tailCapturesHook = func(string) (func(string, string) bool, bool) {
		if captured {
			return nil, true
		}
		return func(string, string) bool { return false }, true
	}
	EnablePostgresTails(true)
	t.Cleanup(func() { EnablePostgresTails(false) })
	return r
}

const pgIdleUnsaid = "cannot all be laid over the snapshot now"

func pgIdleStatement(tbl views.BaselineTable) string {
	return "SELECT id || '=' || status FROM public." + tbl.Table + " ORDER BY id"
}

// The case the note was wrong about: no change of any table was captured
// since the snapshot (the index holds no event at all), and the capture has
// shown it read the source past the snapshot's position. Both a heavy and a
// light statement are answered from the snapshot, with nothing said.
func TestIntegrationPGIdleSourceNoNote(t *testing.T) {
	for _, light := range []bool{false, true} {
		t.Run(fmt.Sprintf("light=%v", light), func(t *testing.T) {
			r := newPGIdleRig(t, true)
			tbl := r.table(nil, [2]string{"1", "one"}, [2]string{"2", "two"})
			r.position(pgTailFloor + 0x100)
			r.sentThrough(pgTailFloor + 0x100)
			got := pgIdleRun(t, r, pgIdleStatement(tbl), light)
			if got.err != nil || got.refusal != "" {
				t.Fatalf("got %+v, want the snapshot's answer", got)
			}
			if got.rows != "[[1=one] [2=two]]" {
				t.Errorf("rows %s, want the snapshot's", got.rows)
			}
			if strings.Contains(got.note, pgIdleUnsaid) || strings.Contains(got.note, "without the newest captured changes") {
				t.Errorf("note %q on a source with no change since its snapshot", got.note)
			}
		})
	}
}

// The same quiet source where other tables were written before the
// snapshot: the index holds events, none of this table after its floor.
// The keeper gives it an empty tail; no note either.
func TestIntegrationPGIdleTableAmongCapturedOnesNoNote(t *testing.T) {
	r := newPGIdleRig(t, true)
	tbl := r.table(nil, [2]string{"1", "one"})
	other := r.table(nil)
	r.change(other.Table, event.EventInsert, "9", "nine", 0x400, 5*time.Minute)
	r.checkpoint(0x400)
	r.sentThrough(pgTailFloor + 0x100)
	got := pgIdleRun(t, r, pgIdleStatement(tbl), false)
	if got.err != nil || got.refusal != "" || got.rows != "[[1=one]]" || strings.Contains(got.note, pgIdleUnsaid) {
		t.Errorf("got %+v, want the snapshot's answer with no note", got)
	}
}

// Changes captured after the snapshot and laid over it: the answer holds
// them, no note.
func TestIntegrationPGChangesLaidOverNoNote(t *testing.T) {
	r := newPGIdleRig(t, true)
	tbl := r.table(nil, [2]string{"1", "one"})
	r.change(tbl.Table, event.EventUpdate, "1", "paid", 0x610, 20*time.Minute)
	r.checkpoint(0x610)
	r.sentThrough(0x610)
	got := pgIdleRun(t, r, pgIdleStatement(tbl), false)
	if got.err != nil || got.refusal != "" || got.rows != "[[1=paid]]" || strings.Contains(got.note, pgIdleUnsaid) {
		t.Errorf("got %+v, want the change laid over the snapshot and no note", got)
	}
}

// What the note is about stays said.
func TestIntegrationPGNoteStaysWhenItIsTrue(t *testing.T) {
	cases := []struct {
		name  string
		setup func(r *pgTailRig, tbl views.BaselineTable)
		// captured: capture records the table.
		captured bool
	}{
		{
			// A change after the snapshot is in the index, and capture has
			// saved no position for a whole transaction since (no
			// checkpoint event): it cannot be laid over, and the answer
			// does not hold it.
			name: "a captured change that cannot be laid over", captured: true,
			setup: func(r *pgTailRig, tbl views.BaselineTable) {
				r.change(tbl.Table, event.EventUpdate, "1", "paid", 0x610, 20*time.Minute)
				r.position(0x610)
				r.sentThrough(0x610)
			},
		},
		{
			// Nothing in the index, and nothing shows capture read the
			// source past the snapshot: its changes may be on their way.
			name: "no change, and no sign capture passed the snapshot", captured: true,
			setup: func(r *pgTailRig, tbl views.BaselineTable) { r.position(pgTailFloor + 0x100) },
		},
		{
			name: "no change, and capture read the source short of the snapshot", captured: true,
			setup: func(r *pgTailRig, tbl views.BaselineTable) {
				r.position(pgTailFloor - 0x100)
				r.sentThrough(pgTailFloor - 0x100)
			},
		},
		{
			// Capture does not record the table: no change of it would be
			// in the index whatever the source did.
			name: "no change of a table capture does not record", captured: false,
			setup: func(r *pgTailRig, tbl views.BaselineTable) {
				r.position(pgTailFloor + 0x100)
				r.sentThrough(pgTailFloor + 0x100)
			},
		},
		{
			// A loss capture recorded since the snapshot: changes the index
			// does not hold.
			name: "no change in the index, and a recorded loss of capture", captured: true,
			setup: func(r *pgTailRig, tbl views.BaselineTable) {
				r.position(pgTailFloor + 0x100)
				r.sentThrough(pgTailFloor + 0x100)
				testutil.MustExec(r.t, r.db, `UPDATE stream_state SET gap_lost_at = UTC_TIMESTAMP() + INTERVAL 1 HOUR WHERE id = 1`)
			},
		},
	}
	type footerCase struct {
		name  string
		edit  func(md map[string]string)
		setup func(r *pgTailRig, tbl views.BaselineTable)
	}
	quiet := func(r *pgTailRig, tbl views.BaselineTable) {
		r.position(pgTailFloor + 0x100)
		r.sentThrough(pgTailFloor + 0x100)
	}
	footers := []footerCase{
		{
			// A full read whose rows reach a position past what capture has
			// read of the source: changes between the two may be missing.
			name:  "no change, a full read past what capture has read",
			edit:  func(md map[string]string) { md[baseline.MetaKeyPGAnchorLSN] = strconv.FormatUint(pgTailFloor+0x200, 10) },
			setup: quiet,
		},
		{
			// A snapshot published over a known loss of captured changes: no
			// tail may start from it, whatever the index holds.
			name:  "no change, a snapshot published over a known loss",
			edit:  func(md map[string]string) { md[baseline.MetaKeyCaptureGap] = "lost" },
			setup: quiet,
		},
		{
			// The table entered capture after its snapshot's position: its
			// changes between the two were never captured.
			name: "no change, and the table entered capture after the snapshot",
			setup: func(r *pgTailRig, tbl views.BaselineTable) {
				quiet(r, tbl)
				testutil.MustExec(r.t, r.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
					VALUES (UTC_TIMESTAMP(), ?, ?, 'public', ?, ?, ?)`,
					pgLSN(pgTailFloor+0x80), pgTailFloor+0x80, tbl.Table, string(event.DDLCreateTable),
					event.InferredDDLPrefix+" oid=16500; */ CREATE TABLE public."+tbl.Table+" (first seen in the stream: created, or added to the publication)")
			},
		},
		{
			// The snapshot's window starts hours before the index's first
			// partition: a change there is not in the index.
			name: "no change in the index, and hours of the window it does not hold",
			edit: func(md map[string]string) {
				md[baseline.MetaKeyPGDeltaSince] = time.Now().UTC().Truncate(time.Hour).Add(-3 * time.Hour).Format(time.RFC3339)
			},
			setup: quiet,
		},
	}
	for _, fc := range footers {
		cases = append(cases, struct {
			name     string
			setup    func(r *pgTailRig, tbl views.BaselineTable)
			captured bool
		}{name: fc.name, setup: fc.setup, captured: true})
	}
	edits := map[string]func(md map[string]string){}
	for _, fc := range footers {
		edits[fc.name] = fc.edit
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newPGIdleRig(t, tc.captured)
			tbl := r.table(edits[tc.name], [2]string{"1", "one"})
			tc.setup(r, tbl)
			heavy := pgIdleRun(t, r, pgIdleStatement(tbl), false)
			if heavy.err != nil || heavy.rows != "[[1=one]]" || !strings.Contains(heavy.note, pgIdleUnsaid) {
				t.Errorf("heavy: got %+v, want the snapshot's answer with the note", heavy)
			}
			light := pgIdleRun(t, r, pgIdleStatement(tbl), true)
			if !strings.Contains(light.refusal, pgIdleUnsaid) {
				t.Errorf("light: got %+v, want a refusal saying the changes cannot be laid over", light)
			}
		})
	}
}
