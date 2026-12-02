//go:build integration

package console

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3421 against a real index, through a PostgreSQL server's tails: a heavy
// statement of the PostgreSQL port answered from the snapshot alone is
// warned that no change was captured when the index holds none (a fresh
// install, or rotation removed them all), and with today's reason when it
// holds some the tails cannot use yet. Two servers, each with its own index
// on the same MySQL, each get their own reason.
func TestIntegrationPGNothingCapturedReason_3421(t *testing.T) {
	t.Setenv("BINTRAIL_SQL_TAILS", "on")
	EnablePostgresTails(true)
	t.Cleanup(func() { EnablePostgresTails(false) })
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	rig := func() (*pgTailRig, views.BaselineTable) {
		r := newPGTailRig(t)
		r.b.pgSource = true
		r.s.sqlRunner = sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, Limits: sqlsandbox.Limits{Timeout: 60 * time.Second}})}
		r.s.sqlLimits = resolveSQLLimits(sqlsandbox.Limits{})
		r.b.baselineConfigured = true
		r.s.tailCapturesHook = func(string) (func(string, string) bool, bool) { return nil, true }
		return r, r.table(nil, [2]string{"1", "new"})
	}
	const (
		nothing = "no change of this database has been captured yet: nothing was written to its published tables since capture began, or capture is behind"
		laid    = "cannot all be laid over the snapshot now"
	)
	// note runs the statement until the tail's first build has ended (until
	// then the table is on its way, "not ready yet") and returns its rows
	// and its warning.
	note := func(t *testing.T, r *pgTailRig, tbl views.BaselineTable) (string, string) {
		t.Helper()
		q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
		stmt := "SELECT id || '=' || status FROM public." + tbl.Table + " ORDER BY id"
		limit := time.Now().Add(60 * time.Second)
		for {
			res, err := q.Run(WithPGPortStatement(context.Background()), stmt, "", sqlsandbox.Session{PostgresRules: true, PostgresNames: true})
			if err != nil {
				t.Fatalf("got %v, want an answer of the copy", err)
			}
			var rows []string
			for _, row := range res.Rows {
				rows = append(rows, row[0].(string))
			}
			if !strings.Contains(res.Note, "not ready yet") || time.Now().After(limit) {
				return strings.Join(rows, ","), res.Note
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	said := func(t *testing.T, step, got, want string) {
		t.Helper()
		t.Logf("%s: %q", step, got)
		if want == "" {
			if got != "" {
				t.Errorf("%s: warning %q, want none", step, got)
			}
			return
		}
		if !strings.Contains(got, want) {
			t.Errorf("%s: warning %q, want it to say %q", step, got, want)
		}
		if !strings.HasPrefix(got, "Answered from its snapshot of ") || PGOlderKind(got) != PGOlderTailsNotReady {
			t.Errorf("%s: warning %q does not begin as an answer from the snapshot alone (kind %q)", step, got, PGOlderKind(got))
		}
		other := laid
		if want == laid {
			other = nothing
		}
		if strings.Contains(got, other) {
			t.Errorf("%s: warning %q says %q too", step, got, other)
		}
	}

	empty, emptyTbl := rig()
	written, writtenTbl := rig()

	// Nothing captured, no position saved: the new reason.
	rows, n := note(t, empty, emptyTbl)
	if rows != "1=new" {
		t.Errorf("rows %q, want the snapshot's 1=new", rows)
	}
	said(t, "nothing captured", n, nothing)

	// The other server's index holds a change its capture has not saved a
	// position for (capture behind): today's reason, while the first
	// server's stays the new one.
	written.change(writtenTbl.Table, event.EventUpdate, "1", "paid", 0x610, 20*time.Minute)
	written.position(0x600)
	_, n = note(t, written, writtenTbl)
	said(t, "a change captured, its position not saved", n, laid)
	_, n = note(t, empty, emptyTbl)
	said(t, "the other server, still nothing captured", n, nothing)

	// Its position saved: the tail is laid, and no warning.
	written.checkpoint(0x610)
	limit := time.Now().Add(60 * time.Second)
	for {
		rows, n = note(t, written, writtenTbl)
		if n == "" || time.Now().After(limit) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if rows != "1=paid" {
		t.Errorf("rows %q, want the captured change 1=paid", rows)
	}
	said(t, "a change captured and saved", n, "")

	// Rotation removes every captured change (the saved position stays):
	// the new reason again.
	testutil.MustExec(t, written.db, "DELETE FROM binlog_events")
	limit = time.Now().Add(60 * time.Second)
	for {
		rows, n = note(t, written, writtenTbl)
		if strings.Contains(n, nothing) || time.Now().After(limit) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	said(t, "every change removed by rotation", n, nothing)
	if rows != "1=new" {
		t.Errorf("rows %q after rotation, want the snapshot's 1=new", rows)
	}

	// A read of the index that fails keeps today's reason. The change log
	// renamed away fails the read; the position the capture saved is still
	// there for the tails.
	testutil.MustExec(t, empty.db, "RENAME TABLE binlog_events TO binlog_events_away")
	t.Cleanup(func() { _, _ = empty.db.Exec("RENAME TABLE binlog_events_away TO binlog_events") })
	_, n = note(t, empty, emptyTbl)
	if strings.Contains(n, nothing) {
		t.Errorf("the change log unreadable: warning %q, want today's reason", n)
	}
	if n == "" {
		t.Errorf("the change log unreadable: no warning, want one")
	}
	t.Logf("the change log unreadable: %q", n)
}
