//go:build integration

package console

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/hiderules"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// prevRig is a server with the real engine and two tables whose tails are
// published over the copy of 03:20, one of them changed since.
type prevRig struct {
	*unchangedRig
	t          *testing.T
	k          *tailKeeper
	q          *SQLOnCopy
	tbl, quiet views.BaselineTable
	stmt       string
	sess       sqlsandbox.Session
	at         time.Time
	// seen are the copies the runs read, as their views are built.
	seen []string
}

func newPrevRig(t *testing.T, sess sqlsandbox.Session) *prevRig {
	t.Helper()
	t.Setenv("BINTRAIL_SQL_TAILS", "on")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	u, _ := newTailRig(t)
	u.s.sqlRunner = sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, Limits: sqlsandbox.Limits{Timeout: 60 * time.Second}})}
	u.s.sqlLimits = resolveSQLLimits(sqlsandbox.Limits{})
	u.b.baselineConfigured = true
	u.s.tailCapturesHook = func(string) (func(string, string) bool, bool) {
		return func(string, string) bool { return true }, true
	}
	r := &prevRig{unchangedRig: u, t: t, sess: sess, tbl: u.table(nil), quiet: u.table(nil),
		at: time.Now().UTC().Add(-time.Hour).Truncate(time.Second), q: &SQLOnCopy{s: u.s, b: u.b, user: "u", id: bootServerID}}
	u.s.sqlViewsObserver = func(in views.Input) { r.seen = append(r.seen, in.BaselineSnapshot.Format("15:04")) }
	u.change(r.tbl.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, r.at)
	r.stmt = "SELECT CAST(a.id AS VARCHAR) || '=' || a.status || '/' || b.status FROM shop." + r.tbl.Table + " a JOIN shop." + r.quiet.Table + " b ON a.id = b.id"
	r.settled("[[1=paid/new]]", "03:20")
	if r.k = u.s.tailKeeperFor(bootServerID, u.b); r.k == nil {
		t.Fatal("no keeper")
	}
	t.Cleanup(func() { r.k.close(); r.k.settle() })
	return r
}

func (r *prevRig) last() string { return r.seen[len(r.seen)-1] }

// settled runs the statement until it answers want from the copy of.
func (r *prevRig) settled(want, of string) {
	r.t.Helper()
	limit := time.Now().Add(30 * time.Second)
	for {
		res, err := r.q.Run(context.Background(), r.stmt, "", r.sess)
		if err == nil && fmt.Sprint(res.Rows) == want && res.Note == "" && r.last() == of {
			return
		}
		if time.Now().After(limit) {
			r.t.Fatalf("%v %q %v from %s, want %s from %s", res.Rows, res.Note, err, r.last(), want, of)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (r *prevRig) copyDir(min int) string {
	return filepath.Join(r.root, fmt.Sprintf("2026-04-30T03-%02d-00Z", min))
}

// publish makes a newer copy, as a refresh does: its files linked into it.
func (r *prevRig) publish(min int) {
	r.t.Helper()
	for _, x := range []views.BaselineTable{r.tbl, r.quiet} {
		path := filepath.Join(r.copyDir(min), "shop", x.Table+".parquet")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			r.t.Fatal(err)
		}
		if err := os.Link(x.Path, path); err != nil {
			r.t.Fatal(err)
		}
	}
}

// held runs run during an update that has taken the keeper's lock and marked
// itself running, for hold at most; before runs first, under it.
func (r *prevRig) held(hold time.Duration, before func(), run func() (sqlsandbox.Result, error)) (sqlsandbox.Result, time.Duration, error) {
	r.t.Helper()
	k := r.k
	k.mu.Lock()
	k.pub.mu.Lock()
	was := k.pub.updating
	k.pub.gen++
	k.pub.updating, k.pub.started = true, time.Now()
	k.pub.mu.Unlock()
	free := func() {
		k.pub.mu.Lock()
		k.pub.updating = was
		k.pub.mu.Unlock()
		k.mu.Unlock()
	}
	if before != nil {
		before()
	}
	release := time.AfterFunc(hold, free)
	start := time.Now()
	res, err := run()
	took := time.Since(start)
	if release.Stop() {
		free()
	}
	return res, took, err
}

func (r *prevRig) run() (sqlsandbox.Result, error) {
	return r.q.Run(context.Background(), r.stmt, "", r.sess)
}

// waited checks a statement that had neither copy's tails for the 3 seconds
// the update was held: it waited, and then answered current rows, or (no tail
// in time) was refused to MySQL or answered the snapshot alone, saying so.
func (r *prevRig) waited(name string, res sqlsandbox.Result, took time.Duration, err error, current string) {
	r.t.Helper()
	if took < 2900*time.Millisecond {
		r.t.Errorf("%s: answered in %v with neither copy's tails", name, took)
	}
	var changed *sqlsandbox.MayHaveChangedError
	switch {
	case err == nil && fmt.Sprint(res.Rows) == current:
	case err == nil && res.Note != "" && strings.Contains(res.Note, "without the newest captured changes"):
	case r.sess.StrictStar && errors.As(err, &changed):
	default:
		r.t.Errorf("%s: %v %q %v", name, res.Rows, res.Note, err)
	}
}

// refusingRunner hands out its slots, and refuses as a full line does past
// the first.
type refusingRunner struct {
	sqlRunner
	reserved, allow int
}

func (f *refusingRunner) Reserve(ctx context.Context, user string) (sqlSlot, error) {
	f.reserved++
	if f.reserved > f.allow {
		return nil, sqlsandbox.ErrBusy
	}
	return f.sqlRunner.Reserve(ctx, user)
}

// With the real engine (#3378): a newer copy is published while a long
// update of the tails runs. A statement answers at once from the copy before,
// with its tails, and says that copy's time and instant; the newer copy
// answers once its tails are in. With the earlier copy gone, or a statement
// the earlier copy must not answer, it waits as before.
func TestIntegrationPreviousCopyWhileTheTailsCatchUp(t *testing.T) {
	for name, sess := range map[string]sqlsandbox.Session{
		"routed": {StrictStar: true}, "not routed": {},
		"routed, prepared": {StrictStar: true, ResultToFile: true, BinaryResult: true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newPrevRig(t, sess)
			r.publish(25)
			res, took, err := r.held(20*time.Second, nil, r.run)
			if err != nil || fmt.Sprint(res.Rows) != "[[1=paid/new]]" || res.Note != "" {
				t.Fatalf("during the update: %v %q %v", res.Rows, res.Note, err)
			}
			t.Logf("answered in %v", took)
			if took > 5*time.Second {
				t.Errorf("waited %v for the update", took)
			}
			if r.last() != "03:20" {
				t.Errorf("read the copy of %s, want 03:20", r.last())
			}
			r.q.NoteRoute("copy")
			for _, p := range r.q.lastAnswerStatus(context.Background()) {
				if p[0] == "last_answer_indexed_through" && p[1] != r.at.Format(time.RFC3339) {
					t.Errorf("indexed through %s, want %s", p[1], r.at.Format(time.RFC3339))
				}
			}
			// The newer copy answers once its tails are in, with the changes
			// indexed since.
			r.change(r.tbl.Table, event.EventUpdate, "1", "sent", "binlog.000008", 200, r.at)
			r.settled("[[1=sent/new]]", "03:25")

			// The earlier copy is gone: the newest one is waited for.
			r.publish(30)
			if err := os.RemoveAll(r.copyDir(25)); err != nil {
				t.Fatal(err)
			}
			res, took, err = r.held(3*time.Second, nil, r.run)
			r.waited("the earlier copy gone", res, took, err, "[[1=sent/new]]")
			r.settled("[[1=sent/new]]", "03:30")

			// A connection that read past the earlier copy's tails waits.
			r.publish(35)
			ahead := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			ahead.seen.Store(1 << 40)
			if _, took, _ = r.held(3*time.Second, nil, func() (sqlsandbox.Result, error) {
				return ahead.Run(context.Background(), r.stmt, "", sess)
			}); took < 2900*time.Millisecond {
				t.Errorf("answered in %v behind what the connection read", took)
			}

			// Nor does one that read the newest copy alone go back before it.
			r.settled("[[1=sent/new]]", "03:35")
			r.publish(40)
			alone := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			t.Setenv("BINTRAIL_SQL_TAILS", "off")
			if _, err := alone.Run(context.Background(), r.stmt, "", sess); err != nil || r.last() != "03:40" {
				t.Fatalf("the newest copy alone: %v %v", r.last(), err)
			}
			t.Setenv("BINTRAIL_SQL_TAILS", "on")
			if _, took, _ = r.held(3*time.Second, nil, func() (sqlsandbox.Result, error) {
				return alone.Run(context.Background(), r.stmt, "", sess)
			}); took < 2900*time.Millisecond {
				t.Errorf("answered in %v from before the copy the connection read alone", took)
			}
		})
	}
}

// A statement sent to the earlier copy, and back from it, runs in the slot it
// has: a line that filled meanwhile does not refuse it.
func TestIntegrationPreviousCopyKeepsTheSlot(t *testing.T) {
	r := newPrevRig(t, sqlsandbox.Session{StrictStar: true})
	full := &refusingRunner{sqlRunner: r.s.sqlRunner, allow: 1}
	r.publish(25)
	r.s.sqlRunner = full
	res, took, err := r.held(20*time.Second, nil, r.run)
	if err != nil || fmt.Sprint(res.Rows) != "[[1=paid/new]]" || full.reserved != 1 || took > 5*time.Second {
		t.Fatalf("to the earlier copy: %v %v in %v, %d slots asked for", res.Rows, err, took, full.reserved)
	}
	// The same over a line with room: it is given back.
	full.reserved = 0
	if err := os.RemoveAll(r.copyDir(20)); err != nil {
		t.Fatal(err)
	}
	res, took, err = r.held(3*time.Second, nil, r.run)
	r.waited("back from the earlier copy", res, took, err, "[[1=paid/new]]")
	if full.reserved != 1 {
		t.Errorf("%d slots asked for", full.reserved)
	}
	full.allow = 1 << 20
	r.settled("[[1=paid/new]]", "03:25")
}

// The run after a snapshot removed under the statement (#2678): the newest
// copy, whose tails are not ready, answers it. It is not sent to an earlier
// one nothing would run it on.
func TestIntegrationPreviousCopyAfterTheSnapshotWasRemoved(t *testing.T) {
	for _, sess := range []sqlsandbox.Session{{StrictStar: true}, {}} {
		r := newPrevRig(t, sess)
		r.publish(25)
		r.settled("[[1=paid/new]]", "03:25")
		n := 0
		r.s.sqlViewsForHook = func() {
			if n++; n == 1 {
				if err := os.RemoveAll(r.copyDir(25)); err != nil {
					t.Error(err)
				}
				r.publish(30)
			}
		}
		res, err := r.run()
		if n != 2 {
			t.Fatalf("routed %v: setup: %d runs, want the first and its retry (%v)", sess.StrictStar, n, err)
		}
		var changed *sqlsandbox.MayHaveChangedError
		switch {
		case err == nil && fmt.Sprint(res.Rows) == "[[1=paid/new]]":
		case err == nil && strings.Contains(res.Note, "without the newest captured changes"):
		case sess.StrictStar && errors.As(err, &changed):
		default:
			t.Errorf("routed %v: %v %q %v", sess.StrictStar, res.Rows, res.Note, err)
		}
		if r.last() != "03:30" {
			t.Errorf("routed %v: read %s", sess.StrictStar, r.last())
		}
		r.s.sqlViewsForHook = nil
	}
}

// What the earlier copy's run said it read is not the next run's: one that
// fails before it reads any copy is not run again as if that copy had gone.
func TestIntegrationPreviousCopyThenNoCopy(t *testing.T) {
	r := newPrevRig(t, sqlsandbox.Session{StrictStar: true})
	count := &refusingRunner{sqlRunner: r.s.sqlRunner, allow: 1 << 20}
	r.s.sqlRunner = count
	r.publish(25)
	r.s.sqlViewsObserver = func(in views.Input) {
		if in.BaselineSnapshot.Format("15:04") == "03:20" {
			for _, min := range []int{20, 25} {
				if err := os.RemoveAll(r.copyDir(min)); err != nil {
					t.Error(err)
				}
			}
		}
	}
	_, _, err := r.held(20*time.Second, nil, r.run)
	var none *sqlsandbox.UnavailableError
	if !errors.As(err, &none) || count.reserved != 1 {
		t.Fatalf("%v, %d slots asked for, want no copy and one slot", err, count.reserved)
	}
}

// The files of the tails, or their directory, removed under the keeper: the
// statement waits, as with no earlier copy, and is not answered an error.
func TestIntegrationPreviousCopyTailsRemoved(t *testing.T) {
	for _, sess := range []sqlsandbox.Session{{StrictStar: true}, {}} {
		for name, remove := range map[string]func(dir string) error{
			"a file": func(dir string) error {
				files, err := filepath.Glob(filepath.Join(dir, "*.parquet"))
				for _, f := range files {
					err = errors.Join(err, os.Remove(f))
				}
				return err
			},
			"the directory": os.RemoveAll,
		} {
			r := newPrevRig(t, sess)
			dir, err := r.k.ensureDir()
			if err != nil {
				t.Fatal(err)
			}
			res, took, err := r.held(3*time.Second, func() {
				r.publish(25)
				if err := remove(dir); err != nil {
					t.Error(err)
				}
			}, r.run)
			r.waited(fmt.Sprintf("%s, routed %v", name, sess.StrictStar), res, took, err, "[[1=paid/new]]")
			r.settled("[[1=paid/new]]", "03:25")
		}
	}
}

// The server's lag limit is asked of the earlier copy's own data: past it,
// the newest copy is waited for, and answers within it.
func TestIntegrationPreviousCopyPastTheLagLimit(t *testing.T) {
	r := newPrevRig(t, sqlsandbox.Session{StrictStar: true})
	run := func(limit time.Duration) func() (sqlsandbox.Result, error) {
		return func() (sqlsandbox.Result, error) {
			ctx := withBehindLimit(withTailsFor(context.Background(), bootServerID), bootServerID, limit)
			out, err := r.s.runSQLVouched(ctx, r.b, "u", r.stmt, "", 100, r.sess, nil)
			return out.Result, err
		}
	}
	var tried int
	res, took, err := r.held(3*time.Second, func() {
		r.change(r.tbl.Table, event.EventUpdate, "1", "sent", "binlog.000008", 200, time.Now().UTC())
		r.publish(25)
		tried = len(r.seen)
	}, run(10*time.Minute))
	if err != nil || fmt.Sprint(res.Rows) != "[[1=sent/new]]" || took < 2900*time.Millisecond {
		t.Fatalf("%v %v in %v, want the newest copy's answer", res.Rows, err, took)
	}
	if got := strings.Join(r.seen[tried:], " "); got != "03:25 03:20 03:25" {
		t.Errorf("copies read: %s", got)
	}
	// Within the limit, the earlier copy answers.
	r.settled("[[1=sent/new]]", "03:25")
	r.publish(30)
	res, took, err = r.held(20*time.Second, nil, run(10*time.Minute))
	if err != nil || fmt.Sprint(res.Rows) != "[[1=sent/new]]" || took > 5*time.Second || r.last() != "03:25" {
		t.Fatalf("within the limit: %v %v in %v from %s", res.Rows, err, took, r.last())
	}
}

// A rule saved after the earlier copy's tails were published hides its column
// there too.
func TestIntegrationPreviousCopyHidesColumns(t *testing.T) {
	r := newPrevRig(t, sqlsandbox.Session{})
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	e, err := reg.Add(ServerEntry{Name: "prod", DSN: "u:p@tcp(h:3306)/db"})
	if err != nil {
		t.Fatal(err)
	}
	r.s.cm.reg, r.b.serverID = reg, e.ID
	r.publish(25)
	rule := func() {
		reg.mu.Lock()
		defer reg.mu.Unlock()
		for i := range reg.file.Servers {
			reg.file.Servers[i].Hidden = &hiderules.Rules{Columns: []string{"shop." + r.tbl.Table + ".status"}}
		}
	}
	var res2 sqlsandbox.Result
	var err2 error
	res, took, err := r.held(20*time.Second, rule, func() (sqlsandbox.Result, error) {
		res2, err2 = r.q.Run(context.Background(), "SELECT status FROM shop."+r.tbl.Table, "", r.sess)
		return r.q.Run(context.Background(), "SELECT * FROM shop."+r.tbl.Table, "", r.sess)
	})
	if err != nil || len(res.Columns) != 1 || res.Columns[0].Name != "id" || took > 5*time.Second || r.last() != "03:20" {
		t.Errorf("a star: %+v %v in %v from %s, want id alone from the earlier copy", res.Columns, err, took, r.last())
	}
	if err2 == nil {
		t.Errorf("the hidden column was read: %v", res2.Rows)
	}
}
