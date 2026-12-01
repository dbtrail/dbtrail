//go:build integration

package console

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// With the real engine (#3378): a newer copy is published while a long
// update of the tails runs. A statement answers at once from the copy before,
// with its tails, and says that copy's time and instant; the newer copy
// answers once its tails are in. With the earlier copy gone, or a statement
// the earlier copy must not answer, it waits as before.
func TestIntegrationPreviousCopyWhileTheTailsCatchUp(t *testing.T) {
	t.Setenv("BINTRAIL_SQL_TAILS", "on")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, sess := range []sqlsandbox.Session{{StrictStar: true}, {}} {
		t.Run(fmt.Sprintf("routed %v", sess.StrictStar), func(t *testing.T) {
			r, _ := newTailRig(t)
			r.s.sqlRunner = sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, Limits: sqlsandbox.Limits{Timeout: 60 * time.Second}})}
			r.s.sqlLimits = resolveSQLLimits(sqlsandbox.Limits{})
			r.b.baselineConfigured = true
			r.s.tailCapturesHook = func(string) (func(string, string) bool, bool) {
				return func(string, string) bool { return true }, true
			}
			var last views.Input
			r.s.sqlViewsObserver = func(in views.Input) { last = in }
			tbl, quiet := r.table(nil), r.table(nil)
			at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
			r.change(tbl.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, at)
			q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			stmt := "SELECT CAST(a.id AS VARCHAR) || '=' || a.status || '/' || b.status FROM shop." + tbl.Table + " a JOIN shop." + quiet.Table + " b ON a.id = b.id"
			settled := func(want string) {
				t.Helper()
				limit := time.Now().Add(30 * time.Second)
				for {
					res, err := q.Run(context.Background(), stmt, "", sess)
					if err == nil && fmt.Sprint(res.Rows) == want {
						return
					}
					if time.Now().After(limit) {
						t.Fatalf("%v %v, want %s", res.Rows, err, want)
					}
					time.Sleep(50 * time.Millisecond)
				}
			}
			settled("[[1=paid/new]]")
			k := r.s.tailKeeperFor(bootServerID, r.b)
			if k == nil {
				t.Fatal("no keeper")
			}
			newest := func(min int) string { return fmt.Sprintf("2026-04-30T03-%02d-00Z", min) }
			publish := func(min int) {
				t.Helper()
				for _, x := range []views.BaselineTable{tbl, quiet} {
					y := x
					y.Path = filepath.Join(r.root, newest(min), "shop", x.Table+".parquet")
					if err := os.MkdirAll(filepath.Dir(y.Path), 0o755); err != nil {
						t.Fatal(err)
					}
					if err := os.Link(x.Path, y.Path); err != nil {
						t.Fatal(err)
					}
				}
			}
			// held runs the statement during an update that has taken the
			// keeper's lock and marked itself running.
			held := func(q *SQLOnCopy, hold time.Duration) (sqlsandbox.Result, time.Duration, error) {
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
				release := time.AfterFunc(hold, free)
				start := time.Now()
				res, err := q.Run(context.Background(), stmt, "", sess)
				took := time.Since(start)
				if release.Stop() {
					free()
				}
				return res, took, err
			}

			publish(25)
			res, took, err := held(q, 20*time.Second)
			if err != nil || fmt.Sprint(res.Rows) != "[[1=paid/new]]" || res.Note != "" {
				t.Fatalf("during the update: %v %q %v", res.Rows, res.Note, err)
			}
			t.Logf("answered in %v", took)
			if took > 5*time.Second {
				t.Errorf("waited %v for the update", took)
			}
			if got := filepath.Base(filepath.Join(r.root, newest(20))); last.BaselineSnapshot.Format("15:04") != "03:20" {
				t.Errorf("read the copy of %v, want %s", last.BaselineSnapshot, got)
			}
			q.NoteRoute("copy")
			for _, p := range q.lastAnswerStatus(context.Background()) {
				if p[0] == "last_answer_indexed_through" && p[1] != at.Format(time.RFC3339) {
					t.Errorf("indexed through %s, want %s", p[1], at.Format(time.RFC3339))
				}
			}
			// The newer copy answers once its tails are in, with the changes
			// indexed since.
			r.change(tbl.Table, event.EventUpdate, "1", "sent", "binlog.000008", 200, at)
			settled("[[1=sent/new]]")
			limit := time.Now().Add(20 * time.Second)
			for last.BaselineSnapshot.Format("15:04") != "03:25" && time.Now().Before(limit) {
				settled("[[1=sent/new]]")
			}
			if last.BaselineSnapshot.Format("15:04") != "03:25" {
				t.Fatalf("the newer copy never answered: %v", last.BaselineSnapshot)
			}

			// The earlier copy is gone: the newest one is waited for.
			publish(30)
			if err := os.RemoveAll(filepath.Join(r.root, newest(25))); err != nil {
				t.Fatal(err)
			}
			res, took, err = held(q, 3*time.Second)
			if took < 2900*time.Millisecond {
				t.Errorf("answered in %v with neither copy's tails: %v %q %v", took, res.Rows, res.Note, err)
			}
			if err == nil && fmt.Sprint(res.Rows) != "[[1=sent/new]]" && res.Note == "" {
				t.Errorf("answered %v with nothing to say it is not current", res.Rows)
			}
			settled("[[1=sent/new]]")

			// A connection that read past the earlier copy's tails waits.
			publish(35)
			ahead := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			ahead.seen.Store(1 << 40)
			if _, took, _ = held(ahead, 3*time.Second); took < 2900*time.Millisecond {
				t.Errorf("answered in %v behind what the connection read", took)
			}

			// Nor does one that read the newest copy alone go back before it.
			settled("[[1=sent/new]]")
			publish(40)
			alone := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			t.Setenv("BINTRAIL_SQL_TAILS", "off")
			if _, err := alone.Run(context.Background(), stmt, "", sess); err != nil || last.BaselineSnapshot.Format("15:04") != "03:40" {
				t.Fatalf("the newest copy alone: %v %v", last.BaselineSnapshot, err)
			}
			t.Setenv("BINTRAIL_SQL_TAILS", "on")
			if _, took, _ = held(alone, 3*time.Second); took < 2900*time.Millisecond {
				t.Errorf("answered in %v from before the copy the connection read alone", took)
			}
		})
	}
}
