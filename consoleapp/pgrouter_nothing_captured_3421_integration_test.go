//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgshim"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3421 end to end, on a real PostgreSQL and a real MySQL index, as after
// the PostgreSQL Quickstart: rows written before capture began, a snapshot,
// fresh mode, and nothing written since. A heavy statement (the cost routing
// keeps it on the copy) is answered from the snapshot with the warning that
// no change of the database was captured yet, not that newer changes could
// not be laid over it. After an UPDATE is captured, the same statement has
// no warning at all.
func TestIntegrationPGRouterNothingCapturedYet_3421(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	t.Setenv("BINTRAIL_SQL_TAILS", "")
	t.Cleanup(func() { console.EnablePostgresTails(false) })
	const (
		table = "pgnothing_orders"
		slot  = "bintrail_pgnothing_slot"
		pub   = "bintrail_pgnothing_pub"
	)
	baseDSN, source, exec1 := pgTestSource(t, ctx, table, slot, pub, "id int PRIMARY KEY, status text")
	// Written before capture began: the snapshot holds it, the index never
	// will.
	exec1("INSERT INTO " + table + " VALUES (1, 'new'), (2, 'paid')")

	mon, bootDSN := pgTestMonitor(t, ctx, 200*time.Millisecond)
	_, _, sup := newScheduleFixture(t, true)
	f := newRouterFiles(t)
	e, err := f.owner.Add(console.ServerEntry{
		Name: "pg-nothing", Flavor: console.FlavorPostgres,
		SourceDSN: baseDSN, SourceSlot: slot, SourcePublication: pub,
		Schemas: "public", BaselineDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("add the server: %v", err)
	}
	if e.DSN, err = mon.DeriveIndexDSN(e.ID); err != nil {
		t.Fatal(err)
	}
	if err := f.owner.Update(e); err != nil {
		t.Fatal(err)
	}
	if e, err = f.owner.SetForwardWithCaptureAccount(e.ID, true); err != nil {
		t.Fatal(err)
	}
	pgTestStart(t, ctx, mon, bootDSN, source, e)
	if err := sup.Trigger(console.BaselineRequestFor(e)); err != nil {
		t.Fatalf("start the full read: %v", err)
	}
	pgTestWait(t, "the snapshot", 2*time.Minute, func() (bool, string) {
		st := sup.Status(e.ID)
		if st.State == "failed" {
			t.Fatalf("the full read failed: %s", st.LastError)
		}
		return st.State == "succeeded", st.State
	})
	fresh := true
	if _, err := f.owner.SetSQLMode(e.ID, &fresh, nil, nil); err != nil {
		t.Fatal(err)
	}

	idx, err := sql.Open("mysql", e.DSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = idx.Close() })
	// The state of the issue: no change captured, no position of one saved.
	captured := func() (events int, checkpoint sql.NullInt64) {
		t.Helper()
		if err := idx.QueryRowContext(ctx, "SELECT COUNT(*) FROM binlog_events").Scan(&events); err != nil {
			t.Fatal(err)
		}
		if err := idx.QueryRowContext(ctx, "SELECT pg_checkpoint_event_id FROM stream_state WHERE id = 1").Scan(&checkpoint); err != nil && err != sql.ErrNoRows {
			t.Fatal(err)
		}
		return events, checkpoint
	}
	if events, checkpoint := captured(); events != 0 || checkpoint.Valid {
		t.Fatalf("before any change: %d events, checkpoint %v; want none of either", events, checkpoint)
	}

	f.savePortFile(t, true, "tok")
	srv, runner, err := newPGRouterConsole(f.settings(""), console.SQLPool{Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	srv.RefreshFollowedFiles()
	routes := newPGRouteStats(time.Now(), false)
	// Every plan is expensive: the copy answers, as it does a report.
	router := &pgRouterPort{srv: srv, addr: freeAddr(t), maxConns: 8, poll: 20 * time.Millisecond, out: io.Discard, routes: routes,
		cost: &pgshim.CostPolicy{CostThreshold: 0.001, Remember: -1}}
	portCtx, stopPort := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { _ = router.serve(portCtx); close(served) }()
	defer func() { stopPort(); <-served }()
	waitUntil(t, "the port to open", func() bool { return router.listening() != "" })
	host, portNum, _ := net.SplitHostPort(router.listening())
	cfg, err := pgconn.ParseConfig(fmt.Sprintf("host=%s port=%s sslmode=disable", host, portNum))
	if err != nil {
		t.Fatal(err)
	}
	cfg.User, cfg.Password, cfg.Database = "anyone", "tok", "pg-nothing"
	var noticeMu sync.Mutex
	var notices []string
	cfg.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) {
		noticeMu.Lock()
		notices = append(notices, n.Message)
		noticeMu.Unlock()
	}
	port, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect to the port: %v", err)
	}
	defer port.Close(context.Background())

	reasons := func() map[string]uint64 { return routes.doc("").Servers[e.ID].Reasons }
	// read runs the report and returns its rows, whether the copy answered
	// it, and the notices it was sent.
	read := func() (string, bool, []string) {
		t.Helper()
		noticeMu.Lock()
		notices = nil
		noticeMu.Unlock()
		copied := func() uint64 {
			r := reasons()
			return r[pgshim.ReasonAnswersTheSame] + r[pgshim.ReasonHeavyOnCopy]
		}
		before := copied()
		_, rows, err := pgText(t, port, "SELECT id, status FROM "+table+" ORDER BY id")
		if err != nil {
			t.Fatalf("port: %v", err)
		}
		byCopy := copied() > before
		noticeMu.Lock()
		defer noticeMu.Unlock()
		return fmt.Sprint(rows), byCopy, append([]string(nil), notices...)
	}
	const (
		snapshot = "[[1 new] [2 paid]]"
		updated  = "[[1 shipped] [2 paid]]"
		nothing  = "no change of this database has been captured yet: nothing was written to its published tables since capture began, or capture is behind"
		laid     = "cannot all be laid over"
	)

	// The first report after installing: the new reason. The table's tail
	// starts with the first statement, so an answer or two may say it is
	// not ready yet.
	var rows string
	var said []string
	pgTestWait(t, "the first report's warning", 90*time.Second, func() (bool, string) {
		var byCopy bool
		rows, byCopy, said = read()
		ready := byCopy && len(said) > 0 && !strings.Contains(strings.Join(said, "\n"), "not ready yet")
		return ready, fmt.Sprintf("%s by the copy=%v notices=%q", rows, byCopy, said)
	})
	t.Logf("the first report's notice: %q", said)
	if rows != snapshot {
		t.Errorf("first report: %s, want the snapshot %s", rows, snapshot)
	}
	if len(said) != 1 || !strings.Contains(said[0], nothing) || strings.Contains(said[0], laid) ||
		!strings.HasPrefix(said[0], "Answered from its snapshot of ") {
		t.Fatalf("first report's notices %q, want one that says %q", said, nothing)
	}
	if events, checkpoint := captured(); events != 0 || checkpoint.Valid {
		t.Fatalf("after the first report: %d events, checkpoint %v; the state changed under the test", events, checkpoint)
	}

	// A change captured and its position saved: the copy answers with it,
	// and with no warning.
	exec1("UPDATE " + table + " SET status = 'shipped' WHERE id = 1")
	pgTestWait(t, "the change captured and checkpointed", 90*time.Second, func() (bool, string) {
		events, checkpoint := captured()
		return events >= 1 && checkpoint.Valid, fmt.Sprintf("events=%d checkpoint=%v", events, checkpoint)
	})
	pgTestWait(t, "the report after the change", 90*time.Second, func() (bool, string) {
		var byCopy bool
		rows, byCopy, said = read()
		return rows == updated && byCopy && len(said) == 0, fmt.Sprintf("%s by the copy=%v notices=%q", rows, byCopy, said)
	})
}
