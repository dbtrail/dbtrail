//go:build integration

package consoleapp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgshim"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

const (
	pgCold1Table = "pgcold1_counters"
	pgCold1Slot  = "bintrail_pgcold1_slot"
	pgCold1Pub   = "bintrail_pgcold1_pub"
	pgCold1Role  = "dbtrail_fwd_cold1"
	pgCold1Pass  = "fwd-pw-cold1"
)

// lockedLog is a log written from many goroutines and read by the test.
type lockedLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// #3923, in fresh mode against a real PostgreSQL and its capture: the first
// read for the copy after the port starts, on a connection the source
// answered, runs on the copy once. Before, the copy ran it twice: the first
// run only started the table's recent changes and its answer was dropped
// (#3905). Now the statement's recent changes are started without running
// it, the port waits for the source's position, and the one run answers,
// with the row changed after the snapshot.
func TestIntegrationPGRouterFirstReadRunsOnce_3923(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	t.Setenv("BINTRAIL_SQL_TAILS", "")
	t.Cleanup(func() { console.EnablePostgresTails(false) })
	logs := &lockedLog{}
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(before) })

	baseDSN, source, exec1 := pgTestSource(t, ctx, pgCold1Table, pgCold1Slot, pgCold1Pub, "id int PRIMARY KEY, counter int NOT NULL")
	exec1("INSERT INTO " + pgCold1Table + " VALUES (1, 0)")
	exec1(`DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '` + pgCold1Role + `') THEN EXECUTE 'DROP OWNED BY ` + pgCold1Role + `'; END IF; END $$`)
	exec1("DROP ROLE IF EXISTS " + pgCold1Role)
	exec1("CREATE ROLE " + pgCold1Role + " LOGIN PASSWORD '" + pgCold1Pass + "'")
	exec1("GRANT SELECT ON " + pgCold1Table + " TO " + pgCold1Role)
	t.Cleanup(func() {
		bg := context.Background()
		for _, s := range []string{"DROP OWNED BY " + pgCold1Role, "DROP ROLE IF EXISTS " + pgCold1Role} {
			_, _ = source.Exec(bg, s).ReadAll()
		}
	})

	mon, bootDSN := pgTestMonitor(t, ctx, 200*time.Millisecond)
	_, _, sup := newScheduleFixture(t, true)
	f := newRouterFiles(t)
	e, err := f.owner.Add(console.ServerEntry{
		Name: "pg-cold1", Flavor: console.FlavorPostgres,
		SourceDSN: baseDSN, SourceSlot: pgCold1Slot, SourcePublication: pgCold1Pub,
		Schemas: "public", BaselineDir: t.TempDir(),
		RouteDSN: withAccount(t, baseDSN, pgCold1Role, pgCold1Pass),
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
	f.savePortFile(t, true, "tok")

	copyRead := "SELECT counter FROM " + pgCold1Table + " WHERE id = 1"
	sourceRead := "SELECT counter FROM " + pgCold1Table + " WHERE id = 1 AND now() IS NOT NULL"
	const started = "pgshim: the copy started the server's recent changes before it ran the statement, and waited for the source's position"
	const twice = "pgshim: the copy ran the statement twice"
	const phases = "console: sql statement phases"

	// Each round is a port that just started: nothing of the server's
	// recent changes is kept in it yet.
	for round := 1; round <= 2; round++ {
		// A change after the snapshot: only the recent changes hold it.
		exec1(fmt.Sprintf("UPDATE %s SET counter = %d WHERE id = 1", pgCold1Table, round))
		// Indexed before the port starts: a capture in its first moments,
		// whose change is not in the index yet when the statement is
		// started, runs it as before (pgshim's TestColdCopy_3923_stillNothingToWaitOn).
		pgTestIndexed(t, e, round)
		func() {
			srv, runner, err := newPGRouterConsole(f.settings(""), console.SQLPool{Workers: 2, Threads: 2})
			if err != nil {
				t.Fatal(err)
			}
			defer runner.Close()
			srv.RefreshFollowedFiles()
			routes := newPGRouteStats(time.Now(), true)
			router := &pgRouterPort{srv: srv, addr: freeAddr(t), maxConns: 8, poll: 20 * time.Millisecond, out: io.Discard, routes: routes, cost: &pgshim.CostPolicy{}}
			portCtx, stopPort := context.WithCancel(context.Background())
			served := make(chan struct{})
			go func() { _ = router.serve(portCtx); close(served) }()
			defer func() { stopPort(); <-served }()
			waitUntil(t, "the port to open", func() bool { return router.listening() != "" })
			host, portNum, _ := net.SplitHostPort(router.listening())
			dsn := fmt.Sprintf("host=%s port=%s sslmode=disable user=anyone password=tok dbname=pg-cold1", host, portNum)
			reasons := func() map[string]uint64 { return routes.doc("").Servers[e.ID].Reasons }
			c := pgClient(t, ctx, dsn, nil)
			want := fmt.Sprint(round)

			if got := one(ctx, c, sourceRead); got != want {
				t.Fatalf("round %d: the source said %q, want %s", round, got, want)
			}
			// A statement that reads no table starts nothing, and is run.
			if got := one(ctx, c, "SELECT 1 + 1"); got != "2" {
				t.Errorf("round %d: SELECT 1 + 1 said %q, want 2", round, got)
			}
			mark := len(logs.String())
			got, byCopy := pgAnsweredByCopy(reasons, func() string { return one(ctx, c, copyRead) })
			out := logs.String()[mark:]
			if !byCopy || got != want {
				t.Fatalf("round %d: the first read for the copy said %q, by the copy %v (%v); want %s by the copy\n%s", round, got, byCopy, reasons(), want, out)
			}
			if n := strings.Count(out, started); n != 1 {
				t.Errorf("round %d: started without running %d times by the log, want once:\n%s", round, n, out)
			}
			if strings.Contains(out, twice) {
				t.Errorf("round %d: the copy ran the statement twice:\n%s", round, out)
			}
			// One run of it reached its end; the start stops before that line.
			if n := strings.Count(out, phases); n != 1 {
				t.Errorf("round %d: %d statements ran on the copy to their end, want 1:\n%s", round, n, out)
			}

			// Warm now: the next read starts nothing.
			mark = len(logs.String())
			got, byCopy = pgAnsweredByCopy(reasons, func() string { return one(ctx, c, copyRead) })
			out = logs.String()[mark:]
			if !byCopy || got != want {
				t.Errorf("round %d: the next read said %q, by the copy %v (%v); want %s by the copy", round, got, byCopy, reasons(), want)
			}
			if strings.Contains(out, started) || strings.Contains(out, twice) {
				t.Errorf("round %d: the next read was started or run twice:\n%s", round, out)
			}
		}()
	}
}
