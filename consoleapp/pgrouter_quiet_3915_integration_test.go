//go:build integration

package consoleapp

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgshim"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

const (
	pgQuietTable = "pgquiet_counters"
	pgQuietSlot  = "bintrail_pgquiet_slot"
	pgQuietPub   = "bintrail_pgquiet_pub"
	pgQuietRole  = "dbtrail_fwd_quiet"
	pgQuietPass  = "fwd-pw-quiet"
)

// #3915, in fresh mode against a real PostgreSQL and its capture: on a
// database nobody writes to, a connection the source answered sends its next
// read for the copy there, and the copy answers it. Before, a capture that
// had saved no position recorded neither how far it had read the source nor
// when it was last caught up, so the copy could not show that its snapshot
// held what the source had answered, and the source ran every such statement
// for as long as nothing was written.
//
// And what must not change: a capture that is behind is still a refusal.
// With capture stopped and a row written, the read goes to the source.
func TestIntegrationPGRouterQuietDatabaseAfterTheSource_3915(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	t.Setenv("BINTRAIL_SQL_TAILS", "")
	t.Cleanup(func() { console.EnablePostgresTails(false) })

	baseDSN, source, exec1 := pgTestSource(t, ctx, pgQuietTable, pgQuietSlot, pgQuietPub, "id int PRIMARY KEY, counter int NOT NULL")
	exec1("INSERT INTO " + pgQuietTable + " VALUES (1, 0)")
	exec1(`DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '` + pgQuietRole + `') THEN EXECUTE 'DROP OWNED BY ` + pgQuietRole + `'; END IF; END $$`)
	exec1("DROP ROLE IF EXISTS " + pgQuietRole)
	exec1("CREATE ROLE " + pgQuietRole + " LOGIN PASSWORD '" + pgQuietPass + "'")
	exec1("GRANT SELECT ON " + pgQuietTable + " TO " + pgQuietRole)
	t.Cleanup(func() {
		bg := context.Background()
		for _, s := range []string{"DROP OWNED BY " + pgQuietRole, "DROP ROLE IF EXISTS " + pgQuietRole} {
			_, _ = source.Exec(bg, s).ReadAll()
		}
	})

	mon, bootDSN := pgTestMonitor(t, ctx, 200*time.Millisecond)
	_, _, sup := newScheduleFixture(t, true)
	f := newRouterFiles(t)
	e, err := f.owner.Add(console.ServerEntry{
		Name: "pg-quiet", Flavor: console.FlavorPostgres,
		SourceDSN: baseDSN, SourceSlot: pgQuietSlot, SourcePublication: pgQuietPub,
		Schemas: "public", BaselineDir: t.TempDir(),
		RouteDSN: withAccount(t, baseDSN, pgQuietRole, pgQuietPass),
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
	srv, runner, err := newPGRouterConsole(f.settings(""), console.SQLPool{Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	srv.RefreshFollowedFiles()
	routes := newPGRouteStats(time.Now(), true)
	// Routing by plan off: the screen alone decides, so the counter's read
	// goes to the copy and its read with now() to the source.
	router := &pgRouterPort{srv: srv, addr: freeAddr(t), maxConns: 8, poll: 20 * time.Millisecond, out: io.Discard, routes: routes, cost: &pgshim.CostPolicy{}}
	portCtx, stopPort := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { _ = router.serve(portCtx); close(served) }()
	defer func() { stopPort(); <-served }()
	waitUntil(t, "the port to open", func() bool { return router.listening() != "" })
	host, portNum, _ := net.SplitHostPort(router.listening())
	dsn := fmt.Sprintf("host=%s port=%s sslmode=disable user=anyone password=tok dbname=pg-quiet", host, portNum)
	reasons := func() map[string]uint64 { return routes.doc("").Servers[e.ID].Reasons }

	copyRead := "SELECT counter FROM " + pgQuietTable + " WHERE id = 1"
	sourceRead := "SELECT counter FROM " + pgQuietTable + " WHERE id = 1 AND now() IS NOT NULL"
	counter := func(stmt string, got string) int {
		t.Helper()
		n, err := strconv.Atoi(got)
		if err != nil {
			t.Fatalf("%s: %q", stmt, got)
		}
		return n
	}

	c := pgClient(t, ctx, dsn, nil)
	// after is one answer of the source, then the read for the copy.
	after := func() (n int, byCopy bool) {
		t.Helper()
		if s := counter(sourceRead, one(ctx, c, sourceRead)); s != 0 {
			t.Fatalf("the source said %d, want 0", s)
		}
		got, byCopy := pgAnsweredByCopy(reasons, func() string { return one(ctx, c, copyRead) })
		return counter(copyRead, got), byCopy
	}
	// Capture says it is caught up about once every 30 s, and the console
	// keeps what it read of that for as long: about a minute after it starts.
	start := time.Now()
	pgTestWait(t, "the copy to answer after the source on a quiet database", 3*time.Minute, func() (bool, string) {
		n, byCopy := after()
		if n != 0 {
			t.Fatalf("the read for the copy said %d, want 0", n)
		}
		if !byCopy {
			time.Sleep(2 * time.Second)
		}
		return byCopy, fmt.Sprintf("%v", reasons())
	})
	t.Logf("the copy answered after the source %v after the port opened; reasons %v", time.Since(start).Round(time.Second), reasons())
	// From then on, every time: nothing was written.
	for i := range 5 {
		if n, byCopy := after(); !byCopy || n != 0 {
			t.Fatalf("read %d after the first the copy answered: %d, by the copy %v (%v), want 0 by the copy", i+1, n, byCopy, reasons())
		}
		time.Sleep(500 * time.Millisecond)
	}
	// The source's WAL moves with a table outside the publication: the copy
	// answers again once capture has read past it. (A statement that
	// arrives before may go to the source: a saved position that had not
	// moved for a second is taken as not moving, pgCopyWaitHopeless.)
	exec1("CREATE TABLE IF NOT EXISTS " + pgQuietTable + "_other (id int PRIMARY KEY)")
	t.Cleanup(func() {
		_, _ = source.Exec(context.Background(), "DROP TABLE IF EXISTS "+pgQuietTable+"_other").ReadAll()
	})
	exec1("INSERT INTO " + pgQuietTable + "_other VALUES (1) ON CONFLICT DO NOTHING")
	moved := time.Now()
	pgTestWait(t, "the copy to answer again after a write to a table outside the publication", time.Minute, func() (bool, string) {
		n, byCopy := after()
		if n != 0 {
			t.Fatalf("the read for the copy said %d, want 0", n)
		}
		return byCopy, fmt.Sprintf("%v", reasons())
	})
	t.Logf("the copy answered again %v after a write to a table outside the publication; reasons %v", time.Since(moved).Round(10*time.Millisecond), reasons())

	// Capture stopped, then a row written: nothing shows the copy holds it,
	// and the source answers, with the new value.
	if err := mon.Stop(ctx, e.ID); err != nil {
		t.Fatalf("stop capture: %v", err)
	}
	exec1("UPDATE " + pgQuietTable + " SET counter = 1 WHERE id = 1")
	if s := counter(sourceRead, one(ctx, c, sourceRead)); s != 1 {
		t.Fatalf("the source said %d, want 1", s)
	}
	got, byCopy := pgAnsweredByCopy(reasons, func() string { return one(ctx, c, copyRead) })
	if n := counter(copyRead, got); n != 1 || byCopy {
		t.Errorf("with capture stopped and a row written: %d, by the copy %v (%v), want 1 from the source", n, byCopy, reasons())
	}
}
