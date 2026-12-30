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
	pgColdTable = "pgcold_counters"
	pgColdSlot  = "bintrail_pgcold_slot"
	pgColdPub   = "bintrail_pgcold_pub"
	pgColdRole  = "dbtrail_fwd_cold"
	pgColdPass  = "fwd-pw-cold"
)

// #3905, in fresh mode against a real PostgreSQL and its capture: on a
// router that just started, a connection the source answered sends its next
// read for the copy there, the first statement the copy runs in the process.
// No recent changes were kept for the server before that run, so the wait
// before it had nothing to wait on; the wait asked again after it reaches
// the source's position, and the copy answers, with what the source showed.
func TestIntegrationPGRouterTheFirstReadAfterTheSource_3905(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	t.Setenv("BINTRAIL_SQL_TAILS", "")
	t.Cleanup(func() { console.EnablePostgresTails(false) })

	baseDSN, source, exec1 := pgTestSource(t, ctx, pgColdTable, pgColdSlot, pgColdPub, "id int PRIMARY KEY, counter int NOT NULL")
	exec1("INSERT INTO " + pgColdTable + " VALUES (1, 0)")
	exec1(`DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '` + pgColdRole + `') THEN EXECUTE 'DROP OWNED BY ` + pgColdRole + `'; END IF; END $$`)
	exec1("DROP ROLE IF EXISTS " + pgColdRole)
	exec1("CREATE ROLE " + pgColdRole + " LOGIN PASSWORD '" + pgColdPass + "'")
	exec1("GRANT SELECT ON " + pgColdTable + " TO " + pgColdRole)
	t.Cleanup(func() {
		bg := context.Background()
		for _, s := range []string{"DROP OWNED BY " + pgColdRole, "DROP ROLE IF EXISTS " + pgColdRole} {
			_, _ = source.Exec(bg, s).ReadAll()
		}
	})

	mon, bootDSN := pgTestMonitor(t, ctx, 200*time.Millisecond)
	_, _, sup := newScheduleFixture(t, true)
	f := newRouterFiles(t)
	e, err := f.owner.Add(console.ServerEntry{
		Name: "pg-cold", Flavor: console.FlavorPostgres,
		SourceDSN: baseDSN, SourceSlot: pgColdSlot, SourcePublication: pgColdPub,
		Schemas: "public", BaselineDir: t.TempDir(),
		RouteDSN: withAccount(t, baseDSN, pgColdRole, pgColdPass),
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
	// A change after the snapshot: only the copy's recent changes hold it.
	exec1("UPDATE " + pgColdTable + " SET counter = 1 WHERE id = 1")
	// In the index before the port starts (#3923): with an empty index and a
	// capture that saved no position yet, its first moments, the source
	// answers the read below, which is right and not what is tested here.
	pgTestIndexed(t, e, 1)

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
	dsn := fmt.Sprintf("host=%s port=%s sslmode=disable user=anyone password=tok dbname=pg-cold", host, portNum)
	reasons := func() map[string]uint64 { return routes.doc("").Servers[e.ID].Reasons }

	copyRead := "SELECT counter FROM " + pgColdTable + " WHERE id = 1"
	sourceRead := "SELECT counter FROM " + pgColdTable + " WHERE id = 1 AND now() IS NOT NULL"
	counter := func(stmt string, got string) int {
		t.Helper()
		n, err := strconv.Atoi(got)
		if err != nil {
			t.Fatalf("%s: %q", stmt, got)
		}
		return n
	}

	c := pgClient(t, ctx, dsn, nil)
	// A change right before the source's answer, which the copy's recent
	// changes do not hold yet: the read for the copy after it must wait for
	// capture to bring it, not only be answered by the copy.
	exec1("UPDATE " + pgColdTable + " SET counter = 2 WHERE id = 1")
	s := counter(sourceRead, one(ctx, c, sourceRead))
	if s != 2 {
		t.Fatalf("the source said %d, want 2", s)
	}
	total := func(m map[string]uint64) (n uint64) {
		for _, v := range m {
			n += v
		}
		return n
	}
	before := reasons()
	if before[pgshim.ReasonAnswersTheSame] != 0 {
		t.Fatalf("the copy answered %d statements before the first one: %v", before[pgshim.ReasonAnswersTheSame], before)
	}
	start := time.Now()
	got, byCopy := pgAnsweredByCopy(reasons, func() string { return one(ctx, c, copyRead) })
	took := time.Since(start)
	n := counter(copyRead, got)
	after := reasons()
	t.Logf("the first read for the copy after the source answered: %d, by the copy %v, in %v; reasons %v", n, byCopy, took.Round(time.Millisecond), after)
	if n < s {
		t.Fatalf("after the source showed %d, the read for the copy said %d: it went back", s, n)
	}
	if d := total(after) - total(before); d != 1 {
		t.Errorf("one statement counted %d times in the port's status (%v, before %v), want once", d, after, before)
	}
	if !byCopy {
		t.Errorf("the first read for the copy after the source answered went to the source (%v), want the copy", after)
	}
}
