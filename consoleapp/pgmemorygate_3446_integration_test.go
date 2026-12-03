//go:build integration

package consoleapp

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgshim"
)

// Reports waiting for memory, against a real PostgreSQL and the router's
// real pool: with a report running and no memory available, the next one is
// answered by its source under copy_no_memory, on both protocols; a client
// that cancels while it waits leaves nothing behind; a short statement does
// not wait; with memory available the copy takes it, and what the machine
// has is read from this machine.
func TestIntegrationPGRouterMemoryWait_3446(t *testing.T) {
	const (
		table = "memwait_t"
		role  = "memwait_fwd"
		pass  = "fwd-pw-memwait"
		rows  = 20000
	)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	cleanup := []string{
		"DROP TABLE IF EXISTS " + table,
		`DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '` + role + `') THEN EXECUTE 'DROP OWNED BY ` + role + `'; END IF; END $$`,
		"DROP ROLE IF EXISTS " + role,
	}
	setup := append(append([]string{}, cleanup...),
		"CREATE ROLE "+role+" LOGIN PASSWORD '"+pass+"'",
		"CREATE TABLE "+table+" (id int PRIMARY KEY, amount int NOT NULL)",
		"INSERT INTO "+table+" SELECT g, 1 FROM generate_series(1, "+strconv.Itoa(rows)+") g",
		"ANALYZE "+table,
		"GRANT SELECT ON "+table+" TO "+role,
	)
	env := startPGPortFor(t, ctx, nil, pgPortFixture{table: table, slot: "memwait_slot", pub: "memwait_pub",
		setup: setup,
		entry: func(e *console.ServerEntry) {
			e.SourceDSN, e.SourceSlot, e.SourcePublication = pgFwdSourceDSN(t), "memwait_slot", "memwait_pub"
			e.RouteDSN = withAccount(t, e.SourceDSN, role, pass)
		},
		cost:    &pgshim.CostPolicy{ScanRows: 100},
		workers: 2,
	})
	source := pgClient(t, ctx, env.sourceDSN, nil)
	t.Cleanup(func() {
		for _, s := range cleanup {
			_, _ = source.Exec(context.Background(), s).ReadAll()
		}
	})
	const wait = 3 * time.Second
	var available atomic.Uint64
	gate := newPGMemoryGate(wait, "2048MiB", env.runner.Running, env.runner.MaxInFlight)
	gate.read = func() (pgMemoryNow, error) { return pgMemoryNow{Available: available.Load()}, nil }
	env.routes.lanes.memory = gate

	short := "SELECT sum(amount) FROM " + table
	joined := "SELECT count(*) FROM " + table + " a JOIN " + table + " b ON a.amount = b.id"
	holder := "SELECT count(*) FROM " + table + " a, " + table + " b, " + table + " c WHERE a.amount + b.amount + c.amount > 0"
	want := strconv.Itoa(rows)
	h := pgClient(t, ctx, env.portDSN(), nil)
	p := pgClient(t, ctx, env.portDSN(), nil)
	again := pgClient(t, ctx, env.portDSN(), nil)
	ext := pgxConn(t, ctx, env.portDSN(), pgx.QueryExecModeCacheStatement)
	// The copy's columns read, and the first report, whatever there is.
	for _, c := range []string{one(ctx, h, short), one(ctx, p, joined), one(ctx, again, joined)} {
		if c != want {
			t.Fatalf("nothing running and no memory: %q, want %s", c, want)
		}
	}
	reasons := func() map[string]uint64 { return env.routes.doc("").Servers[env.serverID].Reasons }
	if reasons()[pgshim.ReasonAnswersTheSame] < 3 {
		t.Fatalf("reasons %v, want the copy to have answered them", reasons())
	}
	hctx, stopHolder := context.WithCancel(ctx)
	defer stopHolder()
	held := make(chan string, 1)
	go func() { held <- one(hctx, h, holder) }()
	waitUntil(t, "the report to run", func() bool { return gate.doc().RunningNow == 1 && env.runner.Running() >= 1 })

	start := time.Now()
	if got := one(ctx, again, short); got != want || time.Since(start) >= wait {
		t.Errorf("a short statement: %q after %v", got, time.Since(start))
	}
	start = time.Now()
	if got := one(ctx, p, joined); got != want {
		t.Errorf("no memory: %q, want the source's %s", got, want)
	}
	if took := time.Since(start); took < wait {
		t.Errorf("it went to the source after %v, before its wait", took)
	}
	if n := reasons()[pgshim.ReasonCopyNoMemory]; n != 1 {
		t.Errorf("copy_no_memory %d, want 1 (%v)", n, reasons())
	}
	if got := pgxAnswer(ctx, ext, joined+" WHERE a.amount > $1", 0); got != `[count] ["`+want+`"]` {
		t.Errorf("prepared, no memory: %s", got)
	}
	if n := reasons()[pgshim.ReasonCopyNoMemory]; n != 2 {
		t.Errorf("copy_no_memory %d, want 2 (%v)", n, reasons())
	}

	// Cancelled while it waits: 57014, not sent to the source, nothing held.
	left := make(chan string, 1)
	go func() { left <- one(ctx, again, joined) }()
	waitUntil(t, "it to wait for memory", func() bool { return gate.doc().WaitingNow == 1 })
	if running := env.runner.Running(); running != 1 {
		t.Errorf("%d statements hold a worker, want the report alone", running)
	}
	if err := again.CancelRequest(ctx); err != nil {
		t.Error(err)
	}
	if got := <-left; len(got) < 11 || got[:11] != "error 57014" {
		t.Errorf("cancelled while it waited: %q", got)
	}
	if d, l := gate.doc(), env.routes.doc("").CopyLanes; d.WaitingNow != 0 || d.RunningNow != 1 || l.LongAdmitted != 1 || reasons()[pgshim.ReasonCopyNoMemory] != 2 {
		t.Errorf("after the cancel: %+v %+v %v", d, l, reasons())
	}

	// Memory for both: the copy takes it, beside the report.
	available.Store(64 << 30)
	onCopy := reasons()[pgshim.ReasonAnswersTheSame]
	if got := one(ctx, again, joined); got != want {
		t.Errorf("memory available: %q", got)
	}
	if n := reasons()[pgshim.ReasonAnswersTheSame]; n != onCopy+1 {
		t.Errorf("memory available: the copy did not answer (%v)", reasons())
	}
	// This machine's own memory, with a worker of this process running.
	now, err := newPGMemoryGate(wait, "2048MiB", env.runner.Running, env.runner.MaxInFlight).read()
	if err != nil || now.Available == 0 || len(now.Workers) == 0 || now.Workers[0] == 0 {
		t.Errorf("this machine: %+v, %v", now, err)
	}
	if err := h.CancelRequest(ctx); err != nil {
		t.Error(err)
	}
	<-held
	waitUntil(t, "the report to end", func() bool { d := gate.doc(); return d.RunningNow == 0 && d.WaitingNow == 0 })
}
