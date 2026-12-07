package consoleapp

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/pgbaseline"
)

// A first copy runs under the snapshot lane's budget. Its key indexes are
// DuckDB sorts that read their memory_limit from the context
// (duckdbutil.DefaultTuningFor); handed the daemon's bare context they took
// DefaultTuning's 4 GB whatever the container's ceiling, and a 200M-row
// table's sort killed a 5 GB console during the read, in both engines.

var errStopRead = errors.New("stop the read here")

// firstCopyBudget is a budget whose at-once and solo tunings differ (4
// cores: 1 thread vs 2) and differ from DefaultTuning, so a read handed the
// at-once one, or none, is seen.
func firstCopyBudget(t *testing.T) heavyBudget {
	t.Helper()
	b, _ := budgetFor(8<<30, 4)
	if b.snapshot == b.snapshotSolo || b.snapshot == duckdbutil.DefaultTuning() || b.snapshotSolo == duckdbutil.DefaultTuning() {
		t.Fatalf("the test needs three different tunings: %+v", b)
	}
	return b
}

// pgReadCtx runs a PostgreSQL first copy on sup and returns the context the
// read was handed, stopped before it reads anything.
func pgReadCtx(t *testing.T, sup *baselineSupervisor) context.Context {
	t.Helper()
	prev := pgBaselineRun
	t.Cleanup(func() { pgBaselineRun = prev })
	var got context.Context
	pgBaselineRun = func(ctx context.Context, _ pgbaseline.Config) (pgbaseline.Stats, error) {
		got = ctx
		return pgbaseline.Stats{}, errStopRead
	}
	stubPGCaptureStart(t, 0, false)
	if _, err := sup.executePG(pgFullReadRequest(t.TempDir(), "")); !errors.Is(err, errStopRead) {
		t.Fatalf("executePG: %v, want the stub's error", err)
	}
	if got == nil {
		t.Fatal("the PostgreSQL read never ran")
	}
	return got
}

// mysqlReadCtx runs a MySQL first copy on sup (a fake mydumper writes the
// dump) and returns the context its conversion was handed.
func mysqlReadCtx(t *testing.T, sup *baselineSupervisor) context.Context {
	t.Helper()
	stubDumpThatWrites(t, func(dir string) { writeHalfBrokenDump(t, dir) })
	prev := baselineRun
	t.Cleanup(func() { baselineRun = prev })
	var got context.Context
	baselineRun = func(ctx context.Context, _ baseline.Config) (baseline.Stats, error) {
		got = ctx
		return baseline.Stats{}, errStopRead
	}
	_, err := sup.execute(console.BaselineRequest{ServerID: "s1", ServerName: "shop-db", SourceDSN: "src", LocalDir: t.TempDir()})
	if !errors.Is(err, errStopRead) || !strings.HasPrefix(err.Error(), "convert: ") {
		t.Fatalf("execute: %v, want the conversion's stub error", err)
	}
	if got == nil {
		t.Fatal("the conversion never ran")
	}
	return got
}

func TestFirstCopyBudget_postgresReadSortsUnderTheSnapshotLane(t *testing.T) {
	b := firstCopyBudget(t)
	withBudget(t, b)
	// One key index at a time: the solo budget, as a table delta gets.
	if got := duckdbutil.DefaultTuningFor(pgReadCtx(t, pgSupervisor(t))); got != b.snapshotSolo {
		t.Errorf("PostgreSQL first copy: %+v, want the snapshot lane's solo budget %+v", got, b.snapshotSolo)
	}
}

func TestFirstCopyBudget_mysqlKeyIndexesSortUnderTheSnapshotLane(t *testing.T) {
	b := firstCopyBudget(t)
	withBudget(t, b)
	// The tables convert at once, but their key indexes build one at a
	// time (keyidx.buildSlots): the solo budget, as PostgreSQL's.
	s := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.LockModeFTWRL)
	if got := duckdbutil.DefaultTuningFor(mysqlReadCtx(t, s)); got != b.snapshotSolo {
		t.Errorf("MySQL first copy: %+v, want the snapshot lane's solo budget %+v", got, b.snapshotSolo)
	}
}

// With the host's memory unknown (outside Linux) nothing changes: the reads
// keep DefaultTuning, as before.
func TestFirstCopyBudget_unknownMemoryKeepsTheDefault(t *testing.T) {
	prev := processBudget
	t.Cleanup(func() { processBudget = prev })
	processBudget = func() (heavyBudget, bool) { return heavyBudget{}, false }
	if got := duckdbutil.DefaultTuningFor(pgReadCtx(t, pgSupervisor(t))); got != duckdbutil.DefaultTuning() {
		t.Errorf("PostgreSQL, unknown memory: %+v, want the default", got)
	}
	s := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.LockModeFTWRL)
	if got := duckdbutil.DefaultTuningFor(mysqlReadCtx(t, s)); got != duckdbutil.DefaultTuning() {
		t.Errorf("MySQL, unknown memory: %+v, want the default", got)
	}
}

// The budget rides on the daemon's context, not in place of it: stopping
// the daemon still stops a read in flight.
func TestFirstCopyBudget_theDaemonsCancelStillReachesTheRead(t *testing.T) {
	withBudget(t, firstCopyBudget(t))
	ctx, cancel := context.WithCancel(context.Background())
	pg := pgSupervisor(t)
	pg.ctx = ctx
	gotPG := pgReadCtx(t, pg)
	my := newBaselineSupervisor(ctx, t.TempDir(), baseline.LockModeFTWRL)
	gotMy := mysqlReadCtx(t, my)
	if gotPG.Err() != nil || gotMy.Err() != nil {
		t.Fatal("a read's context was done before the daemon stopped")
	}
	cancel()
	if gotPG.Err() == nil {
		t.Error("PostgreSQL: the daemon stopped and the read's context is not done")
	}
	if gotMy.Err() == nil {
		t.Error("MySQL: the daemon stopped and the read's context is not done")
	}
}
