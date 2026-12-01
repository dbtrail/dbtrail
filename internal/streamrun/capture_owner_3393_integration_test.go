//go:build integration

package streamrun

// #3393: the MySQL capture's checkpoint and resume cleanup are fenced by the
// capture owner token, as the PostgreSQL capture's are (#3360). Each test
// forces one way an earlier run that has not noticed it lost the capture
// writes after a newer run started, on a real MySQL index, and checks two
// things: after one more start the index holds every event exactly once, and
// the earlier run stopped with errCaptureOwnerChanged.
//
// The "start" these tests run is the production one, piece by piece:
// claimAndLoad (claim, then read the checkpoint) and cleanupOwned around the
// real cleanup statement. The earlier run is the real streamLoop on its own
// pool, fed synthetic events (floorEvent: event n sits at n*100).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/observe"
	"github.com/dbtrail/dbtrail/internal/parser"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// ownerGate pauses the first withOwner that reaches step while armed.
type ownerGate struct {
	step    string
	armed   atomic.Bool
	reached chan struct{}
	gate    chan struct{}
	once    sync.Once
}

func (g *ownerGate) release() { g.once.Do(func() { close(g.gate) }) }

// installOwnerGates sets ownerStep for the whole test; arm picks the pause.
// Installed before any goroutine starts and removed after they ended (the
// cleanup registered first runs last), so the variable itself is never
// written while read.
func installOwnerGates(t *testing.T) (arm func(step string) *ownerGate) {
	t.Helper()
	var cur atomic.Pointer[ownerGate]
	ownerStep = func(s string) {
		g := cur.Load()
		if g == nil || s != g.step || !g.armed.CompareAndSwap(true, false) {
			return
		}
		close(g.reached)
		<-g.gate
	}
	t.Cleanup(func() { ownerStep = nil })
	return func(step string) *ownerGate {
		g := &ownerGate{step: step, reached: make(chan struct{}), gate: make(chan struct{})}
		g.armed.Store(true)
		cur.Store(g)
		t.Cleanup(g.release)
		return g
	}
}

func waitReached(t *testing.T, g *ownerGate, what string) {
	t.Helper()
	select {
	case <-g.reached:
	case <-time.After(30 * time.Second):
		t.Fatalf("%s never reached the owner step %q", what, g.step)
	}
}

// earlierRun is a run of the capture that keeps writing on its own pool.
type earlierRun struct {
	events chan parser.Event
	done   chan error
	cancel context.CancelFunc
}

// startEarlierRun claims the capture and starts the real stream loop from
// event 1, with owner token set as One sets it.
func startEarlierRun(t *testing.T, dsn string, interval time.Duration) *earlierRun {
	t.Helper()
	pool, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	token, _, err := claimAndLoad(context.Background(), pool)
	if err != nil {
		t.Fatalf("the earlier run's claim: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &earlierRun{events: make(chan parser.Event, 16), done: make(chan error, 1), cancel: cancel}
	state := &streamState{mode: "position", binlogFile: orphanFile, binlogPos: 100, safeFile: orphanFile, safePos: 100,
		flavor: "mysql", serverID: 1, owner: token}
	go func() {
		r.done <- streamLoop(ctx, r.events, indexer.New(pool, 10), pool, interval, state,
			observe.ForSource(fmt.Sprintf("owner3393-%s-%d", t.Name(), time.Now().UnixNano())), nil)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-r.done:
		case <-time.After(30 * time.Second):
		}
	})
	return r
}

// txn feeds one source transaction holding events ns; its end is the last
// one's end position.
func (r *earlierRun) txn(ns ...int) {
	for _, n := range ns {
		r.events <- floorEvent(n, "")
	}
	r.events <- floorCommit(ns[len(ns)-1], "")
}

// stopped waits for the earlier run to stop because another run took over.
func (r *earlierRun) stopped(t *testing.T) {
	t.Helper()
	select {
	case err := <-r.done:
		r.done <- err // for the cleanup
		if !errors.Is(err, errCaptureOwnerChanged) {
			t.Fatalf("the earlier run stopped with %v, want errCaptureOwnerChanged", err)
		}
		if !strings.Contains(err.Error(), "another capture run") {
			t.Errorf("the earlier run's error does not say another capture took over: %v", err)
		}
		t.Logf("the earlier run stopped: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("the earlier run did not stop after another run took over the capture")
	}
}

func waitSavedAt(t *testing.T, db *sql.DB, pos uint64) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		st, err := loadStreamState(db)
		if err != nil {
			t.Fatal(err)
		}
		if st != nil && st.binlogPos == pos {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("checkpoint never reached %d (now %+v)", pos, st)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func savedPos(t *testing.T, db *sql.DB) uint64 {
	t.Helper()
	st, err := loadStreamState(db)
	if err != nil || st == nil {
		t.Fatalf("read the checkpoint: %v (%v)", st, err)
	}
	return st.binlogPos
}

// takeOver is a newer run's start: claim, read the checkpoint, clean up past
// it in the owner's transaction. Returns the token and where it resumes.
func takeOver(t *testing.T, db *sql.DB) (string, uint64) {
	t.Helper()
	s := takeOverE(db)
	if s.err != nil {
		t.Fatal(s.err)
	}
	return s.token, s.from
}

type newerStart struct {
	token string
	from  uint64
	err   error
}

// takeOverE is takeOver for a goroutine: it returns its failure.
func takeOverE(db *sql.DB) newerStart {
	token, saved, err := claimAndLoad(context.Background(), db)
	if err != nil {
		return newerStart{err: fmt.Errorf("the newer run's claim: %w", err)}
	}
	if saved == nil {
		return newerStart{token: token, from: 100}
	}
	if _, err := cleanupOwned(db, token, func(ex indexExecer) (int64, error) {
		return deleteEventsSinceCheckpoint(ex, saved.binlogFile, saved.binlogPos, saved.dedupFloorID)
	}); err != nil {
		return newerStart{err: fmt.Errorf("the newer run's cleanup: %w", err)}
	}
	return newerStart{token: token, from: saved.binlogPos}
}

// takeOverAsync starts takeOverE in a goroutine.
func takeOverAsync(db *sql.DB) <-chan newerStart {
	ch := make(chan newerStart, 1)
	go func() { ch <- takeOverE(db) }()
	return ch
}

// awaitStart waits for an async start and fails on its error.
func awaitStart(t *testing.T, ch <-chan newerStart) newerStart {
	t.Helper()
	select {
	case s := <-ch:
		if s.err != nil {
			t.Fatal(s.err)
		}
		return s
	case <-time.After(60 * time.Second):
		t.Fatal("the newer run never started")
	}
	return newerStart{}
}

// replay indexes the events from `from` through `through` and saves the
// position after them, as the owner token.
func replay(t *testing.T, db *sql.DB, token string, from uint64, through int) {
	t.Helper()
	var evs []parser.Event
	for n := int(from / 100); n <= through; n++ {
		evs = append(evs, floorEvent(n, ""))
	}
	if len(evs) > 0 {
		if _, err := indexer.New(db, 10).InsertBatch(evs); err != nil {
			t.Fatal(err)
		}
	}
	st := checkpointAt(uint64(through+1) * 100)
	st.owner = token
	if err := saveCheckpoint(db, st); err != nil {
		t.Fatalf("the newer run's save: %v", err)
	}
}

// oneMoreStart starts once more and reads the rest of the source (events 1
// through total): what was lost or duplicated shows here.
func oneMoreStart(t *testing.T, db *sql.DB, total int) {
	t.Helper()
	token, from := takeOver(t, db)
	replay(t, db, token, from, total)
	all := make([]int, total)
	for i := range all {
		all[i] = i + 1
	}
	assertEachOnce(t, copiesByPosition(t, db), all...)
}

// (1) A batch in flight when ownership moves. The earlier run committed rows
// 3 and 4 and its save (position 500) is on the way when the newer run
// starts: it reads 300, removes 3 and 4, re-indexes 3, saves 400 and dies.
// Unfenced, the late save writes 500 and the next start skips row 4, which
// nobody holds any more.
func TestIntegrationCaptureOwner3393_batchInFlight(t *testing.T) {
	db, dsn := orphanSetup(t)
	arm := installOwnerGates(t)
	a := startEarlierRun(t, dsn, time.Hour)
	a.txn(1, 2)
	waitSavedAt(t, db, 300)

	g := arm("check")
	a.txn(3, 4)
	waitReached(t, g, "the earlier run's save")

	token, from := takeOver(t, db)
	if from != 300 {
		t.Fatalf("the newer run resumes from %d, want 300", from)
	}
	replay(t, db, token, from, 3)
	g.release()
	a.stopped(t)
	if got := savedPos(t, db); got != 400 {
		t.Errorf("checkpoint %d after the earlier run's late save, want the newer run's 400", got)
	}
	oneMoreStart(t, db, 4)
}

// (2) Ownership taken by a run under another MySQL user. The earlier run's
// save waits on a lock; the look (cleanupwait.go) only waits for writes of
// its own user, so the newer run's start goes ahead. The claim must wait for
// that save: unfenced, the newer run reads 300 and removes 3 and 4, then the
// save lands 500 and rows 3 and 4 are gone for good.
func TestIntegrationCaptureOwner3393_takeoverByAnotherUser(t *testing.T) {
	db, dsn := orphanSetup(t)
	installOwnerGates(t)
	a := startEarlierRun(t, dsn, time.Hour)
	a.txn(1, 2)
	waitSavedAt(t, db, 300)

	// The earlier run's next save waits on the checkpoint row.
	ctx := context.Background()
	holder, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { holder.Close() })
	if _, err := holder.ExecContext(ctx, `START TRANSACTION`); err != nil {
		t.Fatal(err)
	}
	r, err := holder.QueryContext(ctx, `SELECT id FROM stream_state WHERE id = 1 FOR UPDATE`)
	if err != nil {
		t.Fatal(err)
	}
	r.Close()
	a.txn(3, 4)
	waitOrphanText(t, db, "INSERT INTO stream_state")

	other := otherUserDB(t, dsn)
	if err := waitForEarlierCleanup(ctx, processListProbe(other), nil, time.Second, 50*time.Millisecond); err != nil {
		t.Fatalf("the look of another user: %v", err)
	}
	started := takeOverAsync(other)
	select {
	case s := <-started:
		t.Fatalf("the newer run started (from %d, %v) while the earlier run's save was still on its way", s.from, s.err)
	case <-time.After(2 * time.Second):
	}
	if _, err := holder.ExecContext(ctx, `COMMIT`); err != nil {
		t.Fatal(err)
	}
	s := awaitStart(t, started)
	if s.from != 500 {
		t.Errorf("the newer run resumes from %d, want 500, the save that won", s.from)
	}
	replay(t, other, s.token, s.from, 5)
	// The earlier run's next write is refused.
	a.txn(6)
	a.stopped(t)
	if got := savedPos(t, db); got != 600 {
		t.Errorf("checkpoint %d, want the newer run's 600", got)
	}
	// Row 6 is the earlier run's batch committed before its refused save: a
	// start from 600 removes it and reads it again.
	oneMoreStart(t, db, 6)
}

// (3) A run paused across the handover, holding the owner row. The newer
// run's claim waits through more than one try of ownerLockWaitSeconds, then
// reads the position the paused save wrote. The earlier run's next save is
// refused.
func TestIntegrationCaptureOwner3393_pausedAcrossHandover(t *testing.T) {
	db, dsn := orphanSetup(t)
	arm := installOwnerGates(t)
	a := startEarlierRun(t, dsn, time.Hour)
	a.txn(1, 2)
	waitSavedAt(t, db, 300)

	g := arm("held")
	a.txn(3, 4)
	waitReached(t, g, "the earlier run's save")

	started := takeOverAsync(db)
	select {
	case s := <-started:
		t.Fatalf("the newer run claimed (from %d, %v) while the earlier run held the owner row", s.from, s.err)
	case <-time.After(time.Duration(ownerLockWaitSeconds+2) * time.Second):
	}
	g.release()
	s := awaitStart(t, started)
	if s.from != 500 {
		t.Errorf("the newer run resumes from %d, want 500", s.from)
	}
	// Its next save, the one of a shutdown, is refused.
	a.cancel()
	a.stopped(t)
	replay(t, db, s.token, s.from, 5)
	oneMoreStart(t, db, 5)
}

// (4) A failed ownership check is never taken as still owning.
func TestIntegrationCaptureOwner3393_failedCheck(t *testing.T) {
	// The owner row held past ownerLockWaitSeconds by the newer run's
	// cleanup: the earlier run's save times out on it and must stop, not warn
	// and go on indexing beside the newer run.
	t.Run("owner row busy", func(t *testing.T) {
		db, dsn := orphanSetup(t)
		arm := installOwnerGates(t)
		a := startEarlierRun(t, dsn, time.Hour)
		a.txn(1, 2)
		waitSavedAt(t, db, 300)

		g := arm("held")
		started := takeOverAsync(db)
		waitReached(t, g, "the newer run's cleanup")
		a.txn(3)
		a.stopped(t)
		g.release()
		s := awaitStart(t, started)
		replay(t, db, s.token, s.from, 4)
		oneMoreStart(t, db, 4)
	})
	// No owner row at all: refused, the run stops.
	t.Run("owner row gone", func(t *testing.T) {
		db, dsn := orphanSetup(t)
		installOwnerGates(t)
		a := startEarlierRun(t, dsn, 300*time.Millisecond)
		a.txn(1, 2)
		waitSavedAt(t, db, 300)
		testutil.MustExec(t, db, `DELETE FROM capture_owner`)
		a.stopped(t)
		if got := savedPos(t, db); got != 300 {
			t.Errorf("checkpoint %d, want 300 untouched", got)
		}
		oneMoreStart(t, db, 2)
	})
}

// (5) The capture lock cut while the writing connection lives: the earlier
// run never hears it lost the lock (its context is never cancelled) and its
// pool keeps working. Its next save is refused and it stops.
func TestIntegrationCaptureOwner3393_lockCutWriterAlive(t *testing.T) {
	db, dsn := orphanSetup(t)
	installOwnerGates(t)
	a := startEarlierRun(t, dsn, 300*time.Millisecond)
	a.txn(1, 2)
	waitSavedAt(t, db, 300)

	token, from := takeOver(t, db)
	replay(t, db, token, from, 4)
	a.stopped(t)
	if got := savedPos(t, db); got != 500 {
		t.Errorf("checkpoint %d, want the newer run's 500", got)
	}
	oneMoreStart(t, db, 4)
}

// The cleanup is fenced too: a start that claimed, read 300 and paused
// before its cleanup, while a newer run took over, indexed 3..5 and saved 600,
// must remove nothing when it resumes.
func TestIntegrationCaptureOwner3393_staleCleanupRemovesNothing(t *testing.T) {
	db, _ := orphanSetup(t)
	arm := installOwnerGates(t)
	if _, err := indexer.New(db, 10).InsertBatch(orphanEvents(1, 2)); err != nil {
		t.Fatal(err)
	}
	if err := saveCheckpoint(db, checkpointAt(300)); err != nil {
		t.Fatal(err)
	}
	staleToken, saved, err := claimAndLoad(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	g := arm("check")
	cleaned := make(chan error, 1)
	go func() {
		_, err := cleanupOwned(db, staleToken, func(ex indexExecer) (int64, error) {
			return deleteEventsSinceCheckpoint(ex, saved.binlogFile, saved.binlogPos, saved.dedupFloorID)
		})
		cleaned <- err
	}()
	waitReached(t, g, "the stale cleanup")
	token, from := takeOver(t, db)
	replay(t, db, token, from, 5)
	g.release()
	select {
	case err := <-cleaned:
		if !errors.Is(err, errCaptureOwnerChanged) {
			t.Fatalf("the stale cleanup returned %v, want errCaptureOwnerChanged", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the stale cleanup never returned")
	}
	assertEachOnce(t, copiesByPosition(t, db), 1, 2, 3, 4, 5)
	oneMoreStart(t, db, 5)
}

// waitOrphanText waits until some connection runs a statement starting with
// prefix.
func waitOrphanText(t *testing.T, db *sql.DB, prefix string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM information_schema.PROCESSLIST
			WHERE ID <> CONNECTION_ID() AND INFO LIKE CONCAT('%', ?, '%')`, prefix).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no connection is running %q", prefix)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// otherUserDB opens the index as a second MySQL user with full rights on it.
func otherUserDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	cfg, err := drivermysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	user := fmt.Sprintf("mysqlfence_%d", time.Now().UnixNano()%1_000_000_000)
	root, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	testutil.MustExec(t, root, fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED BY 'fence-pw-1'", user))
	t.Cleanup(func() { root.Exec(fmt.Sprintf("DROP USER IF EXISTS '%s'@'%%'", user)) })
	testutil.MustExec(t, root, fmt.Sprintf("GRANT ALL ON `%s`.* TO '%s'@'%%'", cfg.DBName, user))
	testutil.MustExec(t, root, "GRANT PROCESS ON *.* TO '"+user+"'@'%'")
	cfg.User, cfg.Passwd = user, "fence-pw-1"
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// Through One, against a real source: a second run of the capture on the
// same index takes it over, and the first one stops at its next save with
// errCaptureOwnerChanged, instead of saving beside it. Every source row ends
// in the index exactly once.
func TestIntegrationCaptureOwner3393_oneStopsTheRunItTookOverFrom(t *testing.T) {
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	sourceDB, sourceName := testutil.CreateTestDB(t)
	var logBin string
	if err := sourceDB.QueryRow("SELECT @@log_bin").Scan(&logBin); err != nil || logBin != "1" {
		t.Skip("skipping: binary logging not enabled on test MySQL")
	}
	testutil.MustExec(t, sourceDB, `CREATE TABLE orders (id INT PRIMARY KEY, amount INT NOT NULL)`)
	insert := func(lo, hi int) {
		for i := lo; i <= hi; i++ {
			testutil.MustExec(t, sourceDB, "INSERT INTO orders (id, amount) VALUES (?, ?)", i, i*10)
		}
	}
	waitIndexed := func(pk int) {
		deadline := time.Now().Add(60 * time.Second)
		for {
			var n int
			if err := indexDB.QueryRow(`SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = 'orders' AND pk_values = ?`,
				sourceName, fmt.Sprint(pk)).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n > 0 {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("pk %d never indexed", pk)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	run := func(serverID uint32) (attached <-chan struct{}, done <-chan error, cancel context.CancelFunc) {
		att := make(chan struct{})
		var once sync.Once
		cfg := Config{
			IndexDSN: testutil.IntegrationDSN(indexName), SourceDSN: testutil.IntegrationDSN(sourceName),
			Flavor: "mysql", ServerID: serverID, BatchSize: 1, Schemas: sourceName,
			Checkpoint: 1, GapTimeout: 30, Format: "text", SSLMode: "preferred", Deps: testStreamDeps(),
			Hooks: &Hooks{OnCheckpoint: func() { once.Do(func() { close(att) }) }},
		}
		ctx, c := context.WithCancel(context.Background())
		d := make(chan error, 1)
		go func() { d <- One(ctx, cfg) }()
		t.Cleanup(func() {
			c()
			select {
			case <-d:
			case <-time.After(30 * time.Second):
			}
		})
		return att, d, c
	}
	waitAttached := func(att <-chan struct{}, what string) {
		select {
		case <-att:
		case <-time.After(60 * time.Second):
			t.Fatalf("%s never saved a checkpoint", what)
		}
	}

	attA, doneA, _ := run(99360)
	waitAttached(attA, "the first run")
	insert(1, 3)
	waitIndexed(3)

	attB, doneB, cancelB := run(99361)
	waitAttached(attB, "the second run")
	select {
	case err := <-doneA:
		if !errors.Is(err, errCaptureOwnerChanged) {
			t.Fatalf("the first run stopped with %v, want errCaptureOwnerChanged", err)
		}
		t.Logf("the first run stopped: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("the first run kept capturing after the second one took over")
	}
	insert(4, 6)
	waitIndexed(6)
	cancelB()
	if err := <-doneB; err != nil {
		t.Fatalf("the second run: %v", err)
	}
	assertExactlyOnce(t, indexedPKs(t, indexDB, sourceName, "orders"), pkRange(1, 6))
}
