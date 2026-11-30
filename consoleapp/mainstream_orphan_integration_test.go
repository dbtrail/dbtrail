//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/streamdeps"
	"github.com/dbtrail/dbtrail/internal/streamrun"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The outage end to end, through `watch`'s real restart loop and the real
// streamrun.One against the test server (source and index on one MySQL).
//
// A batch INSERT that passes --write-timeout keeps executing inside MySQL with
// its row locks, and the restart's resume cleanup waited on them until the
// lock timeout, an error the loop did not restart: the daemon stopped
// capturing. Two halves:
//
//	the look   : the start sees the orphan INSERT in the process list, waits,
//	             and proceeds once it is gone
//	the belt   : a lock the look cannot see (a transaction that is no longer
//	             executing a statement) makes the cleanup fail with 1205; the
//	             loop restarts and the next run streams

type orphanFixture struct {
	idxDB   *sql.DB
	idxName string
	cfg     streamrun.Config
	file    string
	pos     uint64
}

// newOrphanFixture saves a real position-mode checkpoint with one clean run.
func newOrphanFixture(t *testing.T, serverID uint32, indexParams map[string]string) *orphanFixture {
	t.Helper()
	idxDB, idxName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, idxDB)
	srcDB, srcName := testutil.CreateTestDB(t)
	var logBin string
	if err := srcDB.QueryRow("SELECT @@log_bin").Scan(&logBin); err != nil || logBin != "1" {
		t.Skip("skipping: binary logging not enabled on test MySQL")
	}
	testutil.MustExec(t, srcDB, `CREATE TABLE orders (id INT PRIMARY KEY, amount INT NOT NULL)`)

	dsn, err := drivermysql.ParseDSN(testutil.IntegrationDSN(idxName))
	if err != nil {
		t.Fatal(err)
	}
	if dsn.Params == nil {
		dsn.Params = map[string]string{}
	}
	for k, v := range indexParams {
		dsn.Params[k] = v
	}
	f := &orphanFixture{idxDB: idxDB, idxName: idxName}
	f.cfg = streamrun.Config{
		IndexDSN:   dsn.FormatDSN(),
		SourceDSN:  testutil.IntegrationDSN(srcName),
		Flavor:     "mysql",
		ServerID:   serverID,
		BatchSize:  1,
		Schemas:    srcName,
		Checkpoint: 1,
		GapTimeout: 30,
		Format:     "text",
		SSLMode:    "preferred",
		Deps:       streamdeps.Default(),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := f.cfg
	cfg.ServerID = serverID + 100
	var once sync.Once
	cfg.Hooks = &streamrun.Hooks{OnCheckpoint: func() { once.Do(cancel) }}
	done := make(chan error, 1)
	go func() { done <- streamrun.One(ctx, cfg) }()
	select {
	case err := <-done:
		if err != nil && ctx.Err() == nil {
			t.Fatalf("setup run: %v", err)
		}
	case <-time.After(60 * time.Second):
		cancel()
		<-done
		t.Fatal("setup run never checkpointed")
	}
	if err := idxDB.QueryRow(`SELECT binlog_file, binlog_position FROM stream_state WHERE id = 1`).Scan(&f.file, &f.pos); err != nil {
		t.Fatalf("setup run saved no checkpoint: %v", err)
	}
	return f
}

// rowsPastCheckpoint counts the rows the resume cleanup removes.
func (f *orphanFixture) rowsPastCheckpoint(t *testing.T) int {
	t.Helper()
	var n int
	if err := f.idxDB.QueryRow(`SELECT COUNT(*) FROM binlog_events WHERE binlog_file = ? AND start_pos >= ?`, f.file, f.pos).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// replayedEvents are rows of the window the next run replays.
func (f *orphanFixture) replayedEvents() []event.Event {
	evs := make([]event.Event, 2)
	for i := range evs {
		evs[i] = event.Event{
			BinlogFile: f.file, StartPos: f.pos + 1000 + uint64(i)*100, EndPos: f.pos + 1100 + uint64(i)*100,
			Timestamp: time.Now().UTC().Truncate(time.Second), Schema: "testdb", Table: "orders",
			EventType: event.EventInsert, PKValues: "1", RowAfter: map[string]any{"id": 1},
		}
	}
	return evs
}

// runLoop runs the main source's real restart loop until its stream checkpoints.
type loopRun struct {
	cancel    context.CancelFunc
	done      chan error
	streaming chan struct{}
	mu        sync.Mutex
	phases    []string
}

func startLoop(cfg streamrun.Config) *loopRun {
	ctx, cancel := context.WithCancel(context.Background())
	l := &loopRun{cancel: cancel, done: make(chan error, 1), streaming: make(chan struct{})}
	var once sync.Once
	cfg.Hooks = &streamrun.Hooks{
		OnCheckpoint: func() { once.Do(func() { close(l.streaming) }) },
		OnPhase:      func(p string) { l.mu.Lock(); l.phases = append(l.phases, p); l.mu.Unlock() },
	}
	go func() { l.done <- runMainStreamWithWriteDeadlineRetry(ctx, cfg) }()
	return l
}

func (l *loopRun) sawPhase(p string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, x := range l.phases {
		if x == p {
			return true
		}
	}
	return false
}

func (l *loopRun) stop(t *testing.T) error {
	t.Helper()
	l.cancel()
	select {
	case err := <-l.done:
		return err
	case <-time.After(30 * time.Second):
		t.Fatal("the loop did not stop")
		return nil
	}
}

func TestIntegrationMainStream_waitsForAnOrphanBatchInsert(t *testing.T) {
	shrinkMonitorBackoff(t)
	f := newOrphanFixture(t, 99961, nil)

	// The lock: a gap lock past the last event_id, where every new row goes.
	ctx := context.Background()
	holder, err := f.idxDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	release := func() {
		if !released {
			released = true
			_, _ = holder.ExecContext(ctx, "COMMIT")
			holder.Close()
		}
	}
	t.Cleanup(release)
	if _, err := holder.ExecContext(ctx, "START TRANSACTION"); err != nil {
		t.Fatal(err)
	}
	var mx sql.NullInt64
	if err := holder.QueryRowContext(ctx, "SELECT MAX(event_id) FROM binlog_events").Scan(&mx); err != nil {
		t.Fatal(err)
	}
	r, err := holder.QueryContext(ctx, "SELECT event_id FROM binlog_events WHERE event_id > ? FOR UPDATE", mx.Int64)
	if err != nil {
		t.Fatal(err)
	}
	r.Close()

	// The orphan: the real batch INSERT on its own connection, past its deadline.
	earlier, err := sql.Open("mysql", testutil.IntegrationDSN(f.idxName))
	if err != nil {
		t.Fatal(err)
	}
	earlier.SetMaxOpenConns(1)
	t.Cleanup(func() { earlier.Close() })
	if err := earlier.Ping(); err != nil {
		t.Fatal(err)
	}
	prev := indexer.WriteTimeout
	indexer.WriteTimeout = time.Second
	_, err = indexer.New(earlier, 10).InsertBatch(f.replayedEvents())
	indexer.WriteTimeout = prev
	if !errors.Is(err, indexer.ErrWriteDeadline) {
		t.Fatalf("setup: the earlier write did not pass its deadline: %v", err)
	}

	l := startLoop(f.cfg)
	deadline := time.Now().Add(30 * time.Second)
	for !l.sawPhase(streamrun.PhaseResumeCleanupWaiting) {
		select {
		case <-l.streaming:
			t.Fatal("capture started while the orphan INSERT was still running")
		case err := <-l.done:
			t.Fatalf("the loop returned while it should be waiting: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the start never said it is waiting for the orphan INSERT")
		}
		time.Sleep(20 * time.Millisecond)
	}
	select {
	case <-l.streaming:
		t.Fatal("capture started while the orphan INSERT was still running")
	case <-time.After(time.Second):
	}
	release()
	select {
	case <-l.streaming:
	case err := <-l.done:
		t.Fatalf("the loop returned instead of streaming: %v", err)
	case <-time.After(60 * time.Second):
		t.Fatal("capture never started after the orphan INSERT finished")
	}
	if err := l.stop(t); err != nil && !errors.Is(err, context.Canceled) {
		t.Logf("loop returned on stop: %v", err)
	}
	// The orphan's rows landed BEFORE the cleanup, so the cleanup removed them:
	// nothing of that window is left to be indexed twice.
	if n := f.rowsPastCheckpoint(t); n != 0 {
		t.Errorf("%d rows of the orphan INSERT are left past the checkpoint; the cleanup ran before it landed", n)
	}
}

func TestIntegrationMainStream_cleanupLockWaitRestarts(t *testing.T) {
	shrinkMonitorBackoff(t)
	f := newOrphanFixture(t, 99971, map[string]string{"innodb_lock_wait_timeout": "1"})
	for _, ev := range f.replayedEvents() {
		testutil.InsertEvent(t, f.idxDB, ev.BinlogFile, ev.StartPos, ev.EndPos, ev.Timestamp.Format("2006-01-02 15:04:05"),
			nil, "testdb", "orders", 1, ev.PKValues, nil, nil, []byte(`{"id":1}`))
	}

	// A lock the look cannot see: a transaction that holds row locks on the
	// rows the cleanup deletes and is not executing anything.
	ctx := context.Background()
	holder, err := f.idxDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { _, _ = holder.ExecContext(ctx, "ROLLBACK"); holder.Close() }) }
	t.Cleanup(release)
	if _, err := holder.ExecContext(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := holder.ExecContext(ctx, "UPDATE binlog_events SET end_pos = end_pos WHERE binlog_file = ? AND start_pos >= ?", f.file, f.pos); err != nil {
		t.Fatal(err)
	}

	prevFn := mainStreamFn
	t.Cleanup(func() { mainStreamFn = prevFn })
	var runs atomic.Int32
	var firstErr error
	mainStreamFn = func(ctx context.Context, cfg streamrun.Config) error {
		err := streamrun.One(ctx, cfg)
		if runs.Add(1) == 1 {
			firstErr = err
			release() // the lock holder goes away before the restart
		}
		return err
	}

	l := startLoop(f.cfg)
	select {
	case <-l.streaming:
	case err := <-l.done:
		t.Fatalf("the cleanup's lock wait timeout ended capture: %v", err)
	case <-time.After(90 * time.Second):
		t.Fatal("capture never started")
	}
	_ = l.stop(t)

	if runs.Load() < 2 {
		t.Fatalf("ran %d time(s); want the failed start and a restart", runs.Load())
	}
	var my *drivermysql.MySQLError
	if !errors.Is(firstErr, streamrun.ErrResumeCleanupLockWait) || !errors.As(firstErr, &my) || my.Number != 1205 {
		t.Fatalf("first run: %v; want the cleanup's lock wait timeout, tagged", firstErr)
	}
	t.Logf("first run, as an operator reads it: %v", firstErr)
	if n := f.rowsPastCheckpoint(t); n != 0 {
		t.Errorf("%d rows past the checkpoint survive: the restarted cleanup did not run", n)
	}
}
