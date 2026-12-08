//go:build integration

package pgstreamrun_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/pgstreamrun"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3599: a publication whose tables stay quiet on a busy source. The
// walsender skips every transaction of the other tables, so nothing of the
// publication ever commits; a capture that acknowledged only its own commits
// held the slot where it was made, and the source kept all the WAL written
// since. Once a change of the publication is captured, the slot must move
// with the writes of the other table, and a restart must not take the moved
// slot for a replaced one.
func TestIntegrationPGQuietPublicationSlotAdvances3599(t *testing.T) {
	q := newQuietSource(t, "pgq3599a")
	stop := q.start()

	// One change of the publication, then quiet: the slot moves past its
	// commit.
	commit := q.firstChange()
	q.busyUntil(func() bool { return q.confirmed() > commit }, "the slot to move past the change's commit")
	q.slotNotPastSaved("after a change")

	// A restart finds the slot past the saved commit: the same slot, no
	// loss. Twice, the second during the restarted run's first checkpoints.
	stop()
	q.waitReleased()
	q.start()
	time.Sleep(3 * time.Second)
	q.noLoss()
	q.stopLast()
	q.waitReleased()
	q.start()
	// And capture goes on.
	q.mustExec(fmt.Sprintf("INSERT INTO %s VALUES (3, 'c')", q.table))
	waitFor(t, 60*time.Second, func() bool { return q.indexed() == 2 }, "the change after the restarts indexed")
	q.noLoss()
}

// A new capture whose published table never receives a write: the slot moves
// from the start, with no position saved, and restarts take the moved slot
// for the same one, still as first runs.
func TestIntegrationPGQuietFreshInstallSlotAdvances3599(t *testing.T) {
	q := newQuietSource(t, "pgq3599c")
	stop := q.start()

	made := q.confirmed()
	q.busyUntil(func() bool { return q.confirmed() > made }, "the slot to move with nothing of the publication ever written")
	q.slotNotPastSaved("first run")
	if pos := q.savedPosition(); pos != 0 {
		t.Fatalf("a position %d was saved with no change captured; the next run must still be a first run", pos)
	}

	// Two restarts, the second before anything moves the slot again.
	stop()
	q.waitReleased()
	q.start()
	before := q.confirmed()
	q.busyUntil(func() bool { return q.confirmed() > before }, "the slot to move again after a restart")
	q.slotNotPastSaved("restarted first run")
	q.noLoss()
	q.stopLast()
	q.waitReleased()
	q.start()
	time.Sleep(3 * time.Second)
	q.noLoss()

	// The first change still arrives, and is saved as a position.
	q.firstChange()
	q.noLoss()
}

// A slot made again after a run moved its slot with no change captured, so
// before any position was saved: the loss is still recorded (#3468), since a
// new slot starts past everything the old one was acknowledged to.
func TestIntegrationPGQuietFreshInstallSlotMadeAgainIsALoss3599(t *testing.T) {
	q := newQuietSource(t, "pgq3599d")
	q.start()
	made := q.confirmed()
	q.busyUntil(func() bool { return q.confirmed() > made }, "the slot to move with nothing of the publication ever written")
	if q.acked() == 0 {
		t.Fatal("the slot moved with nothing recorded in pg_slot_acked_lsn")
	}
	q.stopLast()
	q.waitReleased()
	q.mustExec("SELECT pg_drop_replication_slot('" + q.slot + "')")
	q.mustExec(fmt.Sprintf("INSERT INTO %s VALUES (9, 'lost')", q.table))
	q.mustExec("SELECT pg_create_logical_replication_slot('" + q.slot + "', 'pgoutput')")
	runCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	go func() { _ = pgstreamrun.One(runCtx, q.cfg) }()
	waitFor(t, 30*time.Second, func() bool {
		var lost sql.NullTime
		return q.index.QueryRow("SELECT gap_lost_at FROM stream_state WHERE id = 1").Scan(&lost) == nil && lost.Valid
	}, "the loss recorded for a slot made again")
	cancel()
	q.waitReleased()
}

// A transaction of the publication left open on a first run while the slot
// moves with the other table's writes: once committed, after a restart, it
// is captured.
// pgoutput sends a transaction at its commit, and the slot is never moved past
// a commit the walsender has not sent.
func TestIntegrationPGQuietSlotOpenTransactionIsNotLost3599(t *testing.T) {
	q := newQuietSource(t, "pgq3599b")
	stop := q.start()

	open, err := pgx.Connect(context.Background(), q.pgDSN)
	if err != nil {
		t.Fatalf("connect PG: %v", err)
	}
	t.Cleanup(func() { open.Close(context.Background()) })
	tx, err := open.Begin(context.Background())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(context.Background(), fmt.Sprintf("INSERT INTO %s VALUES (7, 'open')", q.table)); err != nil {
		t.Fatalf("insert in the open transaction: %v", err)
	}
	var wrote uint64
	if err := q.pg.QueryRow(context.Background(), "SELECT (pg_current_wal_lsn() - '0/0')::numeric::bigint").Scan(&wrote); err != nil {
		t.Fatalf("read the WAL position: %v", err)
	}
	q.busyUntil(func() bool { return q.confirmed() > wrote }, "the slot to move past the open transaction's row")

	stop()
	q.waitReleased()
	q.start()
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("commit: %v", err)
	}
	waitFor(t, 60*time.Second, func() bool { return q.indexed() == 1 }, "the transaction left open indexed after the restart")
	q.noLoss()
}

type quietSource struct {
	t        *testing.T
	pgDSN    string
	pg       *pgx.Conn
	index    *sql.DB
	slot     string
	table    string
	cfg      pgstreamrun.Config
	stopLast func()
	// busyInsert writes to a table outside the publication.
	busyInsert string
}

func newQuietSource(t *testing.T, name string) *quietSource {
	t.Helper()
	pgDSN := testutil.SkipIfNoPostgres(t)
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	indexDB, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	hour := time.Now().UTC().Truncate(time.Hour)
	testutil.SetupPartitionedTable(t, indexDB, dbName, []time.Time{hour.Add(-2 * time.Hour), hour.Add(-time.Hour), hour, hour.Add(time.Hour), hour.Add(2 * time.Hour)})

	pg, err := pgx.Connect(ctx, pgDSN)
	if err != nil {
		t.Fatalf("connect PG: %v", err)
	}
	t.Cleanup(func() { pg.Close(context.Background()) })
	q := &quietSource{t: t, pgDSN: pgDSN, pg: pg, index: indexDB, slot: "bintrail_" + name, table: name + "_quiet"}
	pub, busy := name+"_pub", name+"_busy"
	dropAll := func() {
		bg := context.Background()
		_, _ = pg.Exec(bg, "SELECT pg_drop_replication_slot($1) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1 AND NOT active)", q.slot)
		_, _ = pg.Exec(bg, "DROP PUBLICATION IF EXISTS "+pub)
		_, _ = pg.Exec(bg, "DROP TABLE IF EXISTS "+q.table)
		_, _ = pg.Exec(bg, "DROP TABLE IF EXISTS "+busy)
	}
	dropAll()
	t.Cleanup(dropAll)
	q.mustExec(fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text NOT NULL)", q.table))
	q.mustExec(fmt.Sprintf("ALTER TABLE %s REPLICA IDENTITY FULL", q.table))
	q.mustExec(fmt.Sprintf("INSERT INTO %s VALUES (1, 'a')", q.table))
	q.mustExec(fmt.Sprintf("CREATE TABLE %s (id bigserial PRIMARY KEY, pad text NOT NULL)", busy))
	q.mustExec(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pub, q.table))
	q.busyInsert = fmt.Sprintf("INSERT INTO %s (pad) SELECT repeat('x', 200) FROM generate_series(1, 200)", busy)
	q.cfg = pgstreamrun.Config{
		IndexDSN: testutil.BaseDSN() + "/" + dbName, ReplDSN: replDSN(pgDSN), QueryDSN: pgDSN,
		SlotName: q.slot, Publication: pub, ServerID: 93599, BatchSize: 200, Checkpoint: time.Second,
	}
	return q
}

func (q *quietSource) mustExec(stmt string) {
	q.t.Helper()
	if _, err := q.pg.Exec(context.Background(), stmt); err != nil {
		q.t.Fatalf("exec %q: %v", stmt, err)
	}
}

// start runs the capture until the returned stop (also run at cleanup), and
// waits for its slot.
func (q *quietSource) start() (stop func()) {
	t := q.t
	t.Helper()
	runCtx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- pgstreamrun.One(runCtx, q.cfg) }()
	var stopped bool
	stop = func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-runErr:
			if err != nil {
				t.Errorf("the capture returned: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("the capture did not stop")
		}
	}
	t.Cleanup(stop)
	q.stopLast = stop
	waitForWhileRunning(t, 60*time.Second, runErr, func() bool {
		var active bool
		err := q.pg.QueryRow(context.Background(), "SELECT active AND confirmed_flush_lsn IS NOT NULL FROM pg_replication_slots WHERE slot_name=$1", q.slot).Scan(&active)
		return err == nil && active
	}, "the capture's slot active")
	return stop
}

func (q *quietSource) waitReleased() {
	waitFor(q.t, 15*time.Second, func() bool {
		var active bool
		if err := q.pg.QueryRow(context.Background(), "SELECT active FROM pg_replication_slots WHERE slot_name=$1", q.slot).Scan(&active); err != nil {
			return false
		}
		return !active
	}, "the capture's slot released")
}

// confirmed is the slot's confirmed_flush_lsn.
func (q *quietSource) confirmed() uint64 {
	q.t.Helper()
	var lsn uint64
	if err := q.pg.QueryRow(context.Background(), "SELECT (confirmed_flush_lsn - '0/0')::numeric::bigint FROM pg_replication_slots WHERE slot_name=$1", q.slot).Scan(&lsn); err != nil {
		q.t.Fatalf("read the slot's position: %v", err)
	}
	return lsn
}

// busyUntil writes to the table outside the publication until cond holds.
// The walsender sends its position in a keepalive about every standby
// interval (a third of wal_sender_timeout), so this can take a minute.
func (q *quietSource) busyUntil(cond func() bool, what string) {
	q.t.Helper()
	deadline := time.Now().Add(150 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			q.t.Fatalf("timed out waiting for %s: the slot stays at %d while the source writes on (the publication's tables are quiet)", what, q.confirmed())
		}
		q.mustExec(q.busyInsert)
		time.Sleep(100 * time.Millisecond)
	}
}

// slotNotPastSaved: the slot is never moved past what the index saved.
func (q *quietSource) slotNotPastSaved(when string) {
	q.t.Helper()
	var pos, sent, acked uint64
	if err := q.index.QueryRow("SELECT binlog_position, IF(pg_sent_through_at <=> last_checkpoint, COALESCE(pg_sent_through_lsn, 0), 0), COALESCE(pg_slot_acked_lsn, 0) FROM stream_state WHERE id = 1").Scan(&pos, &sent, &acked); err != nil {
		q.t.Fatalf("%s: read stream_state: %v", when, err)
	}
	if c := q.confirmed(); c > max(pos, sent, acked) {
		q.t.Fatalf("%s: the slot stands at %d, past what the index recorded (position %d, sent through %d, acknowledged with no position %d)", when, c, pos, sent, acked)
	}
}

func (q *quietSource) indexed() int {
	var n int
	if err := q.index.QueryRow("SELECT COUNT(*) FROM binlog_events WHERE table_name = ?", q.table).Scan(&n); err != nil {
		return -1
	}
	return n
}

// noLoss: no capture loss was recorded.
func (q *quietSource) noLoss() {
	q.t.Helper()
	var lostAt sql.NullTime
	var detail sql.NullString
	if err := q.index.QueryRow("SELECT gap_lost_at, gap_lost_detail FROM stream_state WHERE id = 1").Scan(&lostAt, &detail); err != nil {
		q.t.Fatalf("read stream_state: %v", err)
	}
	if lostAt.Valid {
		q.t.Fatalf("a loss was recorded for a slot that only moved over the other table's writes: %s", detail.String)
	}
}

// firstChange commits one change of the publication, waits for it in the
// index and returns its commit, the saved position.
func (q *quietSource) firstChange() uint64 {
	q.t.Helper()
	q.mustExec(fmt.Sprintf("INSERT INTO %s VALUES (2, 'b')", q.table))
	waitFor(q.t, 60*time.Second, func() bool { return q.indexed() == 1 }, "the first change indexed")
	var commit uint64
	waitFor(q.t, 30*time.Second, func() bool {
		return q.index.QueryRow("SELECT binlog_position FROM stream_state WHERE id = 1").Scan(&commit) == nil && commit > 0
	}, "the first change's commit saved")
	return commit
}

// savedPosition is stream_state.binlog_position, 0 with no row.
func (q *quietSource) savedPosition() uint64 {
	var pos uint64
	if err := q.index.QueryRow("SELECT binlog_position FROM stream_state WHERE id = 1").Scan(&pos); err != nil {
		return 0
	}
	return pos
}

// acked is stream_state.pg_slot_acked_lsn, 0 when none.
func (q *quietSource) acked() uint64 {
	var v sql.NullInt64
	_ = q.index.QueryRow("SELECT pg_slot_acked_lsn FROM stream_state WHERE id = 1").Scan(&v)
	return uint64(v.Int64)
}
