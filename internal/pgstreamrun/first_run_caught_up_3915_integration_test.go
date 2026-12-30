//go:build integration

package pgstreamrun

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3915: a capture that has captured no change of its publication yet has no
// position to save, and used to save nothing else either: not how far it had
// read the source, not when it was last caught up with it. On a database
// nobody wrote to since capture began, its readers saw a capture that is
// behind for as long as the database stayed quiet.

// quietRow is what a run with no position saves, as its readers read it.
type quietRow struct {
	position    sql.NullInt64 // binlog_position: the saved position
	sent        sql.NullInt64 // pg_sent_through_lsn, only while trusted
	captureFrom sql.NullInt64
	slotFrom    sql.NullInt64
	stamp       sql.NullString
	lost        sql.NullString
}

func readQuietRow(t *testing.T, db *sql.DB) (r quietRow, found bool) {
	t.Helper()
	err := db.QueryRow(`SELECT binlog_position, IF(pg_sent_through_at <=> last_checkpoint, pg_sent_through_lsn, NULL),
		pg_capture_from_lsn, pg_slot_from_lsn, CAST(caught_up_at AS CHAR), CAST(gap_lost_at AS CHAR)
		FROM stream_state WHERE id = 1`).Scan(&r.position, &r.sent, &r.captureFrom, &r.slotFrom, &r.stamp, &r.lost)
	if err == sql.ErrNoRows {
		return quietRow{}, false
	}
	if err != nil {
		t.Fatalf("read stream_state: %v", err)
	}
	return r, true
}

// Against a real PostgreSQL nobody writes to: the run saves how far it has
// read the source and when it was caught up, again and again, with where it
// started, and no position. Started again, it is a first run still, reading
// the same slot, with nothing lost. Then a change is captured as ever.
func TestIntegrationPGFirstRunQuietSourceIsStamped_3915(t *testing.T) {
	pgDSN := testutil.SkipIfNoPostgres(t)
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	indexDB, dbName := testutil.CreateTestDB(t)

	const slot, pub, tbl, other = "bintrail_pgq3915_it", "bintrail_pgq3915_it_pub", "pgq3915_it_t", "pgq3915_it_unpublished"
	pg, err := pgx.Connect(ctx, pgDSN)
	if err != nil {
		t.Fatalf("connect PG: %v", err)
	}
	t.Cleanup(func() { pg.Close(context.Background()) })
	dropAll := func() {
		bg := context.Background()
		_, _ = pg.Exec(bg, "DROP PUBLICATION IF EXISTS "+pub)
		_, _ = pg.Exec(bg, "DROP TABLE IF EXISTS "+tbl)
		_, _ = pg.Exec(bg, "DROP TABLE IF EXISTS "+other)
		for range 50 {
			_, _ = pg.Exec(bg, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active", slot)
			var n int
			if err := pg.QueryRow(bg, "SELECT COUNT(*) FROM pg_replication_slots WHERE slot_name = $1", slot).Scan(&n); err != nil || n == 0 {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	dropAll()
	t.Cleanup(dropAll)
	mustExec := func(q string) {
		t.Helper()
		if _, err := pg.Exec(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	mustExec(fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text)", tbl))
	mustExec(fmt.Sprintf("ALTER TABLE %s REPLICA IDENTITY FULL", tbl))
	mustExec(fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text)", other))
	mustExec(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pub, tbl))

	prevPoll := healthPollInterval
	healthPollInterval = 300 * time.Millisecond
	t.Cleanup(func() { healthPollInterval = prevPoll })

	repl := pgDSN + "?replication=database"
	if strings.Contains(pgDSN, "?") {
		repl = pgDSN + "&replication=database"
	}
	start := func() (stop func()) {
		runCtx, cancel := context.WithCancel(ctx)
		runErr := make(chan error, 1)
		go func() {
			runErr <- One(runCtx, Config{
				IndexDSN: testutil.BaseDSN() + "/" + dbName, ReplDSN: repl, QueryDSN: pgDSN,
				SlotName: slot, Publication: pub, ServerID: 3915, Tables: "public." + tbl,
				BatchSize: 100, Checkpoint: 200 * time.Millisecond,
			})
		}()
		waitCaughtUp(t, "the slot active", 30*time.Second, func() bool {
			var active bool
			return pg.QueryRow(ctx, "SELECT active AND confirmed_flush_lsn IS NOT NULL FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&active) == nil && active
		})
		return func() {
			t.Helper()
			cancel()
			if err := <-runErr; err != nil {
				t.Fatalf("One: %v", err)
			}
		}
	}
	// stamped waits for a stamp other than held on a row with no position,
	// and checks what the row says.
	stamped := func(what, held string) quietRow {
		t.Helper()
		var r quietRow
		waitCaughtUp(t, what, 30*time.Second, func() bool {
			var found bool
			r, found = readQuietRow(t, indexDB)
			return found && r.stamp.Valid && r.stamp.String != held
		})
		ago, _ := caughtUpAgo(t, indexDB)
		t.Logf("%s: position %+v, sent through %+v, capture from %+v, slot from %+v, stamp %s old", what, r.position, r.sent, r.captureFrom, r.slotFrom, ago.Round(time.Millisecond))
		switch {
		case r.position.Valid && r.position.Int64 != 0:
			t.Fatalf("%s: a position (%d) was saved with nothing captured: the next run would resume from it", what, r.position.Int64)
		case !r.sent.Valid || r.sent.Int64 <= 0:
			t.Fatalf("%s: no sent position its readers trust: %+v", what, r.sent)
		case !r.captureFrom.Valid || !r.slotFrom.Valid || r.captureFrom.Int64 != r.slotFrom.Int64:
			t.Fatalf("%s: capture from %+v, want where the slot started, %+v", what, r.captureFrom, r.slotFrom)
		case r.sent.Int64 < r.captureFrom.Int64:
			t.Fatalf("%s: sent through %d, before where capture started, %d", what, r.sent.Int64, r.captureFrom.Int64)
		case r.lost.Valid:
			t.Fatalf("%s: a loss is on record (%s)", what, r.lost.String)
		case ago < 0 || ago > 10*time.Second:
			t.Fatalf("%s: the stamp is %s old", what, ago)
		}
		if saved, err := loadStreamStatePG(indexDB); err != nil || saved != nil {
			t.Fatalf("%s: the row reads as a checkpoint to resume (%+v, %v), want a first run", what, saved, err)
		}
		return r
	}

	stop := start()
	first := stamped("a quiet source, nothing captured", "")
	// Stamped again: the readers' window is two of these.
	second := stamped("still quiet", first.stamp.String)
	// WAL with nothing to index moves the source; the sent position follows.
	mustExec(fmt.Sprintf("INSERT INTO %s SELECT g, repeat('x', 200) FROM generate_series(1, 2000) g", other))
	var lsn int64
	if err := pg.QueryRow(ctx, "SELECT pg_current_wal_lsn() - '0/0'::pg_lsn").Scan(&lsn); err != nil {
		t.Fatalf("read the source's position: %v", err)
	}
	waitCaughtUp(t, "the sent position to pass the source's after changes outside the publication", 30*time.Second, func() bool {
		r, _ := readQuietRow(t, indexDB)
		return r.sent.Valid && r.sent.Int64 >= lsn
	})
	third := stamped("after changes outside the publication", second.stamp.String)
	if third.sent.Int64 < lsn {
		t.Fatalf("sent through %d, before the source's position %d", third.sent.Int64, lsn)
	}

	// Stopped: the stamp is the last one, whatever the source does.
	stop()
	held := caughtUpStamp(t, indexDB)
	mustExec(fmt.Sprintf("INSERT INTO %s VALUES (9001, 'unpublished')", other))
	time.Sleep(time.Second)
	if now := caughtUpStamp(t, indexDB); now != held {
		t.Fatalf("the stamp moved from %s to %s with capture stopped", held, now)
	}

	// Started again: a first run still, on the same slot, from where the
	// first one started.
	stop = start()
	again := stamped("started again, still quiet", held)
	if again.captureFrom.Int64 != first.captureFrom.Int64 {
		t.Fatalf("capture from %d after the restart, want %d: the same slot, nothing of the publication committed in between", again.captureFrom.Int64, first.captureFrom.Int64)
	}

	// A change is captured, and its position saved, as ever.
	mustExec(fmt.Sprintf("INSERT INTO %s VALUES (1, 'a')", tbl))
	waitCaughtUp(t, "the change in the index with its position saved", 30*time.Second, func() bool {
		var n int
		if err := indexDB.QueryRow("SELECT COUNT(*) FROM binlog_events").Scan(&n); err != nil || n != 1 {
			return false
		}
		r, _ := readQuietRow(t, indexDB)
		return r.position.Valid && r.position.Int64 > 0 && r.sent.Valid
	})
	stop()
	if saved, err := loadStreamStatePG(indexDB); err != nil || saved == nil {
		t.Fatalf("after a captured change: %+v, %v, want a checkpoint to resume", saved, err)
	}
}
