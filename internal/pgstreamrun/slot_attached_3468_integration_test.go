//go:build integration

package pgstreamrun_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/pgstreamrun"
)

// loss is what the index records as lost.
type loss struct {
	from, at sql.NullTime
	detail   sql.NullString
}

func (r *resumeRig) loss() loss {
	r.t.Helper()
	var l loss
	err := r.index.QueryRow("SELECT gap_lost_from, gap_lost_at, gap_lost_detail FROM stream_state WHERE id = 1").Scan(&l.from, &l.at, &l.detail)
	if err != nil && err != sql.ErrNoRows {
		r.t.Fatalf("read the loss: %v", err)
	}
	return l
}

func (r *resumeRig) noLoss(when string) {
	r.t.Helper()
	if l := r.loss(); l.at.Valid {
		r.t.Fatalf("%s: a loss is recorded: %s to %s, %s", when, l.from.Time, l.at.Time, l.detail.String)
	}
}

// rows is how many rows of the rig's table the index holds.
func (r *resumeRig) rows() int {
	n, _ := r.tableRows(r.tbl)
	return n
}

// cutFirst runs a capture that stops in the middle of the first transaction it
// receives, with part of it in the index and no position saved.
func (r *resumeRig) cutFirst(total, at int) {
	r.t.Helper()
	runCtx, cancel := context.WithCancel(r.ctx)
	defer cancel()
	seen := 0
	restore := pgstreamrun.SetBeforeWriteForTest(func(step string) {
		if step == "recognize" {
			if seen++; seen == at {
				cancel()
			}
		}
	})
	defer restore()
	ended := make(chan error, 1)
	go func() { ended <- pgstreamrun.One(runCtx, r.cfg) }()
	waitFor(r.t, 20*time.Second, r.slotActive, "replication slot active")
	r.exec(fmt.Sprintf("INSERT INTO %s SELECT g, 'v' FROM generate_series(1, %d) g", r.tbl, total))
	if err := <-ended; err != nil {
		r.t.Fatalf("the cut capture returned %v", err)
	}
	waitFor(r.t, 15*time.Second, func() bool { return !r.slotActive() }, "replication slot inactive")
	if n := r.rows(); n == 0 || n >= total {
		r.t.Fatalf("the index holds %d of %d rows, want part of them", n, total)
	}
	if r.saved() != 0 {
		r.t.Fatal("a position was saved")
	}
}

func (r *resumeRig) dropSlot() {
	r.t.Helper()
	r.exec(fmt.Sprintf("SELECT pg_drop_replication_slot('%s')", r.slot))
}

// runUntilLoss runs a capture until the index holds a loss, if it does.
func (r *resumeRig) runUntilLoss() {
	r.t.Helper()
	stop := r.start()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end) && !r.loss().at.Valid; {
		time.Sleep(20 * time.Millisecond)
	}
	stop()
}

// covered fails unless the loss covers every change the index holds of the
// transaction that was cut, and ends no earlier than end.
func (r *resumeRig) covered(end time.Time) loss {
	r.t.Helper()
	l := r.loss()
	if !l.at.Valid || !l.from.Valid {
		r.t.Fatal("no loss is recorded")
	}
	var outside int
	if err := r.index.QueryRow("SELECT COUNT(*) FROM binlog_events WHERE table_name = ? AND (event_timestamp < ? OR event_timestamp > ?)",
		r.tbl, l.from.Time, l.at.Time).Scan(&outside); err != nil {
		r.t.Fatal(err)
	}
	if outside != 0 {
		r.t.Errorf("%d rows of the cut transaction are outside the recorded loss (%s to %s)", outside, l.from.Time, l.at.Time)
	}
	if l.at.Time.Before(end) {
		r.t.Errorf("the recorded loss ends at %s, before %s", l.at.Time, end)
	}
	return l
}

func TestIntegrationPGNoCheckpoint_3468(t *testing.T) {
	defer pgstreamrun.SetMaxTxnRowsForTest(100)()

	t.Run("a genuine first run records no loss", func(t *testing.T) {
		r := newResumeRig(t, "first3468", 50)
		r.start()()
		r.noLoss("first run, stopped before any change")
		stop := r.start()
		r.noLoss("second run on the same slot")
		r.insert(1)
		r.waitSavedAt(1)
		stop()
		r.noLoss("after a change")
		r.start()()
		r.noLoss("resumed from a saved position")
	})

	t.Run("a slot made before the first run records no loss", func(t *testing.T) {
		r := newResumeRig(t, "made3468", 50)
		r.exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", r.slot))
		r.insert(1)
		stop := r.start()
		r.waitSavedAt(1)
		stop()
		r.noLoss("first run on a slot that was there")
	})

	t.Run("stopped inside the first transaction, the slot still there", func(t *testing.T) {
		r := newResumeRig(t, "alive3468", 50)
		r.cutFirst(1000, 600)
		stop := r.start()
		waitForWhileRunning(t, 20*time.Second, r.running, func() bool { return r.saved() != 0 }, "a position saved")
		stop()
		r.noLoss("the same slot")
		if n := r.rows(); n != 1000 {
			t.Errorf("the index holds %d rows, want 1000 once each", n)
		}
	})

	t.Run("stopped inside the first transaction, the slot gone", func(t *testing.T) {
		r := newResumeRig(t, "gone3468", 50)
		r.cutFirst(1000, 600)
		r.dropSlot()
		r.insert(5001) // not captured: no slot
		r.runUntilLoss()
		l := r.covered(time.Now().UTC().Add(-time.Second))
		if !strings.Contains(l.detail.String, r.slot) {
			t.Errorf("the detail does not name the slot: %q", l.detail.String)
		}
		t.Logf("detail: %s", l.detail.String)
		// Nothing was saved yet: the next run finds the same slot, and the
		// loss stays as it was, its acknowledgement included.
		if _, err := r.index.Exec("UPDATE stream_state SET gap_acked_at = UTC_TIMESTAMP() WHERE id = 1"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(1100 * time.Millisecond)
		stop := r.start()
		r.insert(5002)
		r.waitSavedAt(5002)
		stop()
		if after := r.loss(); after != l {
			t.Errorf("the loss changed on a run of the same slot: %+v, was %+v", after, l)
		}
		var acked sql.NullTime
		if err := r.index.QueryRow("SELECT gap_acked_at FROM stream_state WHERE id = 1").Scan(&acked); err != nil || !acked.Valid {
			t.Errorf("the acknowledgement was withdrawn (%v)", err)
		}
	})

	t.Run("the slot gone, on a quiet first run that held nothing", func(t *testing.T) {
		r := newResumeRig(t, "quiet3468", 50)
		stop := r.start()
		waitFor(t, 10*time.Second, func() bool {
			var at sql.NullInt64
			_ = r.index.QueryRow("SELECT pg_slot_from_lsn FROM stream_state WHERE id = 1").Scan(&at)
			return at.Valid
		}, "where the slot starts")
		stop()
		r.dropSlot()
		r.insert(1) // lost
		r.runUntilLoss()
		r.covered(time.Now().UTC().Add(-time.Second))
	})

	t.Run("another slot of the same name", func(t *testing.T) {
		r := newResumeRig(t, "other3468", 50)
		r.cutFirst(1000, 600)
		// An earlier loss, acknowledged: the new one is not born acknowledged.
		if _, err := r.index.Exec("UPDATE stream_state SET gap_lost_at = UTC_TIMESTAMP() - INTERVAL 1 HOUR, gap_lost_from = UTC_TIMESTAMP() - INTERVAL 1 HOUR, gap_acked_at = UTC_TIMESTAMP()"); err != nil {
			t.Fatal(err)
		}
		r.dropSlot()
		r.insert(5001)
		r.exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", r.slot))
		before := r.loss()
		stop := r.start()
		waitForWhileRunning(t, 10*time.Second, r.running, func() bool { return r.loss() != before }, "the new loss")
		stop()
		r.covered(time.Now().UTC().Add(-time.Second))
		var acked sql.NullTime
		if err := r.index.QueryRow("SELECT gap_acked_at FROM stream_state WHERE id = 1").Scan(&acked); err != nil || acked.Valid {
			t.Errorf("the new loss is born acknowledged (%v, %v)", acked, err)
		}
	})

	t.Run("another server, its slot of the same name", func(t *testing.T) {
		other := os.Getenv("BINTRAIL_TEST_PG_OTHER_DSN")
		if other == "" {
			t.Skip("set BINTRAIL_TEST_PG_OTHER_DSN to a second PostgreSQL")
		}
		r := newResumeRig(t, "server3468", 50)
		r.cutFirst(1000, 600)
		index, cfg := r.index, r.cfg
		second := newResumeRigOn(t, other, "server3468", 50)
		second.index = index
		cfg.ReplDSN, cfg.QueryDSN = replDSN(other), other
		second.cfg = cfg
		second.runUntilLoss()
		second.covered(time.Now().UTC().Add(-time.Second))
	})

	t.Run("a database of another name on the same server", func(t *testing.T) {
		r := newResumeRig(t, "db3468", 50)
		r.cutFirst(1000, 600)
		r.exec("DROP DATABASE IF EXISTS db3468")
		r.exec("CREATE DATABASE db3468")
		t.Cleanup(func() { _, _ = r.pg.Exec(context.Background(), "DROP DATABASE IF EXISTS db3468 WITH (FORCE)") })
		cfg := r.cfg
		cc := r.pg.Config().Database
		cfg.QueryDSN = strings.Replace(cfg.QueryDSN, "/"+cc+"?", "/db3468?", 1)
		cfg.ReplDSN = strings.Replace(cfg.ReplDSN, "/"+cc+"?", "/db3468?", 1)
		conn, err := pgx.Connect(r.ctx, cfg.QueryDSN)
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range []string{
			fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text)", r.tbl),
			fmt.Sprintf("ALTER TABLE %s REPLICA IDENTITY FULL", r.tbl),
			fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", r.cfg.Publication, r.tbl),
		} {
			if _, err := conn.Exec(r.ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		conn.Close(r.ctx)
		// The slot's name is the server's: a slot of the other database
		// refuses the run, which then records nothing of its own.
		if err := pgstreamrun.One(r.ctx, cfg); err == nil || !strings.Contains(err.Error(), "not a pgoutput logical slot on database") {
			t.Fatalf("One returned %v", err)
		}
		r.noLoss("refused")
	})

	t.Run("an index that could not record it ends the run", func(t *testing.T) {
		r := newResumeRig(t, "fail3468", 50)
		r.cutFirst(1000, 600)
		r.dropSlot()
		tx, err := r.index.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.Exec("SELECT * FROM stream_state WHERE id = 1 FOR UPDATE"); err != nil {
			t.Fatal(err)
		}
		cfg := r.cfg
		cfg.IndexDSN += "?innodb_lock_wait_timeout=2"
		ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
		defer cancel()
		if err := pgstreamrun.One(ctx, cfg); err == nil {
			t.Fatal("the run went on")
		} else {
			t.Logf("ended: %v", err)
		}
		_ = tx.Rollback()
		r.noLoss("not recorded yet")
		waitFor(t, 15*time.Second, func() bool { return !r.slotActive() }, "replication slot inactive")
		r.runUntilLoss()
		r.covered(time.Now().UTC().Add(-time.Second))
	})

	t.Run("the transaction that was cut is older than the capture's row", func(t *testing.T) {
		r := newResumeRig(t, "norow3468", 50)
		r.cutFirst(1000, 600)
		time.Sleep(2100 * time.Millisecond)
		if _, err := r.index.Exec("DELETE FROM stream_state"); err != nil {
			t.Fatal(err)
		}
		r.dropSlot()
		r.runUntilLoss()
		r.covered(time.Now().UTC().Add(-time.Second))
	})

	t.Run("an index an earlier version wrote, the slot gone", func(t *testing.T) {
		r := newResumeRig(t, "old3468", 50)
		r.cutFirst(1000, 600)
		if _, err := r.index.Exec("ALTER TABLE stream_state DROP COLUMN pg_slot_from_lsn"); err != nil {
			t.Fatal(err)
		}
		r.dropSlot()
		r.runUntilLoss()
		r.covered(time.Now().UTC().Add(-time.Second))
	})
}
