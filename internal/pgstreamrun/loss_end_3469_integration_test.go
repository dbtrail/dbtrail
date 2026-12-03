//go:build integration

package pgstreamrun_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/pgbaseline"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
	"github.com/dbtrail/dbtrail/internal/pgstreamrun"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// slotLost captures one change, stops, drops the slot, writes a change that is
// lost, and runs capture once more, which finds no slot and records the loss.
func (r *resumeRig) slotLost() {
	r.t.Helper()
	stop := r.start()
	r.insert(1)
	r.waitSavedAt(1)
	stop()
	r.dropSlot()
	r.insert(2)
	if err := pgstreamrun.One(r.ctx, r.cfg); !errors.Is(err, pgcapture.ErrSlotMissingOnResume) {
		r.t.Fatalf("One returned %v", err)
	}
	if !r.loss().at.Valid {
		r.t.Fatal("no loss is recorded")
	}
}

// insertTimed inserts id and returns its moment on the source's clock.
func (r *resumeRig) insertTimed(id int) time.Time {
	r.t.Helper()
	var at time.Time
	if err := r.pg.QueryRow(r.ctx, fmt.Sprintf("INSERT INTO %s VALUES ($1, 'x') RETURNING clock_timestamp()", r.tbl), id).Scan(&at); err != nil {
		r.t.Fatal(err)
	}
	return at.UTC()
}

// snapshot takes a full read as the console does, making the slot when there
// is none, and returns when its rows were read.
func (r *resumeRig) snapshot() time.Time {
	r.t.Helper()
	st, err := pgbaseline.Run(r.ctx, pgbaseline.Config{
		QueryDSN: r.cfg.QueryDSN, ReplDSN: r.cfg.ReplDSN, SlotName: r.slot, Publication: r.cfg.Publication, OutputDir: r.t.TempDir(),
		OnSlotCreated: func(floor uint64) {
			if err := pgstreamrun.RecordSlotCreated(r.ctx, r.index, r.slot, floor, slog.Default()); err != nil {
				r.t.Errorf("RecordSlotCreated: %v", err)
			}
		},
	})
	if err != nil {
		r.t.Fatalf("snapshot: %v", err)
	}
	return st.SnapshotTime
}

// allInside writes a change a second for a few seconds, so some of them come
// after the last moment a run without a slot recorded, then has the slot made,
// and checks that every one of them is inside the recorded loss.
func (r *resumeRig) allInside(makeSlot func()) {
	r.t.Helper()
	before := r.loss()
	var lost []time.Time
	for id := 100; id < 104; id++ {
		time.Sleep(700 * time.Millisecond)
		lost = append(lost, r.insertTimed(id))
	}
	makeSlot()
	after := r.loss()
	outside := 0
	for _, at := range lost {
		if at.Before(after.from.Time) || at.After(after.at.Time) {
			outside++
		}
		if !at.After(before.at.Time) {
			r.t.Errorf("the change at %s is not after the loss as it was recorded (%s)", at, before.at.Time)
		}
	}
	if outside != 0 {
		r.t.Errorf("%d of %d missing changes are outside the recorded loss (%s to %s)", outside, len(lost), after.from.Time, after.at.Time)
	}
	// The newest change may be a fraction of a second under the start, which
	// holds whole seconds.
	if d := before.from.Time.Sub(after.from.Time); d < 0 || d > time.Second {
		r.t.Errorf("the start of the loss moved from %s to %s", before.from.Time, after.from.Time)
	}
	r.t.Logf("the loss ended at %s, now at %s; detail: %s", before.at.Time, after.at.Time, after.detail.String)
}

func TestIntegrationPGLossEndsWhereTheNewSlotStarts_3469(t *testing.T) {
	t.Run("a snapshot makes the slot", func(t *testing.T) {
		r := newResumeRig(t, "snap3469", 50)
		r.slotLost()
		r.allInside(func() { r.snapshot() })
		at := r.loss()
		time.Sleep(1500 * time.Millisecond)
		// Capture attaches later: the slot has delivered everything since, so
		// the loss does not grow.
		stop := r.start()
		r.insert(5)
		r.waitSavedAt(5)
		stop()
		r.start()()
		if after := r.loss(); after != at {
			t.Errorf("the loss changed when capture attached: %+v, was %+v", after, at)
		}
		if got, want := r.copies(), once(1, 5); got != want {
			t.Errorf("the index holds %s, want %s", got, want)
		}
	})

	t.Run("the slot is made by hand", func(t *testing.T) {
		r := newResumeRig(t, "hand3469", 50)
		r.slotLost()
		before := r.loss()
		r.allInside(func() {
			r.exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", r.slot))
			stop := r.start()
			waitForWhileRunning(t, 10*time.Second, r.running, func() bool { return r.loss() != before }, "the loss recorded again")
			stop()
		})
		at := r.loss()
		time.Sleep(1100 * time.Millisecond)
		// Nothing was committed on the new slot yet, and then something was.
		r.start()()
		stop := r.start()
		r.insert(5)
		r.waitSavedAt(5)
		stop()
		r.start()()
		if after := r.loss(); after != at {
			t.Errorf("the loss changed on runs of the same slot: %+v, was %+v", after, at)
		}
	})

	t.Run("a slot replaced while capture was stopped, and no run saw it gone", func(t *testing.T) {
		r := newResumeRig(t, "unseen3469", 50)
		stop := r.start()
		r.insert(1)
		r.waitSavedAt(1)
		stop()
		r.noLoss("before")
		r.dropSlot()
		lost := r.insertTimed(2)
		r.exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", r.slot))
		r.runUntilLoss()
		l := r.loss()
		if !l.at.Valid || lost.After(l.at.Time) || lost.Before(l.from.Time) {
			t.Errorf("the missing change at %s is outside the recorded loss %+v", lost, l)
		}
	})

	t.Run("plain resumes of the same slot", func(t *testing.T) {
		r := newResumeRig(t, "resume3469", 50)
		stop := r.start()
		r.insert(1)
		r.waitSavedAt(1)
		stop()
		for id := 2; id < 5; id++ {
			stop = r.start()
			r.insert(id)
			r.waitSavedAt(id)
			stop()
		}
		r.noLoss("resumes of the same slot")
	})

	// A snapshot is making the slot when capture tries again: capture finds it
	// with no position yet, and reads it once replication has started.
	t.Run("the slot is still being created when capture resumes", func(t *testing.T) {
		r := newResumeRig(t, "making3469", 50)
		r.slotLost()
		before := r.loss()
		connect := func() *pgx.Conn {
			c, err := pgx.Connect(r.ctx, r.cfg.QueryDSN)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { c.Close(context.Background()) })
			return c
		}
		hold, maker := connect(), connect()
		for _, q := range []string{"BEGIN", "SELECT txid_current()"} {
			if _, err := hold.Exec(r.ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		made := make(chan error, 1)
		go func() {
			_, err := maker.Exec(r.ctx, "SELECT pg_create_logical_replication_slot($1, 'pgoutput')", r.slot)
			made <- err
		}()
		waitFor(t, 20*time.Second, func() bool {
			var n int
			return r.pg.QueryRow(r.ctx, "SELECT COUNT(*) FROM pg_replication_slots WHERE slot_name = $1 AND confirmed_flush_lsn IS NULL", r.slot).Scan(&n) == nil && n == 1
		}, "the slot listed, without a position")
		time.Sleep(1100 * time.Millisecond)
		var lost time.Time
		if err := hold.QueryRow(r.ctx, fmt.Sprintf("INSERT INTO %s VALUES (3, 'x') RETURNING clock_timestamp()", r.tbl)).Scan(&lost); err != nil {
			t.Fatal(err)
		}
		var once sync.Once
		restore := pgcapture.SetBeforeStartReplicationForTest(func() {
			once.Do(func() {
				if _, err := hold.Exec(context.Background(), "COMMIT"); err != nil {
					t.Error(err)
				}
				if err := <-made; err != nil {
					t.Error(err)
				}
			})
		})
		defer restore()
		stop := r.start()
		for end := time.Now().Add(8 * time.Second); time.Now().Before(end) && r.loss() == before; {
			time.Sleep(20 * time.Millisecond)
		}
		stop()
		if l := r.loss(); l.at.Time.Before(lost.UTC()) {
			t.Errorf("the recorded loss ends at %s, before the missing change at %s", l.at.Time, lost)
		}
	})

	t.Run("cut in the first transaction, then a snapshot makes the slot", func(t *testing.T) {
		defer pgstreamrun.SetMaxTxnRowsForTest(100)()
		r := newResumeRig(t, "cut3469", 50)
		r.cutFirst(1000, 600)
		r.dropSlot()
		lost := r.insertTimed(5001)
		r.snapshot()
		l := r.covered(lost)
		time.Sleep(1100 * time.Millisecond)
		stop := r.start()
		r.insert(5002)
		r.waitSavedAt(5002)
		stop()
		if after := r.loss(); after != l {
			t.Errorf("the loss changed when capture attached: %+v, was %+v", after, l)
		}
	})

	t.Run("a first snapshot records no loss", func(t *testing.T) {
		r := newResumeRig(t, "first3469", 50)
		r.start()() // makes the index's tables
		if _, err := r.index.Exec("DELETE FROM stream_state"); err != nil {
			t.Fatal(err)
		}
		r.dropSlot()
		r.snapshot()
		r.noLoss("a snapshot over an empty index")
		stop := r.start()
		r.insert(1)
		r.waitSavedAt(1)
		stop()
		r.noLoss("the first run on the slot the snapshot made")
	})

	t.Run("an index that is not a PostgreSQL capture's", func(t *testing.T) {
		testutil.SkipIfNoMySQL(t)
		db, _ := testutil.CreateTestDB(t)
		if err := pgstreamrun.RecordSlotCreated(t.Context(), db, "s", 1, slog.Default()); err != nil {
			t.Errorf("an index with no tables: %v", err)
		}
		testutil.InitIndexTables(t, db)
		if err := pgstreamrun.RecordSlotCreated(t.Context(), db, "s", 1, slog.Default()); err != nil {
			t.Errorf("an empty index: %v", err)
		}
		testutil.MustExec(t, db, "INSERT INTO stream_state (id, mode, flavor, server_id, last_checkpoint) VALUES (1, 'gtid', 'mysql', 1, UTC_TIMESTAMP())")
		if err := pgstreamrun.RecordSlotCreated(t.Context(), db, "s", 1, slog.Default()); err == nil {
			t.Error("a loss was recorded over another source's state")
		}
	})
}

// handSlot makes the slot and returns where it starts.
func (r *resumeRig) handSlot() uint64 {
	r.t.Helper()
	r.exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", r.slot))
	var s string
	if err := r.pg.QueryRow(r.ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1", r.slot).Scan(&s); err != nil {
		r.t.Fatal(err)
	}
	lsn, err := pglogrepl.ParseLSN(s)
	if err != nil {
		r.t.Fatal(err)
	}
	return uint64(lsn)
}

// waitAttached waits until the running capture recorded where its slot starts.
func (r *resumeRig) waitAttached(from uint64) {
	r.t.Helper()
	waitForWhileRunning(r.t, 10*time.Second, r.running, func() bool {
		var at sql.Null[uint64]
		_ = r.index.QueryRow("SELECT pg_slot_from_lsn FROM stream_state WHERE id = 1").Scan(&at)
		return at.Valid && at.V == from
	}, "where the slot starts")
}

func (r *resumeRig) recordCreated(from uint64) {
	r.t.Helper()
	if err := pgstreamrun.RecordSlotCreated(r.ctx, r.index, r.slot, from, slog.Default()); err != nil {
		r.t.Fatalf("RecordSlotCreated: %v", err)
	}
}

// The capture attaches to the slot a snapshot made before the snapshot's call.
func TestIntegrationPGSlotCreatedLate_3469(t *testing.T) {
	// fresh is an index a capture never ran on, with its tables.
	fresh := func(t *testing.T, name string) *resumeRig {
		r := newResumeRig(t, name, 50)
		r.start()()
		if _, err := r.index.Exec("DELETE FROM stream_state"); err != nil {
			t.Fatal(err)
		}
		r.dropSlot()
		return r
	}
	t.Run("first run, no position saved", func(t *testing.T) {
		r := fresh(t, "late1")
		from := r.handSlot()
		stop := r.start()
		r.waitAttached(from)
		r.recordCreated(from)
		stop()
		r.noLoss("a healthy first run")
	})
	t.Run("first run, a position saved", func(t *testing.T) {
		r := fresh(t, "late2")
		from := r.handSlot()
		stop := r.start()
		r.insert(1)
		r.waitSavedAt(1)
		r.recordCreated(from)
		stop()
		r.noLoss("a healthy first run")
	})
	t.Run("a loss the capture recorded, a position saved", func(t *testing.T) {
		r := newResumeRig(t, "late3", 50)
		r.slotLost()
		before := r.loss()
		time.Sleep(1100 * time.Millisecond)
		from := r.handSlot()
		stop := r.start()
		waitForWhileRunning(t, 10*time.Second, r.running, func() bool { return r.loss() != before }, "the loss")
		l := r.loss()
		time.Sleep(1100 * time.Millisecond)
		r.recordCreated(from)
		stop()
		if after := r.loss(); after != l {
			t.Errorf("the loss the capture recorded changed: %+v, was %+v", after, l)
		}
	})
	t.Run("a loss the capture recorded, no position saved", func(t *testing.T) {
		defer pgstreamrun.SetMaxTxnRowsForTest(100)()
		r := newResumeRig(t, "late4", 50)
		r.cutFirst(1000, 600)
		r.dropSlot()
		r.insert(5001)
		from := r.handSlot()
		stop := r.start()
		r.waitAttached(from)
		l := r.covered(time.Now().UTC().Add(-time.Second))
		time.Sleep(1100 * time.Millisecond)
		r.recordCreated(from)
		stop()
		if after := r.loss(); after != l {
			t.Errorf("the loss the capture recorded changed: %+v, was %+v", after, l)
		}
	})
	// No start on record: the capture takes the slot as its first one, so the
	// snapshot's call is what is left to record the loss.
	t.Run("a loss nobody recorded", func(t *testing.T) {
		defer pgstreamrun.SetMaxTxnRowsForTest(100)()
		r := newResumeRig(t, "late5", 50)
		r.cutFirst(1000, 600)
		// An older loss is on record: it is not this one.
		if _, err := r.index.Exec("UPDATE stream_state SET pg_slot_from_lsn = NULL, gap_lost_at = UTC_TIMESTAMP() - INTERVAL 1 HOUR, gap_lost_from = UTC_TIMESTAMP() - INTERVAL 1 HOUR"); err != nil {
			t.Fatal(err)
		}
		r.dropSlot()
		lost := r.insertTimed(5001)
		from := r.handSlot()
		stop := r.start()
		r.waitAttached(from)
		// The newest change is the new slot's; the older ones are not.
		r.insert(5002)
		r.waitSavedAt(5002)
		before := r.loss()
		r.recordCreated(from)
		stop()
		if r.loss() == before {
			t.Error("the snapshot's call recorded nothing")
		}
		r.covered(lost)
	})
	// Nothing in the history and no position: where the slot stood is the only
	// trace of the earlier capture.
	t.Run("a slot gone over an empty history", func(t *testing.T) {
		r := newResumeRig(t, "late6", 50)
		stop := r.start()
		waitForWhileRunning(t, 10*time.Second, r.running, func() bool {
			var at sql.NullInt64
			_ = r.index.QueryRow("SELECT pg_slot_from_lsn FROM stream_state WHERE id = 1").Scan(&at)
			return at.Valid
		}, "where the slot starts")
		stop()
		r.dropSlot()
		lost := r.insertTimed(1)
		r.snapshot()
		if l := r.loss(); !l.at.Valid || lost.After(l.at.Time) {
			t.Errorf("the missing change at %s is outside the recorded loss %+v", lost, l)
		}
	})
}
