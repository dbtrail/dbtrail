//go:build integration

package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3553: a PostgreSQL fold's search for the first change past its point
// starts where the fold before it ended. These run against a real index:
// what is under test is which rows the statements read and return.

// pgCheckpoint3553 saves capture's position at lsn.
func pgCheckpoint3553(t *testing.T, db *sql.DB, lsn uint64) {
	t.Helper()
	testutil.MustExec(t, db, fmt.Sprintf(`INSERT INTO stream_state (id, mode, binlog_file, binlog_position, flavor, events_indexed, last_checkpoint, server_id)
		VALUES (1, 'gtid', '%s', %d, 'postgres', 1, UTC_TIMESTAMP(), 1)
		ON DUPLICATE KEY UPDATE binlog_file = VALUES(binlog_file), binlog_position = VALUES(binlog_position)`, lsnText(lsn), lsn))
}

// sameRunEnd compares what a fold takes from a run: where it stops, the
// newest change, whether it took everything and the id that says so.
func sameRunEnd(a, b pgRunEnd) bool {
	return a.none == b.none && a.until == b.until && a.newestEnd == b.newestEnd && a.newestAt.Equal(b.newestAt) &&
		a.allIn == b.allIn && a.reachID == b.reachID
}

func runEndText(r pgRunEnd) string {
	return fmt.Sprintf("none %v until %X newest %X at %s allIn %v reach %d", r.none, r.until, r.newestEnd, r.newestAt.Format("15:04:05"), r.allIn, r.reachID)
}

func mustRefresh3553(t *testing.T, db *sql.DB, at time.Time) pgRunEnd {
	t.Helper()
	run, err := resolvePGRefreshRunEnd(context.Background(), db, at)
	if err != nil {
		t.Fatalf("resolvePGRefreshRunEnd(%s): %v", at.Format(time.RFC3339), err)
	}
	return run
}

func mustRunEnd3553(t *testing.T, db *sql.DB, at time.Time) pgRunEnd {
	t.Helper()
	run, err := resolvePGRunEnd(context.Background(), db, at)
	if err != nil {
		t.Fatalf("resolvePGRunEnd(%s): %v", at.Format(time.RFC3339), err)
	}
	return run
}

// The exactness the floor must keep: capture writes transactions (several
// rows under one commit LSN, in commit order), an update resolves its end,
// again and again, across the change of hour. The stamps do not follow the
// order: some are minutes before or after their neighbours. The point mostly
// moves forward and sometimes back, and capture's saved position sometimes
// lags the newest transaction. Every update must end where a search with
// nothing remembered ends, and so must the same update with the floors
// forgotten.
func TestPGCutFloor_sameRunEndAsASearchFromTheStart(t *testing.T) {
	for seed := int64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			pgCutFloors.reset()
			t.Cleanup(pgCutFloors.reset)
			db, first, add := pgIndex3044(t)
			r := rand.New(rand.NewSource(seed))
			// Starts ten minutes before an hour ends: the rounds cross into
			// the next hour's partition.
			clock := first.Add(50 * time.Minute)
			lsn := uint64(0x1000)
			for round := 0; round < 30; round++ {
				for n := r.Intn(8); n > 0; n-- {
					lsn += uint64(0x10 + r.Intn(0x100))
					clock = clock.Add(time.Duration(r.Intn(40)) * time.Second)
					ts := clock
					switch r.Intn(10) {
					case 0:
						ts = clock.Add(-time.Duration(r.Intn(600)) * time.Second) // stamped long before
					case 1:
						ts = clock.Add(time.Duration(1+r.Intn(300)) * time.Second) // stamped ahead
					}
					for rows := 1 + r.Intn(3); rows > 0; rows-- {
						add(lsn, ts)
					}
				}
				if r.Intn(3) > 0 {
					pgCheckpoint3553(t, db, lsn)
				} else {
					pgCheckpoint3553(t, db, lsn-1)
				}
				at := clock.Add(time.Duration(r.Intn(5)-1) * time.Second)
				if r.Intn(6) == 0 {
					at = clock.Add(-time.Duration(r.Intn(900)) * time.Second) // a point in the past
				}
				want := mustRunEnd3553(t, db, at)
				if got := mustRefresh3553(t, db, at); !sameRunEnd(got, want) {
					t.Fatalf("round %d, at %s: run %s, want %s (with what earlier updates left remembered)", round, at.Format("15:04:05"), runEndText(got), runEndText(want))
				}
				pgCutFloors.reset()
				if got := mustRefresh3553(t, db, at); !sameRunEnd(got, want) {
					t.Fatalf("round %d, at %s: run %s, want %s (a first search)", round, at.Format("15:04:05"), runEndText(got), runEndText(want))
				}
			}
		})
	}
}

// The same comparison with capture starting again now and then, as
// deleteEventsPastCheckpointPG does: the rows past a saved position are
// removed and the transactions after it come again, with their own (lower
// than the old newest) LSNs and stamps, under new and higher ids; sometimes
// only some of them before the next update.
func TestPGCutFloor_sameRunEndAcrossCaptureRestarts(t *testing.T) {
	type txn struct {
		lsn  uint64
		ts   time.Time
		rows int
	}
	for seed := int64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			pgCutFloors.reset()
			t.Cleanup(pgCutFloors.reset)
			db, first, add := pgIndex3044(t)
			r := rand.New(rand.NewSource(seed))
			clock := first.Add(50 * time.Minute)
			lsn := uint64(0x1000)
			var held []txn // the transactions the index holds, in commit order
			write := func(x txn) {
				for i := 0; i < x.rows; i++ {
					add(x.lsn, x.ts)
				}
			}
			restarts := 0
			for round := 0; round < 30; round++ {
				if len(held) > 2 && r.Intn(4) == 0 {
					// Capture starts again from a saved position behind the
					// newest transaction.
					keep := 1 + r.Intn(len(held)-1)
					saved := held[keep-1].lsn
					testutil.MustExec(t, db, fmt.Sprintf("DELETE FROM binlog_events WHERE start_pos > %d", saved))
					again := held[keep:]
					held = held[:keep]
					if r.Intn(2) == 0 {
						again = again[:r.Intn(len(again)+1)] // not all of it yet
					}
					for _, x := range again {
						write(x)
						held = append(held, x)
					}
					restarts++
				}
				for n := r.Intn(6); n > 0; n-- {
					lsn += uint64(0x10 + r.Intn(0x100))
					clock = clock.Add(time.Duration(r.Intn(40)) * time.Second)
					ts := clock
					switch r.Intn(10) {
					case 0:
						ts = clock.Add(-time.Duration(r.Intn(600)) * time.Second)
					case 1:
						ts = clock.Add(time.Duration(1+r.Intn(300)) * time.Second)
					}
					x := txn{lsn: lsn, ts: ts, rows: 1 + r.Intn(3)}
					write(x)
					held = append(held, x)
				}
				if len(held) == 0 {
					continue
				}
				newest := held[len(held)-1].lsn
				if r.Intn(3) > 0 {
					pgCheckpoint3553(t, db, newest)
				} else {
					pgCheckpoint3553(t, db, newest-1)
				}
				at := clock.Add(time.Duration(r.Intn(5)-1) * time.Second)
				if r.Intn(6) == 0 {
					at = clock.Add(-time.Duration(r.Intn(900)) * time.Second)
				}
				want := mustRunEnd3553(t, db, at)
				if got := mustRefresh3553(t, db, at); !sameRunEnd(got, want) {
					t.Fatalf("round %d (after %d restarts), at %s: run %s, want %s", round, restarts, at.Format("15:04:05"), runEndText(got), runEndText(want))
				}
			}
			if restarts == 0 {
				t.Fatal("capture never started again: the test did not exercise what it is for")
			}
		})
	}
}

// The cost #3553 is about, counted in rows: 4,000 changes in the hour and 20
// indexed since the last update; the update's search reads those 20, not the
// hour's 4,000. Without the floor the second search reads the hour again.
func TestPGCutFloor_aLaterSearchReadsWhatWasIndexedSince(t *testing.T) {
	pgCutFloors.reset()
	t.Cleanup(pgCutFloors.reset)
	db, first, _ := pgIndex3044(t)
	const before = 4000
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= before; i++ {
		lsn := uint64(0x1000 + i*0x10)
		if _, err := tx.Exec(`INSERT INTO binlog_events (binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values, row_after)
			VALUES (?, ?, ?, ?, 'public', 'orders', 1, ?, '{}')`, lsnText(lsn), lsn, lsn,
			first.Add(time.Duration(i)*10*time.Millisecond).Format("2006-01-02 15:04:05"), fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	pgCheckpoint3553(t, db, 0x1000+before*0x10)
	at1 := first.Add(50 * time.Second)
	firstRead := rowsRead(t, db, func() { mustRefresh3553(t, db, at1) })
	for i := before + 1; i <= before+20; i++ {
		lsn := uint64(0x1000 + i*0x10)
		testutil.MustExec(t, db, fmt.Sprintf(`INSERT INTO binlog_events (binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values, row_after)
			VALUES ('%s', %d, %d, '%s', 'public', 'orders', 1, '%d', '{}')`, lsnText(lsn), lsn, lsn, first.Add(55*time.Second).Format("2006-01-02 15:04:05"), i))
	}
	newest := uint64(0x1000 + (before+20)*0x10)
	pgCheckpoint3553(t, db, newest)
	at2 := first.Add(60 * time.Second)
	var run pgRunEnd
	second := rowsRead(t, db, func() { run = mustRefresh3553(t, db, at2) })
	if run.until != newest || !run.allIn {
		t.Fatalf("run %s, want everything through %X", runEndText(run), newest)
	}
	t.Logf("rows read: first update %d, the one after it %d", firstRead, second)
	if firstRead < before {
		t.Fatalf("the first update read %d rows; the fixture is meant to make it read the hour's %d", firstRead, before)
	}
	// Both list the table's partitions, and the server counts the rows that
	// listing reads; what the first read beyond the hour's changes is that.
	listing := firstRead - before
	if second > listing+200 {
		t.Fatalf("the update after 20 new changes read %d rows, want about 20 beyond the %d both read to list partitions: it started over from the hour's first change", second, listing)
	}
}

// Each case leaves a floor, changes the index so that it no longer holds,
// and puts a change stamped past the point BELOW the floor. A search that
// still started at the floor would miss it and end the run past it.
func TestPGCutFloor_isDroppedWhenItCannotBeTrusted(t *testing.T) {
	type idx struct {
		db    *sql.DB
		first time.Time
		add   func(uint64, time.Time)
		now   time.Time
	}
	// prime: five transactions before the point, saved; one update leaves
	// floor 6 with the change of id 5 (LSN 0x1050) as witness.
	prime := func(t *testing.T) idx {
		pgCutFloors.reset()
		t.Cleanup(pgCutFloors.reset)
		db, first, add := pgIndex3044(t)
		now := first.Add(20 * time.Minute)
		for i := uint64(1); i <= 5; i++ {
			add(0x1000+i*0x10, now.Add(-time.Minute))
		}
		pgCheckpoint3553(t, db, 0x1050)
		if run := mustRefresh3553(t, db, now); run.until != 0x1050 || !run.allIn {
			t.Fatalf("priming update: %s", runEndText(run))
		}
		return idx{db, first, add, now}
	}
	insertAt := func(t *testing.T, db *sql.DB, id, lsn uint64, ts time.Time) {
		t.Helper()
		testutil.MustExec(t, db, fmt.Sprintf(`INSERT INTO binlog_events (event_id, binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values, row_after)
			VALUES (%d, '%s', %d, %d, '%s', 'public', 'orders', 1, '1', '{}')`, id, lsnText(lsn), lsn, lsn, ts.Format("2006-01-02 15:04:05")))
	}
	wantUntil := func(t *testing.T, ix idx, at time.Time, until uint64) {
		t.Helper()
		got := mustRefresh3553(t, ix.db, at)
		want := mustRunEnd3553(t, ix.db, at)
		if got.until != until || !sameRunEnd(got, want) {
			t.Fatalf("run %s, want until %X as a search from the start ends (%s)", runEndText(got), until, runEndText(want))
		}
	}

	// The index emptied and written again (TRUNCATE starts the ids over):
	// the change past the point lands at id 3, below floor 6.
	t.Run("the index recreated", func(t *testing.T) {
		ix := prime(t)
		testutil.MustExec(t, ix.db, "TRUNCATE TABLE binlog_events")
		ix.add(0x2010, ix.now.Add(-time.Minute))
		ix.add(0x2020, ix.now.Add(-time.Minute))
		ix.add(0x2030, ix.now.Add(30*time.Second)) // id 3, past the point
		ix.add(0x2040, ix.now.Add(-time.Minute))
		pgCheckpoint3553(t, ix.db, 0x2040)
		wantUntil(t, ix, ix.now.Add(time.Second), 0x202F)
	})
	// Written again under ids that reach the witness's, with another LSN
	// there: the witness id names another change.
	t.Run("the witness id names another change", func(t *testing.T) {
		ix := prime(t)
		testutil.MustExec(t, ix.db, "TRUNCATE TABLE binlog_events")
		for i := uint64(1); i <= 6; i++ {
			ts := ix.now.Add(-time.Minute)
			if i == 3 {
				ts = ix.now.Add(30 * time.Second)
			}
			ix.add(0x3000+i*0x10, ts)
		}
		pgCheckpoint3553(t, ix.db, 0x3060)
		wantUntil(t, ix, ix.now.Add(time.Second), 0x302F)
	})
	// A row named by its id below the floor, as only a restore of archived
	// rows writes, with the witness gone: no floor.
	t.Run("the witness is gone", func(t *testing.T) {
		ix := prime(t)
		testutil.MustExec(t, ix.db, "DELETE FROM binlog_events WHERE event_id = 5")
		testutil.MustExec(t, ix.db, "DELETE FROM binlog_events WHERE event_id = 3")
		insertAt(t, ix.db, 3, 0x1030, ix.now.Add(30*time.Second))
		wantUntil(t, ix, ix.now.Add(time.Second), 0x102F)
	})
	// A capture that starts again removes what it indexed past its saved
	// position and writes it again under higher ids. Realism: those rows are
	// above every floor, so the run is right with or without the witness.
	t.Run("capture started again", func(t *testing.T) {
		ix := prime(t)
		pgCheckpoint3553(t, ix.db, 0x1030)
		testutil.MustExec(t, ix.db, "DELETE FROM binlog_events WHERE start_pos > 0x1030")
		ix.add(0x1040, ix.now.Add(-time.Minute))
		ix.add(0x1050, ix.now.Add(30*time.Second)) // came again, now stamped past the point
		pgCheckpoint3553(t, ix.db, 0x1050)
		wantUntil(t, ix, ix.now.Add(time.Second), 0x104F)
	})
	// A point before the remembered one: a change stamped between the two,
	// below the floor, is past the earlier point.
	t.Run("a point before the remembered one", func(t *testing.T) {
		ix := prime(t)
		testutil.MustExec(t, ix.db, "DELETE FROM binlog_events WHERE event_id = 3")
		insertAt(t, ix.db, 3, 0x1030, ix.now.Add(-30*time.Second))
		wantUntil(t, ix, ix.now.Add(-45*time.Second), 0x102F)
		// And it did not replace the later point's floor.
		if have := pgCutFloors.m[ixName(t, ix.db)]; !have.at.Equal(ix.now) || have.floor != 6 {
			t.Fatalf("remembered %+v, want the later point's floor 6", have)
		}
	})
	// Another index on the same server keeps its own floor.
	t.Run("another index on the same server", func(t *testing.T) {
		prime(t)
		db, first, add := pgIndex3044(t)
		now := first.Add(20 * time.Minute)
		for i := uint64(1); i <= 5; i++ {
			ts := now.Add(-time.Minute)
			if i == 3 {
				ts = now.Add(30 * time.Second)
			}
			add(0x1000+i*0x10, ts)
		}
		pgCheckpoint3553(t, db, 0x1050)
		if got := mustRefresh3553(t, db, now.Add(time.Second)); got.until != 0x102F {
			t.Fatalf("run on the other index %s, want until 102F", runEndText(got))
		}
	})
}

// ixName is the name pgCutFloors files db's floor under.
func ixName(t *testing.T, db *sql.DB) string {
	t.Helper()
	var host, name string
	var port int64
	if err := db.QueryRow("SELECT @@hostname, @@port, DATABASE()").Scan(&host, &port, &name); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%s:%d/%s", host, port, name)
}

// A change past the point is the next floor itself, not the one after it: it
// stays the run's end while the point stays before its stamp.
func TestPGCutFloor_theChangeFoundIsTheNextFloor(t *testing.T) {
	pgCutFloors.reset()
	t.Cleanup(pgCutFloors.reset)
	db, first, add := pgIndex3044(t)
	now := first.Add(20 * time.Minute)
	add(0x1010, now.Add(-time.Minute))
	add(0x1020, now.Add(40*time.Second)) // ahead
	add(0x1030, now.Add(-time.Second))
	pgCheckpoint3553(t, db, 0x1030)
	for _, d := range []time.Duration{0, 10 * time.Second, 39 * time.Second} {
		if got := mustRefresh3553(t, db, now.Add(d)); got.until != 0x101F {
			t.Fatalf("at +%s: %s, want until 101F, before the change stamped ahead", d, runEndText(got))
		}
	}
	add(0x1040, now.Add(50*time.Second))
	pgCheckpoint3553(t, db, 0x1040)
	if got := mustRefresh3553(t, db, now.Add(45*time.Second)); got.until != 0x103F {
		t.Fatalf("at +45s: %s, want until 103F", runEndText(got))
	}
	if got := mustRefresh3553(t, db, now.Add(55*time.Second)); got.until != 0x1040 || !got.allIn {
		t.Fatalf("at +55s: %s, want everything through 1040", runEndText(got))
	}
}

// What is remembered comes from the newest change read BEFORE the search
// (care (b) of #3553): a change capture writes after the search, past the
// point, is above the floor, and the next update finds it.
func TestPGCutFloor_aChangeWrittenAfterTheSearchIsFoundNextTime(t *testing.T) {
	pgCutFloors.reset()
	t.Cleanup(pgCutFloors.reset)
	db, first, add := pgIndex3044(t)
	now := first.Add(20 * time.Minute)
	add(0x1010, now.Add(-time.Minute))
	add(0x1020, now.Add(-time.Minute))
	pgCheckpoint3553(t, db, 0x1020)
	old := pgFirstEventPast
	written := false
	pgFirstEventPast = func(ctx context.Context, db *sql.DB, at time.Time, floor uint64) (*query.BinlogPos, uint64, error) {
		cut, id, err := firstEventPast(ctx, db, at, floor)
		if !written {
			written = true
			add(0x1030, now.Add(30*time.Second)) // written after the search, past both points
			pgCheckpoint3553(t, db, 0x1030)
		}
		return cut, id, err
	}
	t.Cleanup(func() { pgFirstEventPast = old })
	if run := mustRefresh3553(t, db, now); run.until != 0x1020 {
		t.Fatalf("first update: %s, want until 1020", runEndText(run))
	}
	if run := mustRefresh3553(t, db, now.Add(time.Second)); run.until != 0x102F {
		t.Fatalf("second update: %s, want until 102F, before the change written after the first search", runEndText(run))
	}
}

// #3044 under a floor: capture writes between the two reads, again and
// again, while updates run at the newest change's time. Each update ends
// where a search from the start ends, read right after it with capture
// paused.
func TestPGCutFloor_captureWritesBetweenTheReads(t *testing.T) {
	pgCutFloors.reset()
	t.Cleanup(pgCutFloors.reset)
	db, first, add := pgIndex3044(t)
	lsn := uint64(0x1000)
	clock := first.Add(10 * time.Minute)
	next := func() {
		lsn += 0x10
		clock = clock.Add(time.Second)
		add(lsn, clock)
		pgCheckpoint3553(t, db, lsn)
	}
	next()
	old := pgFirstEventPast
	t.Cleanup(func() { pgFirstEventPast = old })
	searches := 0
	writing := func(ctx context.Context, db *sql.DB, at time.Time, floor uint64) (*query.BinlogPos, uint64, error) {
		// Capture writes two transactions before every other search: after
		// the newest change was read, before the search.
		if searches++; searches%2 == 1 {
			next()
			next()
		}
		return firstEventPast(ctx, db, at, floor)
	}
	retried := 0
	for i := 0; i < 20; i++ {
		at := clock
		pgFirstEventPast = writing
		before := searches
		got := mustRefresh3553(t, db, at)
		if searches-before > 1 {
			retried++
		}
		pgFirstEventPast = firstEventPast // capture paused
		want := mustRunEnd3553(t, db, at)
		if got.until != want.until {
			t.Fatalf("update %d at %s: %s, a search from the start: %s", i, at.Format("15:04:05"), runEndText(got), runEndText(want))
		}
	}
	if retried == 0 {
		t.Fatal("no update read the newest change again: the test did not exercise #3044")
	}
}

// Rotation dropping the partitions below the floor, the witness's included or
// not, and the change of hour.
func TestPGCutFloor_rotationAndTheHour(t *testing.T) {
	t.Run("the partition under the floor dropped, the witness kept", func(t *testing.T) {
		pgCutFloors.reset()
		t.Cleanup(pgCutFloors.reset)
		db, first, add := pgIndex3044(t)
		add(0x1010, first.Add(30*time.Minute)) // hour H
		add(0x1020, first.Add(40*time.Minute))
		add(0x1030, first.Add(70*time.Minute)) // hour H+1: the witness
		pgCheckpoint3553(t, db, 0x1030)
		at := first.Add(75 * time.Minute)
		if run := mustRefresh3553(t, db, at); run.until != 0x1030 {
			t.Fatalf("%s", runEndText(run))
		}
		testutil.MustExec(t, db, "ALTER TABLE binlog_events DROP PARTITION "+indexer.PartitionName(first))
		add(0x1040, first.Add(80*time.Minute)) // past the next point
		pgCheckpoint3553(t, db, 0x1040)
		got := mustRefresh3553(t, db, at.Add(time.Second))
		if got.until != 0x103F || !sameRunEnd(got, mustRunEnd3553(t, db, at.Add(time.Second))) {
			t.Fatalf("%s, want until 103F", runEndText(got))
		}
		// Still searching from the floor (the witness stands).
		if pgCutFloors.m[ixName(t, db)].floor != 4 {
			t.Fatalf("floor %+v, want 4 (the change found)", pgCutFloors.m[ixName(t, db)])
		}
	})
	t.Run("rotated empty", func(t *testing.T) {
		pgCutFloors.reset()
		t.Cleanup(pgCutFloors.reset)
		db, first, add := pgIndex3044(t)
		add(0x1010, first.Add(30*time.Minute))
		pgCheckpoint3553(t, db, 0x1010)
		at := first.Add(40 * time.Minute)
		mustRefresh3553(t, db, at)
		testutil.MustExec(t, db, "ALTER TABLE binlog_events DROP PARTITION "+indexer.PartitionName(first))
		if run := mustRefresh3553(t, db, at.Add(time.Second)); !run.none {
			t.Fatalf("%s, want none", runEndText(run))
		}
		// The index rotated empty refills: the witness is gone, no floor.
		add(0x1020, at.Add(30*time.Second))
		add(0x1030, at.Add(-time.Second))
		pgCheckpoint3553(t, db, 0x1030)
		if run := mustRefresh3553(t, db, at.Add(2*time.Second)); run.until != 0x101F {
			t.Fatalf("%s, want until 101F", runEndText(run))
		}
	})
}

// The floor does not hide another cluster: the refusal stands.
func TestPGCutFloor_anotherClusterStillRefused(t *testing.T) {
	pgCutFloors.reset()
	t.Cleanup(pgCutFloors.reset)
	db, first, add := pgIndex3044(t)
	at := first.Add(10 * time.Minute)
	add(0xF32FC19C0, at.Add(-time.Minute))
	add(0xF32FC19D0, at.Add(-time.Second))
	pgCheckpoint3553(t, db, 0xF32FC19D0)
	mustRefresh3553(t, db, at)
	add(0xF3336CE28, at.Add(time.Second)) // the old cluster, past the next point
	add(0x3000028, at.Add(time.Minute))   // the other cluster
	_, err := resolvePGRefreshRunEnd(context.Background(), db, at)
	if err == nil || !strings.Contains(err.Error(), otherCluster3044) {
		t.Fatalf("err = %v, want the refusal", err)
	}
}
