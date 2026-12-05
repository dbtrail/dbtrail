package reconstruct

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/dbtrail/dbtrail/internal/query"
)

// pgNewestCols is what resolvePGRunEnd's read of the newest change returns.
var pgNewestCols = []string{"binlog_file", "end_pos", "event_timestamp", "event_id", "@@hostname", "@@port", "DATABASE()"}

func pgNewestRows() *sqlmock.Rows { return sqlmock.NewRows(pgNewestCols) }

// addPGNewest adds a newest change on an index with no name: no floor is
// read or left for it.
func addPGNewest(r *sqlmock.Rows, lsn uint64, ts time.Time, id uint64) *sqlmock.Rows {
	return r.AddRow(lsnText(lsn), lsn, ts, id, nil, nil, nil)
}

// addPGNewestNamed adds a newest change on the index h:3306/idx.
func addPGNewestNamed(r *sqlmock.Rows, lsn uint64, ts time.Time, id uint64) *sqlmock.Rows {
	return r.AddRow(lsnText(lsn), lsn, ts, id, "h", int64(3306), "idx")
}

const pgFloorIndex3553 = "h:3306/idx"

// withFloorsSeen answers each search for the first change past the point with
// the next of found, and records the floor each search was handed.
func withFloorsSeen(t *testing.T, found ...pgFound) *[]uint64 {
	t.Helper()
	old := pgFirstEventPast
	var floors []uint64
	pgFirstEventPast = func(_ context.Context, _ *sql.DB, _ time.Time, floor uint64) (*query.BinlogPos, uint64, error) {
		if len(floors) >= len(found) {
			t.Fatalf("search %d for the first change past the point: only %d expected", len(floors)+1, len(found))
		}
		f := found[len(floors)]
		floors = append(floors, floor)
		if f.lsn == 0 {
			return nil, 0, nil
		}
		return lsnPos(f.lsn), f.id, nil
	}
	t.Cleanup(func() { pgFirstEventPast = old })
	return &floors
}

const pgWitnessQuery = `SELECT binlog_file, end_pos FROM binlog_events WHERE event_id = \?`

// #3553: an update's search for the first change past its point starts where
// the update before it ended, when the newest change read with that search
// is still the row it was; else from the start of the hour, as before.
func TestPGRefreshRunEnd_searchStartsAtTheFloor(t *testing.T) {
	pgCutFloors.reset()
	t.Cleanup(pgCutFloors.reset)
	at := time.Date(2026, 12, 5, 10, 30, 0, 0, time.UTC)
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	caught := func() {
		mock.ExpectQuery("SELECT pg_caught_up_source_at").WillReturnRows(sqlmock.NewRows([]string{"x"}))
	}
	newest := func(lsn, id uint64) {
		mock.ExpectQuery("ORDER BY event_id DESC LIMIT 1").WillReturnRows(addPGNewestNamed(pgNewestRows(), lsn, at.Add(-time.Second), id))
	}
	checkpoint := func(lsn uint64) {
		mock.ExpectQuery("SELECT binlog_position FROM stream_state").WillReturnRows(sqlmock.NewRows([]string{"binlog_position"}).AddRow(int64(lsn)))
	}
	witness := func(id uint64, lsn uint64) {
		rows := sqlmock.NewRows([]string{"binlog_file", "end_pos"})
		if lsn != 0 {
			rows.AddRow(lsnText(lsn), int64(lsn))
		}
		mock.ExpectQuery(pgWitnessQuery).WithArgs(id).WillReturnRows(rows)
	}
	floors := withFloorsSeen(t,
		pgFound{},            // 1: the first update, nothing past the point
		pgFound{},            // 2: the floor of 1
		pgFound{0x7000, 130}, // 3: the floor of 2; a change past the point
		pgFound{},            // 4: the floor of 3 is that change, not past it
		pgFound{},            // 5: the witness of 4 is gone: from the start
		pgFound{},            // 6: an earlier point: from the start
	)

	// 1. The first update of the process: from the start.
	caught()
	newest(0x5000, 100)
	checkpoint(0x5000)
	if _, err := resolvePGRefreshRunEnd(context.Background(), db, at); err != nil {
		t.Fatal(err)
	}
	// 2. The newest change of 1 is still the row it was: start past it.
	caught()
	newest(0x6000, 120)
	witness(100, 0x5000)
	checkpoint(0x6000)
	if _, err := resolvePGRefreshRunEnd(context.Background(), db, at.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	// 3. A change past the point is found: the next search starts AT it.
	caught()
	newest(0x8000, 140)
	witness(120, 0x6000)
	run, err := resolvePGRefreshRunEnd(context.Background(), db, at.Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if run.until != 0x6FFF {
		t.Fatalf("until = %X, want 6FFF", run.until)
	}
	// 4.
	caught()
	newest(0x8000, 140)
	witness(140, 0x8000)
	checkpoint(0x8000)
	if _, err := resolvePGRefreshRunEnd(context.Background(), db, at.Add(3*time.Minute)); err != nil {
		t.Fatal(err)
	}
	// 5. Capture started again and removed the newest change of 4.
	caught()
	newest(0x8000, 150)
	witness(140, 0)
	checkpoint(0x8000)
	if _, err := resolvePGRefreshRunEnd(context.Background(), db, at.Add(4*time.Minute)); err != nil {
		t.Fatal(err)
	}
	// 6. A point before the one remembered: no witness read, from the start.
	caught()
	newest(0x8000, 150)
	checkpoint(0x8000)
	if _, err := resolvePGRefreshRunEnd(context.Background(), db, at.Add(3*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
	want := []uint64{0, 101, 121, 130, 0, 0}
	if len(*floors) != len(want) {
		t.Fatalf("floors = %v, want %v", *floors, want)
	}
	for i := range want {
		if (*floors)[i] != want[i] {
			t.Fatalf("floors handed to the searches = %v, want %v", *floors, want)
		}
	}
}

// resolvePGRunEnd (not a fold's) reads no floor and leaves none, and an
// index with no name gets none either.
func TestPGRunEnd_readsAndLeavesNoFloor(t *testing.T) {
	pgCutFloors.reset()
	t.Cleanup(pgCutFloors.reset)
	at := time.Date(2026, 12, 5, 10, 30, 0, 0, time.UTC)
	for _, c := range []struct {
		name  string
		named bool
		run   func(context.Context, *sql.DB, time.Time) (pgRunEnd, error)
	}{
		{"not a fold", true, resolvePGRunEnd},
		{"an index with no name", false, resolvePGRefreshRunEnd},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			floors := withFloorsSeen(t, pgFound{}, pgFound{})
			for i := range 2 {
				mock.ExpectQuery("SELECT pg_caught_up_source_at").WillReturnRows(sqlmock.NewRows([]string{"x"}))
				rows := pgNewestRows()
				if c.named {
					addPGNewestNamed(rows, 0x5000, at, 100)
				} else {
					addPGNewest(rows, 0x5000, at, 100)
				}
				mock.ExpectQuery("ORDER BY event_id DESC LIMIT 1").WillReturnRows(rows)
				mock.ExpectQuery("SELECT binlog_position FROM stream_state").WillReturnRows(sqlmock.NewRows([]string{"binlog_position"}).AddRow(int64(0x5000)))
				if _, err := c.run(context.Background(), db, at.Add(time.Duration(i)*time.Minute)); err != nil {
					t.Fatal(err)
				}
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
			if (*floors)[0] != 0 || (*floors)[1] != 0 {
				t.Fatalf("floors = %v, want none", *floors)
			}
			pgCutFloors.mu.Lock()
			n := len(pgCutFloors.m)
			pgCutFloors.mu.Unlock()
			if n != 0 {
				t.Fatalf("%d floors left", n)
			}
		})
	}
}

// #3044 under a floor: the first change past the point was written after the
// newest one was read, so the newest is read again. What is remembered is
// what the accepted attempt saw: the change found, with the newest change of
// that attempt as witness. A run refused leaves nothing.
func TestPGRefreshRunEnd_retryRemembersTheAcceptedAttempt(t *testing.T) {
	at := time.Date(2026, 12, 5, 10, 30, 0, 0, time.UTC)
	t.Run("accepted on the second read", func(t *testing.T) {
		pgCutFloors.reset()
		t.Cleanup(pgCutFloors.reset)
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		withFloorsSeen(t, pgFound{0x6000, 101}, pgFound{0x6000, 101})
		mock.ExpectQuery("SELECT pg_caught_up_source_at").WillReturnRows(sqlmock.NewRows([]string{"x"}))
		mock.ExpectQuery("ORDER BY event_id DESC LIMIT 1").WillReturnRows(addPGNewestNamed(pgNewestRows(), 0x5000, at, 100))
		mock.ExpectQuery("ORDER BY event_id DESC LIMIT 1").WillReturnRows(addPGNewestNamed(pgNewestRows(), 0x6010, at.Add(time.Second), 105))
		run, err := resolvePGRefreshRunEnd(context.Background(), db, at)
		if err != nil {
			t.Fatal(err)
		}
		if run.until != 0x5FFF {
			t.Fatalf("until = %X", run.until)
		}
		have := pgCutFloors.m[pgFloorIndex3553]
		if have.floor != 101 || have.witness.id != 105 || have.witness.end != 0x6010 || have.witness.file != lsnText(0x6010) || !have.at.Equal(at) {
			t.Fatalf("remembered %+v, want floor 101 with the second read's newest change (105, %s)", have, lsnText(0x6010))
		}
	})
	t.Run("refused as another cluster", func(t *testing.T) {
		pgCutFloors.reset()
		t.Cleanup(pgCutFloors.reset)
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		withFloorsSeen(t, pgFound{0x9000, 99})
		mock.ExpectQuery("SELECT pg_caught_up_source_at").WillReturnRows(sqlmock.NewRows([]string{"x"}))
		mock.ExpectQuery("ORDER BY event_id DESC LIMIT 1").WillReturnRows(addPGNewestNamed(pgNewestRows(), 0x5000, at, 100))
		if _, err := resolvePGRefreshRunEnd(context.Background(), db, at); err == nil {
			t.Fatal("not refused")
		}
		if n := len(pgCutFloors.m); n != 0 {
			t.Fatalf("a refused run left %d floors", n)
		}
	})
}
