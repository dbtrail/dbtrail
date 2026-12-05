package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// #3527: the event-id floor (#1720) is an id, and an index dropped and created
// again starts its ids over. The floor is used only while the index still
// names the events it was taken among; the anchor's event mark (#2160) is the
// record that tells.

var (
	markRowQuery = regexp.QuoteMeta(`SELECT binlog_file, end_pos FROM binlog_events WHERE event_id = ?`)
	maxIDQuery   = regexp.QuoteMeta(`SELECT MAX(event_id) FROM binlog_events`)
	prevRowQuery = `SELECT event_id, binlog_file, end_pos FROM binlog_events\s+WHERE event_id < \? AND binlog_file IS NOT NULL AND end_pos IS NOT NULL\s+ORDER BY event_id DESC LIMIT 1`
)

func newFloorMock(t *testing.T) (sqlmock.Sqlmock, func(baseline.DumpMetadata, bool) (baseline.DumpMetadata, error), func(floor uint64, mark *EventMark) (bool, string, error)) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	t.Cleanup(func() {
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet expectations: %v", err)
		}
		db.Close()
	})
	ctx := context.Background()
	holds := func(floor uint64, mark *EventMark) (bool, string, error) {
		return eventIDFloorHolds(ctx, db, floor, mark)
	}
	drop := func(anchor baseline.DumpMetadata, captured bool) (baseline.DumpMetadata, error) {
		return dropStaleEventIDFloor(ctx, db, "shop", "orders", anchor, captured)
	}
	return mock, drop, holds
}

func markRow(file string, end int64) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"binlog_file", "end_pos"}).AddRow(file, end)
}

func maxRow(v any) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"MAX(event_id)"}).AddRow(v)
}

func prevRow(id int64, file string, end int64) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"event_id", "binlog_file", "end_pos"}).AddRow(id, file, end)
}

func TestEventIDFloorHolds_3527(t *testing.T) {
	mark := &EventMark{ID: 40, File: "binlog.000001", End: 200}
	cases := []struct {
		name   string
		floor  uint64
		mark   *EventMark
		expect func(sqlmock.Sqlmock)
		want   bool
	}{
		// The intact index: the mark's own row and the newest id, two reads
		// by primary key.
		{"mark names the same event", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnRows(markRow("binlog.000001", 200))
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(57))
		}, true},
		// A copy an older build updated on an index created again: it carried
		// the old stamp (90) beside a fresh mark (id 2) the new index names.
		{"mark names the same event, index below the floor", 90, &EventMark{ID: 2, File: "binlog.000001", End: 400}, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(2).WillReturnRows(markRow("binlog.000001", 400))
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(3))
		}, false},
		// Created again and grown past the mark: its id names another event.
		{"mark's id names another position", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnRows(markRow("binlog.000001", 500))
		}, false},
		{"mark's id names another file", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnRows(markRow("binlog.000002", 200))
		}, false},
		// The mark's row gone. On the same index (rotation, or a restarted
		// capture's cleanup), the newest row below it ends at or before it.
		{"mark gone, the row below ends before it, index past it", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnRows(prevRow(39, "binlog.000001", 150))
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(46))
		}, true},
		// Rows of one binlog rows event share its end.
		{"mark gone, the row below ends where it does", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnRows(prevRow(39, "binlog.000001", 200))
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(46))
		}, true},
		{"mark gone, the row below in an earlier file", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnRows(prevRow(39, "binlog.000000", 9000))
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(46))
		}, true},
		// Rotation took the mark's hour and every one before it.
		{"mark gone, no row below it, index past it", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(41))
		}, true},
		// An index created again, then a restarted capture's cleanup deleted
		// the new event 40 and indexed it again higher up: the row below it is
		// a newer change, after the mark.
		{"mark gone, the row below ends after it", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnRows(prevRow(39, "binlog.000001", 4100))
		}, false},
		{"mark gone, the row below in a later file", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnRows(prevRow(39, "binlog.000002", 100))
		}, false},
		// Another base name cannot be compared: no.
		{"mark gone, the row below under another base name", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnRows(prevRow(39, "mysql-bin.000001", 100))
		}, false},
		// Created again on a source whose binary log started over too: the row
		// below sorts before the mark, and only the newest id tells.
		{"mark gone, the row below before it, index below the mark", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnRows(prevRow(3, "binlog.000001", 150))
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(3))
		}, false},
		{"mark gone, index empty", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(nil))
		}, false},
		// The mark above the stamp (another table's change, indexed after the
		// table's last one): the newest id must reach the mark, not only the
		// stamp.
		{"mark above the stamp gone, index between the two", 40, &EventMark{ID: 60, File: "binlog.000001", End: 300}, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(60).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(60).WillReturnRows(prevRow(50, "binlog.000001", 150))
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(50))
		}, false},
		{"mark above the stamp gone, index past the mark", 40, &EventMark{ID: 60, File: "binlog.000001", End: 300}, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(60).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(60).WillReturnRows(prevRow(59, "binlog.000001", 250))
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(61))
		}, true},
		// The stamp above the mark (changes folded after the mark was read):
		// the newest id must reach the higher of the two.
		{"mark gone, index past the mark but below the stamp", 50, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnRows(prevRow(39, "binlog.000001", 150))
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(45))
		}, false},
		{"no mark, index past the floor", 40, nil, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(40))
		}, true},
		{"no mark, index below the floor", 40, nil, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(39))
		}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mock, _, holds := newFloorMock(t)
			c.expect(mock)
			got, why, err := holds(c.floor, c.mark)
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if got != c.want {
				t.Fatalf("holds = %v (%s), want %v", got, why, c.want)
			}
			if !got && why == "" {
				t.Fatal("a floor not trusted must say why")
			}
		})
	}
}

// A failed read is an error, never a floor kept or dropped in silence.
func TestEventIDFloorHolds_readErrors_3527(t *testing.T) {
	boom := errors.New("boom")
	t.Run("mark row", func(t *testing.T) {
		mock, _, holds := newFloorMock(t)
		mock.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(boom)
		if _, _, err := holds(40, &EventMark{ID: 40, File: "binlog.000001", End: 200}); !errors.Is(err, boom) {
			t.Fatalf("err = %v, want boom", err)
		}
	})
	t.Run("row below the mark", func(t *testing.T) {
		mock, _, holds := newFloorMock(t)
		mock.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
		mock.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnError(boom)
		if _, _, err := holds(40, &EventMark{ID: 40, File: "binlog.000001", End: 200}); !errors.Is(err, boom) {
			t.Fatalf("err = %v, want boom", err)
		}
	})
	t.Run("newest id", func(t *testing.T) {
		mock, _, holds := newFloorMock(t)
		mock.ExpectQuery(maxIDQuery).WillReturnError(boom)
		if _, _, err := holds(40, nil); !errors.Is(err, boom) {
			t.Fatalf("err = %v, want boom", err)
		}
	})
}

func TestDropStaleEventIDFloor_3527(t *testing.T) {
	stamped := baseline.DumpMetadata{LastEventID: 40,
		EventMark: EventMark{ID: 40, File: "binlog.000001", End: 200}.Encode()}

	// No floor to take: no query at all (sqlmock fails on any).
	for _, c := range []struct {
		name     string
		anchor   baseline.DumpMetadata
		captured bool
	}{
		{"no stamp", baseline.DumpMetadata{EventMark: stamped.EventMark}, true},
		{"no stream wrote the index", stamped, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, drop, _ := newFloorMock(t)
			got, err := drop(c.anchor, c.captured)
			if err != nil || !reflect.DeepEqual(got, c.anchor) {
				t.Fatalf("got %+v, %v; want the anchor untouched", got, err)
			}
		})
	}

	t.Run("intact index keeps the stamp", func(t *testing.T) {
		mock, drop, _ := newFloorMock(t)
		mock.ExpectQuery(markRowQuery).WithArgs(40).WillReturnRows(markRow("binlog.000001", 200))
		mock.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(40))
		got, err := drop(stamped, true)
		if err != nil || got.LastEventID != 40 {
			t.Fatalf("got stamp %d, %v; want 40 kept", got.LastEventID, err)
		}
		if eventIDFloor(got, true) != 40 {
			t.Fatal("the floor must stay 40 on an intact index")
		}
	})

	t.Run("index created again drops the stamp from the anchor", func(t *testing.T) {
		mock, drop, _ := newFloorMock(t)
		mock.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
		mock.ExpectQuery(prevRowQuery).WithArgs(40).WillReturnRows(prevRow(39, "binlog.000001", 4100))
		got, err := drop(stamped, true)
		if err != nil {
			t.Fatal(err)
		}
		if got.LastEventID != 0 || eventIDFloor(got, true) != 0 {
			t.Fatalf("stamp %d, floor %d; want both 0", got.LastEventID, eventIDFloor(got, true))
		}
		// What this fold stamps next is its own highest id, not the old one.
		if s := lastEventIDFor(&foldResult{LastEventID: 2}, got, true); s != 2 {
			t.Fatalf("next stamp = %d, want 2 (the new index's id)", s)
		}
		if got.EventMark != stamped.EventMark {
			t.Fatal("only the stamp is dropped")
		}
	})
}
