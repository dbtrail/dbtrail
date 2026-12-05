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
		// Rotation took the mark's hour, the index went on past it.
		{"mark gone, index past it", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(41))
		}, true},
		// Created again, still below the mark.
		{"mark gone, index below it", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(3))
		}, false},
		{"mark gone, index empty", 40, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
			m.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(nil))
		}, false},
		// The floor above the mark (changes folded after the mark was read):
		// the index must have reached the higher of the two.
		{"mark gone, index past the mark but below the floor", 50, mark, func(m sqlmock.Sqlmock) {
			m.ExpectQuery(markRowQuery).WithArgs(40).WillReturnError(sql.ErrNoRows)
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
		mock.ExpectQuery(maxIDQuery).WillReturnRows(maxRow(3))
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
