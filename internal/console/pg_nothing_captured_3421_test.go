package console

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/dbtrail/dbtrail/internal/views"
)

// #3421: on a PostgreSQL server whose index holds no captured change, the
// warning of a statement whose tables cannot all have their tails says that
// no change was captured, not that newer changes could not be laid over the
// snapshot. The warning itself stays; the index is read only when there is
// one to give; a read that fails keeps today's reason.
func TestPGTailsUnsaidReason_3421(t *testing.T) {
	a := views.BaselineTable{Schema: "public", Table: "a"}
	b := views.BaselineTable{Schema: "public", Table: "b"}
	two := []views.BaselineTable{a, b}
	const (
		laid  = "(public.a, public.b) cannot all be laid over"
		told  = "could not be told from its text"
		empty = "no change of this database has been captured yet"
	)
	var asked int
	holds := func(held bool, err error) func(context.Context) (bool, error) {
		return func(context.Context) (bool, error) { asked++; return held, err }
	}
	for _, tc := range []struct {
		name      string
		holds     func(context.Context) (bool, error)
		known     bool
		tail      []views.BaselineTable
		tailed    bool
		stmt      string
		want      string // a part of the reason; "" for none
		wantAsked int
	}{
		{"no change captured yet", holds(false, nil), true, two, false, "SELECT 1 FROM a, b", empty, 1},
		{"changes captured", holds(true, nil), true, two, false, "SELECT 1 FROM a, b", laid, 1},
		{"the index cannot be read: today's reason", holds(false, errors.New("Error 1146: Table 'binlog_events' doesn't exist")), true, two, false, "SELECT 1 FROM a, b", laid, 1},
		{"not a PostgreSQL tail source: today's reason", nil, true, two, false, "SELECT 1 FROM a, b", laid, 0},
		{"tables not told from the text: warned for the text, the index not read", holds(false, nil), false, nil, false, "SELECT 1 FROM café", told, 0},
		{"every table with its changes: no warning, the index not read", holds(false, nil), true, two, true, "SELECT 1 FROM a", "", 0},
		{"no table of the copy: no warning, the index not read", holds(false, nil), true, nil, false, "SELECT 1", "", 0},
		{"the change log: no warning, the index not read", holds(false, nil), true, two, false, "SELECT * FROM events", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			asked = 0
			read := two
			if tc.stmt == "SELECT 1" {
				read = nil
			}
			got := pgTailsUnsaidReason(context.Background(), tc.holds, tc.known, tc.tail, read, tc.tailed, tc.stmt)
			if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
				t.Errorf("%q, want %q", got, tc.want)
			}
			if tc.want != empty && strings.Contains(got, empty) {
				t.Errorf("%q says nothing was captured", got)
			}
			if asked != tc.wantAsked {
				t.Errorf("the index was read %d times, want %d", asked, tc.wantAsked)
			}
		})
	}
}

// The new reason keeps the warning's start, so the port's status still
// counts it as an answer from the snapshot alone (PGOlderKind), and says
// none of the words the reasons it replaced or the waits read.
func TestPGNothingCapturedNote_3421(t *testing.T) {
	at := time.Date(2026, 12, 1, 15, 4, 5, 0, time.UTC)
	note := freshSnapshotNote(pgNothingCapturedReason, at)
	t.Logf("the warning: %s", note)
	const want = "Answered from its snapshot of 2026-12-01 15:04:05 UTC without the newest captured changes: " +
		"no change of this database has been captured yet: nothing was written to its published tables since capture began, or capture is behind."
	if note != want {
		t.Errorf("note\n%q, want\n%q", note, want)
	}
	if k := PGOlderKind(note); k != PGOlderTailsNotReady {
		t.Errorf("kind %q, want %q", k, PGOlderTailsNotReady)
	}
	for _, not := range []string{"not ready yet", "cannot all be laid over", ".."} {
		if strings.Contains(note, not) {
			t.Errorf("%q says %q", note, not)
		}
	}
}

// indexHoldsChange reads one row of the index's change log: none is no
// change, one is a change, an error is an error (never "none").
func TestIndexHoldsChange_3421(t *testing.T) {
	for _, tc := range []struct {
		name    string
		rows    *sqlmock.Rows
		err     error
		want    bool
		wantErr bool
	}{
		{"empty", sqlmock.NewRows([]string{"1"}), nil, false, false},
		{"one change", sqlmock.NewRows([]string{"1"}).AddRow(1), nil, true, false},
		{"unreadable", nil, errors.New("Error 1146"), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			q := mock.ExpectQuery(`SELECT 1 FROM binlog_events LIMIT 1`)
			if tc.err != nil {
				q.WillReturnError(tc.err)
			} else {
				q.WillReturnRows(tc.rows)
			}
			got, err := indexHoldsChange(context.Background(), db)
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Errorf("%v %v, want %v err=%v", got, err, tc.want, tc.wantErr)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Error(err)
			}
		})
	}
}
