package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

// lossRows is the row set status.LoadCaptureLosses reads. Each loss is
// {from (time.Time or nil), at, detail}.
func lossRows(losses ...[3]any) *sqlmock.Rows {
	rows := sqlmock.NewRows([]string{"lost_from", "lost_at", "detail"})
	for _, l := range losses {
		rows.AddRow(l[0], l[1], l[2])
	}
	return rows
}

// The record keeps one moment in stream_state (the newest detection). Each
// case is a loss that moment alone lets through, or a shape the table must
// not turn into a new refusal.
func TestCaptureGapStatus_recordedLosses(t *testing.T) {
	since := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	until := time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC)
	day := func(n int) time.Time { return since.Add(time.Duration(n) * 24 * time.Hour) }

	cases := []struct {
		name      string
		register  any // gap_lost_at, or nil
		regDetail any
		losses    *sqlmock.Rows
		lossesErr error
		wantGap   bool
		wantErr   bool
		wantFrom  time.Time // zero = unknown
		wantAt    time.Time
		wantN     int
		wantText  []string
		// wantUnevaluable: the record could not be read; From/At/Losses are zero.
		wantUnevaluable bool
	}{
		{
			// (a) a second loss overwrote the register after the window; the
			// first loss is inside it and only its row is left.
			name:     "an earlier loss the register no longer names still refuses",
			register: day(20), regDetail: "second",
			losses:  lossRows([3]any{day(2), day(3), "first"}, [3]any{day(19), day(20), "second"}),
			wantGap: true, wantFrom: day(2), wantAt: day(3), wantN: 1,
			wantText: []string{"first", "between 2026-06-03T00:00:00Z and 2026-06-04T00:00:00Z"},
		},
		{
			// (c) noticed after the window ended, lost inside it: the
			// register's moment is after until, the row's start is not.
			name:     "a loss detected after the window, lost inside it, refuses",
			register: day(15), regDetail: "late",
			losses:  lossRows([3]any{day(5), day(15), "late"}),
			wantGap: true, wantFrom: day(5), wantAt: day(15), wantN: 1,
			wantText: []string{"late"},
		},
		{
			// (b) a PostgreSQL retry moved the register forward past the
			// window; the row kept its start and only grew its end.
			name:     "a retried loss whose register moved past the window still refuses",
			register: day(30), regDetail: "slot lost",
			losses:  lossRows([3]any{day(4), day(30), "slot lost"}),
			wantGap: true, wantFrom: day(4), wantAt: day(30), wantN: 1,
		},
		{
			name:    "a loss with no known start reaches back over the window",
			losses:  lossRows([3]any{nil, day(12), "first run"}),
			wantGap: true, wantAt: day(12), wantN: 1,
			wantText: []string{"at some point before 2026-06-13T00:00:00Z"},
		},
		{
			name:     "two losses inside the window are both named",
			register: day(6), regDetail: "two",
			losses:  lossRows([3]any{day(1), day(2), "one"}, [3]any{day(5), day(6), "two"}),
			wantGap: true, wantFrom: day(1), wantAt: day(6), wantN: 2,
			wantText: []string{"2 recorded capture losses", "one; two"},
		},
		{
			name:   "a loss that starts after the window is out of scope",
			losses: lossRows([3]any{until.Add(time.Second), day(12), "later"}),
		},
		{
			name:   "a loss detected exactly at since is out of scope (since is exclusive)",
			losses: lossRows([3]any{since.Add(-time.Hour), since, "before"}),
		},
		{
			name:   "an empty table and no register is clean",
			losses: lossRows(),
		},
		{
			name:     "a missing table falls back to the register, inside the window",
			register: day(3), regDetail: "legacy stamp",
			lossesErr: errNoLossesTable,
			wantGap:   true, wantFrom: day(3), wantAt: day(3), wantN: 1,
			wantText: []string{"at 2026-06-04T00:00:00Z"},
		},
		{
			name:     "a missing table falls back to the register, outside the window",
			register: day(-1), regDetail: "legacy stamp",
			lossesErr: errNoLossesTable,
		},
		{
			// A refused read is not an absent table: the rows may hold losses
			// the register no longer names. Not evaluable, even with a
			// register that is clean for this window.
			name:     "a refused read of the table (per-table grant) is not evaluable",
			register: day(-1), regDetail: "old stamp",
			lossesErr: &mysql.MySQLError{Number: 1142, Message: "SELECT command denied to user 'ro'@'%' for table 'capture_losses'"},
			wantGap:   true, wantUnevaluable: true,
			wantText: []string{"NOT EVALUABLE", "may not read capture_losses"},
		},
		{
			name:      "no access to the database is not evaluable",
			lossesErr: &mysql.MySQLError{Number: 1044, Message: "Access denied for user 'ro'@'%' to database 'idx'"},
			wantGap:   true, wantUnevaluable: true,
		},
		{
			name:      "a refusal naming another table is an error",
			lossesErr: &mysql.MySQLError{Number: 1142, Message: "SELECT command denied to user 'ro'@'%' for table 'stream_state'"},
			wantErr:   true,
		},
		{
			name:      "a failed read of the table is an error, never a clean verdict",
			lossesErr: errors.New("connection reset"),
			wantErr:   true,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New: %v", err)
			}
			defer db.Close()
			mock.MatchExpectationsInOrder(false)
			mock.ExpectQuery("SELECT mode, binlog_file").WillReturnRows(streamStateRows(c.register, c.regDetail))
			q := mock.ExpectQuery("FROM capture_losses")
			if c.lossesErr != nil {
				q.WillReturnError(c.lossesErr)
			} else {
				q.WillReturnRows(c.losses)
			}
			mock.ExpectQuery("loss_record_incomplete").WillReturnError(errNoMarkerColumn)

			gap, err := CaptureGapStatus(context.Background(), db, since, until)
			if c.wantErr {
				if err == nil {
					t.Fatalf("want an error, got gap=%+v", gap)
				}
				return
			}
			if err != nil {
				t.Fatalf("CaptureGapStatus: %v", err)
			}
			if (gap != nil) != c.wantGap {
				t.Fatalf("gap = %+v, want a gap: %v", gap, c.wantGap)
			}
			if gap == nil {
				return
			}
			if gap.Unevaluable != c.wantUnevaluable {
				t.Fatalf("gap.Unevaluable = %v, want %v (%+v)", gap.Unevaluable, c.wantUnevaluable, gap)
			}
			if !gap.From.Equal(c.wantFrom) || !gap.At.Equal(c.wantAt) || gap.Losses != c.wantN {
				t.Errorf("gap from=%v at=%v losses=%d, want from=%v at=%v losses=%d",
					gap.From, gap.At, gap.Losses, c.wantFrom, c.wantAt, c.wantN)
			}
			reason := gap.Reason()
			t.Logf("reason: %s", reason)
			for _, w := range c.wantText {
				if !strings.Contains(reason, w) {
					t.Errorf("reason %q should contain %q", reason, w)
				}
			}
			// The reason is shown on every surface, the MCP tool and the
			// PostgreSQL commands included: no flag, no source product name.
			if strings.Contains(reason, "--") || strings.Contains(reason, "MySQL") {
				t.Errorf("reason names a flag or MySQL: %q", reason)
			}
			if strings.Contains(reason, "after that point") {
				t.Errorf("reason says the events were lost after the detection: %q", reason)
			}
		})
	}
}

// The strict policy refuses on a recorded loss the register no longer names,
// and the override carries the finding through.
func TestCheckCaptureGapStatus_overwrittenLoss(t *testing.T) {
	since := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	until := time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC)
	for _, allow := range []bool{false, true} {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("sqlmock.New: %v", err)
		}
		mock.MatchExpectationsInOrder(false)
		mock.ExpectQuery("SELECT mode, binlog_file").WillReturnRows(streamStateRows(until.Add(48*time.Hour), "second"))
		mock.ExpectQuery("FROM capture_losses").WillReturnRows(lossRows(
			[3]any{since.Add(time.Hour), since.Add(2 * time.Hour), "first"},
			[3]any{until.Add(47 * time.Hour), until.Add(48 * time.Hour), "second"}))
		mock.ExpectQuery("loss_record_incomplete").WillReturnError(errNoMarkerColumn)
		gap, err := CheckCaptureGapStatus(context.Background(), db, "mydb", "orders", since, until, allow)
		switch {
		case !allow && !errors.Is(err, ErrCaptureGap):
			t.Errorf("strict: err = %v, want ErrCaptureGap", err)
		case allow && (err != nil || gap == nil || gap.Detail != "first"):
			t.Errorf("allow: gap=%+v err=%v, want the first loss carried through", gap, err)
		}
		db.Close()
	}
}

// An empty stream_state with a loss row: the MySQL stream writes the row
// before it seeds a missing stream_state row, so a row alone is still a loss.
// An empty stream_state with no row stays the file-mode "no loss" verdict.
func TestCaptureGapStatus_emptyStreamStateWithLossRow(t *testing.T) {
	since := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	until := time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name    string
		rows    *sqlmock.Rows
		wantGap bool
	}{
		{"a loss row is a loss", lossRows([3]any{nil, since.Add(time.Hour), "first run"}), true},
		{"no loss row is file mode", lossRows(), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New: %v", err)
			}
			defer db.Close()
			mock.ExpectQuery("SELECT mode, binlog_file").WillReturnError(sql.ErrNoRows)
			mock.ExpectQuery("FROM capture_losses").WillReturnRows(c.rows)
			mock.ExpectQuery("loss_record_incomplete").WillReturnError(errNoMarkerColumn)
			gap, err := CaptureGapStatus(context.Background(), db, since, until)
			if err != nil {
				t.Fatalf("CaptureGapStatus: %v", err)
			}
			if (gap != nil) != c.wantGap {
				t.Fatalf("gap = %+v, want a gap: %v", gap, c.wantGap)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Errorf("expectations: %v", err)
			}
		})
	}
}

// Losses capture could not write into capture_losses are marked in
// stream_state (loss_record_incomplete_*): a window that overlaps that stretch
// is not evaluable, whatever capture_losses says; one outside it is evaluated
// as usual; a failed read of the mark is an error.
func TestCaptureGapStatus_incompleteLossRecord(t *testing.T) {
	since := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	until := time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name            string
		from, to        any
		markErr         error
		wantErr         bool
		wantUnevaluable bool
	}{
		{"a mark overlapping the window is not evaluable", since.Add(24 * time.Hour), since.Add(48 * time.Hour), nil, false, true},
		{"a mark with no known start before the window's end is not evaluable", nil, until.Add(24 * time.Hour), nil, false, true},
		{"a mark that ended before the window leaves it evaluable", since.Add(-48 * time.Hour), since.Add(-24 * time.Hour), nil, false, false},
		{"a mark that starts after the window leaves it evaluable", until.Add(time.Hour), until.Add(2 * time.Hour), nil, false, false},
		{"no mark", nil, nil, nil, false, false},
		{"a failed read of the mark is an error", nil, nil, errors.New("connection reset"), true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.MatchExpectationsInOrder(false)
			mock.ExpectQuery("SELECT mode, binlog_file").WillReturnRows(streamStateRows(nil, nil))
			mock.ExpectQuery("FROM capture_losses").WillReturnRows(lossRows())
			q := mock.ExpectQuery("loss_record_incomplete")
			if c.markErr != nil {
				q.WillReturnError(c.markErr)
			} else {
				q.WillReturnRows(sqlmock.NewRows([]string{"from", "until"}).AddRow(c.from, c.to))
			}
			gap, err := CaptureGapStatus(context.Background(), db, since, until)
			if (err != nil) != c.wantErr {
				t.Fatalf("CaptureGapStatus = (%+v, %v), want error: %v", gap, err, c.wantErr)
			}
			if c.wantErr {
				return
			}
			if got := gap != nil && gap.Unevaluable; got != c.wantUnevaluable {
				t.Fatalf("gap = %+v, want not evaluable: %v", gap, c.wantUnevaluable)
			}
			if gap != nil {
				r := gap.Reason()
				t.Logf("reason: %s", r)
				if !strings.Contains(r, "could not record in capture_losses") || strings.Contains(r, "--") || strings.Contains(r, "MySQL") {
					t.Errorf("reason %q should name the unrecorded loss and no flag or product", r)
				}
			}
		})
	}
}
