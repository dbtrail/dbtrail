package verify

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/status"
)

// The register keeps one moment, the newest detection. Each case here is a
// loss the register alone would let through: verify must read every recorded
// loss as the stretch of time its events can lie in.
func TestClassifyCaptureGap_RecordedLossWindows(t *testing.T) {
	since := riBase
	until := riBase.Add(2 * time.Hour)
	at := func(d time.Duration) time.Time { return riBase.Add(d) }
	known := func(t time.Time) sql.NullTime { return sql.NullTime{Time: t, Valid: true} }
	migrated := func(gapAt time.Time, detail string) *status.StreamStateInfo {
		return &status.StreamStateInfo{
			GapColumnsPresent: true,
			GapLostAt:         known(gapAt),
			GapLostDetail:     sql.NullString{String: detail, Valid: true},
		}
	}
	tests := []struct {
		name    string
		ss      *status.StreamStateInfo
		losses  []status.CaptureLoss
		want    captureGapVerdict
		wantWhy []string
	}{
		{
			// (a): a second loss overwrote the register; the first is inside
			// the window and only its row remembers it.
			name: "an earlier loss overwritten in the register still refuses",
			ss:   migrated(at(10*time.Hour), "second loss"),
			losses: []status.CaptureLoss{
				{From: known(at(30 * time.Minute)), At: at(time.Hour), Detail: "first loss"},
				{From: known(at(9 * time.Hour)), At: at(10 * time.Hour), Detail: "second loss"},
			},
			want: captureGapStamped, wantWhy: []string{"first loss", "between"},
		},
		{
			// (c): detected after the window ended, lost inside it.
			name:   "a loss detected after the window, lost inside it, refuses",
			ss:     migrated(at(5*time.Hour), "late"),
			losses: []status.CaptureLoss{{From: known(at(time.Hour)), At: at(5 * time.Hour), Detail: "late"}},
			want:   captureGapStamped, wantWhy: []string{"late"},
		},
		{
			name:   "a loss with no known start reaches back over the whole window",
			ss:     &status.StreamStateInfo{GapColumnsPresent: true},
			losses: []status.CaptureLoss{{At: at(5 * time.Hour), Detail: "first run"}},
			want:   captureGapStamped, wantWhy: []string{"at some point before"},
		},
		{
			name:   "a loss that starts after the window is out of scope",
			ss:     &status.StreamStateInfo{GapColumnsPresent: true},
			losses: []status.CaptureLoss{{From: known(until.Add(time.Second)), At: at(5 * time.Hour)}},
			want:   captureGapNoneStamped,
		},
		{
			name:   "a loss that starts exactly at Until is in scope",
			ss:     &status.StreamStateInfo{GapColumnsPresent: true},
			losses: []status.CaptureLoss{{From: known(until), At: at(5 * time.Hour), Detail: "edge"}},
			want:   captureGapStamped, wantWhy: []string{"edge"},
		},
		{
			name:   "a loss detected before the window is out of scope",
			ss:     &status.StreamStateInfo{GapColumnsPresent: true},
			losses: []status.CaptureLoss{{From: known(since.Add(-time.Hour)), At: since.Add(-time.Second)}},
			want:   captureGapNoneStamped,
		},
		{
			name:   "a loss detected exactly at Since is in scope (closed window)",
			ss:     &status.StreamStateInfo{GapColumnsPresent: true},
			losses: []status.CaptureLoss{{From: known(since.Add(-time.Hour)), At: since, Detail: "at since"}},
			want:   captureGapStamped, wantWhy: []string{"at since"},
		},
		{
			// A loss row with an empty stream_state: the MySQL stream writes
			// the row before it seeds a missing stream_state row.
			name:   "a loss row with no stream_state row is still a loss",
			ss:     nil,
			losses: []status.CaptureLoss{{From: known(at(time.Hour)), At: at(90 * time.Minute), Detail: "orphan"}},
			want:   captureGapStamped, wantWhy: []string{"orphan"},
		},
		{
			name:   "a legacy index stays unknown whatever the rows say",
			ss:     &status.StreamStateInfo{GapColumnsPresent: false},
			losses: []status.CaptureLoss{{From: known(at(time.Hour)), At: at(90 * time.Minute)}},
			want:   captureGapUnknown, wantWhy: []string{"predates"},
		},
		{
			name: "the register that a row already covers is named once",
			ss:   migrated(at(time.Hour).Add(time.Second), "same loss"),
			losses: []status.CaptureLoss{
				{From: known(at(30 * time.Minute)), At: at(time.Hour), Detail: "same loss"},
			},
			want: captureGapStamped, wantWhy: []string{"same loss"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, why := classifyCaptureGap(tc.ss, tc.losses, since, until)
			if got != tc.want {
				t.Fatalf("verdict = %d, want %d (why=%q)", got, tc.want, why)
			}
			for _, w := range tc.wantWhy {
				if !strings.Contains(why, w) {
					t.Errorf("reason %q should contain %q", why, w)
				}
			}
			if tc.want == captureGapNoneStamped && why != "" {
				t.Errorf("a no-gap verdict must carry no reason, got %q", why)
			}
			if strings.Count(why, "same loss") > 1 {
				t.Errorf("one loss named twice: %q", why)
			}
		})
	}
}

// (QA 1) The read half: a capture_losses read that fails for any reason other
// than a missing table is an ERROR, never "no losses". A refused read (a
// per-table grant) is "cannot tell": the table may hold losses the
// stream_state register no longer names.
func TestCaptureGapInWindow_lossesReadFailures(t *testing.T) {
	since := riBase
	until := riBase.Add(2 * time.Hour)
	for _, c := range []struct {
		name     string
		register any
		lossErr  error
		wantErr  bool
		want     captureGapVerdict
	}{
		{"a broken read is an error", nil, errors.New("connection reset by peer"), true, captureGapUnknown},
		{"a refused read is unknown, even with a stamp inside the window", since.Add(time.Hour),
			&mysql.MySQLError{Number: 1142, Message: "SELECT command denied to user 'ro'@'%' for table 'capture_losses'"}, false, captureGapUnknown},
		{"a refused read is unknown, never clean, with no stamp", nil,
			&mysql.MySQLError{Number: 1142, Message: "SELECT command denied to user 'ro'@'%' for table 'capture_losses'"}, false, captureGapUnknown},
		{"no access to the database is unknown", nil,
			&mysql.MySQLError{Number: 1044, Message: "Access denied for user 'ro'@'%' to database 'idx'"}, false, captureGapUnknown},
		{"a refusal on another table is an error", nil,
			&mysql.MySQLError{Number: 1142, Message: "SELECT command denied to user 'ro'@'%' for table 'other'"}, true, captureGapUnknown},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.MatchExpectationsInOrder(false)
			var detail any
			if c.register != nil {
				detail = "purged"
			}
			mock.ExpectQuery("SELECT mode, binlog_file").WillReturnRows(sqlmock.NewRows([]string{
				"mode", "binlog_file", "binlog_position", "gtid_set",
				"events_indexed", "last_event_time", "last_checkpoint",
				"server_id", "bintrail_id", "gap_lost_at", "gap_lost_detail",
			}).AddRow("position", "binlog.000001", int64(100), "", int64(0), nil, riBase, uint32(1), "b-1", c.register, detail))
			mock.ExpectQuery("FROM capture_losses").WillReturnError(c.lossErr)
			v, why, err := captureGapInWindow(context.Background(), db, since, until)
			if (err != nil) != c.wantErr {
				t.Fatalf("captureGapInWindow = (%d, %q, %v), want error: %v", v, why, err, c.wantErr)
			}
			if !c.wantErr && v != c.want {
				t.Fatalf("verdict = %d (%q), want %d", v, why, c.want)
			}
		})
	}
}

// The stream_state mark of losses capture_losses could not take: a window
// overlapping it is unknown (closed window), one outside it is evaluated.
func TestCaptureGapInWindow_incompleteLossRecord(t *testing.T) {
	since := riBase
	until := riBase.Add(2 * time.Hour)
	for _, c := range []struct {
		name     string
		from, to any
		want     captureGapVerdict
	}{
		{"overlapping the window", since.Add(30 * time.Minute), since.Add(time.Hour), captureGapUnknown},
		{"ending exactly at since (closed window)", since.Add(-time.Hour), since, captureGapUnknown},
		{"ending before the window", since.Add(-2 * time.Hour), since.Add(-time.Hour), captureGapNoneStamped},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.MatchExpectationsInOrder(false)
			mock.ExpectQuery("SELECT mode, binlog_file").WillReturnRows(sqlmock.NewRows([]string{
				"mode", "binlog_file", "binlog_position", "gtid_set",
				"events_indexed", "last_event_time", "last_checkpoint",
				"server_id", "bintrail_id", "gap_lost_at", "gap_lost_detail",
			}).AddRow("position", "binlog.000001", int64(100), "", int64(0), nil, riBase, uint32(1), "b-1", nil, nil))
			mock.ExpectQuery("FROM capture_losses").WillReturnRows(sqlmock.NewRows([]string{"lost_from", "lost_at", "detail"}))
			mock.ExpectQuery("loss_record_incomplete").WillReturnRows(sqlmock.NewRows([]string{"from", "until"}).AddRow(c.from, c.to))
			v, why, err := captureGapInWindow(context.Background(), db, since, until)
			if err != nil || v != c.want {
				t.Fatalf("captureGapInWindow = (%d, %q, %v), want %d", v, why, err, c.want)
			}
		})
	}
}
