package verify

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
)

// TestCaptureGapInWindow_unreadableStartFails: gap_lost_from exists but cannot
// be read. Falling back to the detection time would accept a window the loss
// may cover, so the read fails instead of answering "no loss".
func TestCaptureGapInWindow_unreadableStartFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	at := time.Date(2026, 6, 1, 14, 0, 0, 0, time.UTC)
	mock.ExpectQuery("SELECT mode, binlog_file").WillReturnRows(sqlmock.NewRows([]string{
		"mode", "binlog_file", "binlog_position", "gtid_set", "events_indexed", "last_event_time",
		"last_checkpoint", "server_id", "bintrail_id", "gap_lost_at", "gap_lost_detail",
	}).AddRow("position", "binlog.000001", int64(4), "", int64(0), nil, at, uint32(1), "b", at, "lost"))
	mock.ExpectQuery("SELECT gap_acked_at").WillReturnRows(sqlmock.NewRows([]string{"gap_acked_at"}).AddRow(nil))
	mock.ExpectQuery("SELECT gap_lost_from").WillReturnError(errors.New("connection reset"))

	v, _, err := captureGapInWindow(context.Background(), db, at.Add(-3*time.Hour), at.Add(-time.Hour))
	if err == nil {
		t.Fatalf("an unreadable start must be an error, got verdict %d", v)
	}
}
