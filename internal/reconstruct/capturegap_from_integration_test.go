//go:build integration

package reconstruct

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestIntegrationCaptureGapStatus_spanOnRealIndex reads a recorded loss span
// through the real loader on MySQL: a window after the last saved change and
// before the detection is refused, with both ends in the message, and a
// window wholly before the start is accepted.
func TestIntegrationCaptureGapStatus_spanOnRealIndex(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	testutil.MustExec(t, db, `INSERT INTO stream_state (id, mode, server_id, last_checkpoint, gap_lost_at, gap_lost_detail, gap_lost_from)
		VALUES (1, 'position', 1, UTC_TIMESTAMP(), '2026-05-01 14:00:00', 'binlogs purged', '2026-05-01 10:00:00')`)
	ctx := t.Context()
	day := func(h int) time.Time { return time.Date(2026, 5, 1, h, 0, 0, 0, time.UTC) }

	err := CheckCaptureGap(ctx, db, "shop", "orders", day(11), day(13), false)
	if !errors.Is(err, ErrCaptureGap) {
		t.Fatalf("window inside the span: err %v, want ErrCaptureGap", err)
	}
	if !strings.Contains(err.Error(), "between 2026-05-01T10:00:00Z and 2026-05-01T14:00:00Z") {
		t.Errorf("message must name both ends: %v", err)
	}
	t.Logf("CLI message: %v", err)
	if err := CheckCaptureGap(ctx, db, "shop", "orders", day(8), day(9), false); err != nil {
		t.Errorf("window before the start must be accepted: %v", err)
	}
	if err := CheckCaptureGap(ctx, db, "shop", "orders", day(14), day(16), false); err != nil {
		t.Errorf("window starting at the detection must be accepted: %v", err)
	}
}
