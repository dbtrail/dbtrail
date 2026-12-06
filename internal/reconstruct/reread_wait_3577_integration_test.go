//go:build integration

package reconstruct_test

import (
	"bytes"
	"context"
	"database/sql"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestRereadOnAnotherNodeWaitsForCapture_3577: one table read again on its
// own (#2640) on node A (binlog.000005), while capture is on node B, whose
// files number higher (binlog.000009), and still behind the read. The re-read
// holds 2=new; the index holds 2=old and not yet the change to new.
// checkOverrideReached compares the two positions as if they were one log
// and says the run reached the read; that must not skip the wait a full read
// gets (fullReadPassed), or the window from the read's event mark lays 2=old
// over it. The table is published as the re-read left it, the log says the
// update is waiting at Warn, and the outcome does not call it unchanged.
func TestRereadOnAnotherNodeWaitsForCapture_3577(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	reconstruct.ResetWaitWarnsForTest()
	t.Cleanup(reconstruct.ResetWaitWarnsForTest)
	var markID uint64
	db, dsn, root, base := lateDDLIndexWith(t, "binlog.000003", "500", func(db *sql.DB, base time.Time) map[string]string {
		markStreamCaptured(t, db)
		testutil.InsertEvent(t, db, "binlog.000009", 100, 150, base.Add(time.Minute).Format("2006-01-02 15:04:05"), nil,
			"shop", "orders", 2, "1", nil, nil, []byte(`{"id":1,"status":"A"}`))
		if err := db.QueryRow("SELECT MAX(event_id) FROM binlog_events").Scan(&markID); err != nil {
			t.Fatal(err)
		}
		return nil
	})
	// After the mark, before the read, on node B: row 2 -> old (indexed).
	testutil.InsertEvent(t, db, "binlog.000009", 200, 250, base.Add(5*time.Minute).Format("2006-01-02 15:04:05"), nil,
		"shop", "orders", 2, "2", nil, nil, []byte(`{"id":2,"status":"old"}`))
	// Row 2 -> new happened at +10m and is NOT indexed yet. The re-read, on
	// node A at +15m, holds it.
	readAt := base.Add(15 * time.Minute)
	dir := filepath.Join(t.TempDir(), reconstruct.SnapshotDirName(readAt))
	staged := filepath.Join(dir, "shop", "orders.parquet")
	cols, err := baseline.ParseSchemaText(ordersCreateSQL)
	if err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(staged, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 100,
		Metadata: map[string]string{
			baseline.MetaKeyCreateTableSQL:    ordersCreateSQL,
			baseline.MetaKeyBinlogFile:        "binlog.000005",
			baseline.MetaKeyBinlogPos:         "900",
			baseline.MetaKeySnapshotTimestamp: readAt.UTC().Format(time.RFC3339),
			baseline.MetaKeySnapshotProducer:  baseline.ProducerDump,
			baseline.MetaKeyEventMark:         reconstruct.EventMark{ID: markID, File: "binlog.000009", End: 150}.Encode(),
		}})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range [][]string{{"1", "A"}, {"2", "new"}} {
		if err := w.WriteRow(r, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := baseline.WriteSuccessMarker(dir); err != nil {
		t.Fatal(err)
	}

	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	tables := []string{"shop.orders"}
	at := base.Add(20 * time.Minute)
	reports, failures, err := reconstruct.ReconstructTablesDetailed(context.Background(), reconstruct.FullTableConfig{
		IndexDSN: dsn, BaselineSrc: root, OutputDir: root, Tables: tables, At: at,
		OutputFormat: reconstruct.OutputFormatParquet, BaselineOverride: map[string]string{"shop.orders": staged},
	})
	if err != nil || len(failures) > 0 {
		t.Fatalf("run: failures=%+v err=%v", failures, err)
	}
	p, _ := published(t, root, "orders", at.Add(time.Second))
	if got, want := readOrders(t, p), []string{"1=A", "2=new"}; !slices.Equal(got, want) {
		t.Fatalf("published %v, want %v (the re-read as it was read)", got, want)
	}

	wantWhy := "waiting for capture to pass the read of shop.orders from " + readAt.UTC().Format(time.RFC3339)
	if !strings.Contains(logs.String(), "level=WARN msg=\""+wantWhy) {
		t.Fatalf("no Warn %q in the log:\n%s", wantWhy, logs.String())
	}
	out := reconstruct.RefreshOutcomes(tables, reports, failures)
	if len(out) != 1 || out[0].Verdict != reconstruct.RefreshVerdictNotCovered || !strings.Contains(out[0].Detail, wantWhy) {
		t.Fatalf("outcome %+v, want %q saying %q", out, reconstruct.RefreshVerdictNotCovered, wantWhy)
	}
	t.Logf("outcome: %s: %s", out[0].Verdict, out[0].Detail)
}
