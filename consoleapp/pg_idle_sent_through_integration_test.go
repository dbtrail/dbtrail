//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A source with no write since its snapshot, end to end with a real
// capture: the server is added, capture starts, a full read is taken, and
// nothing is written after. The PostgreSQL port answers a statement on that
// copy with no "cannot all be laid over" note only when the capture shows
// it read the source past the snapshot's position (the console's
// nothingCapturedSince): this pins that a quiet capture does show it, from
// the walsender's keepalives alone, within a few checkpoints.
func TestIntegrationPGIdleCaptureReachesTheSnapshot(t *testing.T) {
	const (
		table = "pgidle_orders"
		slot  = "bintrail_pgidle_slot"
		pub   = "bintrail_pgidle_pub"
	)
	testutil.SkipIfNoMySQL(t)
	baseDSN := testutil.SkipIfNoPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)

	_, source, exec1 := pgTestSource(t, ctx, table, slot, pub, "id int PRIMARY KEY, status text")
	// Rows from before capture: never captured, in the full read.
	exec1("INSERT INTO " + table + " VALUES (1, 'new'), (2, 'paid')")

	mon, bootDSN := pgTestMonitor(t, ctx, 200*time.Millisecond)
	_, reg, sup := newScheduleFixture(t, true)
	snapshots := t.TempDir()
	e, err := reg.Add(console.ServerEntry{
		Name: "pg-idle", Flavor: console.FlavorPostgres,
		SourceDSN: baseDSN, SourceSlot: slot, SourcePublication: pub,
		Schemas: "public", BaselineDir: snapshots,
	})
	if err != nil {
		t.Fatalf("add the server: %v", err)
	}
	if e.DSN, err = mon.DeriveIndexDSN(e.ID); err != nil {
		t.Fatal(err)
	}
	if err := reg.Update(e); err != nil {
		t.Fatalf("save the index connection: %v", err)
	}
	pgTestStart(t, ctx, mon, bootDSN, source, e)

	if err := sup.Trigger(console.BaselineRequestFor(e)); err != nil {
		t.Fatalf("start the full read: %v", err)
	}
	pgTestWait(t, "the full read", 2*time.Minute, func() (bool, string) {
		st := sup.Status(e.ID)
		if st.State == "failed" {
			t.Fatalf("the full read failed: %s", st.LastError)
		}
		return st.State == "succeeded", st.State
	})
	dirs := pgUpdSnapshots(t, snapshots)
	if len(dirs) != 1 {
		t.Fatalf("want one snapshot, got %v", dirs)
	}
	md, err := baseline.ReadParquetMetadata(filepath.Join(snapshots, dirs[0], "public", table+".parquet"))
	if err != nil {
		t.Fatal(err)
	}
	if md.LSN == 0 {
		t.Fatalf("the full read records no LSN: %+v", md)
	}

	idx, err := sql.Open("mysql", e.DSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = idx.Close() })

	// What the index records of the capture, for the reader of a failure:
	// whether a row is there at all, and what it holds.
	t.Cleanup(func() {
		var flavor, sentAt, last sql.NullString
		var pos, sent sql.NullInt64
		err := idx.QueryRow(`SELECT flavor, binlog_position, pg_sent_through_lsn, CAST(pg_sent_through_at AS CHAR), CAST(last_checkpoint AS CHAR) FROM stream_state WHERE id = 1`).
			Scan(&flavor, &pos, &sent, &sentAt, &last)
		t.Logf("stream_state: err=%v flavor=%v binlog_position=%v pg_sent_through_lsn=%v pg_sent_through_at=%v last_checkpoint=%v",
			err, flavor, pos, sent, sentAt, last)
	})
	// No write. The capture has carried no transaction, so it records no
	// checkpoint event (the tails' keeper reads nothing), and the index
	// holds no change.
	pgTestWait(t, "capture to show it read the source past the snapshot", 60*time.Second, func() (bool, string) {
		sent, ok, err := reconstruct.PGSentThrough(ctx, idx)
		if err != nil {
			return false, err.Error()
		}
		seen := fmt.Sprintf("sent_through=%s (recorded %v) floor=%s anchor=%s",
			reconstruct.PGLSNText(sent), ok, reconstruct.PGLSNText(md.LSN), reconstruct.PGLSNText(md.PGAnchorLSN))
		t.Log(seen)
		return ok && sent >= md.LSN && sent >= md.PGAnchorLSN, seen
	})
	if _, _, ok, err := reconstruct.PGCheckpoint(ctx, idx); err != nil || ok {
		t.Errorf("a capture that carried no transaction records a checkpoint event (ok=%v err=%v): this is not the quiet case", ok, err)
	}
	var events int
	if err := idx.QueryRowContext(ctx, "SELECT COUNT(*) FROM binlog_events").Scan(&events); err != nil || events != 0 {
		t.Errorf("the index holds %d changes (err %v), want none", events, err)
	}
}
