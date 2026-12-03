//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"testing"

	"github.com/dbtrail/dbtrail/internal/pgbaseline"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A full read that makes the replication slot records in the server's index
// where the loss ends (#3469).
func TestIntegrationExecutePG_slotCreatedIsRecorded_3469(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	db, name := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	testutil.MustExec(t, db, `INSERT INTO stream_state (id, mode, flavor, server_id, last_checkpoint, binlog_position) VALUES (1, 'gtid', 'postgres', 1, UTC_TIMESTAMP(), 100)`)
	prevRun, prevW := pgBaselineRun, snapshotWriterIDFunc
	t.Cleanup(func() { pgBaselineRun, snapshotWriterIDFunc = prevRun, prevW })
	snapshotWriterIDFunc = func(string) (string, error) { return "w", nil }
	pgBaselineRun = func(_ context.Context, cfg pgbaseline.Config) (pgbaseline.Stats, error) {
		if cfg.OnSlotCreated == nil {
			t.Fatal("executePG runs the read without OnSlotCreated")
		}
		cfg.OnSlotCreated(200)
		return pgbaseline.Stats{}, context.Canceled
	}
	req := pgFullReadRequest(t.TempDir(), "")
	req.IndexDSN, req.Slot = testutil.BaseDSN()+"/"+name, "s3469"
	_, _ = pgSupervisor(t).executePG(req)
	var at sql.NullTime
	var from sql.NullInt64
	if err := db.QueryRow("SELECT gap_lost_at, pg_slot_from_lsn FROM stream_state WHERE id = 1").Scan(&at, &from); err != nil {
		t.Fatal(err)
	}
	if !at.Valid || from.Int64 != 200 {
		t.Errorf("gap_lost_at %v, pg_slot_from_lsn %v; want a loss and 200", at, from)
	}

	// An index that cannot be reached does not stop the read.
	ran := false
	pgBaselineRun = func(_ context.Context, cfg pgbaseline.Config) (pgbaseline.Stats, error) {
		cfg.OnSlotCreated(300)
		ran = true
		return pgbaseline.Stats{}, context.Canceled
	}
	req.IndexDSN = "root:wrong@tcp(127.0.0.1:1)/nothing"
	_, _ = pgSupervisor(t).executePG(req)
	if !ran {
		t.Error("the read did not go on")
	}
}
