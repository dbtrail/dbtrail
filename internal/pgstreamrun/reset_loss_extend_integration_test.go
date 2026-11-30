//go:build integration

package pgstreamrun

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The conditions of extendResetLossSQL, on a real index: the newest row, a
// reset's, while stream_state still has the reset's shape.
func TestIntegrationExtendResetLoss_onlyTheStartAfterAReset(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	for _, c := range []struct {
		name       string
		detail     string
		pos        int
		checkpoint string // offset from the row's end, in seconds
		later      bool   // a newer row after the reset's
		want       bool
	}{
		{"the start after a reset extends it", ResetLossDetailPrefix + ": was LSN 0/1", 0, "0", false, true},
		{"a saved position is a resume, not that start", ResetLossDetailPrefix + ": was LSN 0/1", 99, "0", false, false},
		{"a checkpoint after the reset means capture ran since", ResetLossDetailPrefix + ": was LSN 0/1", 0, "600", false, false},
		{"another kind of loss is not extended", "replication slot invalidated (wal_status=lost)", 0, "0", false, false},
		{"only the newest row", ResetLossDetailPrefix + ": was LSN 0/1", 0, "0", true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, _ := testutil.CreateTestDB(t)
			if err := indexer.CreateIndexTables(ctx, db, 4, false, nil); err != nil {
				t.Fatal(err)
			}
			testutil.MustExec(t, db, `INSERT INTO capture_losses (lost_from, lost_at, detected_at, detail, incident_key)
				VALUES (UTC_TIMESTAMP() - INTERVAL 2 HOUR, UTC_TIMESTAMP() - INTERVAL 1 HOUR, UTC_TIMESTAMP() - INTERVAL 1 HOUR, ?, SHA2(?, 256))`, c.detail, c.detail)
			if c.later {
				testutil.MustExec(t, db, `INSERT INTO capture_losses (lost_from, lost_at, detected_at, detail, incident_key)
					VALUES (UTC_TIMESTAMP() - INTERVAL 1 HOUR, UTC_TIMESTAMP() - INTERVAL 1 HOUR, UTC_TIMESTAMP() - INTERVAL 1 HOUR, 'later', SHA2('later', 256))`)
			}
			testutil.MustExec(t, db, fmt.Sprintf(`INSERT INTO stream_state (id, mode, flavor, binlog_position, server_id, last_checkpoint)
				VALUES (1, 'gtid', 'postgres', %d, 5, UTC_TIMESTAMP() - INTERVAL 1 HOUR + INTERVAL %s SECOND)`, c.pos, c.checkpoint))

			if err := extendResetLoss(ctx, db); err != nil {
				t.Fatal(err)
			}

			var age int64
			if err := db.QueryRow("SELECT TIMESTAMPDIFF(SECOND, lost_at, UTC_TIMESTAMP()) FROM capture_losses WHERE detail = ?", c.detail).Scan(&age); err != nil {
				t.Fatal(err)
			}
			if extended := age < 60; extended != c.want {
				t.Fatalf("row ends %ds ago; extended = %v, want %v", age, extended, c.want)
			}
		})
	}
}

// resetPGSetup builds a source table and publication (no slot) and an index
// left as bintrail-pg reset leaves it an hour ago, with the reset's loss row.
func resetPGSetup(t *testing.T, slot, pub, tbl string) (pgDSN, repl, dbName string, indexDB *sql.DB, pg *pgx.Conn, detail string) {
	t.Helper()
	pgDSN = testutil.SkipIfNoPostgres(t)
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	repl = pgDSN + "?replication=database"
	if strings.Contains(pgDSN, "?") {
		repl = pgDSN + "&replication=database"
	}
	indexDB, dbName = testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, indexDB, 4, false, nil); err != nil {
		t.Fatal(err)
	}
	pg, err := pgx.Connect(ctx, pgDSN)
	if err != nil {
		t.Fatalf("connect PG: %v", err)
	}
	t.Cleanup(func() { pg.Close(context.Background()) })
	dropAll := func() {
		bg := context.Background()
		_, _ = pg.Exec(bg, "DROP PUBLICATION IF EXISTS "+pub)
		_, _ = pg.Exec(bg, "DROP TABLE IF EXISTS "+tbl)
		for range 50 {
			_, _ = pg.Exec(bg, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active", slot)
			var n int
			if err := pg.QueryRow(bg, "SELECT COUNT(*) FROM pg_replication_slots WHERE slot_name = $1", slot).Scan(&n); err != nil || n == 0 {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	dropAll()
	t.Cleanup(dropAll)
	for _, q := range []string{
		fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text)", tbl),
		fmt.Sprintf("ALTER TABLE %s REPLICA IDENTITY FULL", tbl),
		fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pub, tbl),
	} {
		if _, err := pg.Exec(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	detail = ResetLossDetailPrefix + ": was LSN 0/1A2B3C4"
	testutil.MustExec(t, indexDB, `INSERT INTO capture_losses (lost_from, lost_at, detected_at, detail, incident_key)
		VALUES (UTC_TIMESTAMP() - INTERVAL 2 HOUR, UTC_TIMESTAMP() - INTERVAL 1 HOUR, UTC_TIMESTAMP() - INTERVAL 1 HOUR, ?, SHA2(?, 256))`, detail, detail)
	testutil.MustExec(t, indexDB, `INSERT INTO stream_state (id, mode, flavor, binlog_position, server_id, last_checkpoint)
		VALUES (1, 'gtid', 'postgres', 0, 4242, UTC_TIMESTAMP() - INTERVAL 1 HOUR)`)
	return pgDSN, repl, dbName, indexDB, pg, detail
}

// The wiring: a capture started on an index a bintrail-pg reset left extends
// the reset's loss to that start, so a snapshot read between the reset and the
// new slot is not taken for complete.
func TestIntegrationPGStartAfterResetExtendsTheLoss(t *testing.T) {
	ctx := context.Background()
	const slot, pub, tbl = "bintrail_lossrec_reset", "bintrail_lossrec_reset_pub", "lossrec_reset_t"
	pgDSN, repl, dbName, indexDB, pg, detail := resetPGSetup(t, slot, pub, tbl)
	// After the slot exists and before replication starts: wait two seconds
	// and note the time. The extension made before the run started is older
	// than this; only the one made once replication started is not.
	var slotReady time.Time
	restore := pgcapture.SetBeforeStartReplicationForTest(func() {
		time.Sleep(2 * time.Second)
		slotReady = time.Now().UTC().Truncate(time.Second)
	})
	t.Cleanup(restore)

	runCtx, cancel := context.WithCancel(ctx)
	runErr := make(chan error, 1)
	go func() {
		runErr <- One(runCtx, Config{
			IndexDSN: testutil.BaseDSN() + "/" + dbName, ReplDSN: repl, QueryDSN: pgDSN,
			SlotName: slot, Publication: pub, ServerID: 4242, Tables: "public." + tbl,
			BatchSize: 100, Checkpoint: 200 * time.Millisecond,
		})
	}()
	waitCaughtUp(t, "capture attached", 30*time.Second, func() bool {
		var active bool
		return pg.QueryRow(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&active) == nil && active
	})
	cancel()
	if err := <-runErr; err != nil {
		t.Errorf("One: %v", err)
	}
	var lostAt time.Time
	if err := indexDB.QueryRow("SELECT lost_at FROM capture_losses WHERE detail = ?", detail).Scan(&lostAt); err != nil {
		t.Fatal(err)
	}
	if slotReady.IsZero() {
		t.Fatal("setup: the hook before replication never ran")
	}
	if lostAt.Before(slotReady) {
		t.Fatalf("the reset's loss ends at %v, before the new slot was ready at %v: changes committed between the run's start and the slot are outside it", lostAt, slotReady)
	}
}

// An extension that fails fails the run, before or after replication
// started: going on would leave the changes since the reset outside every
// loss on record.
func TestIntegrationPGResetExtensionFailureFailsTheRun(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	indexDB, dbName := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, indexDB, 4, false, nil); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("lock wait timeout")
	prev := extendResetLoss
	extendResetLoss = func(context.Context, *sql.DB) error { return boom }
	t.Cleanup(func() { extendResetLoss = prev })
	// The source is never dialed: the run fails before.
	err := One(ctx, Config{
		IndexDSN: testutil.BaseDSN() + "/" + dbName, ReplDSN: "postgres://127.0.0.1:1/x?replication=database", QueryDSN: "postgres://127.0.0.1:1/x",
		SlotName: "s", Publication: "p", ServerID: 4243, BatchSize: 100, Checkpoint: time.Second,
	})
	if !errors.Is(err, boom) {
		t.Fatalf("One = %v, want the extension's failure", err)
	}
	// After replication started: the hook returns it, and the capturer fails
	// the run on it.
	if err := afterStartedHook(true, indexDB)(ctx); !errors.Is(err, boom) {
		t.Fatalf("afterStartedHook = %v, want the extension's failure", err)
	}
	if afterStartedHook(false, indexDB) != nil {
		t.Fatal("a resume must not extend a reset's loss")
	}
}

// The capturer fails the run when the extension made once replication started
// fails: nothing is captured past a reset's loss that does not cover it.
func TestIntegrationPGResetExtensionAfterStartFailsTheRun(t *testing.T) {
	const slot, pub, tbl = "bintrail_lossrec_reset2", "bintrail_lossrec_reset2_pub", "lossrec_reset2_t"
	pgDSN, repl, dbName, _, _, _ := resetPGSetup(t, slot, pub, tbl)
	boom := errors.New("lock wait timeout")
	prev := extendResetLoss
	var calls int
	extendResetLoss = func(ctx context.Context, db *sql.DB) error {
		calls++
		if calls == 1 {
			return prev(ctx, db)
		}
		return boom
	}
	t.Cleanup(func() { extendResetLoss = prev })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	err := One(ctx, Config{
		IndexDSN: testutil.BaseDSN() + "/" + dbName, ReplDSN: repl, QueryDSN: pgDSN,
		SlotName: slot, Publication: pub, ServerID: 4242, Tables: "public." + tbl,
		BatchSize: 100, Checkpoint: 200 * time.Millisecond,
	})
	if !errors.Is(err, boom) {
		t.Fatalf("One = %v after %d extensions, want the second one's failure", err, calls)
	}
}
