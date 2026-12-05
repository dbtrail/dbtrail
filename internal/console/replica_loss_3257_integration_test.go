//go:build integration

package console

import (
	"context"
	"errors"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestIntegrationReplicaUnacknowledgedLoss_3257: what STOP REPLICA reads
// from a server's index before it stops it, through the router's way of
// opening it: no loss before capture ever started (no database, no table, no
// row) nor in an index an older build wrote; a loss nobody acknowledged, with
// its detail; none once acknowledged; a loss again when one is stamped after
// that acknowledgement.
func TestIntegrationReplicaUnacknowledgedLoss_3257(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	reg, err := LoadRegistry("")
	if err != nil {
		t.Fatal(err)
	}
	add := func(name, idxDB string) ServerEntry {
		e, err := reg.Add(ServerEntry{Name: name, DSN: testutil.IntegrationDSN(idxDB), SourceDSN: "dbtrail:Src-pass@tcp(db1:3306)/"})
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	never := add("never", dbName+"_missing")
	shop := add("shop", dbName)
	srv, err := New(Config{Listen: "127.0.0.1:0", Registry: reg, LazyIndex: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.cm.CloseAll)
	ctx := context.Background()
	read := func(id string) ReplicaLoss {
		t.Helper()
		l, err := srv.ReplicaUnacknowledgedLoss(ctx, id)
		if err != nil {
			t.Fatalf("ReplicaUnacknowledgedLoss(%s): %v", id, err)
		}
		return l
	}
	if l := read(never.ID); l.Lost {
		t.Errorf("no index database: %+v", l)
	}
	if l := read(shop.ID); l.Lost {
		t.Errorf("no stream_state: %+v", l)
	}
	testutil.InitIndexTables(t, db)
	if l := read(shop.ID); l.Lost {
		t.Errorf("no row: %+v", l)
	}
	testutil.MustExec(t, db, `INSERT INTO stream_state (id, mode, binlog_file, binlog_position, last_checkpoint, server_id)
		VALUES (1, 'position', 'binlog.000042', 4, UTC_TIMESTAMP(), 99)`)
	if l := read(shop.ID); l.Lost {
		t.Errorf("a row with no loss: %+v", l)
	}
	testutil.MustExec(t, db, `UPDATE stream_state SET gap_lost_at = UTC_TIMESTAMP() - INTERVAL 1 HOUR,
		gap_lost_detail = 'events lost between binlog.000003:4 and binlog.000005:4' WHERE id = 1`)
	if l := read(shop.ID); !l.Lost || l.Detail != "events lost between binlog.000003:4 and binlog.000005:4" {
		t.Errorf("a loss nobody acknowledged: %+v", l)
	}
	// The acknowledgement Stop writes (acknowledgeGapLossSQL).
	testutil.MustExec(t, db, `UPDATE stream_state SET gap_acked_at = UTC_TIMESTAMP() WHERE id = 1 AND gap_lost_at IS NOT NULL`)
	if l := read(shop.ID); l.Lost {
		t.Errorf("an acknowledged loss: %+v", l)
	}
	testutil.MustExec(t, db, `UPDATE stream_state SET gap_lost_at = UTC_TIMESTAMP() + INTERVAL 1 MINUTE, gap_lost_detail = NULL WHERE id = 1`)
	if l := read(shop.ID); !l.Lost || l.Detail != "" {
		t.Errorf("a loss after the acknowledgement, with no detail: %+v", l)
	}
	// An index an older build wrote has no loss columns.
	testutil.MustExec(t, db, `ALTER TABLE stream_state DROP COLUMN gap_acked_at`)
	if l := read(shop.ID); l.Lost {
		t.Errorf("an index with no loss columns: %+v", l)
	}
	if _, err := srv.ReplicaUnacknowledgedLoss(ctx, "nope"); !errors.Is(err, ErrReplicaUnknown) {
		t.Errorf("a server this process does not know: %v", err)
	}
}
