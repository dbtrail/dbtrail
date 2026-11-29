//go:build integration

package console

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestIntegrationReplicaCheckpoint_3257: a server's checkpoint as SHOW
// REPLICA STATUS reads it from its index, through the router's way of
// opening it (lazily, from its registry entry): before capture ever started
// (no database, no table, no row), in position and GTID mode, caught up and
// behind, and from an index an older build wrote.
func TestIntegrationReplicaCheckpoint_3257(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	reg, err := LoadRegistry("")
	if err != nil {
		t.Fatal(err)
	}
	add := func(name, idxDB string) ServerEntry {
		e, err := reg.Add(ServerEntry{Name: name, DSN: testutil.IntegrationDSN(idxDB), SourceDSN: "dbtrail:Src-pass@tcp(db1:3306)/", SSLMode: "verify-ca", SSLCA: "/etc/ca.pem"})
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
	read := func(id string) ReplicaCheckpoint {
		t.Helper()
		cp, err := srv.ReplicaCheckpoint(ctx, id)
		if err != nil {
			t.Fatalf("ReplicaCheckpoint(%s): %v", id, err)
		}
		return cp
	}

	// Never started: its index database is not there (1049).
	if cp := read(never.ID); cp.Saved {
		t.Errorf("no index database: %+v, want no checkpoint", cp)
	}
	// The database without capture's tables (1146), then the table empty.
	if cp := read(shop.ID); cp.Saved {
		t.Errorf("no stream_state table: %+v, want no checkpoint", cp)
	}
	testutil.InitIndexTables(t, db)
	if cp := read(shop.ID); cp.Saved {
		t.Errorf("an empty stream_state: %+v, want no checkpoint", cp)
	}

	// Position mode, idle source caught up 7 seconds ago: 0 behind.
	testutil.MustExec(t, db, `INSERT INTO stream_state
		(id, mode, binlog_file, binlog_position, gtid_set, last_checkpoint, server_id, source_identity, binlog_file_identity, caught_up_at)
		VALUES (1, 'position', 'binlog.000042', 1234, 'ignored-in-position-mode', UTC_TIMESTAMP(), 99,
		        '3e11fa47-71ca-11e1-9e33-c80aa9429562', 'fde:1732900000:12', UTC_TIMESTAMP(6) - INTERVAL 7 SECOND)`)
	cp := read(shop.ID)
	if !cp.Saved || cp.Mode != "position" || cp.BinlogFile != "binlog.000042" || cp.BinlogPos != 1234 || cp.GTIDSet != "" ||
		cp.SourceIdentity != "3e11fa47-71ca-11e1-9e33-c80aa9429562" || cp.SourceServerID != 12 || !cp.BehindKnown || cp.Behind != 0 {
		t.Errorf("caught up: %+v", cp)
	}
	if ssl, ok := srv.ReplicaSourceSSL(shop.ID); !ok || ssl.Mode != "verify-ca" || ssl.CA != "/etc/ca.pem" {
		t.Errorf("ReplicaSourceSSL = %+v %v", ssl, ok)
	}

	// GTID mode, behind: the newest indexed event is ten minutes old and the
	// last caught-up stamp an hour old.
	newest := time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Second)
	testutil.MustExec(t, db, `INSERT INTO binlog_events
		(binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values, row_after)
		VALUES ('binlog.000042', 100, 200, ?, 'shop', 'orders', 1, '1', '{"id":1}')`, newest)
	testutil.MustExec(t, db, `UPDATE stream_state SET mode = 'gtid', gtid_set = '3e11fa47-71ca-11e1-9e33-c80aa9429562:1-77',
		caught_up_at = UTC_TIMESTAMP(6) - INTERVAL 1 HOUR`)
	cp = read(shop.ID)
	if cp.Mode != "gtid" || cp.GTIDSet != "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-77" || !cp.BehindKnown ||
		cp.Behind < 10*time.Minute-5*time.Second || cp.Behind > 10*time.Minute+30*time.Second {
		t.Errorf("behind: %+v, want about 10 minutes", cp)
	}
	// Nothing indexed and no recent stamp: the distance is unknown.
	testutil.MustExec(t, db, `DELETE FROM binlog_events`)
	if cp := read(shop.ID); cp.BehindKnown {
		t.Errorf("nothing indexed, an old stamp: %+v, want the distance unknown", cp)
	}

	// An index an older build wrote: no identity columns, no stamp.
	testutil.MustExec(t, db, `ALTER TABLE stream_state DROP COLUMN source_identity, DROP COLUMN binlog_file_identity, DROP COLUMN caught_up_at`)
	if cp := read(shop.ID); !cp.Saved || cp.SourceIdentity != "" || cp.SourceServerID != 0 || cp.BinlogPos != 1234 {
		t.Errorf("an older index: %+v", cp)
	}

	// A server this process's copy of the registry does not have.
	if _, err := srv.ReplicaCheckpoint(ctx, "nope"); !errors.Is(err, ErrReplicaUnknown) {
		t.Errorf("an unknown server: %v, want ErrReplicaUnknown", err)
	}
	// An index that cannot be read: an error without its password.
	bad, err := reg.Add(ServerEntry{Name: "bad", DSN: "root:Idx-secret@tcp(127.0.0.1:1)/idx", SourceDSN: "dbtrail:Src-pass@tcp(db1:3306)/"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.ReplicaCheckpoint(ctx, bad.ID); err == nil || strings.Contains(err.Error(), "Idx-secret") || strings.Contains(err.Error(), "Src-pass") {
		t.Errorf("an index that does not answer: %v; want an error without a password", err)
	}
}
