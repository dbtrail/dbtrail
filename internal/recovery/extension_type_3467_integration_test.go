//go:build integration

package recovery

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3467: a table with a column of a type a server extension defines has no
// value DBTrail can write back, and an event a build before the fix stored
// for it holds broken bytes as text. Recovery refuses before writing a byte,
// in each way the index can say so, and the other tables recover as before.
func TestGenerateSQL_refusesExtensionTypedTables_3467(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	testutil.MustExec(t, db, metadata.DDLSnapshotExclusions)

	// Snapshot 1, as 0.168.0 wrote it: the table with its extension column.
	testutil.InsertSnapshot(t, db, 1, "2026-12-07 10:00:00", "shop", "items", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, "2026-12-07 10:00:00", "shop", "items", "u", 2, "", "vsql_uuid.uuid", "YES")
	testutil.InsertSnapshot(t, db, 1, "2026-12-07 10:00:00", "shop", "orders", "id", 1, "PRI", "int", "NO")
	// The bytes 0.168.0 stored for u: U+FFFD where the UUID was not UTF-8.
	testutil.InsertEvent(t, db, "binlog.000001", 100, 200, "2026-12-07 11:00:00", nil,
		"shop", "items", 1, "1", nil, nil, []byte(`{"id":1,"u":"����No��"}`))
	testutil.InsertEvent(t, db, "binlog.000001", 300, 400, "2026-12-07 11:00:01", nil,
		"shop", "orders", 1, "7", nil, nil, []byte(`{"id":7}`))
	testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 1")

	recoverTable := func(t *testing.T, table string) (string, error) {
		t.Helper()
		latest, err := metadata.NewResolver(db, 0)
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		_, err = New(db, latest).GenerateSQL(context.Background(), query.Options{Schema: "shop", Table: table, Limit: 100}, &buf)
		return buf.String(), err
	}
	wantRefused := func(t *testing.T, step string) {
		t.Helper()
		out, err := recoverTable(t, "items")
		if !errors.Is(err, metadata.ErrExtensionType) {
			t.Fatalf("%s: recover of shop.items = %v, want the extension-type refusal", step, err)
		}
		if !strings.Contains(err.Error(), "column u is vsql_uuid.uuid") {
			t.Errorf("%s: refusal does not name the column and type: %v", step, err)
		}
		if out != "" {
			t.Errorf("%s: wrote before refusing:\n%s", step, out)
		}
		if out, err := recoverTable(t, "orders"); err != nil || !strings.Contains(out, "DELETE FROM `shop`.`orders`") {
			t.Errorf("%s: shop.orders must recover as before: %v\n%s", step, err, out)
		}
	}

	// An index upgraded from 0.168.0: the newest snapshot still holds the column.
	wantRefused(t, "legacy snapshot")

	// The next snapshot leaves the table out and records why.
	testutil.InsertSnapshot(t, db, 2, "2026-12-07 12:00:00", "shop", "orders", "id", 1, "PRI", "int", "NO")
	testutil.MustExec(t, db, "INSERT INTO snapshot_exclusions (snapshot_id, schema_name, table_name, reason) VALUES (2, 'shop', 'items', 'extension type: column u is vsql_uuid.uuid')")
	wantRefused(t, "table left out")

	// The column dropped later: the newest snapshot holds a clean table, but
	// the event was captured under snapshot 1, so its bytes are still broken.
	testutil.InsertSnapshot(t, db, 3, "2026-12-07 13:00:00", "shop", "items", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 3, "2026-12-07 13:00:00", "shop", "orders", "id", 1, "PRI", "int", "NO")
	wantRefused(t, "column dropped since")

	// A row captured after the drop, under the clean snapshot: recovered.
	testutil.MustExec(t, db, "DELETE FROM binlog_events WHERE table_name = 'items'")
	testutil.InsertEvent(t, db, "binlog.000002", 100, 200, "2026-12-07 14:00:00", nil,
		"shop", "items", 1, "2", nil, nil, []byte(`{"id":2}`))
	testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 3 WHERE table_name = 'items'")
	if out, err := recoverTable(t, "items"); err != nil || !strings.Contains(out, "DELETE FROM `shop`.`items`") {
		t.Errorf("a row captured with no extension column must recover: %v\n%s", err, out)
	}
}

// The loader of a snapshot 0.168.0 wrote leaves the table out with the reason,
// so capture upgraded onto it skips the table instead of corrupting it.
func TestNewResolver_leavesOutLegacyExtensionTyped_3467(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	testutil.InsertSnapshot(t, db, 1, "2026-12-07 10:00:00", "shop", "ukeys", "k", 1, "PRI", "vsql_uuid.uuid", "NO")
	testutil.InsertSnapshot(t, db, 1, "2026-12-07 10:00:00", "shop", "orders", "id", 1, "PRI", "int", "NO")
	for _, load := range []struct {
		name string
		fn   func() (*metadata.Resolver, error)
	}{
		{"NewResolver", func() (*metadata.Resolver, error) { return metadata.NewResolver(db, 0) }},
		{"NewLatestPerTableResolver", func() (*metadata.Resolver, error) { return metadata.NewLatestPerTableResolver(db) }},
	} {
		r, err := load.fn()
		if err != nil {
			t.Fatalf("%s: %v", load.name, err)
		}
		if _, err := r.Resolve("shop", "orders"); err != nil {
			t.Errorf("%s: shop.orders: %v", load.name, err)
		}
		reason, ok := r.ExclusionReason("shop", "ukeys")
		if !ok || reason != "extension type: column k is vsql_uuid.uuid" {
			t.Errorf("%s: ExclusionReason(shop.ukeys) = %q, %v", load.name, reason, ok)
		}
	}
}
