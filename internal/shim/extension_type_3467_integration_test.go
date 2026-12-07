//go:build integration

package shim

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3467 in the shim: a row a build before the fix stored for a VillageSQL
// table holds the extension column's bytes as broken text (U+FFFD). Every
// virtual schema refuses it, with the extension-type reason and not a false
// "not in any snapshot", both while the newest snapshot still holds the column
// and after the column was dropped (the row was captured under snapshot 1).
// Adapted from the independent review's tests of PR #3591.
func TestShimRefusesExtensionTypedRows_3467(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Hour)
	addHourlyPartition(t, db, now)
	snapTime := now.Add(time.Minute)
	snapTS := snapTime.Format("2006-01-02 15:04:05")
	testutil.InsertSnapshot(t, db, 1, snapTS, "shop", "items", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, snapTS, "shop", "items", "name", 2, "", "varchar", "YES")
	testutil.InsertSnapshot(t, db, 1, snapTS, "shop", "items", "u", 3, "", "vsql_uuid.uuid", "YES")
	testutil.InsertEvent(t, db, "mysql-bin.000001", 100, 200, now.Add(5*time.Minute).Format("2006-01-02 15:04:05"), nil,
		"shop", "items", 1, "1", nil, nil, []byte("{\"id\":1,\"name\":\"a\",\"u\":\"��No�\"}"))
	// 0.168 recorded the snapshot each row was captured under.
	testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 1")
	baselineDir := writeBaselineSnapshot(t, snapTime, "shop", "items", []baseline.Column{
		{Name: "id", MySQLType: "int", ParquetType: baseline.MysqlToParquetNode("int")},
		{Name: "name", MySQLType: "varchar", ParquetType: baseline.MysqlToParquetNode("varchar")},
	}, [][]string{{"2", "b"}})

	asOf := now.Add(10 * time.Minute)
	queries := map[string]TimeTravelQuery{
		"full-table _flashback": {Type: TypeFlashback, Schema: "shop", Table: "items", AsOf: asOf},
		"single-row _flashback": {Type: TypeFlashback, Schema: "shop", Table: "items", PKColumn: "id", PKValue: "1", AsOf: asOf},
		"full-table _snapshot":  {Type: TypeSnapshot, Schema: "shop", Table: "items", AsOf: asOf},
		"single-row _snapshot":  {Type: TypeSnapshot, Schema: "shop", Table: "items", PKColumn: "id", PKValue: "1", AsOf: asOf},
		"_diff":                 {Type: TypeDiff, Schema: "shop", Table: "items", PKColumn: "id", PKValue: "1", Since: now, Until: now.Add(15 * time.Minute)},
	}
	run := func(phase string) {
		t.Helper()
		h := NewHandlerWithConfig(db, Config{AllowGaps: true, NoArchive: true, IndexDBName: dbName, BaselineDir: baselineDir}, slog.Default())
		h.resolverFn = func() (*metadata.Resolver, error) { return metadata.NewLatestPerTableResolver(db) }
		for name, q := range queries {
			var err error
			switch q.Type {
			case TypeDiff:
				_, err = h.runDiff(q)
			case TypeSnapshot:
				_, err = h.runSnapshot(q)
			default:
				_, err = h.runPointInTime(q)
			}
			if err == nil || !strings.Contains(err.Error(), "server extension defines") {
				t.Errorf("[%s] %s = %v, want the extension-type refusal", phase, name, err)
			}
		}
		// Through the wire: the WHERE check must say why, not that the
		// table is in no snapshot.
		if err := h.UseDB("shop"); err != nil {
			t.Fatal(err)
		}
		_, err := h.HandleQuery("SELECT * FROM _flashback.items AS OF '" + asOf.Format("2006-01-02 15:04:05") + "' WHERE id = 1")
		if err == nil || !strings.Contains(err.Error(), "server extension defines") || strings.Contains(err.Error(), "not present in any indexed snapshot") {
			t.Errorf("[%s] wire _flashback WHERE id = 1 = %v, want the extension-type refusal", phase, err)
		}
	}
	run("newest snapshot holds the column")
	testutil.InsertSnapshot(t, db, 2, now.Add(20*time.Minute).Format("2006-01-02 15:04:05"), "shop", "items", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 2, now.Add(20*time.Minute).Format("2006-01-02 15:04:05"), "shop", "items", "name", 2, "", "varchar", "YES")
	run("after DROP COLUMN, a row captured before it")
}

// #3467: a clean table captured under snapshot 1; an ALTER TABLE adds a UUID
// column and snapshot 2 leaves it out, so nothing more is captured. Every
// virtual schema refuses it with the reason, instead of answering a later
// moment with the rows from before the ALTER. Adapted from the review of #3591.
func TestShimRefusesTableLeftOutNow_3467(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Hour)
	addHourlyPartition(t, db, now)
	ts := func(m int) string { return now.Add(time.Duration(m) * time.Minute).Format("2006-01-02 15:04:05") }
	testutil.InsertSnapshot(t, db, 1, ts(0), "shop", "later", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, ts(0), "shop", "later", "v", 2, "", "int", "YES")
	testutil.InsertEvent(t, db, "mysql-bin.000001", 100, 200, ts(5), nil,
		"shop", "later", 1, "1", nil, nil, []byte(`{"id":1,"v":3}`))
	testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 1")
	testutil.InsertSnapshot(t, db, 2, ts(10), "shop", "other", "id", 1, "PRI", "int", "NO")
	testutil.MustExec(t, db, metadata.DDLSnapshotExclusions)
	testutil.MustExec(t, db, "INSERT INTO snapshot_exclusions (snapshot_id, schema_name, table_name, reason) VALUES (2, 'shop', 'later', 'extension type: column x is vsql_uuid.uuid')")
	baselineDir := writeBaselineSnapshot(t, now.Add(time.Minute), "shop", "later", []baseline.Column{
		{Name: "id", MySQLType: "int", ParquetType: baseline.MysqlToParquetNode("int")},
		{Name: "v", MySQLType: "int", ParquetType: baseline.MysqlToParquetNode("int")},
	}, [][]string{{"2", "4"}})

	// The production resolver: it must carry the newest snapshot's exclusion.
	h := NewHandlerWithConfig(db, Config{AllowGaps: true, NoArchive: true, IndexDBName: dbName, BaselineDir: baselineDir}, slog.Default())
	asOf := now.Add(30 * time.Minute)
	for name, q := range map[string]TimeTravelQuery{
		"full-table _flashback": {Type: TypeFlashback, Schema: "shop", Table: "later", AsOf: asOf},
		"single-row _flashback": {Type: TypeFlashback, Schema: "shop", Table: "later", PKColumn: "id", PKValue: "1", AsOf: asOf},
		"full-table _snapshot":  {Type: TypeSnapshot, Schema: "shop", Table: "later", AsOf: asOf},
		"single-row _snapshot":  {Type: TypeSnapshot, Schema: "shop", Table: "later", PKColumn: "id", PKValue: "1", AsOf: asOf},
		"_diff":                 {Type: TypeDiff, Schema: "shop", Table: "later", PKColumn: "id", PKValue: "1", Since: now, Until: asOf},
	} {
		var err error
		switch q.Type {
		case TypeDiff:
			_, err = h.runDiff(q)
		case TypeSnapshot:
			_, err = h.runSnapshot(q)
		default:
			_, err = h.runPointInTime(q)
		}
		if err == nil || !strings.Contains(err.Error(), "column x is vsql_uuid.uuid") {
			t.Errorf("%s = %v, want the extension-type refusal", name, err)
		}
	}
}
