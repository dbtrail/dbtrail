//go:build integration

package console

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3757 against a real index: a copy whose footer holds no foreign key, while
// capture's record of the source (schema_snapshots + fk_constraints, written
// at every DDL) names the table as the child of a cascading key. The copy
// must not answer for it: the source changes its rows with no event of their
// own.

// snapshotFK records schema snapshot id, holding table schema.table, and its
// foreign key with the given delete rule ("" leaves no key: the snapshot
// still exists, with no foreign key of the table).
func snapshotFK(t *testing.T, r *unchangedRig, id int, schema, table, deleteRule string) {
	t.Helper()
	snapshotFKRules(t, r, id, schema, table, deleteRule, "RESTRICT")
}

// snapshotFKRules is snapshotFK with the update rule too.
func snapshotFKRules(t *testing.T, r *unchangedRig, id int, schema, table, deleteRule, updateRule string) {
	t.Helper()
	testutil.MustExec(t, r.db, `INSERT INTO schema_snapshots (snapshot_id, snapshot_time, schema_name, table_name, column_name, ordinal_position, column_key, data_type, is_nullable)
		VALUES (?, UTC_TIMESTAMP(), ?, ?, 'id', 1, 'PRI', 'int', 'NO')`, id, schema, table)
	if deleteRule == "" {
		return
	}
	testutil.MustExec(t, r.db, `INSERT INTO fk_constraints (snapshot_id, constraint_name, schema_name, table_name, column_name, ordinal_position,
		referenced_schema_name, referenced_table_name, referenced_column_name, delete_rule, update_rule)
		VALUES (?, 'fk_parent', ?, ?, 'id', 1, 'shop', 'parent', 'id', ?, ?)`, id, schema, table, deleteRule, updateRule)
}

const cascadeWords = "has a foreign key that changes its rows when another table changes"

func TestIntegrationCopyUnchanged_cascadeAddedAfterTheSnapshot_3757(t *testing.T) {
	t.Run("the newest record names the table as a cascading child", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		r.wantUnchanged(tb)
		snapshotFK(t, r, 1, "shop", tb.Table, "CASCADE")
		r.wantNot("shop."+tb.Table+" "+cascadeWords, tb)
		// Also among other tables, whichever comes first.
		other := r.table(nil)
		r.wantNot(cascadeWords, other, tb)
	})
	t.Run("SET NULL changes the child's rows too", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "shop", tb.Table, "SET NULL")
		r.wantNot(cascadeWords, tb)
	})
	t.Run("a key dropped since: the newest record decides", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "shop", tb.Table, "CASCADE")
		r.wantNot(cascadeWords, tb)
		snapshotFK(t, r, 2, "shop", tb.Table, "")
		r.wantUnchanged(tb)
	})
	t.Run("ON UPDATE CASCADE alone changes the child's rows too", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFKRules(t, r, 1, "shop", tb.Table, "RESTRICT", "CASCADE")
		r.wantNot(cascadeWords, tb)
	})
	t.Run("a stale key of a schema in a snapshot newest for another one", func(t *testing.T) {
		// Snapshot 1 read both schemas and shop.t had the key; snapshot 2
		// read shop again after the key was dropped. Snapshot 1 is still
		// other's newest, so it is read, and its shop row must not count.
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "shop", tb.Table, "CASCADE")
		snapshotFK(t, r, 1, "other", "x", "")
		snapshotFK(t, r, 2, "shop", tb.Table, "")
		r.wantUnchanged(tb)
	})
	t.Run("a key that restricts changes nothing in the child", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "shop", tb.Table, "RESTRICT")
		r.wantUnchanged(tb)
	})
	t.Run("rules left empty by an older snapshot", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "shop", tb.Table, "CASCADE")
		testutil.MustExec(t, r.db, "UPDATE fk_constraints SET delete_rule = '', update_rule = ''")
		r.wantUnchanged(tb)
	})
	t.Run("the key of another table", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "shop", tb.Table+"_child", "CASCADE")
		snapshotFK(t, r, 1, "other", tb.Table, "CASCADE")
		r.wantUnchanged(tb)
	})
	t.Run("the index wrote the name in another case", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "SHOP", strings.ToUpper(tb.Table), "CASCADE")
		r.wantNot(cascadeWords, tb)
	})
	t.Run("an index older than fk_constraints", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "shop", tb.Table, "")
		testutil.MustExec(t, r.db, "DROP TABLE fk_constraints")
		r.wantUnchanged(tb)
	})
	t.Run("a newer snapshot of another schema only does not hide the key", func(t *testing.T) {
		// bintrail snapshot --schemas other, after capture's own.
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "shop", tb.Table, "CASCADE")
		snapshotFK(t, r, 2, "other", "x", "")
		r.wantNot(cascadeWords, tb)
	})
	t.Run("every key dropped: a snapshot with no foreign key row decides", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "shop", tb.Table, "CASCADE")
		snapshotFK(t, r, 2, "shop", tb.Table+"_other", "")
		r.wantUnchanged(tb)
	})
	t.Run("an fk_constraints older than its rule columns", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "shop", tb.Table, "CASCADE")
		testutil.MustExec(t, r.db, "ALTER TABLE fk_constraints DROP COLUMN delete_rule, DROP COLUMN update_rule")
		r.wantUnchanged(tb)
	})
	t.Run("a newer snapshot after the remembered one is read again", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		snapshotFK(t, r, 1, "shop", tb.Table, "")
		r.wantUnchanged(tb)
		snapshotFK(t, r, 2, "shop", tb.Table, "CASCADE")
		r.wantNot(cascadeWords, tb)
	})
}

// The tail: Start refuses a table capture's record names as a cascading
// child, and Broken breaks a tail built before the key appeared.
func TestIntegrationTailSource_cascadeAddedAfterTheSnapshot_3757(t *testing.T) {
	ctx := context.Background()
	r, _ := newTailRig(t)
	x := newIndexTailSource(r.s, r.b).capturing(nil)
	tb := r.table(nil)

	if _, why, err := x.Start(ctx, tb); err != nil || why != "" {
		t.Fatalf("Start before the key = %q, %v; want a tail", why, err)
	}
	if broken, err := x.Broken(ctx, nil); err != nil || len(broken) != 0 {
		t.Fatalf("Broken with no table = %v, %v", broken, err)
	}
	broken, err := x.Broken(ctx, []views.BaselineTable{tb})
	if err != nil || broken[tailKey(tb.Schema, tb.Table)] != "" {
		t.Fatalf("Broken before the key = %v, %v; want unbroken", broken, err)
	}

	snapshotFK(t, r, 1, "shop", tb.Table, "CASCADE")
	if _, why, err := x.Start(ctx, tb); err != nil || !strings.Contains(why, cascadeWords) {
		t.Errorf("Start after the key = %q, %v; want a refusal saying %q", why, err, cascadeWords)
	}
	broken, err = x.Broken(ctx, []views.BaselineTable{tb})
	if err != nil || !strings.Contains(broken[tailKey(tb.Schema, tb.Table)], cascadeWords) {
		t.Errorf("Broken after the key = %v, %v; want the tail broken saying %q", broken, err, cascadeWords)
	}
}

// The reader itself: its schemas filter and its "cannot say", and that its
// first read is one probe per table of the index, not a scan of every
// snapshot row.
func TestIntegrationNewestCascadeEdges_3757(t *testing.T) {
	ctx := context.Background()
	r := newUnchangedRig(t)
	snapshotFK(t, r, 1, "shop", "items", "CASCADE")
	snapshotFK(t, r, 1, "other", "lines", "CASCADE")
	edges, known, err := metadata.NewestCascadeEdges(ctx, r.db, []string{"SHOP"})
	if err != nil || !known || len(edges) != 1 || edges[0].Schema != "shop" || edges[0].Table != "items" {
		t.Fatalf("schemas [SHOP] = %+v, %v, %v; want only shop.items, known", edges, known, err)
	}
	if edges, known, err := metadata.NewestCascadeEdges(ctx, r.db, nil); err != nil || !known || len(edges) != 2 {
		t.Fatalf("every schema = %+v, %v, %v; want both keys", edges, known, err)
	}
	if edges, known, err := metadata.NewestCascadeEdges(ctx, r.db, []string{"absent"}); err != nil || known || len(edges) != 0 {
		t.Fatalf("a schema no snapshot holds = %+v, %v, %v; want unknown", edges, known, err)
	}
	// A table of the size it reaches: 300 snapshots of 100 columns. On a
	// handful of rows the optimizer scans whatever index is smaller.
	testutil.MustExec(t, r.db, `INSERT INTO schema_snapshots (snapshot_id, snapshot_time, schema_name, table_name, column_name, ordinal_position, column_key, data_type, is_nullable)
		WITH d(x) AS (SELECT 0 UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
			UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9),
		n(i) AS (SELECT a.x + 10*b.x + 100*c.x + 1000*e.x + 10000*f.x FROM d a, d b, d c, d e, d f WHERE f.x < 3)
		SELECT 10 + i DIV 100, UTC_TIMESTAMP(), 'big', CONCAT('t', i MOD 10), CONCAT('c', i MOD 100), i MOD 100, '', 'int', 'YES' FROM n`)
	testutil.MustExec(t, r.db, "ANALYZE TABLE schema_snapshots")
	var id, selType, table, partitions, typ, keys, key, keyLen, ref, rowsN, filtered, extra sql.NullString
	if err := r.db.QueryRow("EXPLAIN SELECT schema_name, MAX(snapshot_id) FROM schema_snapshots GROUP BY schema_name, table_name").
		Scan(&id, &selType, &table, &partitions, &typ, &keys, &key, &keyLen, &ref, &rowsN, &filtered, &extra); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(extra.String, "Using index for group-by") {
		t.Errorf("first read's plan: key %q, extra %q; want a loose index scan (Using index for group-by)", key.String, extra.String)
	}
}
