//go:build integration

package console

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3757 against a real index: a copy whose footer holds no foreign key, last
// read from the source at r.stamp, and a DDL capture read after that read and
// before the copy's cut (an update moved the cut past it), whose schema
// snapshot records a cascading key of the table. The copy must not answer for
// it: the source changed its rows with no event of their own.

// ddlFK records a DDL of schema.table detected at at, before the copy's cut,
// with schema snapshot id holding the table's foreign key with the given
// rules ("" delete rule: no key in that snapshot; id 0: no snapshot taken).
func ddlFK(t *testing.T, r *unchangedRig, id int, schema, table, deleteRule, updateRule string, at time.Time) {
	t.Helper()
	var snap any
	if id > 0 {
		snap = id
		testutil.MustExec(t, r.db, `INSERT INTO schema_snapshots (snapshot_id, snapshot_time, schema_name, table_name, column_name, ordinal_position, column_key, data_type, is_nullable)
			VALUES (?, ?, ?, ?, 'id', 1, 'PRI', 'int', 'NO')`, id, at.UTC(), schema, table)
		if deleteRule != "" {
			testutil.MustExec(t, r.db, `INSERT INTO fk_constraints (snapshot_id, constraint_name, schema_name, table_name, column_name, ordinal_position,
				referenced_schema_name, referenced_table_name, referenced_column_name, delete_rule, update_rule)
				VALUES (?, 'fk_parent', ?, ?, 'id', 1, 'shop', 'parent', 'id', ?, ?)`, id, schema, table, deleteRule, updateRule)
		}
	}
	testutil.MustExec(t, r.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query, snapshot_id)
		VALUES (?, 'binlog.000006', ?, ?, ?, 'ALTER TABLE', 'ALTER TABLE t ADD FOREIGN KEY (id) REFERENCES parent (id)', ?)`,
		at.UTC(), 100+id, schema, table, snap)
}

const cascadeWords = "has a foreign key that changes its rows when another table changes"

func TestIntegrationCopyUnchanged_cascadeAddedAfterTheSnapshot_3757(t *testing.T) {
	after := func(r *unchangedRig) time.Time { return r.stamp.Add(2 * time.Hour) }
	for _, c := range []struct {
		name     string
		del, upd string
		refuses  bool
	}{
		{"ON DELETE CASCADE", "CASCADE", "RESTRICT", true},
		{"ON DELETE SET NULL", "SET NULL", "RESTRICT", true},
		{"ON UPDATE CASCADE alone", "RESTRICT", "CASCADE", true},
		{"ON UPDATE SET NULL alone", "RESTRICT", "SET NULL", true},
		{"a key that restricts", "RESTRICT", "RESTRICT", false},
		{"rules an older build left empty", "", "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newUnchangedRig(t)
			tb := r.table(nil)
			r.wantUnchanged(tb)
			if c.del == "" {
				ddlFK(t, r, 1, "shop", tb.Table, "RESTRICT", "RESTRICT", after(r))
				testutil.MustExec(t, r.db, "UPDATE fk_constraints SET delete_rule = '', update_rule = ''")
			} else {
				ddlFK(t, r, 1, "shop", tb.Table, c.del, c.upd, after(r))
			}
			if c.refuses {
				r.wantNot("shop."+tb.Table+" "+cascadeWords, tb)
				r.wantNot(cascadeWords, r.table(nil), tb) // whichever table comes first
			} else {
				r.wantUnchanged(tb)
			}
		})
	}
	t.Run("added and dropped again after the read: the rows it changed stay changed", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 1, "shop", tb.Table, "CASCADE", "RESTRICT", after(r))
		ddlFK(t, r, 2, "shop", tb.Table, "", "", after(r).Add(time.Hour))
		r.wantNot(cascadeWords, tb)
	})
	t.Run("a key dropped well before the read", func(t *testing.T) {
		// The copy's rows were read with no key on the source.
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 1, "shop", tb.Table, "CASCADE", "RESTRICT", r.stamp.Add(-cascadeReadSlack-2*time.Hour))
		ddlFK(t, r, 2, "shop", tb.Table, "", "", r.stamp.Add(-cascadeReadSlack-time.Hour))
		r.wantUnchanged(tb)
	})
	t.Run("an ALTER that started well before the read and is the table's newest", func(t *testing.T) {
		// A long ALTER ... ADD FOREIGN KEY started before the read and
		// committed after it: detected_at is its start. The key is the
		// table's now, so it refuses.
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 1, "shop", tb.Table, "CASCADE", "RESTRICT", r.stamp.Add(-cascadeReadSlack-time.Hour))
		r.wantNot(cascadeWords, tb)
	})
	t.Run("a key recorded just before the read: inside the clock slack", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 1, "shop", tb.Table, "CASCADE", "RESTRICT", r.stamp.Add(-cascadeReadSlack/2))
		r.wantNot(cascadeWords, tb)
	})
	t.Run("a DDL that took no snapshot", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 0, "shop", tb.Table, "", "", after(r))
		r.wantUnchanged(tb)
	})
	t.Run("the key of another table in the same snapshot", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 1, "shop", tb.Table+"_child", "CASCADE", "RESTRICT", after(r))
		ddlFK(t, r, 1, "other", tb.Table, "CASCADE", "RESTRICT", after(r))
		// tb's own DDL in that snapshot records no key of tb.
		testutil.MustExec(t, r.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query, snapshot_id)
			VALUES (?, 'binlog.000006', 200, 'shop', ?, 'ALTER TABLE', 'ALTER TABLE t ADD INDEX (id)', 1)`, after(r).UTC(), tb.Table)
		r.wantUnchanged(tb)
	})
	t.Run("the index wrote the names in another case", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 1, "SHOP", strings.ToUpper(tb.Table), "CASCADE", "RESTRICT", after(r))
		r.wantNot(cascadeWords, tb)
	})
	t.Run("a key recorded at another table's DDL", func(t *testing.T) {
		// Every DDL snapshot covers the whole schema: a key of tb in the
		// snapshot of another table's ALTER is evidence too.
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 1, "shop", tb.Table, "CASCADE", "RESTRICT", after(r))
		ddlFK(t, r, 2, "shop", tb.Table, "", "", after(r).Add(time.Hour))
		testutil.MustExec(t, r.db, "UPDATE schema_changes SET table_name = 'other' WHERE snapshot_id = 1")
		r.wantNot(cascadeWords, tb)
	})
	t.Run("a statement recorded with no schema", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 1, "shop", tb.Table, "CASCADE", "RESTRICT", after(r))
		testutil.MustExec(t, r.db, "UPDATE schema_changes SET schema_name = ''")
		r.wantNot(cascadeWords, tb)
	})
	t.Run("an index older than fk_constraints", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 1, "shop", tb.Table, "CASCADE", "RESTRICT", after(r))
		testutil.MustExec(t, r.db, "DROP TABLE fk_constraints")
		r.wantUnchanged(tb)
	})
	t.Run("an fk_constraints older than its rule columns", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 1, "shop", tb.Table, "CASCADE", "RESTRICT", after(r))
		testutil.MustExec(t, r.db, "ALTER TABLE fk_constraints DROP COLUMN delete_rule, DROP COLUMN update_rule")
		r.wantUnchanged(tb)
	})
	t.Run("a record that cannot be read refuses", func(t *testing.T) {
		r := newUnchangedRig(t)
		tb := r.table(nil)
		ddlFK(t, r, 1, "shop", tb.Table, "CASCADE", "RESTRICT", after(r))
		// A value the reader cannot scan: neither 1146 nor 1054.
		testutil.MustExec(t, r.db, "ALTER TABLE schema_changes MODIFY detected_at VARCHAR(32) NOT NULL")
		testutil.MustExec(t, r.db, "UPDATE schema_changes SET detected_at = 'garbage'")
		r.wantNot("could not be read", tb)
	})
}

// The tail: Start refuses such a table, and Broken breaks a tail built
// before the key was recorded.
func TestIntegrationTailSource_cascadeAddedAfterTheSnapshot_3757(t *testing.T) {
	ctx := context.Background()
	r, _ := newTailRig(t)
	x := newIndexTailSource(r.s, r.b).capturing(nil)
	tb := r.table(nil)

	if _, why, err := x.Start(ctx, tb); err != nil || why != "" {
		t.Fatalf("Start before the key = %q, %v; want a tail", why, err)
	}
	broken, err := x.Broken(ctx, []views.BaselineTable{tb})
	if err != nil || broken[tailKey(tb.Schema, tb.Table)] != "" {
		t.Fatalf("Broken before the key = %v, %v; want unbroken", broken, err)
	}

	ddlFK(t, r, 1, "shop", tb.Table, "CASCADE", "RESTRICT", r.stamp.Add(2*time.Hour))
	if _, why, err := x.Start(ctx, tb); err != nil || !strings.Contains(why, cascadeWords) {
		t.Errorf("Start after the key = %q, %v; want a refusal saying %q", why, err, cascadeWords)
	}
	broken, err = x.Broken(ctx, []views.BaselineTable{tb})
	if err != nil || !strings.Contains(broken[tailKey(tb.Schema, tb.Table)], cascadeWords) {
		t.Errorf("Broken after the key = %v, %v; want the tail broken saying %q", broken, err, cascadeWords)
	}
}

// The readers themselves.
func TestIntegrationCascadeRecord_3757(t *testing.T) {
	ctx := context.Background()
	r := newUnchangedRig(t)
	if _, ok, err := metadata.NewestSnapshotID(ctx, r.db); err != nil || ok {
		t.Fatalf("NewestSnapshotID on an index with no snapshot = %v, %v; want none", ok, err)
	}
	ddlFK(t, r, 4, "shop", "items", "CASCADE", "RESTRICT", r.stamp)
	ddlFK(t, r, 4, "other", "lines", "CASCADE", "RESTRICT", r.stamp)
	if id, ok, err := metadata.NewestSnapshotID(ctx, r.db); err != nil || !ok || id != 4 {
		t.Fatalf("NewestSnapshotID = %d, %v, %v; want 4", id, ok, err)
	}
	edges, known, err := metadata.CascadeEdgesOfSnapshot(ctx, r.db, 4, []string{"SHOP"})
	if err != nil || !known || len(edges) != 1 || edges[0].Table != "items" {
		t.Fatalf("CascadeEdgesOfSnapshot(4, [SHOP]) = %+v, %v, %v; want only shop.items", edges, known, err)
	}
	if edges, known, err := metadata.CascadeEdgesOfSnapshot(ctx, r.db, 4, nil); err != nil || !known || len(edges) != 2 {
		t.Fatalf("CascadeEdgesOfSnapshot(4, nil) = %+v, %v, %v; want both", edges, known, err)
	}
	if edges, known, err := metadata.CascadeEdgesOfSnapshot(ctx, r.db, 5, nil); err != nil || !known || len(edges) != 0 {
		t.Fatalf("CascadeEdgesOfSnapshot(5) = %+v, %v, %v; want none, known", edges, known, err)
	}
}
