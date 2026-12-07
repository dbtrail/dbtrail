//go:build integration

package console

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3497 against a real index: the MySQL port's fresh mode over a Percona
// XtraDB Cluster (or Galera) behind a proxy. Capture's connection moves
// between nodes, and each node numbers its own binlog files, so positions of
// two nodes do not compare. A snapshot a refresh cut by id
// (baseline.MetaKeyCutEventID) must get a tail read by id: on a real cluster
// the port answered row -1 = 50,047 while the source was at 52,217, because
// the tail kept the change of the node whose files sort higher. Each case has
// its own index.

// cutRig is a tail rig whose table's snapshot is cut at a real event of the
// index, at id, binlog file file, ending at end.
type cutRig struct {
	*unchangedRig
	k   *tailKeeper
	tbl views.BaselineTable
	id  uint64
}

// newCutRig indexes the event the snapshot was cut at (row 1 of a new table,
// ten minutes before the snapshot was written, on file at pos 100) and writes
// the table's footer the way a refresh writes it: cut by id when byID, by
// position only otherwise (a build before #3497).
func newCutRig(t *testing.T, file string, byID bool) *cutRig {
	t.Helper()
	return newCutRigAfter(t, file, byID, nil)
}

// newCutRigAfter is newCutRig with before run first, on the index that is
// still empty.
func newCutRigAfter(t *testing.T, file string, byID bool, before func(r *unchangedRig)) *cutRig {
	t.Helper()
	r, k := newTailRig(t)
	c := &cutRig{unchangedRig: r, k: k, tbl: r.table(nil)}
	if before != nil {
		before(r)
	}
	r.change(c.tbl.Table, event.EventUpdate, "1", "at-cut", file, 100, r.stamp.Add(-10*time.Minute))
	id, err := strconv.ParseUint(r.lastID(c.tbl.Table), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	c.id = id
	c.writeCut(file, 150, reconstruct.EventMark{ID: id, File: file, End: 150}, byID)
	return c
}

func (c *cutRig) writeCut(file string, end uint64, mark reconstruct.EventMark, byID bool) {
	c.t.Helper()
	c.writeCutWith(file, end, mark, byID, nil)
}

// writeCutWith is writeCut with more of the footer edited by edit.
func (c *cutRig) writeCutWith(file string, end uint64, mark reconstruct.EventMark, byID bool, edit func(md map[string]string)) {
	c.t.Helper()
	c.rewrite(c.tbl, func(md map[string]string) {
		if edit != nil {
			edit(md)
		}
		md[baseline.MetaKeyBinlogFile] = file
		md[baseline.MetaKeyBinlogPos] = strconv.FormatUint(end, 10)
		md[baseline.MetaKeyLastEventID] = strconv.FormatUint(c.id, 10)
		md[baseline.MetaKeyEventMark] = mark.Encode()
		if byID {
			md[baseline.MetaKeyCutEventID] = strconv.FormatUint(c.id, 10)
		}
	})
}

// at is m minutes after the snapshot was written.
func (c *cutRig) at(m int) time.Time { return c.stamp.Add(time.Duration(m) * time.Minute) }

// set indexes an update of row id to status, read from the node whose binary
// log is at file.
func (c *cutRig) set(id, status, file string, pos uint64, at time.Time) {
	c.t.Helper()
	c.change(c.tbl.Table, event.EventUpdate, id, status, file, pos, at)
}

// answer is what the port reads of the table: the copy with its tail laid
// over it, or why it has none.
func (c *cutRig) answer(got map[string]tailView) string {
	c.t.Helper()
	key := tailKey("shop", c.tbl.Table)
	v, ok := got[key]
	if !ok {
		why := "not built"
		if e := c.k.tables[key]; e != nil && e.refused != "" {
			why = e.refused
		}
		return "no tail: " + why
	}
	return strings.Join(merged(c.t, c.tbl, v), ",")
}

func (c *cutRig) settled() string {
	c.t.Helper()
	got, err := settledRefresh(c.t, context.Background(), c.k, []views.BaselineTable{c.tbl})
	if err != nil {
		c.t.Fatal(err)
	}
	return c.answer(got)
}

func TestIntegrationTail_cutByID_3497(t *testing.T) {
	t.Run("the writer goes to a node numbered higher and back: the newest value, not the higher node's", func(t *testing.T) {
		// Shape b on the real cluster: node 1 at binlog.000005, node 3 at
		// binlog.000009, node 1 again after it started binlog.000006.
		c := newCutRig(t, "binlog.000005", true)
		c.set("1", "node3-old", "binlog.000009", 100, c.at(1))
		c.set("1", "node1-new", "binlog.000006", 100, c.at(2))
		if got := c.settled(); got != "1=node1-new" {
			t.Fatalf("the port reads %s, want 1=node1-new", got)
		}
	})

	t.Run("the snapshot was cut on a node numbered higher, the writer is back on a lower one", func(t *testing.T) {
		c := newCutRig(t, "binlog.000009", true)
		c.set("1", "node1-new", "binlog.000006", 100, c.at(2))
		if got := c.settled(); got != "1=node1-new" {
			t.Fatalf("the port reads %s, want 1=node1-new", got)
		}
	})

	t.Run("several moves in one window: 1, 2, 3, 1", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", true)
		c.set("1", "node2", "binlog.000007", 100, c.at(1))
		c.set("1", "node3", "binlog.000003", 100, c.at(2))
		c.set("1", "node1-again", "binlog.000006", 100, c.at(3))
		if got := c.settled(); got != "1=node1-again" {
			t.Fatalf("the port reads %s, want 1=node1-again", got)
		}
	})

	t.Run("a tail already built, then the writer moves to a node numbered lower: the next statement reads it current", func(t *testing.T) {
		// Shape c: node 1 at binlog.000011, node 2 at binlog.000007.
		c := newCutRig(t, "binlog.000011", true)
		c.set("1", "a", "binlog.000011", 300, c.at(1))
		if got := c.settled(); got != "1=a" {
			t.Fatalf("setup: %s", got)
		}
		c.set("1", "b", "binlog.000007", 100, c.at(2))
		got, err := c.k.refresh(context.Background(), []views.BaselineTable{c.tbl}) // one statement, no wait for a build
		c.k.settle()
		if err != nil {
			t.Fatal(err)
		}
		if s := c.answer(got); s != "1=b" {
			t.Fatalf("the next statement reads %s, want 1=b", s)
		}
	})

	// A TRUNCATE run on a node numbered lower after the cut writes no row
	// event, and by position it sorts before the cut. Before #3497 the move to
	// that node dropped the tail; a tail that now goes on must still end at
	// the statement: the snapshot's DDL mark (read before its cut) says every
	// schema change indexed after it may come after the cut.
	for name, ddlMark := range map[string]func(c *cutRig) string{
		"no schema change in the index when the snapshot was cut": func(*cutRig) string { return "" },
		"an older schema change was the snapshot's DDL mark": func(c *cutRig) string {
			testutil.MustExec(t, c.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
				VALUES (?, 'binlog.000011', 50, 'shop', 'other', 'ALTER TABLE', 'ALTER TABLE other ADD COLUMN x INT')`, c.at(-30))
			var id uint64
			if err := c.db.QueryRow("SELECT MAX(id) FROM schema_changes").Scan(&id); err != nil {
				t.Fatal(err)
			}
			return reconstruct.DDLMark{ID: id, File: "binlog.000011", Pos: 50, DetectedAt: c.at(-30).UTC().Truncate(time.Second), Type: "ALTER TABLE"}.Encode()
		},
	} {
		t.Run("a TRUNCATE on a node numbered lower after a tail was built ends the tail: "+name, func(t *testing.T) {
			c := newCutRig(t, "binlog.000011", true)
			if m := ddlMark(c); m != "" {
				c.writeCutWith("binlog.000011", 150, reconstruct.EventMark{ID: c.id, File: "binlog.000011", End: 150}, true,
					func(md map[string]string) { md[baseline.MetaKeyDDLMark] = m })
			}
			c.set("1", "a", "binlog.000011", 300, c.at(1))
			if got := c.settled(); got != "1=a" {
				t.Fatalf("setup: %s", got)
			}
			testutil.MustExec(t, c.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
				VALUES (?, 'binlog.000007', 100, 'shop', ?, 'TRUNCATE', ?)`, c.at(2), c.tbl.Table, "TRUNCATE TABLE "+c.tbl.Table)
			c.change(c.tbl.Table, event.EventInsert, "5", "after-truncate", "binlog.000007", 200, c.at(3))
			got, err := c.k.refresh(context.Background(), []views.BaselineTable{c.tbl})
			c.k.settle()
			if err != nil {
				t.Fatal(err)
			}
			if s := c.answer(got); !strings.HasPrefix(s, "no tail: ") {
				t.Fatalf("the port reads %s across a TRUNCATE, want no tail", s)
			}
		})
	}

	t.Run("a statement that began before the floor, on a node numbered lower, committed after the cut", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", true)
		c.change(c.tbl.Table, event.EventInsert, "2", "long", "binlog.000003", 100, c.stamp.Add(-3*time.Hour))
		if got := c.settled(); got != "1=new,2=long" {
			t.Fatalf("the port reads %s, want 1=new,2=long", got)
		}
	})

	t.Run("an archive of an older hour holds a change after the cut by id, on a node numbered lower", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", true)
		hour := c.stamp.Truncate(time.Hour).Add(-4 * time.Hour)
		testutil.MustExec(t, c.db, `INSERT INTO archive_state (partition_name, bintrail_id, local_path, row_count, max_event_id, max_binlog_file, max_start_pos, archived_at)
			VALUES (?, 'x', '/a/x.parquet', 1, ?, 'binlog.000003', 100, NOW())`, "p_"+hour.Format("2006010215"), c.id+100)
		if got := c.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "archive") {
			t.Fatalf("the port reads %s, want no tail because of the archive", got)
		}
	})

	t.Run("one server: the same answer as by position, and no look at the partitions", func(t *testing.T) {
		for _, byID := range []bool{true, false} {
			c := newCutRig(t, "binlog.000005", byID)
			c.set("1", "x", "binlog.000005", 300, c.at(1))
			c.change(c.tbl.Table, event.EventInsert, "2", "y", "binlog.000005", 400, c.at(2))
			before := query.PictureLoads()
			if got := c.settled(); got != "1=x,2=y" {
				t.Errorf("by id %v: the port reads %s, want 1=x,2=y", byID, got)
			}
			if n := query.PictureLoads() - before; n != 0 {
				t.Errorf("by id %v: %d looks at every partition", byID, n)
			}
			if e := c.k.tables[tailKey("shop", c.tbl.Table)]; e == nil || e.from == nil || (e.from.cutID != 0) != byID {
				t.Errorf("by id %v: the tail's floor is %+v", byID, e)
			}
		}
	})

	t.Run("a snapshot without a cut by id is read by position, as before", func(t *testing.T) {
		// The same cluster shape as the second case: by position the change
		// on the node numbered lower sorts before the cut, and the tail is
		// refused, as it was before #3497.
		c := newCutRig(t, "binlog.000009", false)
		c.set("1", "node1-new", "binlog.000006", 100, c.at(2))
		if got := c.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "numbering") {
			t.Fatalf("the port reads %s, want the refusal by position", got)
		}
	})

	// A full read's file records no cut by id: its window stays by position
	// until the next update stamps one. Which change of a row wins is still
	// decided by id, so a node numbered higher cannot keep an old value; a
	// node numbered lower is still refused by the numbering check, out loud.
	asFullRead := func(md map[string]string) {
		md[baseline.MetaKeySnapshotProducer] = baseline.ProducerDump
		delete(md, baseline.MetaKeyLastEventID)
	}
	t.Run("a full read, then the writer to a node numbered higher and back: the newest value", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", false)
		c.writeCutWith("binlog.000005", 150, reconstruct.EventMark{ID: c.id, File: "binlog.000005", End: 150}, false, asFullRead)
		c.set("1", "node3-old", "binlog.000009", 100, c.at(1))
		c.set("1", "node1-new", "binlog.000006", 100, c.at(2))
		if got := c.settled(); got != "1=node1-new" {
			t.Fatalf("the port reads %s, want 1=node1-new", got)
		}
	})

	t.Run("a full read, then the writer on a node numbered lower: refused out loud, as before", func(t *testing.T) {
		c := newCutRig(t, "binlog.000011", false)
		c.writeCutWith("binlog.000011", 150, reconstruct.EventMark{ID: c.id, File: "binlog.000011", End: 150}, false, asFullRead)
		c.set("1", "node2", "binlog.000007", 100, c.at(1))
		if got := c.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "numbering") {
			t.Fatalf("the port reads %s, want the refusal by position", got)
		}
	})

	// Hours before a full read, a row was inserted on node 3 (numbered
	// higher) and deleted on node 1. Both were indexed before the read's
	// event mark, so the read does not hold the row. By position the insert
	// sorts after the read's place and the delete before it: the tail must
	// not bring the row back.
	t.Run("a full read: a row inserted on a node numbered higher and deleted before the read stays deleted", func(t *testing.T) {
		c := newCutRigAfter(t, "binlog.000005", false, func(r *unchangedRig) {
			r.change("t1", event.EventInsert, "7", "gone", "binlog.000009", 100, r.stamp.Add(-30*time.Minute))
			r.change("t1", event.EventDelete, "7", "gone", "binlog.000004", 100, r.stamp.Add(-29*time.Minute))
		})
		if c.tbl.Table != "t1" {
			t.Fatalf("setup: the rig's table is %s", c.tbl.Table)
		}
		c.writeCutWith("binlog.000005", 150, reconstruct.EventMark{ID: c.id, File: "binlog.000005", End: 150}, false, asFullRead)
		c.set("1", "after", "binlog.000005", 300, c.at(1))
		if got := c.settled(); got != "1=after" {
			t.Fatalf("the port reads %s, want 1=after", got)
		}
	})

	t.Run("a full read on one server: the same answer as before", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", false)
		c.writeCutWith("binlog.000005", 150, reconstruct.EventMark{ID: c.id, File: "binlog.000005", End: 150}, false, asFullRead)
		c.set("1", "x", "binlog.000005", 300, c.at(1))
		c.change(c.tbl.Table, event.EventInsert, "2", "y", "binlog.000005", 400, c.at(2))
		c.set("1", "z", "binlog.000006", 100, c.at(3))
		if got := c.settled(); got != "1=z,2=y" {
			t.Fatalf("the port reads %s, want 1=z,2=y", got)
		}
	})

	t.Run("an index created again: the snapshot's ids name other events, refused", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", true)
		c.writeCut("binlog.000005", 150, reconstruct.EventMark{ID: c.id, File: "binlog.000099", End: 150}, true)
		c.set("1", "later", "binlog.000005", 300, c.at(1))
		if got := c.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "created again") {
			t.Fatalf("the port reads %s, want a refusal: the index was created again", got)
		}
	})

	t.Run("capture restarted and its cleanup deleted the cut's event: refused, as before", func(t *testing.T) {
		// An older event stays; the cut's is deleted and indexed again above
		// it, older changes first.
		c := newCutRigAfter(t, "binlog.000005", true, func(r *unchangedRig) {
			r.change("other", event.EventInsert, "9", "x", "binlog.000004", 100, r.stamp.Add(-20*time.Minute))
		})
		testutil.MustExec(t, c.db, "DELETE FROM binlog_events WHERE event_id = ?", c.id)
		c.set("1", "at-cut", "binlog.000005", 100, c.stamp.Add(-10*time.Minute))
		c.set("1", "after", "binlog.000005", 300, c.at(1))
		if got := c.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "restarted capture") {
			t.Fatalf("the port reads %s, want a refusal: a restarted capture's cleanup", got)
		}
	})
}
