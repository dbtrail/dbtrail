package streamrun

import (
	"database/sql"
	"fmt"
	"log/slog"
	"sort"
	"strings"

	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/parser"
)

// The tables as they were at the statement being read (#3851).
//
// When capture reads a statement that changes a table it takes a schema
// snapshot of the source. The snapshot shows every table as the source has
// it NOW. With capture behind, the source may already have run a later
// ALTER TABLE, of that table or of any other, and the rows written before
// that later statement do not have the columns the snapshot shows: capture
// dropped them ("column count mismatch"), and they never reached the index.
//
// A statement changes only the tables it names. So, of the snapshot just
// taken:
//
//   - a table the statement does not name, whose columns are not the ones
//     capture was reading it with, is put back as capture was reading it: a
//     later statement changed it, and capture will read that one in its turn;
//   - the table an ALTER TABLE names, when the statement only adds, only
//     drops or only modifies columns, gets the columns it had before with
//     the statement applied, where those are not the snapshot's.
//
// The snapshot is rewritten in the index before it is used, so a capture
// that restarts reads the same columns, and the snapshot recorded with the
// statement shows the table as that statement left it.
//
// A column the statement adds and the snapshot no longer has (a later
// statement dropped it) has no definition anywhere. Its place in the row is
// kept, in memory only, and its values are left out of the row changes
// (metadata.ColumnMeta.NotRecorded): the rest of the row is captured. After
// a restart in that stretch the rows are dropped as before, and recorded.
//
// What this does not read keeps the snapshot as taken, as before: a
// statement whose table cannot be read, an ALTER TABLE that does anything
// else (CHANGE, RENAME, a MODIFY that moves a column, several kinds of
// clause in one statement), a CREATE TABLE of a table a later statement
// changed. Rows dropped there are recorded in capture's ledger, and a
// snapshot update of the table refuses (reconstruct.checkCaptureDropped).
//
// It rests on the resolver capture holds showing each table as it was at
// the position being read. A snapshot taken outside this hook while capture
// was behind (by hand, or by an older build) may not; the tables it shows
// ahead are read as before until capture passes their statements.

// shapesAtStatement returns the resolver to decode the rows after ev with:
// taken, the snapshot just taken, corrected as described above from prev,
// the resolver in use until now. It rewrites the snapshot in indexDB first.
// On any failure it logs and returns taken: capture goes on as before.
func shapesAtStatement(indexDB *sql.DB, prev, taken *metadata.Resolver, ev parser.Event) *metadata.Resolver {
	if prev == nil || taken == nil || ev.Table == "" {
		return taken
	}
	named := map[string]bool{strings.ToLower(ev.Schema + "." + ev.Table): true}
	for _, t := range ev.DDLTables {
		named[strings.ToLower(t.Schema+"."+t.Table)] = true
	}
	type rewrite struct {
		schema, table string
		cols          []metadata.SnapshotColumnFrom
	}
	var rewrites []rewrite
	inMemory := map[string]*metadata.TableMeta{}
	var kept, derived []string

	for _, was := range prev.AllTables() {
		key := was.Schema + "." + was.Table
		now, err := taken.Resolve(was.Schema, was.Table)
		if err != nil {
			continue // gone from the source, or left out: as before
		}
		if named[strings.ToLower(key)] {
			if ev.DDLType != parser.DDLAlterTable || !strings.EqualFold(key, ev.Schema+"."+ev.Table) {
				continue
			}
			after, why := columnsAfterAlter(was, now, ev)
			if why != "" {
				slog.Debug("the table's columns after the statement are not worked out; the snapshot is used as taken",
					"schema", was.Schema, "table", was.Table, "reason", why)
				continue
			}
			if sameColumnNames(recorded(after.Columns), now.Columns) {
				if len(after.Columns) != len(now.Columns) {
					inMemory[key] = after // only a column with no definition differs
					derived = append(derived, key)
				}
				continue
			}
			rw := rewrite{schema: was.Schema, table: was.Table}
			for _, c := range recorded(after.Columns) {
				from := prev.SnapshotID()
				if !hasColumn(was, c.Name) {
					from = taken.SnapshotID()
				}
				rw.cols = append(rw.cols, metadata.SnapshotColumnFrom{SnapshotID: from, Column: c.Name})
			}
			rewrites = append(rewrites, rw)
			if len(after.Columns) != len(rw.cols) {
				inMemory[key] = after
			}
			derived = append(derived, key)
			continue
		}
		if sameColumnNames(recorded(was.Columns), now.Columns) {
			if len(was.Columns) != len(now.Columns) {
				inMemory[key] = was
			}
			continue
		}
		rw := rewrite{schema: was.Schema, table: was.Table}
		for _, c := range recorded(was.Columns) {
			rw.cols = append(rw.cols, metadata.SnapshotColumnFrom{SnapshotID: prev.SnapshotID(), Column: c.Name})
		}
		rewrites = append(rewrites, rw)
		if len(was.Columns) != len(rw.cols) {
			inMemory[key] = was
		}
		kept = append(kept, key)
	}
	if len(rewrites) == 0 && len(inMemory) == 0 {
		return taken
	}
	out := taken
	if len(rewrites) > 0 {
		if prev.SnapshotID() <= 0 || prev.SnapshotID() == taken.SnapshotID() {
			slog.Warn("capture is reading a statement late and the columns its tables had then cannot be copied from the previous schema snapshot; the snapshot is used as taken, and row changes written before a later ALTER TABLE may be dropped",
				"snapshot_id", taken.SnapshotID(), "previous_snapshot_id", prev.SnapshotID())
			return taken
		}
		for _, rw := range rewrites {
			if err := metadata.RewriteSnapshotTable(indexDB, taken.SnapshotID(), rw.schema, rw.table, rw.cols); err != nil {
				slog.Warn("capture is reading a statement late and could not store a table's columns as they were then; the snapshot is used as taken for it, and its row changes written before a later ALTER TABLE may be dropped",
					"schema", rw.schema, "table", rw.table, "snapshot_id", taken.SnapshotID(), "error", err)
				delete(inMemory, rw.schema+"."+rw.table)
			}
		}
		reloaded, err := metadata.NewResolver(indexDB, taken.SnapshotID())
		if err != nil {
			// The rows are rewritten and cannot be read back: the tables in
			// memory are the ones taken, which the count check still guards.
			slog.Warn("capture rewrote a schema snapshot and could not load it again; the snapshot is used as taken", "snapshot_id", taken.SnapshotID(), "error", err)
			return taken
		}
		out = reloaded
	}
	if len(inMemory) > 0 {
		out = out.WithTables(inMemory)
	}
	sort.Strings(kept)
	sort.Strings(derived)
	slog.Warn("capture is reading this statement late: the source has run later statements that changed other columns. The schema snapshot was corrected to show these tables as they were at this statement, so the row changes written before the later statements are captured",
		"file", ev.BinlogFile, "pos", ev.EndPos, "snapshot_id", taken.SnapshotID(),
		"tables_kept_as_they_were", strings.Join(kept, ", "), "tables_given_this_statement", strings.Join(derived, ", "))
	return out
}

// recorded returns cols without the columns that have no definition.
func recorded(cols []metadata.ColumnMeta) []metadata.ColumnMeta {
	out := make([]metadata.ColumnMeta, 0, len(cols))
	for _, c := range cols {
		if !c.NotRecorded {
			out = append(out, c)
		}
	}
	return out
}

// sameColumnNames compares two column lists by name and order, without
// case, as MySQL compares column names.
func sameColumnNames(a, b []metadata.ColumnMeta) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !strings.EqualFold(a[i].Name, b[i].Name) {
			return false
		}
	}
	return true
}

func columnIndex(cols []metadata.ColumnMeta, name string) int {
	for i, c := range cols {
		if strings.EqualFold(c.Name, name) {
			return i
		}
	}
	return -1
}

func hasColumn(tm *metadata.TableMeta, name string) bool {
	i := columnIndex(tm.Columns, name)
	return i >= 0 && !tm.Columns[i].NotRecorded
}

// columnsAfterAlter works out the table's columns after the ALTER TABLE ev,
// from was, its columns before, and now, its columns in the snapshot just
// taken; or says why not. It reads a statement that only adds, only drops
// or only modifies columns (ddltext, which accounts for every byte).
//
//   - A column the statement leaves alone keeps what was says of it.
//   - A column it adds or modifies takes what now says of it, the only
//     definition there is. A column it adds that now does not have is kept
//     as a place with no definition (NotRecorded); a modified one that now
//     does not have is a reason.
//   - A dropped column that is part of the primary key is a reason: the
//     key the rows are filed under changes with it.
func columnsAfterAlter(was, now *metadata.TableMeta, ev parser.Event) (*metadata.TableMeta, string) {
	cols := append([]metadata.ColumnMeta(nil), was.Columns...)
	if tbl, defs, ok := ddltext.AddedColumnDefs(ev.DDLQuery, ev.Schema); ok {
		if !strings.EqualFold(tbl.Schema+"."+tbl.Table, ev.Schema+"."+ev.Table) {
			return nil, "the statement names another table"
		}
		for _, d := range defs {
			if columnIndex(cols, d.Name) >= 0 {
				return nil, fmt.Sprintf("column %s, which the statement adds, was already there", d.Name)
			}
			c := metadata.ColumnMeta{Name: d.Name, NotRecorded: true}
			if i := columnIndex(now.Columns, d.Name); i >= 0 {
				c = now.Columns[i]
				if c.IsPK {
					return nil, fmt.Sprintf("column %s, which the statement adds, is part of the primary key now", d.Name)
				}
			}
			at := len(cols)
			switch first, after := ddltext.AddedColumnPlace(d.Definition); {
			case first:
				at = 0
			case after != "":
				i := columnIndex(cols, after)
				if i < 0 {
					return nil, fmt.Sprintf("column %s, which the statement puts %s after, was not there", after, d.Name)
				}
				at = i + 1
			}
			cols = append(cols[:at], append([]metadata.ColumnMeta{c}, cols[at:]...)...)
		}
	} else if tbl, names, ok := ddltext.DroppedColumns(ev.DDLQuery, ev.Schema); ok {
		if !strings.EqualFold(tbl.Schema+"."+tbl.Table, ev.Schema+"."+ev.Table) {
			return nil, "the statement names another table"
		}
		for _, name := range names {
			i := columnIndex(cols, name)
			if i < 0 {
				return nil, fmt.Sprintf("column %s, which the statement drops, was not there", name)
			}
			if cols[i].IsPK {
				return nil, fmt.Sprintf("column %s, which the statement drops, is part of the primary key", name)
			}
			cols = append(cols[:i], cols[i+1:]...)
		}
	} else if tbl, defs, ok := ddltext.ModifiedColumns(ev.DDLQuery, ev.Schema); ok {
		if !strings.EqualFold(tbl.Schema+"."+tbl.Table, ev.Schema+"."+ev.Table) {
			return nil, "the statement names another table"
		}
		for _, d := range defs {
			i := columnIndex(cols, d.Name)
			if i < 0 {
				return nil, fmt.Sprintf("column %s, which the statement modifies, was not there", d.Name)
			}
			if first, after := ddltext.AddedColumnPlace(d.Definition); first || after != "" {
				return nil, fmt.Sprintf("the statement moves column %s", d.Name)
			}
			j := columnIndex(now.Columns, d.Name)
			if j < 0 {
				return nil, fmt.Sprintf("column %s, which the statement modifies, is gone from the source, so its new definition is not known", d.Name)
			}
			if cols[i].IsPK != now.Columns[j].IsPK {
				return nil, fmt.Sprintf("column %s, which the statement modifies, is in the primary key on one side only", d.Name)
			}
			cols[i] = now.Columns[j]
		}
	} else {
		return nil, "the statement does more than add, drop or modify columns, or cannot be read"
	}
	out := &metadata.TableMeta{Schema: was.Schema, Table: was.Table, Columns: cols}
	n := 0
	for i := range out.Columns {
		if out.Columns[i].NotRecorded {
			continue
		}
		n++
		out.Columns[i].OrdinalPosition = n
		if out.Columns[i].IsPK {
			out.PKColumns = append(out.PKColumns, out.Columns[i].Name)
		}
	}
	if len(out.PKColumns) == 0 {
		return nil, "the table would have no primary key"
	}
	return out, ""
}
