package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// Capture's record of the source's cascading foreign keys (#3757): the
// fk_constraints rows of the schema snapshot capture takes at each DDL, joined
// to the statement through schema_changes.snapshot_id. Nothing here scans
// schema_snapshots: that table holds a row per column per snapshot, is never
// pruned, and a GROUP BY over it is a scan of the whole history.

// cascadeRules is the filter for a key that changes the child's rows when
// its parent changes. InnoDB rejects SET DEFAULT, so it is not listed.
const cascadeRules = `(delete_rule IN ('CASCADE', 'SET NULL') OR update_rule IN ('CASCADE', 'SET NULL'))`

// CascadeRecord is what capture's record says about the source's cascading
// foreign keys, for every table at once: one read serves any number of
// tables, so a caller that checks hundreds (the tail keeper, under its lock)
// pays two index reads, not two per table.
type CascadeRecord struct {
	// now holds the tables whose cascading key the index's newest DDL
	// snapshot records: the keys they have now. Each DDL snapshot covers
	// every schema capture follows, so the newest one answers for all.
	now map[string]bool
	// last is, per table, the newest detected_at of a DDL whose snapshot
	// records a cascading key of the table, read back to the since given.
	last map[string]time.Time
}

func cascadeKey(schema, table string) string {
	return strings.ToLower(schema) + "." + strings.ToLower(table)
}

// Has reports whether schema.table had a cascading foreign key at some point
// at or after since, as far as the record goes: its newest DDL snapshot holds
// one, or a DDL detected at or after since took a snapshot holding one. A key
// a later DDL dropped still counts, because the rows it changed meanwhile
// stay changed. since must not be before the since the record was read with.
//
// The newest snapshot counts whenever it was taken because detected_at is
// when a statement STARTED on the source: an ALTER that ran for hours across
// since is detected before it.
//
// What it cannot see, said so a caller does not lean on more: capture's DDL
// snapshot reads the source as it is when capture reads the statement, so a
// key added and dropped again before capture got there (capture behind, or
// stopped) is not recorded; nor is a key added by a statement that started
// before since and dropped by a later one.
func (r CascadeRecord) Has(schema, table string, since time.Time) bool {
	k := cascadeKey(schema, table)
	if r.now[k] {
		return true
	}
	at, ok := r.last[k]
	return ok && !at.Before(since)
}

// ReadCascadeRecord reads the record back to since. Both reads are index
// probes: schema_changes by idx_detected_at and its primary key, fk_constraints
// by its primary key, which leads with snapshot_id.
//
// known is false when the index cannot say: no schema_changes or
// fk_constraints table (1146), or an fk_constraints older than its rule
// columns (1054). The caller then knows what it knew before this record
// existed, and nothing more. Any other failure is an error.
func ReadCascadeRecord(ctx context.Context, db *sql.DB, since time.Time) (rec CascadeRecord, known bool, err error) {
	rec = CascadeRecord{now: map[string]bool{}, last: map[string]time.Time{}}
	rows, err := db.QueryContext(ctx, `SELECT schema_name, table_name FROM fk_constraints
		WHERE snapshot_id = (SELECT snapshot_id FROM schema_changes WHERE snapshot_id IS NOT NULL ORDER BY id DESC LIMIT 1)
		  AND `+cascadeRules)
	if indexCannotSay(err) {
		return CascadeRecord{}, false, nil
	}
	if err != nil {
		return CascadeRecord{}, false, fmt.Errorf("read the foreign keys of the newest DDL snapshot: %w", err)
	}
	for rows.Next() {
		var schema, table string
		if err := rows.Scan(&schema, &table); err != nil {
			rows.Close()
			return CascadeRecord{}, false, fmt.Errorf("read the foreign keys of the newest DDL snapshot: %w", err)
		}
		rec.now[cascadeKey(schema, table)] = true
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return CascadeRecord{}, false, fmt.Errorf("read the foreign keys of the newest DDL snapshot: %w", err)
	}

	rows, err = db.QueryContext(ctx, `SELECT f.schema_name, f.table_name, MAX(c.detected_at)
		FROM schema_changes c JOIN fk_constraints f ON f.snapshot_id = c.snapshot_id
		WHERE c.detected_at >= ? AND c.snapshot_id IS NOT NULL AND `+strings.ReplaceAll(strings.ReplaceAll(cascadeRules, "delete_rule", "f.delete_rule"), "update_rule", "f.update_rule")+`
		GROUP BY f.schema_name, f.table_name`, since.UTC())
	if indexCannotSay(err) {
		return CascadeRecord{}, false, nil
	}
	if err != nil {
		return CascadeRecord{}, false, fmt.Errorf("read the foreign keys recorded at DDLs since %s: %w", since.UTC().Format(time.RFC3339), err)
	}
	defer rows.Close()
	for rows.Next() {
		var schema, table string
		var at time.Time
		if err := rows.Scan(&schema, &table, &at); err != nil {
			return CascadeRecord{}, false, fmt.Errorf("read the foreign keys recorded at DDLs: %w", err)
		}
		// Schema names compare without case here, as the copy's do; two
		// spellings of one schema keep the newer instant.
		if k := cascadeKey(schema, table); at.After(rec.last[k]) {
			rec.last[k] = at
		}
	}
	if err := rows.Err(); err != nil {
		return CascadeRecord{}, false, fmt.Errorf("read the foreign keys recorded at DDLs: %w", err)
	}
	return rec, true, nil
}

// CascadeEdgesOfSnapshot returns the cascading foreign keys schema snapshot
// id records, narrowed to schemas (folded; nil: every schema). known is false
// as for CascadeRecordedSince.
func CascadeEdgesOfSnapshot(ctx context.Context, db *sql.DB, id int64, schemas []string) (edges []FKCascadeEdge, known bool, err error) {
	rows, err := db.QueryContext(ctx, `SELECT schema_name, table_name, column_name, referenced_schema_name, referenced_table_name, delete_rule, update_rule
		FROM fk_constraints WHERE snapshot_id = ? AND `+cascadeRules+`
		ORDER BY schema_name, table_name, column_name`, id)
	if indexCannotSay(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read the foreign keys of schema snapshot %d: %w", id, err)
	}
	defer rows.Close()
	keep := map[string]bool{}
	for _, s := range schemas {
		keep[strings.ToLower(s)] = true
	}
	for rows.Next() {
		var e FKCascadeEdge
		if err := rows.Scan(&e.Schema, &e.Table, &e.Column, &e.ReferencedSchema, &e.ReferencedTable, &e.DeleteRule, &e.UpdateRule); err != nil {
			return nil, false, fmt.Errorf("read the foreign keys of schema snapshot %d: %w", id, err)
		}
		if len(keep) > 0 && !keep[strings.ToLower(e.Schema)] {
			continue
		}
		edges = append(edges, e)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("read the foreign keys of schema snapshot %d: %w", id, err)
	}
	return edges, true, nil
}

// NewestSnapshotID is the highest schema snapshot id of the index, ok false
// when there is none or no schema_snapshots table.
func NewestSnapshotID(ctx context.Context, db *sql.DB) (id int64, ok bool, err error) {
	var n sql.NullInt64
	err = db.QueryRowContext(ctx, `SELECT MAX(snapshot_id) FROM schema_snapshots`).Scan(&n)
	if indexCannotSay(err) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read the newest schema snapshot: %w", err)
	}
	return n.Int64, n.Valid, nil
}

// indexCannotSay reports a table (1146) or column (1054) the index does not
// have yet.
func indexCannotSay(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && (me.Number == 1146 || me.Number == 1054)
}
