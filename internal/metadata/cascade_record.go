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
// to the statement through schema_changes.snapshot_id. Both reads below are
// index probes (schema_changes.idx_schema_table; the fk_constraints primary
// key, which leads with snapshot_id). Neither touches schema_snapshots beyond
// its newest id: that table holds a row per column per snapshot, is never
// pruned, and a GROUP BY over it is a scan of the whole history.

// cascadeRules is the filter for a key that changes the child's rows when
// its parent changes. InnoDB rejects SET DEFAULT, so it is not listed.
const cascadeRules = `(delete_rule IN ('CASCADE', 'SET NULL') OR update_rule IN ('CASCADE', 'SET NULL'))`

// CascadeRecordedSince reports whether a schema snapshot taken at a DDL of
// schema.table records a cascading foreign key of that table, for either of:
//
//   - a DDL detected at or after since: a key the table had at some point
//     after since, kept even if a later DDL dropped it, because the rows it
//     changed meanwhile stay changed;
//   - the table's newest DDL that took a snapshot, whenever it was detected:
//     a key the table has now. detected_at is when the statement STARTED on
//     the source, so an ALTER that ran for hours across since is detected
//     before it; the newest snapshot still holds its key.
//
// What it cannot see, said so a caller does not lean on more: capture's DDL
// snapshot reads the source as it is when capture reads the statement, so a
// key added and dropped again before capture got there (capture behind, or
// stopped) is not recorded; nor is a key added by a statement that started
// before since and was dropped by a later one.
//
// known is false when the index cannot say: no schema_changes or
// fk_constraints table (1146), or an fk_constraints older than its rule
// columns (1054). The caller then knows what it knew before this record
// existed, and nothing more. Any other failure is an error.
func CascadeRecordedSince(ctx context.Context, db *sql.DB, schema, table string, since time.Time) (found, known bool, err error) {
	// A statement recorded with no schema (an unqualified name the parser
	// could not place) may be this table's. The columns compare without
	// case, as MySQL names do on most servers.
	rows, err := db.QueryContext(ctx, `SELECT snapshot_id FROM schema_changes
		WHERE (schema_name = ? OR schema_name = '') AND table_name = ? AND detected_at >= ? AND snapshot_id IS NOT NULL
		UNION
		SELECT snapshot_id FROM (SELECT snapshot_id FROM schema_changes
			WHERE (schema_name = ? OR schema_name = '') AND table_name = ? AND snapshot_id IS NOT NULL
			ORDER BY id DESC LIMIT 1) newest`,
		schema, table, since.UTC(), schema, table)
	if indexCannotSay(err) {
		return false, false, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("read the schema changes of %s.%s since %s: %w", schema, table, since.UTC().Format(time.RFC3339), err)
	}
	var ids []any
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return false, false, fmt.Errorf("read the schema changes of %s.%s: %w", schema, table, err)
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return false, false, fmt.Errorf("read the schema changes of %s.%s: %w", schema, table, err)
	}
	if len(ids) == 0 {
		return false, true, nil
	}
	args := append(ids, schema, table)
	var one int
	err = db.QueryRowContext(ctx, `SELECT 1 FROM fk_constraints
		WHERE snapshot_id IN (`+strings.TrimRight(strings.Repeat("?,", len(ids)), ",")+`)
		  AND `+fkSchemaNameFolded+` = ? AND table_name = ? AND `+cascadeRules+` LIMIT 1`, args...).Scan(&one)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, true, nil
	case indexCannotSay(err):
		return false, false, nil
	case err != nil:
		return false, false, fmt.Errorf("read the foreign keys recorded for %s.%s: %w", schema, table, err)
	}
	return true, true, nil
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
