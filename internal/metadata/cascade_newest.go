package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// NewestCascadeEdges returns the cascading foreign keys (CASCADE or SET NULL,
// on delete or on update) of capture's record of the source, each schema read
// from the newest schema snapshot that holds it (#3757). Per schema, because a
// snapshot can be narrower than capture's scope (`bintrail snapshot
// --schemas`), and from schema_snapshots, because a snapshot whose source had
// no foreign key left writes no fk_constraints row: the newest snapshot with
// any such row (CascadeConstraintsInIndex) still names a key dropped since.
//
// Limits, said so a caller does not lean on more: "newest" is the highest
// id, and two snapshots taken at once can commit their ids out of the order
// they read the source in, so a key can be read from the older reading until
// the next snapshot (as the schema resolver is). Schema names are folded, so
// two schemas whose names differ only in case (lower_case_table_names=0)
// share one newest snapshot, and a key of the one last read in an older one
// is not seen.
//
// schemas narrows the result (folded; nil: every schema). known is false when
// the index cannot say: no snapshot yet, no schema_snapshots or fk_constraints
// table (1146), or an fk_constraints older than its rule columns (1054). The
// caller then knows what it knew before this record existed, and nothing
// more. Any other failure is an error.
func NewestCascadeEdges(ctx context.Context, db *sql.DB, schemas []string) (edges []FKCascadeEdge, known bool, err error) {
	// Grouped by table, not by schema: MAX of the column right after the
	// grouped ones in idx_table_snapshot (schema_name, table_name,
	// snapshot_id) is one index probe per table, where a GROUP BY schema_name
	// alone reads every row of a table that grows with every DDL snapshot.
	rows, err := db.QueryContext(ctx, `SELECT schema_name, MAX(snapshot_id) FROM schema_snapshots GROUP BY schema_name, table_name`)
	if indexCannotSay(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read the newest schema snapshot of each schema: %w", err)
	}
	newest := map[string]int64{}
	for rows.Next() {
		var schema string
		var id int64
		if err := rows.Scan(&schema, &id); err != nil {
			rows.Close()
			return nil, false, fmt.Errorf("read the newest schema snapshot of each schema: %w", err)
		}
		if old, ok := newest[strings.ToLower(schema)]; !ok || id > old {
			newest[strings.ToLower(schema)] = id
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, false, fmt.Errorf("read the newest schema snapshot of each schema: %w", err)
	}
	if len(schemas) > 0 {
		keep := map[string]bool{}
		for _, s := range schemas {
			keep[strings.ToLower(s)] = true
		}
		for s := range newest {
			if !keep[s] {
				delete(newest, s)
			}
		}
	}
	if len(newest) == 0 {
		return nil, false, nil
	}
	ids := make([]any, 0, len(newest))
	seen := map[int64]bool{}
	for _, id := range newest {
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	q := `SELECT snapshot_id, schema_name, table_name, column_name, referenced_schema_name, referenced_table_name, delete_rule, update_rule
		FROM fk_constraints
		WHERE snapshot_id IN (` + strings.TrimRight(strings.Repeat("?,", len(ids)), ",") + `)
		  AND (delete_rule IN ('CASCADE', 'SET NULL') OR update_rule IN ('CASCADE', 'SET NULL'))
		ORDER BY schema_name, table_name, column_name`
	fk, err := db.QueryContext(ctx, q, ids...)
	if indexCannotSay(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read the foreign keys of the newest schema snapshots: %w", err)
	}
	defer fk.Close()
	for fk.Next() {
		var id int64
		var e FKCascadeEdge
		if err := fk.Scan(&id, &e.Schema, &e.Table, &e.Column, &e.ReferencedSchema, &e.ReferencedTable, &e.DeleteRule, &e.UpdateRule); err != nil {
			return nil, false, fmt.Errorf("read the foreign keys of the newest schema snapshots: %w", err)
		}
		// A row of a snapshot that is the newest of another schema only.
		if newest[strings.ToLower(e.Schema)] != id {
			continue
		}
		edges = append(edges, e)
	}
	if err := fk.Err(); err != nil {
		return nil, false, fmt.Errorf("read the foreign keys of the newest schema snapshots: %w", err)
	}
	return edges, true, nil
}

// indexCannotSay reports a table (1146) or column (1054) the index does not
// have yet.
func indexCannotSay(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && (me.Number == 1146 || me.Number == 1054)
}
