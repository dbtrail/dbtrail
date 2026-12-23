package console

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/go-sql-driver/mysql"
)

// A snapshot update carries a table's CREATE TABLE forward, and an ALTER
// TABLE that adds a foreign key changes no column, so the definition a copy's
// footer holds can lack a cascading key the source has now (#3757). The
// footer check (cascadingForeignKey) alone then lets the copy answer a child
// table whose rows the source changes with no event of their own. Capture
// records the source's foreign keys, with their rules, in fk_constraints at
// every schema snapshot it takes, and it takes one at every DDL: that record
// is asked too.

// cascadingChildren is the set of tables that declare a cascading foreign key
// in the index's newest schema snapshot, keyed by cascadeChildKey.
type cascadingChildren map[string]bool

// cascadeChildKey folds the name: the index keeps the names as the source
// wrote them, and a table answered under another case must not escape the
// check. Folding can refuse a table that could have been answered, never the
// reverse.
func cascadeChildKey(schema, table string) string {
	return strings.ToLower(schema) + "." + strings.ToLower(table)
}

func (c cascadingChildren) has(schema, table string) bool {
	return c[cascadeChildKey(schema, table)]
}

// cascadeMemo keeps, per index, the set read for its newest snapshot, so a
// statement asks the index one small question while nothing changed.
type cascadeMemo struct {
	mu   sync.Mutex
	byDB map[*sql.DB]cascadeSeen
}

type cascadeSeen struct {
	snapshotID int64
	children   cascadingChildren
}

// cascadeMemoMax bounds the memo: one entry per index this daemon reads.
const cascadeMemoMax = 64

// children reads the cascading children of the index at db.
//
//   - No schema_snapshots or fk_constraints table (an index older than
//     either): nil, nothing is known beyond the footer, as before.
//   - Rules left empty by snapshots older than cascade recovery do not match,
//     as they did not before.
//   - The NEWEST snapshot covers every table capture records: capture's DDL
//     hook and the console's snapshot job both read the whole scope, and the
//     only writer of one-table snapshots is PostgreSQL's (WritePGSnapshot),
//     which never writes a MySQL index.
//   - The NEWEST snapshot: a key the source has now refuses. A key the copy's
//     own definition holds is refused by the footer check, so a key dropped
//     since still refuses.
func (m *cascadeMemo) children(ctx context.Context, db *sql.DB) (cascadingChildren, error) {
	var id sql.NullInt64
	err := db.QueryRowContext(ctx, `SELECT MAX(snapshot_id) FROM schema_snapshots`).Scan(&id)
	if missingIndexTable(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the newest schema snapshot: %w", err)
	}
	if !id.Valid {
		return nil, nil
	}
	m.mu.Lock()
	seen, ok := m.byDB[db]
	m.mu.Unlock()
	if ok && seen.snapshotID == id.Int64 {
		return seen.children, nil
	}
	rows, err := db.QueryContext(ctx, `SELECT schema_name, table_name FROM fk_constraints
		WHERE snapshot_id = ? AND (delete_rule IN ('CASCADE', 'SET NULL') OR update_rule IN ('CASCADE', 'SET NULL'))`, id.Int64)
	if missingIndexTable(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the foreign keys of schema snapshot %d: %w", id.Int64, err)
	}
	defer rows.Close()
	out := cascadingChildren{}
	for rows.Next() {
		var schema, table string
		if err := rows.Scan(&schema, &table); err != nil {
			return nil, fmt.Errorf("read the foreign keys of schema snapshot %d: %w", id.Int64, err)
		}
		out[cascadeChildKey(schema, table)] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the foreign keys of schema snapshot %d: %w", id.Int64, err)
	}
	m.mu.Lock()
	if m.byDB == nil || len(m.byDB) >= cascadeMemoMax {
		m.byDB = map[*sql.DB]cascadeSeen{}
	}
	m.byDB[db] = cascadeSeen{snapshotID: id.Int64, children: out}
	m.mu.Unlock()
	return out, nil
}

// missingIndexTable reports MySQL's "table does not exist" (1146).
func missingIndexTable(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1146
}

// cascadeRefusal is the refusal for a table capture's record names as the
// child of a cascading foreign key, "" for any other; the words are the
// footer check's, so both read the same to the person who asked.
func cascadeRefusal(c cascadingChildren, schema, table string) string {
	if !c.has(schema, table) {
		return ""
	}
	return fmt.Sprintf("%s.%s has a foreign key that changes its rows when another table changes, with no event of its own", schema, table)
}
