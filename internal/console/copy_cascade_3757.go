package console

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// A snapshot update carries a table's CREATE TABLE forward, and an ALTER
// TABLE that adds a foreign key changes no column, so the definition a copy's
// footer holds can lack a cascading key the source has now (#3757). The
// footer check (cascadingForeignKey) alone then lets the copy answer a child
// table whose rows the source changes with no event of their own. Capture
// records the source's foreign keys, with their rules, in fk_constraints at
// every schema snapshot it takes, and it takes one at every DDL: that record
// is asked too.

// cascadingChildren is the set of tables capture's record names as the child
// of a cascading foreign key, each schema from its newest schema snapshot,
// keyed by cascadeChildKey. nil: the index cannot say.
type cascadingChildren map[string]bool

// cascadeChildKey folds the name: the index keeps the names as the source
// wrote them, and a table answered under another case must not escape the
// check. Folding can refuse a table that could have been answered.
func cascadeChildKey(schema, table string) string {
	return strings.ToLower(schema) + "." + strings.ToLower(table)
}

func (c cascadingChildren) has(schema, table string) bool {
	return c[cascadeChildKey(schema, table)]
}

// cascadeMemo keeps, per index, the set read under its newest snapshot id,
// for at most cascadeMemoTTL: the read scans schema_snapshots, and fresh mode
// asks it for every statement. Read again when the newest id moves, and at the
// latest after cascadeMemoTTL, because snapshot ids can commit out of order:
// an id below the remembered newest that commits later moves nothing the key
// sees, and would otherwise stay unread until the next snapshot.
type cascadeMemo struct {
	mu   sync.Mutex
	byDB map[*sql.DB]cascadeSeen
	now  func() time.Time // nil: time.Now
}

type cascadeSeen struct {
	snapshotID int64
	at         time.Time
	children   cascadingChildren
}

const (
	cascadeMemoTTL = 30 * time.Second
	// cascadeMemoMax bounds the memo: one entry per index this daemon reads.
	cascadeMemoMax = 64
)

// children reads the cascading children of the index at db
// (metadata.NewestCascadeEdges). An index that cannot say (no snapshot, no
// table, rule columns older than cascade recovery) gives nil: the footer
// check alone, as before #3757. A key whose rules an older build left empty
// does not match. An error is not remembered.
func (m *cascadeMemo) children(ctx context.Context, db *sql.DB) (cascadingChildren, error) {
	var id sql.NullInt64
	err := db.QueryRowContext(ctx, `SELECT MAX(snapshot_id) FROM schema_snapshots`).Scan(&id)
	var me *mysql.MySQLError
	if errors.As(err, &me) && me.Number == 1146 {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the newest schema snapshot: %w", err)
	}
	if !id.Valid {
		return nil, nil
	}
	clock := m.now
	if clock == nil {
		clock = time.Now
	}
	now := clock()
	m.mu.Lock()
	seen, ok := m.byDB[db]
	m.mu.Unlock()
	if ok && seen.snapshotID == id.Int64 && now.Sub(seen.at) < cascadeMemoTTL {
		return seen.children, nil
	}
	edges, known, err := metadata.NewestCascadeEdges(ctx, db, nil)
	if err != nil {
		return nil, err
	}
	var out cascadingChildren
	if known {
		out = cascadingChildren{}
		for _, e := range edges {
			out[cascadeChildKey(e.Schema, e.Table)] = true
		}
	}
	m.mu.Lock()
	if m.byDB == nil || len(m.byDB) >= cascadeMemoMax {
		m.byDB = map[*sql.DB]cascadeSeen{}
	}
	m.byDB[db] = cascadeSeen{snapshotID: id.Int64, at: now, children: out}
	m.mu.Unlock()
	return out, nil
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
