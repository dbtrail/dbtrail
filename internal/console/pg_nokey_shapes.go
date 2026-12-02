package console

import (
	"context"
	"database/sql"
	"log/slog"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// pgKeyShapesMemo keeps, per index, the newest shape capture recorded of each
// PostgreSQL table (metadata.LoadPGShapes), read again only when a newer
// schema snapshot appears. An update of the copy decides a table's key by
// the index's newest shape (pgtable.go), so the PostgreSQL port does too
// (pgCut.noKey): a table whose key was dropped after its last full read
// is one with no key, though its file's footer still records the key.
//
// mu guards by and every entry. One load per index at a time: a statement
// that comes while it runs uses the shapes read before, or the footer alone
// when there are none.
type pgKeyShapesMemo struct {
	mu sync.Mutex
	by map[*sql.DB]*pgKeyShapes
}

// pgKeyShapes is one index's newest shape of each table, by schema and name,
// and the newest schema snapshot it was read at.
type pgKeyShapes struct {
	snapshotID int64
	shapes     map[string]metadata.PGRelationSchema
	loading    bool
	// failedID and failedAt: the snapshot whose shapes last failed to load,
	// and when. It is not tried again before pgKeyShapesRetry: a load can
	// take its whole deadline, and every statement would wait for it.
	failedID int64
	failedAt time.Time
}

// pgKeyShapesRetry is how long a load of an index's shapes that failed is not
// tried again for the same schema snapshot; the shapes read before answer
// meanwhile.
const pgKeyShapesRetry = time.Minute

// pgKeyShapesMax bounds the memo: an index whose server was removed is not
// asked again, and the memo starts over past this many.
const pgKeyShapesMax = 64

// shapeOf is, for the index db, the newest shape capture recorded of a table,
// by its schema and name as PostgreSQL writes them; nil when the index holds
// no shape or cannot be read, and the footer alone then says (pgCut.noKey).
func (m *pgKeyShapesMemo) shapeOf(ctx context.Context, db *sql.DB) func(schema, table string) (metadata.PGRelationSchema, bool) {
	if db == nil {
		return nil
	}
	var id int64
	if err := db.QueryRowContext(ctx, "SELECT COALESCE(MAX(snapshot_id), 0) FROM schema_snapshots").Scan(&id); err != nil {
		pgWarnKeyShapesUnread(err)
		return nil
	}
	if id == 0 {
		return nil
	}
	m.mu.Lock()
	e := m.by[db]
	if e != nil && (e.snapshotID == id || e.loading || (e.failedID == id && time.Since(e.failedAt) < pgKeyShapesRetry)) {
		shapes := e.shapes
		m.mu.Unlock()
		return pgShapeLookup(shapes)
	}
	if e == nil {
		if m.by == nil || len(m.by) >= pgKeyShapesMax {
			m.by = map[*sql.DB]*pgKeyShapes{}
		}
		e = &pgKeyShapes{}
		m.by[db] = e
	}
	e.loading = true
	m.mu.Unlock()

	loaded, err := metadata.LoadPGShapes(ctx, db, 0)
	var shapes map[string]metadata.PGRelationSchema
	if err == nil {
		shapes = make(map[string]metadata.PGRelationSchema, len(loaded))
		for _, s := range loaded {
			k := pgShapeKey(s.Relation.Schema, s.Relation.Table)
			// One name, several OIDs (a table dropped and made again): the
			// newest.
			if was, ok := shapes[k]; !ok || s.Relation.SeenLSN >= was.SeenLSN {
				shapes[k] = s.Relation
			}
		}
	}
	m.mu.Lock()
	e.loading = false
	if err != nil {
		// The shapes read before answer, until a retry. A load cut short by
		// the statement that ran it (its client left, its time ran out) is
		// not the index failing: the next statement tries again.
		if ctx.Err() == nil {
			e.failedID, e.failedAt = id, time.Now()
		}
		shapes = e.shapes
	} else {
		e.snapshotID, e.shapes = id, shapes
	}
	m.mu.Unlock()
	if err != nil {
		pgWarnKeyShapesUnread(err)
	}
	return pgShapeLookup(shapes)
}

// pgShapeLookup looks a table up in shapes; nil for none.
func pgShapeLookup(shapes map[string]metadata.PGRelationSchema) func(schema, table string) (metadata.PGRelationSchema, bool) {
	if shapes == nil {
		return nil
	}
	return func(schema, table string) (metadata.PGRelationSchema, bool) {
		s, ok := shapes[pgShapeKey(schema, table)]
		return s, ok && len(s.Columns) > 0
	}
}

// pgShapeKey is the key of schema.table in a memo's shapes: a dot is a
// character of a PostgreSQL name, so schema "a.b" with table c and schema a
// with table "b.c" would share "a.b.c".
func pgShapeKey(schema, table string) string { return schema + "\x00" + table }

// pgKeyShapesWarned is when pgWarnKeyShapesUnread last said so at warn
// level, for the process.
var pgKeyShapesWarned struct {
	mu sync.Mutex
	at time.Time
}

// pgWarnKeyShapesUnread logs that the index's shapes could not be read for
// the PostgreSQL port's list: at warn level at most once a minute, at debug
// level in between, since it is asked before every statement for the copy.
func pgWarnKeyShapesUnread(err error) {
	pgKeyShapesWarned.mu.Lock()
	due := time.Since(pgKeyShapesWarned.at) >= time.Minute
	if due {
		pgKeyShapesWarned.at = time.Now()
	}
	pgKeyShapesWarned.mu.Unlock()
	const msg = "console: the index's table shapes could not be read; the PostgreSQL port tells a table with no primary key by its snapshot file alone, which misses one whose key was dropped after its last full read"
	if due {
		slog.Warn(msg+" (said once a minute)", "error", err)
		return
	}
	slog.Debug(msg, "error", err)
}
