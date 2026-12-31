package mongobaseline

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/mongocolumns"
	"github.com/dbtrail/dbtrail/internal/mongostreamrun"
)

// Variables for the tests.
var (
	// pendingBytes of documents are held before they are written as files.
	pendingBytes = 64 << 20
	// maxChangeFiles are kept before they are joined in one, and a base is
	// written again when the changes are over rewriteRows and 1/rewriteShare of it.
	maxChangeFiles       = 8
	rewriteRows    int64 = groupRows
	rewriteShare   int64 = 5
)

const (
	pageRows = 1000
	// keepUnused is how long a file no longer used stays, for a report that is
	// still reading it.
	keepUnused = time.Hour
)

// Refresh applies the captured changes on the newest copy under root.
func Refresh(ctx context.Context, indexDSN, root string, log *slog.Logger) (*Copy, error) {
	if log == nil {
		log = slog.Default()
	}
	c, err := Open(ctx, root)
	if err != nil {
		return nil, err
	}
	unlock, err := lockDir(c.dir)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if c, err = openDir(ctx, c.dir); err != nil { // another refresh may have just ended
		return nil, err
	}
	db, err := config.Connect(indexDSN)
	if err != nil {
		return nil, fmt.Errorf("connect to the index: %w", err)
	}
	defer db.Close()
	// One view of the index for the whole refresh, so the position read is the
	// one of the changes read.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("read the index: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	st, err := mongostreamrun.ReadState(ctx, tx)
	if err != nil {
		return nil, err
	}
	if st.LostAt != c.LostAt {
		return nil, errors.New("capture lost changes after this copy was taken, so it cannot be brought up to date. Take a new copy with 'bintrail-mongo baseline'")
	}
	if st.Scope != c.Scope {
		return nil, errors.New("the collections being captured are not the ones of when this copy was taken. Take a new copy with 'bintrail-mongo baseline'")
	}
	if st.Position < c.Position {
		return nil, errors.New("this copy is ahead of the index: it was made with another one")
	}
	start := c.Position
	if start == 0 { // the first refresh
		start = ^uint64(0)
		for _, t := range c.Collections {
			start = min(start, t.From)
		}
		if len(c.Collections) == 0 {
			start = 0
		}
	}
	var dropped sql.Null[uint64]
	if err := tx.QueryRowContext(ctx, `SELECT dropped_below_unix FROM partition_history WHERE id = 1`).Scan(&dropped); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("read what the index still holds: %w", err)
	}
	if dropped.V > start>>32 {
		return nil, fmt.Errorf("the index no longer holds the changes since %s, which this copy needs: --rotate-retain removed them. Take a new copy with 'bintrail-mongo baseline', and refresh it more often than that",
			time.Unix(int64(start>>32), 0).UTC().Format(time.RFC3339))
	}
	r := &refresh{c: c, tx: tx, log: log, st: st, pending: map[string]map[string]change{}}
	if err := r.run(ctx, start); err != nil {
		return nil, err
	}
	if err := r.tidy(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

type refresh struct {
	c       *Copy
	tx      *sql.Tx
	log     *slog.Logger
	st      mongostreamrun.State
	pending map[string]map[string]change // collection, key: its last change
	bytes   int
	files   int
}

type change struct {
	seq uint64
	doc []byte // the document as the index has it, nil when it was deleted
}

type ddl struct {
	id, pos     uint64
	key, action string
}

func (r *refresh) run(ctx context.Context, start uint64) error {
	ddls, err := r.ddls(ctx, start)
	if err != nil {
		return err
	}
	apply := func(before uint64) {
		for len(ddls) > 0 && ddls[0].pos < before {
			r.ddl(ddls[0])
			ddls = ddls[1:]
		}
	}
	for {
		rows, err := r.tx.QueryContext(ctx, `SELECT event_id, end_pos, schema_name, table_name, event_type, pk_values, row_after
			FROM binlog_events WHERE event_id > ? AND event_timestamp >= ? ORDER BY event_id LIMIT ?`,
			r.c.EventID, time.Unix(int64(start>>32), 0).UTC(), pageRows)
		if err != nil {
			return fmt.Errorf("read the changes: %w", err)
		}
		n := 0
		for rows.Next() {
			var (
				id, pos      uint64
				db, coll, pk string
				typ          event.EventType
				doc          []byte
			)
			if err := rows.Scan(&id, &pos, &db, &coll, &typ, &pk, &doc); err != nil {
				rows.Close()
				return fmt.Errorf("read the changes: %w", err)
			}
			n++
			r.c.EventID = id
			apply(pos)
			t := r.c.Collections[db+"."+coll]
			if t == nil {
				t = &Collection{DB: db, Name: coll}
				if err := errors.Join(baseline.StorableName(db), baseline.StorableName(coll)); err != nil {
					t.Stale = "it cannot be stored: " + err.Error()
				}
				r.c.Collections[t.key()] = t
			}
			if pos <= t.From || t.Stale != "" {
				continue
			}
			if typ == event.EventDelete {
				doc = nil
			}
			m := r.pending[t.key()]
			if m == nil {
				m = map[string]change{}
				r.pending[t.key()] = m
			}
			r.bytes += len(doc) + len(pk) + 100 - len(m[pk].doc)
			m[pk] = change{id, doc}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return fmt.Errorf("read the changes: %w", err)
		}
		if n < pageRows {
			break
		}
		if r.bytes >= pendingBytes {
			// Saved only on the first refresh, whose copy nobody reads yet: a copy
			// in use goes from one position to the next at once, and never shows
			// half a transaction.
			if err := r.flush(r.c.Position == 0); err != nil {
				return err
			}
		}
	}
	apply(^uint64(0))
	for key, t := range r.c.Collections {
		if pos := max(r.st.Skipped[key], r.st.Skipped[""]); pos > t.From && t.Stale == "" {
			r.stale(t, "capture could not store a change of it")
		}
	}
	r.c.Position = r.st.Position
	return r.flush(true)
}

func (r *refresh) ddls(ctx context.Context, start uint64) ([]ddl, error) {
	rows, err := r.tx.QueryContext(ctx, `SELECT id, binlog_pos, schema_name, table_name, ddl_type FROM schema_changes
		WHERE id > ? AND binlog_pos > ? ORDER BY id`, r.c.DDLID, start)
	if err != nil {
		return nil, fmt.Errorf("read the collections dropped and renamed: %w", err)
	}
	defer rows.Close()
	var out []ddl
	for rows.Next() {
		var d ddl
		var db, coll string
		if err := rows.Scan(&d.id, &d.pos, &db, &coll, &d.action); err != nil {
			return nil, fmt.Errorf("read the collections dropped and renamed: %w", err)
		}
		d.key = db + "." + coll
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the collections dropped and renamed: %w", err)
	}
	return out, nil
}

func (r *refresh) ddl(d ddl) {
	r.c.DDLID = d.id
	t := r.c.Collections[d.key]
	if t == nil {
		if d.action == string(event.DDLDropTable) {
			return
		}
		db, coll, _ := strings.Cut(d.key, ".")
		t = &Collection{DB: db, Name: coll}
		r.c.Collections[d.key] = t
	}
	if d.pos <= t.From {
		return
	}
	if d.action != string(event.DDLDropTable) {
		// The documents of a renamed collection did not change, so the index has
		// none of them under the new name.
		r.stale(t, "it was renamed, or another collection was renamed to its name")
		return
	}
	r.clear(t)
	// One made again with the name starts from nothing, renamed before or not.
	t.Stale, t.From, t.Complete, t.Fields = "", d.pos, 0, nil
}

func (r *refresh) clear(t *Collection) {
	for _, ch := range r.pending[t.key()] {
		r.bytes -= len(ch.doc)
	}
	delete(r.pending, t.key())
	t.Base, t.BaseRows, t.Changes, t.ChangeRows, t.Misfits = "", 0, nil, 0, nil
}

func (r *refresh) stale(t *Collection, why string) {
	r.log.Warn("this collection's copy cannot be brought up to date; it has to be copied again", "collection", t.key(), "reason", why)
	r.clear(t)
	t.Stale = why
}

// flush writes a file of changes for each collection with some.
func (r *refresh) flush(save bool) error {
	for key, m := range r.pending {
		t := r.c.Collections[key]
		if err := r.write(t, m); err != nil {
			return fmt.Errorf("apply the changes of %s: %w", key, err)
		}
	}
	r.pending, r.bytes = map[string]map[string]change{}, 0
	if !save {
		return nil
	}
	return r.c.save()
}

func (r *refresh) write(t *Collection, m map[string]change) error {
	docs := make(map[string]bson.Raw, len(m))
	for pk, ch := range m {
		if ch.doc == nil {
			continue
		}
		var doc bson.Raw
		if err := bson.UnmarshalExtJSON(ch.doc, false, &doc); err != nil {
			return fmt.Errorf("the document %s: %w", pk, err)
		}
		docs[pk] = doc
	}
	if len(docs) == 0 && t.Base == "" && len(t.Changes) == 0 {
		return nil // nothing there to delete
	}
	if t.Fields == nil {
		var o mongocolumns.Observer
		for _, doc := range docs {
			if err := o.Add(doc); err != nil {
				return err
			}
		}
		t.Fields = o.Choose(mongocolumns.DefaultLimits)
	}
	name := r.newFile(t, "changes")
	f, err := createFile(r.c.path(name), t.Fields,
		mongocolumns.Field{Name: mongocolumns.SeqColumn, Type: mongocolumns.Type{Kind: mongocolumns.Int}},
		mongocolumns.Field{Name: mongocolumns.DeletedColumn, Type: mongocolumns.Type{Kind: mongocolumns.Bool}})
	if err != nil {
		return err
	}
	g := f.newGroup()
	for pk, ch := range m {
		doc, ok := docs[pk]
		var row mongocolumns.Row
		if ok {
			if row, err = mongocolumns.Split(doc, t.Fields); err != nil {
				break
			}
			if len(row.Misfits) > 0 && t.Misfits == nil {
				t.Misfits = map[string]int64{}
			}
			for _, p := range row.Misfits {
				t.Misfits[p]++
			}
		}
		if err = g.add(pk, row, len(doc), int64(ch.seq), !ok); err != nil {
			break
		}
	}
	if err == nil {
		err = g.end()
	}
	if err != nil {
		f.f.Close()
		return err
	}
	if err := f.close(nil); err != nil {
		return err
	}
	t.Changes = append(t.Changes, name)
	t.ChangeRows += int64(len(m))
	return nil
}

// newFile is a name no other file of the copy has.
func (r *refresh) newFile(t *Collection, kind string) string {
	r.files++
	return filepath.Join(t.DB, fmt.Sprintf("%s.%d-%d.%s", t.Name, time.Now().UnixNano(), r.files, kind))
}

// tidy joins the files of changes, so a report opens few and reads each document
// once.
func (r *refresh) tidy(ctx context.Context) error {
	keys := make([]string, 0, len(r.c.Collections))
	for k := range r.c.Collections {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		t := r.c.Collections[k]
		if len(t.Changes) == 0 {
			continue
		}
		switch {
		case t.ChangeRows > rewriteRows && t.ChangeRows > t.BaseRows/rewriteShare:
			name := r.newFile(t, "documents")
			n, err := r.c.rewrite(ctx, r.c.Select(t), name)
			if err != nil {
				return err
			}
			t.Base, t.BaseRows, t.Changes, t.ChangeRows = name, n, nil, 0
		case len(t.Changes) > maxChangeFiles:
			name := r.newFile(t, "changes")
			n, err := r.c.rewrite(ctx, r.c.lastChanges(t), name)
			if err != nil {
				return err
			}
			t.Changes, t.ChangeRows = []string{name}, n
		default:
			continue
		}
		if err := r.c.save(); err != nil {
			return err
		}
	}
	return r.c.removeUnused()
}

// removeUnused deletes the files no collection is made of. It leaves the copy's
// own .parquet files, which _MANIFEST lists.
func (c *Copy) removeUnused() error {
	used := map[string]bool{}
	for _, t := range c.Collections {
		used[t.Base] = true
		for _, f := range t.Changes {
			used[f] = true
		}
	}
	return filepath.WalkDir(c.dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(c.dir, path)
		if err != nil || used[rel] || !(strings.HasSuffix(rel, ".changes") || strings.HasSuffix(rel, ".documents") || strings.HasSuffix(rel, ".tmp")) {
			return err
		}
		if info, err := d.Info(); err != nil || time.Since(info.ModTime()) < keepUnused {
			return nil
		}
		return os.Remove(path)
	})
}

// saveFirst writes the state of a copy just read.
func saveFirst(dir string, st mongostreamrun.State, tables []*table) error {
	c := &Copy{dir: dir, LostAt: st.LostAt, Scope: st.Scope, Collections: map[string]*Collection{}}
	for _, t := range tables {
		col := &Collection{DB: t.DB, Name: t.Name, Fields: t.cols, From: t.from, Complete: t.complete,
			Base: filepath.Join(t.DB, t.Name+".parquet"), BaseRows: t.docs, Misfits: t.misfits}
		c.Collections[col.key()] = col
	}
	return c.save()
}

func quoteName(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
func quoteText(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
