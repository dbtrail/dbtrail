package mongobaseline

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/mongocolumns"
)

// stateName is the file of a copy that says which files each collection is made
// of. It is replaced whole, so a reader sees the copy before a refresh or after
// it, and a refresh that is killed leaves the one before.
const stateName = "_mongo_state.json"

const stateVersion = 1

// Copy is a copy of the collections and the changes applied on it.
type Copy struct {
	Version int `json:"version"`
	// Position: every change up to it is in, of the collections that are not Stale.
	Position uint64 `json:"position"`
	// EventID and DDLID are the last rows read of binlog_events and
	// schema_changes.
	EventID uint64 `json:"event_id"`
	DDLID   uint64 `json:"ddl_id"`
	// LostAt and Scope are mongostreamrun.State's when the copy was read.
	LostAt      string                 `json:"lost_at"`
	Scope       string                 `json:"scope"`
	Collections map[string]*Collection `json:"collections"` // by "db.coll"

	dir string
}

// Collection is one collection of a Copy.
type Collection struct {
	DB     string               `json:"db"`
	Name   string               `json:"name"`
	Fields []mongocolumns.Field `json:"fields"`
	// From: the changes after it are to be applied on Base.
	From uint64 `json:"from"`
	// Complete: the collection is not to be read before Position passes it.
	Complete uint64 `json:"complete"`
	// Base is the file of documents, "" when there is none: the collection was
	// created or dropped after the copy.
	Base     string `json:"base,omitempty"`
	BaseRows int64  `json:"base_rows"`
	// Changes are the files of changes, whose documents replace the base's.
	Changes    []string `json:"changes,omitempty"`
	ChangeRows int64    `json:"change_rows"`
	// Stale is why the copy of this collection cannot be used any more, and has
	// to be taken again.
	Stale string `json:"stale,omitempty"`
	// Misfits is Columns.Misfits, of the documents and changes read so far.
	Misfits map[string]int64 `json:"misfits,omitempty"`
}

// AsOf is the time of Position: what a report on the copy is of.
func (c *Copy) AsOf() string {
	return time.Unix(int64(c.Position>>32), 0).UTC().Format(time.RFC3339)
}

// Dir is the copy's folder.
func (c *Copy) Dir() string { return c.dir }

// ErrNoCopy: there is no complete copy in the folder.
var ErrNoCopy = errors.New("there is no copy of the collections in this folder: take one with 'bintrail-mongo baseline'")

// Open reads the newest complete copy under root.
func Open(ctx context.Context, root string) (*Copy, error) {
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNoCopy
	}
	if err != nil {
		return nil, fmt.Errorf("look for the copy: %w", err)
	}
	// The names are times, so the last one is the newest.
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() > entries[j].Name() })
	for _, e := range entries {
		dir := filepath.Join(root, e.Name())
		if !e.IsDir() {
			continue
		}
		if _, err := os.Stat(filepath.Join(dir, baseline.SuccessMarker)); err != nil {
			continue
		}
		return openDir(ctx, dir)
	}
	return nil, ErrNoCopy
}

// ErrBusy: another refresh of the copy is running.
var ErrBusy = errors.New("another refresh of this copy is running")

func openDir(ctx context.Context, dir string) (*Copy, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	c := &Copy{dir: dir}
	b, err := os.ReadFile(filepath.Join(dir, stateName))
	if errors.Is(err, os.ErrNotExist) {
		return c, fmt.Errorf("%s was made by another version of bintrail-mongo and cannot be used: take a new copy with 'bintrail-mongo baseline'", dir)
	}
	if err != nil {
		return nil, fmt.Errorf("read the state of the copy: %w", err)
	}
	if err := json.Unmarshal(b, c); err != nil {
		return nil, fmt.Errorf("read the state of the copy: %w", err)
	}
	if c.Version != stateVersion {
		return nil, fmt.Errorf("%s was made by another version of bintrail-mongo and cannot be used: take a new copy with 'bintrail-mongo baseline'", dir)
	}
	return c, nil
}

func (c *Copy) save() error {
	c.Version = stateVersion
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(c.dir, stateName+".*")
	if err != nil {
		return fmt.Errorf("save the state of the copy: %w", err)
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(b)
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(tmp.Name(), 0o644)
	}
	if err == nil {
		err = os.Rename(tmp.Name(), filepath.Join(c.dir, stateName))
	}
	if err != nil {
		return fmt.Errorf("save the state of the copy: %w", err)
	}
	return nil
}

func (c *Collection) key() string { return c.DB + "." + c.Name }

// path is where a file of the copy is.
func (c *Copy) path(file string) string { return filepath.Join(c.dir, file) }

// Unusable says why a collection cannot be read now, "" when it can.
func (c *Copy) Unusable(t *Collection) string {
	switch {
	case t.Stale != "":
		return t.Stale + ". Take a new copy with 'bintrail-mongo baseline'"
	case c.Position < t.Complete:
		return "the changes made while it was copied have not been applied yet. Run 'bintrail-mongo refresh', with 'stream' running"
	}
	return ""
}

// Select is the query that reads a collection as it was at the copy's Position.
func (c *Copy) Select(t *Collection) string {
	cols := quoteName(mongocolumns.KeyColumn)
	for _, f := range t.Fields {
		cols += ", " + quoteName(f.Name)
	}
	cols += ", " + quoteName(mongocolumns.RestColumn)
	if len(t.Changes) == 0 {
		if t.Base == "" {
			return emptySelect(t)
		}
		return "SELECT " + cols + " FROM read_parquet(" + quoteText(c.path(t.Base)) + ")"
	}
	last := "SELECT " + cols + " FROM (" + c.lastChanges(t) + ") WHERE NOT " + mongocolumns.DeletedColumn
	if t.Base == "" {
		return last
	}
	return "SELECT " + cols + " FROM read_parquet(" + quoteText(c.path(t.Base)) + ") AS b ANTI JOIN (SELECT " + mongocolumns.KeyColumn +
		" FROM read_parquet(" + c.changeFiles(t) + ")) AS c USING (" + mongocolumns.KeyColumn + ") UNION ALL " + last
}

func (c *Copy) changeFiles(t *Collection) string {
	list := ""
	for i, f := range t.Changes {
		if i > 0 {
			list += ", "
		}
		list += quoteText(c.path(f))
	}
	return "[" + list + "]"
}

// lastChanges is the last change of each document. One file has each document
// once.
func (c *Copy) lastChanges(t *Collection) string {
	q := "SELECT * FROM read_parquet(" + c.changeFiles(t) + ")"
	if len(t.Changes) > 1 {
		q += " QUALIFY row_number() OVER (PARTITION BY " + mongocolumns.KeyColumn + " ORDER BY " + mongocolumns.SeqColumn + " DESC) = 1"
	}
	return q
}

func emptySelect(t *Collection) string {
	q := "SELECT NULL::VARCHAR AS " + mongocolumns.KeyColumn
	for _, f := range t.Fields {
		q += ", NULL::" + f.Type.DDL() + " AS " + quoteName(f.Name)
	}
	return q + ", NULL::VARCHAR AS " + mongocolumns.RestColumn + " WHERE false"
}

func (c *Copy) rewrite(ctx context.Context, query, file string) (rows int64, err error) {
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		return 0, err
	}
	defer duck.Close()
	path := c.path(file)
	// No ORDER BY: the order means nothing here and a sort of the whole takes
	// memory. The base keeps its own by _id, with the changed documents at the end.
	for _, q := range []string{
		"SET memory_limit='2GB'",
		"SET temp_directory=" + quoteText(filepath.Join(c.dir, ".tmp")),
		"COPY (" + query + ") TO " + quoteText(path+".tmp") + " (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE " + strconv.Itoa(groupRows) + ")",
	} {
		if _, err := duck.ExecContext(ctx, q); err != nil {
			os.Remove(path + ".tmp")
			return 0, fmt.Errorf("rewrite the files of the copy: %w", err)
		}
	}
	if err := duck.QueryRowContext(ctx, "SELECT count(*) FROM read_parquet("+quoteText(path+".tmp")+")").Scan(&rows); err != nil {
		return 0, fmt.Errorf("rewrite the files of the copy: %w", err)
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return 0, fmt.Errorf("rewrite the files of the copy: %w", err)
	}
	return rows, nil
}
