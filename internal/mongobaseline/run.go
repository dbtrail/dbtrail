// Package mongobaseline reads the collections of a MongoDB once and writes each
// as a Parquet file with typed columns: the base the changes in the index are
// applied on. It is what `bintrail-mongo baseline` runs.
//
// EXPERIMENTAL (#3940).
//
// The copy is not of one instant. MongoDB keeps the history a read of one instant
// needs for 5 minutes by default, and a large collection takes longer. Instead,
// each file says two positions of the cluster:
//
//   - FromKey: taken before the first document was read. Every change after it is
//     to be applied on the file.
//   - CompleteKey: taken after the last one was read. Some documents of the file
//     are as of this moment, so the file is only good with every change up to here
//     applied: not before capture has passed it, and not for an earlier moment.
//
// Applying a change the file already has does no harm, as a change carries the
// whole document. A collection dropped while it was read has its drop among the
// changes too, and applying those has to empty the file at that point.
package mongobaseline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"golang.org/x/sync/errgroup"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/mongocapture"
	"github.com/dbtrail/dbtrail/internal/mongocolumns"
	"github.com/dbtrail/dbtrail/internal/mongostreamrun"
)

// Keys in each file's footer.
const (
	FromKey     = "bintrail.mongo_from_position"
	CompleteKey = "bintrail.mongo_complete_position"
	// ColumnsKey is what the columns do not say by themselves, a Columns in JSON.
	ColumnsKey = "bintrail.mongo_columns"
)

// Columns is the ColumnsKey footer.
type Columns struct {
	// Types is each column's type as DuckDB writes it, in order, without the key
	// and the rest.
	Types []Column `json:"types"`
	// Fields is the same as the program needs it, to put changes in them.
	Fields []mongocolumns.Field `json:"fields"`
	// Misfits is how many documents have a value of another type in a column
	// ("a.b"), which is NULL there: a report on it does not cover them.
	Misfits map[string]int64 `json:"misfits,omitempty"`
	// Rest is how many documents have something in the rest column.
	Rest int64 `json:"rest"`
}

// Column is a name and a type.
type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// Config is one copy.
type Config struct {
	IndexDSN  string
	SourceURI string
	OutputDir string
	// Parallelism is how many ranges are read at once.
	Parallelism int
	Logger      *slog.Logger
}

// Stats is what a run did.
type Stats struct {
	Dir         string
	Collections int
	Documents   int64
	// Complete is the newest CompleteKey of the files, and Captured whether the
	// index had every change up to it when the run ended.
	Complete uint64
	Captured bool
	// LeftOut are the collections that cannot be stored, with why.
	LeftOut []string
}

const (
	sampleDocs  = 5000
	sampleBytes = 128 << 20
	maxRanges   = 256
)

// rangeRows is the documents a range is planned to have; a variable for the tests.
var rangeRows int64 = groupRows

// Run copies every collection the index's capture reads.
func Run(ctx context.Context, cfg Config) (stats Stats, err error) {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	if cfg.Parallelism < 1 {
		return stats, fmt.Errorf("invalid --parallelism %d: it must be at least 1", cfg.Parallelism)
	}
	db, err := config.Connect(cfg.IndexDSN)
	if err != nil {
		return stats, fmt.Errorf("connect to the index: %w", err)
	}
	defer db.Close()
	// Before MongoDB is asked for a position: a change that capture did not read
	// because it had not started must not be after it.
	before, err := mongostreamrun.ReadState(ctx, db)
	if err != nil {
		return stats, err
	}
	src, err := mongocapture.Connect(ctx, mongocapture.Config{URI: cfg.SourceURI, Filters: before.Filters, Logger: log})
	if err != nil {
		return stats, err
	}
	defer src.Close()
	if before.Identity != "" && src.Identity != "" && before.Identity != src.Identity {
		return stats, fmt.Errorf("this index holds the changes of %s and --source-uri is %s", before.Identity, src.Identity)
	}
	all, err := src.Collections(ctx)
	if err != nil {
		return stats, err
	}
	var colls []mongocapture.Collection
	for _, c := range all {
		name := c.DB + "." + c.Name
		if err := errors.Join(baseline.StorableName(c.DB), baseline.StorableName(c.Name)); err != nil {
			stats.LeftOut = append(stats.LeftOut, name+": "+err.Error())
			log.Warn("a collection is left out of the copy", "collection", name, "reason", err)
			continue
		}
		if !c.Images {
			log.Warn("the updates and deletes of this collection are not captured, so its copy will fall behind until its images are turned on and it is copied again",
				"collection", name, "turn_on_with", mongocapture.EnableImages(c.DB, c.Name))
		}
		colls = append(colls, c)
	}
	if len(colls) == 0 {
		return stats, errors.New("there is no collection to copy among the ones this index captures")
	}

	taken := time.Now().UTC().Format(time.RFC3339)
	stats.Dir = filepath.Join(cfg.OutputDir, strings.ReplaceAll(taken, ":", "-"))
	if err := os.MkdirAll(cfg.OutputDir, 0o755); err != nil {
		return stats, fmt.Errorf("create the output folder: %w", err)
	}
	if err := os.Mkdir(stats.Dir, 0o755); err != nil { // another run of this second
		return stats, fmt.Errorf("create the folder of the copy: %w", err)
	}
	// Without it a run killed half way would leave a folder that reads as whole.
	if err := baseline.WriteIncompleteMarker(stats.Dir); err != nil {
		return stats, err
	}

	// One pool for every collection: a single large one uses all of it, and so do
	// a thousand small ones.
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(cfg.Parallelism)
	var done sync.WaitGroup
	var mu sync.Mutex
	var tables []*table
	for _, c := range colls {
		t := &table{Collection: c, src: src, log: log, taken: taken,
			path: filepath.Join(stats.Dir, c.DB, c.Name+".parquet"), misfits: map[string]int64{}}
		if err := t.start(gctx); err != nil {
			if gctx.Err() == nil || ctx.Err() != nil {
				g.Go(func() error { return err })
			}
			break
		}
		done.Add(1)
		t.left.Store(int64(len(t.bounds)) + 1)
		for i := range len(t.bounds) + 1 {
			g.Go(func() error {
				err := t.read(gctx, i)
				if t.left.Add(-1) > 0 {
					return err
				}
				defer done.Done()
				if err != nil || gctx.Err() != nil {
					t.file.f.Close()
					return err
				}
				if err := t.finish(gctx); err != nil {
					return err
				}
				mu.Lock()
				defer mu.Unlock()
				tables = append(tables, t)
				stats.Collections++
				stats.Documents += t.docs
				stats.Complete = max(stats.Complete, t.complete)
				return nil
			})
		}
	}
	err = g.Wait()
	done.Wait()
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return stats, err
	}

	// A capture that lost changes since the copy began cannot complete it.
	after, err := mongostreamrun.ReadState(ctx, db)
	if err != nil {
		return stats, err
	}
	if after.LostAt != before.LostAt {
		return stats, errors.New("capture lost changes while the collections were read, so this copy cannot be brought up to date and was not published. Take another one")
	}
	if after.Scope != before.Scope {
		return stats, errors.New("the collections being captured changed while they were read, so this copy was not published. Take another one")
	}
	stats.Captured = after.Position >= stats.Complete

	if err := baselineintegrity.WriteManifest(stats.Dir); err != nil {
		return stats, fmt.Errorf("write the checksums of the copy: %w", err)
	}
	if err := saveFirst(stats.Dir, before, tables); err != nil {
		return stats, err
	}
	// The views.sql that other sources get beside a snapshot reads its files as
	// they are, and these are only good with the changes applied.
	baseline.SetSnapshotViewsWriter(nil)
	if err := baseline.CompleteSnapshot(stats.Dir); err != nil {
		return stats, fmt.Errorf("publish the copy: %w", err)
	}
	return stats, nil
}

// table is one collection being copied.
type table struct {
	mongocapture.Collection
	src      *mongocapture.Source
	log      *slog.Logger
	taken    string
	path     string
	file     *file
	cols     []mongocolumns.Field
	bounds   []bson.RawValue
	left     atomic.Int64 // ranges not read yet
	from     uint64
	complete uint64

	mu      sync.Mutex
	docs    int64
	rest    int64
	misfits map[string]int64
}

// start chooses the columns and the ranges, and creates the file.
func (t *table) start(ctx context.Context) error {
	name := t.DB + "." + t.Name
	err := t.src.Retry(ctx, "look at "+name, func() (err error) {
		if t.from, err = t.src.Now(ctx); err != nil {
			return err
		}
		var o mongocolumns.Observer
		if err := t.src.Sample(ctx, t.DB, t.Name, sampleDocs, sampleBytes, o.Add); err != nil {
			return err
		}
		t.cols = o.Choose(mongocolumns.DefaultLimits)
		n, err := t.src.Count(ctx, t.DB, t.Name)
		if err != nil {
			return err
		}
		t.bounds, err = t.src.Bounds(ctx, t.DB, t.Name, int(min(n/rangeRows+1, maxRanges)))
		return err
	})
	if err != nil {
		return err
	}
	t.log.Info("copying a collection", "collection", name, "columns", len(t.cols), "ranges", len(t.bounds)+1)
	t.file, err = createFile(t.path, t.cols)
	return err
}

// read copies range i.
func (t *table) read(ctx context.Context, i int) error {
	var from, to bson.RawValue
	if i > 0 {
		from = t.bounds[i-1]
	}
	if i < len(t.bounds) {
		to = t.bounds[i]
	}
	g := t.file.newGroup()
	var docs, rest int64
	misfits := map[string]int64{}
	err := t.src.ReadRange(ctx, t.DB, t.Name, from, to, t.from, func(pk string, doc bson.Raw) error {
		row, err := mongocolumns.Split(doc, t.cols)
		if err != nil {
			return fmt.Errorf("read the document %s of %s.%s: %w", pk, t.DB, t.Name, err)
		}
		docs++
		if row.Rest != nil {
			rest++
		}
		for _, m := range row.Misfits {
			misfits[m]++
		}
		return g.add(pk, row, len(doc))
	})
	if err != nil {
		return err
	}
	if err := g.end(); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.docs += docs
	t.rest += rest
	for k, n := range misfits {
		t.misfits[k] += n
	}
	return nil
}

func (t *table) finish(ctx context.Context) (err error) {
	if err := t.src.Retry(ctx, "ask for the position", func() (err error) {
		t.complete, err = t.src.Now(ctx)
		return err
	}); err != nil {
		t.file.f.Close()
		return err
	}
	cols := Columns{Misfits: t.misfits, Rest: t.rest, Fields: t.cols, Types: make([]Column, len(t.cols))}
	for i, c := range t.cols {
		cols.Types[i] = Column{Name: c.Name, Type: c.Type.DDL()}
	}
	text, err := json.Marshal(cols)
	if err != nil {
		t.file.f.Close()
		return err
	}
	err = t.file.close(map[string]string{
		FromKey:                           strconv.FormatUint(t.from, 10),
		CompleteKey:                       strconv.FormatUint(t.complete, 10),
		ColumnsKey:                        string(text),
		baseline.MetaKeySnapshotTimestamp: t.taken,
		baseline.MetaKeySnapshotProducer:  baseline.ProducerDump,
		baseline.MetaKeyLastDumpAt:        t.taken,
		baseline.MetaKeyRowCount:          strconv.FormatInt(t.docs, 10),
		"bintrail.source_database":        t.DB,
		"bintrail.source_table":           t.Name,
		"bintrail.bintrail_version":       baseline.Version,
	})
	if err != nil {
		return err
	}
	if len(t.misfits) > 0 {
		t.log.Info("some fields have values of more than one type; the ones that do not fit their column are in the column "+mongocolumns.RestColumn,
			"collection", t.DB+"."+t.Name, "documents_by_field", t.misfits)
	}
	return nil
}
