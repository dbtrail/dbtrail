package baseline

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

// Converting while the dump is still being written (#3822).
//
// A full read used to run in two steps: mydumper wrote the whole dump, and
// only then was any of it converted. The working folder had to hold the
// entire dump, and the conversion started only when the dump had ended.
//
// An EarlyConversion converts each data file as soon as mydumper has closed
// it. The caller runs mydumper so that it names every file it finishes
// (--stream=NO_STREAM_AND_NO_DELETE, with --chunk-filesize so that one large
// table is many files) and hands each name to FileWritten. A table's rows go
// into a Parquet file under EarlyDir in the snapshot folder, and a data file
// that has been read is emptied: it keeps its name, so the dump lists the
// same tables as before, and gives its room back.
//
// Nothing is published here. When mydumper has ended, the caller calls
// DumpEnded and passes the EarlyConversion to Run (Config.Early), which
// waits for the files still queued, then does everything it always did:
// reads the dump's metadata, decides which tables the snapshot holds, and
// for each table that was converted early stamps its file, closes it and
// moves it to its place instead of converting it again. A data file the
// early conversion did not read is read then. A table Run leaves out is
// discarded.
//
// The rows are parsed on the read's parsePool (#3852), which is started
// here and which Run then uses. While the dump runs only DumpWorkers of its
// workers parse, so that the conversion takes no CPU from mydumper: how
// long the source's snapshot stays open comes before how soon the read
// ends. Once the dump has ended, all of them do.
//
// What it does not do: hold mydumper back. Files queue up on disk while
// they wait, and the room saved is what was converted by the time mydumper
// ends, not the whole dump.

// EarlyDir is the folder, inside the snapshot folder, an early conversion
// writes its files to until Run moves them to their place. It is gone
// before a snapshot is published.
const EarlyDir = ".early"

// EarlyConfig is what an early conversion needs before the dump starts.
type EarlyConfig struct {
	InputDir     string // the dump folder mydumper writes into
	SnapDir      string // the snapshot folder Run will write: <output>/<timestamp>
	Compression  string // as Config.Compression
	RowGroupSize int    // as Config.RowGroupSize
	// DumpWorkers is how many of the pool's workers (tableWorkers) parse
	// while the dump still runs. 0 parses nothing until the dump has ended;
	// negative, or more than there are, means all of them.
	DumpWorkers int
}

// EarlyConversion converts a dump's data files while mydumper writes the
// rest. See the note at the top of this file.
type EarlyConversion struct {
	cfg    EarlyConfig
	ctx    context.Context
	cancel context.CancelFunc
	// The read's workers, Run's too. While the dump runs gate lets
	// DumpWorkers of them parse; once it has ended, all.
	pool *parsePool
	gate *slotGate
	// groupSlots are the read's row groups being encoded off their table's
	// goroutine (#3852), Run's too. A group takes a place of gate as well,
	// so while the dump runs parsing and encoding share DumpWorkers CPUs.
	groupSlots chan struct{}
	workers    int
	poolClose  sync.Once

	mu      sync.Mutex
	schemas map[string]string      // "<db>.<table>" as in file names → schema file
	tables  map[string]*earlyTable // same key
	pending []string               // data files named before their table's schema file
	ended   bool
	wg      sync.WaitGroup

	consumed atomic.Int64 // bytes of dump read and given back
}

type earlyTable struct {
	key  string
	conv *tableConv
	pool *parsePool

	mu    sync.Mutex
	cond  *sync.Cond
	queue []string
	ended bool

	// Written by the table's worker, read once it has ended.
	read map[string]bool // data files whose rows are in the file
	err  error
}

// StartEarlyConversion prepares the snapshot folder (created and marked
// incomplete, as Run does before it converts) and returns the conversion.
// Every path out must end in Run taking it (Config.Early) or in Abort.
func StartEarlyConversion(ctx context.Context, cfg EarlyConfig) (*EarlyConversion, error) {
	if cfg.RowGroupSize <= 0 {
		cfg.RowGroupSize = DefaultRowGroupSize
	}
	if cfg.Compression == "" {
		cfg.Compression = "zstd"
	}
	if err := ValidateCodec(cfg.Compression); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(cfg.SnapDir, EarlyDir), 0o755); err != nil {
		return nil, fmt.Errorf("create snapshot directory %s: %w", cfg.SnapDir, err)
	}
	// Fatal for the reason it is in Run (#467): files are about to be
	// written into a folder that, without the marker, reads as complete.
	if err := WriteIncompleteMarker(cfg.SnapDir); err != nil {
		os.Remove(filepath.Join(cfg.SnapDir, EarlyDir))
		return nil, fmt.Errorf("could not write incomplete-snapshot marker in %s: %w", cfg.SnapDir, err)
	}
	n := tableWorkers()
	if cfg.DumpWorkers < 0 || cfg.DumpWorkers > n {
		cfg.DumpWorkers = n
	}
	e := &EarlyConversion{cfg: cfg, workers: n, gate: newSlotGate(cfg.DumpWorkers), pool: newParsePool(n),
		schemas: make(map[string]string), tables: make(map[string]*earlyTable)}
	e.pool.gate = e.gate
	if n > 1 {
		e.groupSlots = make(chan struct{}, n)
	}
	e.ctx, e.cancel = context.WithCancel(ctx)
	return e, nil
}

// FileWritten is told the name of a file mydumper has finished writing into
// the dump folder. Any file may be named; only table schema files and .sql
// data files are acted on. It does not block on the conversion.
func (e *EarlyConversion) FileWritten(name string) {
	if e == nil {
		return
	}
	name = filepath.Base(name)
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ended {
		return
	}
	if base, ok := strings.CutSuffix(name, "-schema.sql"); ok {
		if _, _, ok := splitDBTable(base); ok {
			e.schemas[base] = filepath.Join(e.cfg.InputDir, name)
			e.placePendingLocked()
		}
		return
	}
	if !strings.HasSuffix(name, ".sql") || strings.HasSuffix(name, viewSchemaSuffix) {
		return
	}
	if !e.placeLocked(name) {
		e.pending = append(e.pending, name)
	}
}

// placeLocked queues a data file for its table. False when the table's
// schema file has not been named yet.
func (e *EarlyConversion) placeLocked(name string) bool {
	key, ok := e.tableOfDataFileLocked(name)
	if !ok {
		return false
	}
	t := e.tables[key]
	if t == nil {
		t = &earlyTable{key: key, read: make(map[string]bool)}
		t.cond = sync.NewCond(&t.mu)
		e.tables[key] = t
		e.wg.Add(1)
		go e.run(t, e.schemas[key])
	}
	t.mu.Lock()
	t.queue = append(t.queue, filepath.Join(e.cfg.InputDir, name))
	t.mu.Unlock()
	t.cond.Signal()
	return true
}

func (e *EarlyConversion) placePendingLocked() {
	rest := e.pending[:0]
	for _, name := range e.pending {
		if !e.placeLocked(name) {
			rest = append(rest, name)
		}
	}
	e.pending = rest
}

// tableOfDataFileLocked names the table a data file belongs to, as
// DiscoverDumpNames does: <db>.<table>.<chunk>.sql, or with
// --chunk-filesize <db>.<table>.<chunk>.<part>.sql. A table whose schema
// file was named under the longer reading wins.
func (e *EarlyConversion) tableOfDataFileLocked(name string) (string, bool) {
	base := strings.TrimSuffix(name, ".sql")
	dot := strings.LastIndex(base, ".")
	if dot <= 0 || !isNumericChunk(base[dot+1:]) {
		return "", false // the unchunked name of mydumper 0.10: left to Run
	}
	key := base[:dot]
	if _, ok := e.schemas[key]; ok {
		return key, true
	}
	if whole, ok := tableOfPart(key); ok {
		if _, ok := e.schemas[whole]; ok {
			return whole, true
		}
	}
	return "", false
}

// run is a table's worker: it converts the table's data files in the order
// mydumper finished them, until the dump has ended and the queue is empty.
func (e *EarlyConversion) run(t *earlyTable, schemaFile string) {
	defer e.wg.Done()
	db, table, _ := splitDBTable(t.key)
	tf := TableFiles{Database: db, Table: table, SchemaFile: schemaFile, Format: "sql"}
	next := func() (string, bool) {
		t.mu.Lock()
		defer t.mu.Unlock()
		for len(t.queue) == 0 && !t.ended {
			t.cond.Wait()
		}
		if len(t.queue) == 0 {
			return "", false
		}
		file := t.queue[0]
		t.queue = t.queue[1:]
		return file, true
	}
	first, ok := next()
	if !ok || e.ctx.Err() != nil {
		return
	}
	// The metadata of the file is set by Run, which knows it once the dump
	// has ended.
	conv, err := beginTable(tf, filepath.Join(e.cfg.SnapDir, EarlyDir, t.key+".parquet"),
		WriterConfig{Compression: e.cfg.Compression, RowGroupSize: e.cfg.RowGroupSize, TextDictionary: true,
			GroupSlots: e.groupSlots, GroupGate: e.gate})
	if err != nil {
		t.err = err
		return
	}
	t.conv, t.pool = conv, e.pool
	files := func() (string, bool) {
		if first != "" {
			f := first
			first = ""
			return f, true
		}
		return next()
	}
	// Emptied, not removed: the dump keeps listing the same tables, so a
	// table whose every file was read early is not taken for an empty one,
	// or for a view. Its text is in memory by now, on its way to the file.
	cut := func(file string) {
		t.read[file] = true
		if fi, err := os.Stat(file); err == nil {
			if err := os.Truncate(file, 0); err != nil {
				slog.Warn("could not empty a dump file that is already converted; it stays until the dump is removed",
					"file", file, "error", err)
			} else {
				e.consumed.Add(fi.Size())
			}
		}
	}
	n, err := convertSQLFilesParallel(e.ctx, tf, files, cut, conv.cols, conv.isLatin1, conv.textCheck, conv.w, conv.hasher, e.pool)
	conv.rowCount += n
	t.err = err
}

// DumpEnded says mydumper has ended: no more files will be named. The files
// already queued are still converted; Run waits for them.
func (e *EarlyConversion) DumpEnded() {
	if e == nil {
		return
	}
	e.mu.Lock()
	if e.ended {
		e.mu.Unlock()
		return
	}
	e.ended = true
	// mydumper is gone: every CPU is the conversion's.
	e.gate.setLimit(e.workers)
	tables := make([]*earlyTable, 0, len(e.tables))
	for _, t := range e.tables {
		tables = append(tables, t)
	}
	e.mu.Unlock()
	for _, t := range tables {
		t.mu.Lock()
		t.ended = true
		t.mu.Unlock()
		t.cond.Broadcast()
	}
}

// BytesConverted is how much of the dump has been read and given back.
func (e *EarlyConversion) BytesConverted() int64 {
	if e == nil {
		return 0
	}
	return e.consumed.Load()
}

// Abort stops the conversion and removes what it wrote: for a dump that
// failed, or a read given up before Run. The snapshot folder is removed
// only if nothing else is in it.
func (e *EarlyConversion) Abort() {
	if e == nil {
		return
	}
	e.cancel()
	e.DumpEnded()
	e.wg.Wait()
	e.discardRest()
	os.Remove(filepath.Join(e.cfg.SnapDir, IncompleteMarker))
	os.Remove(e.cfg.SnapDir) // only when empty
}

// wait blocks until every queued file is converted. Run calls it first.
func (e *EarlyConversion) wait() {
	e.DumpEnded()
	e.wg.Wait()
}

// take hands Run the early conversion of the table with this schema file,
// nil when it has none. A table is taken once.
func (e *EarlyConversion) take(schemaFile string) *earlyTable {
	if e == nil {
		return nil
	}
	key, ok := strings.CutSuffix(filepath.Base(schemaFile), "-schema.sql")
	if !ok {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	t := e.tables[key]
	delete(e.tables, key)
	return t
}

// discardRest removes the files of the tables Run did not take (a table it
// left out, a table of a failed run) and the folder they were in.
func (e *EarlyConversion) discardRest() {
	if e == nil {
		return
	}
	e.mu.Lock()
	for key, t := range e.tables {
		if t.conv != nil {
			t.conv.abandon()
		}
		delete(e.tables, key)
	}
	e.mu.Unlock()
	e.poolClose.Do(e.pool.close)
	if err := os.Remove(filepath.Join(e.cfg.SnapDir, EarlyDir)); err != nil && !os.IsNotExist(err) {
		slog.Warn("could not remove the early conversion's folder", "path", filepath.Join(e.cfg.SnapDir, EarlyDir), "error", err)
	}
}

// finish completes a table that was converted early: the data files the
// early conversion did not read are read now, the file is stamped with md,
// closed, and moved to outPath. Returns the rows written.
func (t *earlyTable) finish(ctx context.Context, tf TableFiles, outPath string, md map[string]string, cfg WriterConfig) (int64, error) {
	if t.err != nil {
		if t.conv != nil {
			t.conv.abandon()
		}
		return 0, t.err
	}
	c := t.conv
	if c == nil {
		// None of its files was read (the early conversion was stopped
		// before it got to one): the table is converted as any other.
		return processTableOn(ctx, tf, outPath, cfg, t.pool)
	}
	// The names Run settled on (#2006): the file was written under the
	// names in the dump's file names.
	c.tf.Database, c.tf.Table = tf.Database, tf.Table
	if c.textCheck != nil {
		c.textCheck.db, c.textCheck.table = tf.Database, tf.Table
	}
	var rest []string
	for _, f := range tf.DataFiles {
		if !t.read[f] {
			rest = append(rest, f)
		}
	}
	if err := c.readFiles(ctx, rest, t.pool); err != nil {
		c.abandon()
		return c.rowCount, err
	}
	for k, v := range md {
		c.w.SetMetadata(k, v)
	}
	early := c.outPath
	n, err := c.finish()
	if err != nil {
		return n, err
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		os.Remove(early)
		return n, fmt.Errorf("create output directory: %w", err)
	}
	if err := os.Rename(early, outPath); err != nil {
		os.Remove(early)
		return n, fmt.Errorf("move the table's file to its place: %w", err)
	}
	return n, nil
}
