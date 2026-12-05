package reconstruct

import (
	"bufio"
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// This file holds the on-disk side of the change map (#1107).
//
// A fold holds one row image per distinct changed row until the merge, and
// paging the event fetch (#1097) does not bound that. When a table's changes
// pass the fold's in-memory limit (FullTableConfig.MaxTouchedRows, or
// MaxChangeBytes by estimated size, each divided by the tables folding at
// once), foldEventWindow moves them here instead of refusing: every change
// goes to one of spillBuckets files chosen by a hash of its pk_values, and the
// merge then reads a few groups at a time, as many as fit under the smaller of
// the two limits (passRows), making one pass over the baseline per set. Peak
// memory stays near the limit, plus about one group while a pass is built,
// however many rows the window changed; the price
// is one baseline read per pass, and disk in the system temp directory for the
// changes.
//
// WHY NOT LET DUCKDB DO THE JOIN. DuckDB can merge two tables (MERGE INTO,
// INSERT ... ON CONFLICT) and spills its own joins to disk, so handing it the
// baseline and the changes looks like the natural fold. It is not, because the
// two sides do not carry the same key:
//
//   - the change side's key is binlog_events.pk_values, text formatted by the
//     capture parser (a DATETIME as go-mysql prints it, a BINARY(n) without its
//     trailing zeros, escaped pipes between columns);
//   - the baseline side holds the typed values mydumper dumped (a timestamp, the
//     padded bytes, a DECIMAL).
//
// canonicalizePKMap + event.BuildPKValues turn a baseline row into the change
// side's spelling, in Go, per type. Joining in DuckDB would mean rewriting that
// translation in SQL for every key type, which is where #212 (DATETIME keys
// never matched), #1155 (binary keys) and #1158 (one row under two spellings,
// a DELETE lost) lived. The change side's values need Go too: ENUM ordinals and
// base64 BLOB/TEXT are decoded against the schema in effect at each event's own
// time before they can be written. Partitioning in Go keeps both translations
// exactly as they are and changes only where the change map lives.

// spillBuckets is the number of groups. The merge refuses a table only when
// one group alone passes the limit, which takes about spillBuckets times the
// limit of changed rows; a daemon fold with two tables folding at once
// (1,000,000 per table) gets there at about 64 million rows of one table.
const spillBuckets = 64

func init() {
	// The value types a decoded row image holds besides gob's basic ones:
	// json.Number (query.UnmarshalRowImage decodes with UseNumber) and the
	// containers of a JSON column. Anything else in an image fails to encode,
	// loudly, rather than coming back as something else.
	gob.Register(json.Number(""))
	gob.Register(map[string]any{})
	gob.Register([]any{})
}

// spillRecord is what the merge reads from a change: the event type, its id
// (for the nil-image log line), the key and the after-image. Nothing else.
// A merge stage that starts reading another field of a change map entry must
// add it here, or it reads zero from every change that went through disk.
//
// File and Pos are where the event starts in the binary log. They are not for
// the merge: reading a group back keeps, per key, the change the binary log
// holds last, and a row changed on both sides of a drain has one record from
// each (#2151).
//
// Txn is a PostgreSQL fold's record of the key's transaction (pgKeyTxn,
// #2760), zero for MySQL and MariaDB: a transaction whose events for one key
// were drained on both sides of a drain is put together again on the way
// back, and refused there if it is one the fold refuses.
type spillRecord struct {
	PK    string
	Type  event.EventType
	ID    uint64
	After map[string]any
	File  string
	Pos   uint64
	Txn   pgKeyTxn
}

// changeSpill is one table's changes on disk, one gob stream per group.
type changeSpill struct {
	dir string
	// work is dir with the lock that keeps another process's start from
	// removing it while this fold lives (newWorkDir, #2513).
	work *workDir
	// limit is the in-memory limit the fold passed; the merge sizes its passes
	// with it, and tables names the tables folding at once for the refusal.
	limit  int64
	tables int
	// byID: the fold that wrote these records reads its window by id, so a
	// key written on both sides of a drain keeps the higher id (#3497).
	byID bool
	// schema and table name the table in the PostgreSQL refusal load raises.
	schema, table string
	// maxBytes is the fold's size budget (#2207), what a merge pass should
	// hold; heldBytes is the estimate of every record drained. The passes are
	// sized from the two (passRows), over every drained row rather than the
	// sample that started the spill, which can miss a few huge rows. Only the
	// passes follow it: the refusal stays on limit, and a group larger than a
	// pass is still read whole, as its own pass.
	maxBytes, heldBytes int64

	files   [spillBuckets]*os.File
	bufs    [spillBuckets]*bufio.Writer
	encs    [spillBuckets]*gob.Encoder
	written [spillBuckets]bool
	// records counts what was written, which is at least the distinct rows:
	// a row changed on several pages is written once per page.
	records int64
}

func newChangeSpill(limit int64) (*changeSpill, error) {
	w, err := newWorkDir("", workDirFold)
	if err != nil {
		return nil, fmt.Errorf("create a directory for changed rows in the temporary directory %s: %w", os.TempDir(), err)
	}
	return &changeSpill{dir: w.path, work: w, limit: limit}, nil
}

// spillBucket is the group a pk_values string belongs to. The fold and every
// merge pass call it on the same string, in the same process, so it only has
// to be deterministic, not stable across versions.
func spillBucket(pk string) int {
	h := fnv.New32a()
	_, _ = io.WriteString(h, pk)
	return int(h.Sum32() % spillBuckets)
}

func (s *changeSpill) path(b int) string {
	return filepath.Join(s.dir, fmt.Sprintf("%02d.gob", b))
}

// drain appends every entry of changes to its group. Entries of one map have
// distinct keys, so their order does not matter. Neither does the order of the
// calls for which change of a row is kept: reading a group back compares
// binary log positions. Between two records at the same position the later
// write wins, so calls still come in fold order.
func (s *changeSpill) drain(changes map[string]*query.ResultRow) error {
	return s.drainTxn(changes, nil, nil)
}

// drainTxn is drain with a PostgreSQL fold's per-key transaction records
// (foldResult.pgTxn; nil for none), written beside each change, and the rows
// that fold put away (foldResult.pgPacked; nil for none), each written as
// its decoded image: what is read back, and the estimate the merge's passes
// are sized by (heldBytes), are those of the image a group holds once read.
func (s *changeSpill) drainTxn(changes map[string]*query.ResultRow, txn *pgTxnRecords, packed *pgPackedImages) error {
	for pk, ev := range changes {
		after, err := packed.image(pk, ev)
		if err != nil {
			return err
		}
		if after != nil && ev.RowAfter == nil {
			decoded := *ev
			decoded.RowAfter = after
			ev = &decoded
		}
		b := spillBucket(pk)
		if s.encs[b] == nil {
			f, err := os.OpenFile(s.path(b), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
			if err != nil {
				return fmt.Errorf("write changed rows to the temporary directory %s: %w", s.dir, err)
			}
			s.files[b] = f
			s.bufs[b] = bufio.NewWriterSize(f, 64<<10)
			s.encs[b] = gob.NewEncoder(s.bufs[b])
			s.written[b] = true
		}
		if err := s.encs[b].Encode(spillRecord{PK: pk, Type: ev.EventType, ID: ev.EventID, After: after, File: ev.BinlogFile, Pos: ev.StartPos, Txn: txn.get(pk)}); err != nil {
			return fmt.Errorf("write changed row %q to the temporary directory %s: %w", pk, s.dir, err)
		}
		s.records++
		s.heldBytes += approxChangeBytes(ev)
	}
	return nil
}

// passRows is how many changes a merge pass holds under the size budget, from
// the average estimate of what was drained; 0 when there is no budget.
func (s *changeSpill) passRows() int64 {
	if s.maxBytes <= 0 || s.records == 0 {
		return 0
	}
	return max(1, s.maxBytes/max(1, s.heldBytes/s.records))
}

// finish flushes and closes every group file. Nothing may be drained after it.
func (s *changeSpill) finish() error {
	var errs []error
	for b := range s.files {
		if s.files[b] == nil {
			continue
		}
		if err := s.bufs[b].Flush(); err != nil {
			errs = append(errs, fmt.Errorf("write changed rows to the temporary directory %s: %w", s.dir, err))
		}
		if err := s.files[b].Close(); err != nil {
			errs = append(errs, fmt.Errorf("write changed rows to the temporary directory %s: %w", s.dir, err))
		}
		s.files[b], s.bufs[b] = nil, nil
	}
	return errors.Join(errs...)
}

// load reads group b back into a change map. For a key written more than
// once it keeps the change the source's log holds last (laterChange, the
// fold's own rule: #2151, and #2760 for PostgreSQL rows), and the later write between two at the same
// position. It stops with the changed-rows refusal as soon as the group alone
// holds more distinct rows than the limit, before reading the rest of it.
func (s *changeSpill) load(b int) (map[string]*query.ResultRow, error) {
	m := map[string]*query.ResultRow{}
	if !s.written[b] {
		return m, nil
	}
	// A PostgreSQL fold's transaction records, put together again per key.
	var txn *pgTxnRecords
	f, err := os.Open(s.path(b))
	if err != nil {
		return nil, fmt.Errorf("read changed rows back from disk: %w", err)
	}
	defer f.Close()
	dec := gob.NewDecoder(bufio.NewReaderSize(f, 64<<10))
	for {
		var rec spillRecord
		if err := dec.Decode(&rec); err != nil {
			if errors.Is(err, io.EOF) {
				// A repeat still open at the end of a key's changes.
				if err := pgTxnOpenRepeat(txn, s.schema, s.table); err != nil {
					return nil, err
				}
				return m, nil
			}
			return nil, fmt.Errorf("read changed rows back from disk: %w", err)
		}
		for k, v := range rec.After {
			rec.After[k] = restoreEmpty(v)
		}
		if rec.Txn.LSN != 0 {
			if txn == nil {
				txn = &pgTxnRecords{}
			}
			t := txn.get(rec.PK).with(rec.Txn)
			txn.set(rec.PK, t)
			if t.ambiguous() {
				return nil, pgSameTxnErr(s.schema, s.table, rec.PK, t)
			}
		}
		row := &query.ResultRow{EventType: rec.Type, EventID: rec.ID, PKValues: rec.PK, RowAfter: rec.After, BinlogFile: rec.File, StartPos: rec.Pos}
		if cur, ok := m[rec.PK]; ok && laterIn(s.byID, cur, row) {
			continue
		}
		m[rec.PK] = row
		if s.limit > 0 && int64(len(m)) > s.limit {
			return nil, TouchedRowBudgetError(s.limit, s.tables, true)
		}
	}
}

// diskBytes is how much the groups take on disk, or zero for what cannot be
// sized. It is the estimate a pair written from the spill gives the disk
// check (#2126): the rows are the same ones, in a format that packs less.
func (s *changeSpill) diskBytes() int64 {
	var n int64
	for b := range spillBuckets {
		if !s.written[b] {
			continue
		}
		if fi, err := os.Stat(s.path(b)); err == nil {
			n += fi.Size()
		}
	}
	return n
}

// eachPass reads the groups back in order and hands them to run a pass at a
// time: as many groups as fit under the limit, the next group's size predicted
// from the last one (the hash spreads rows evenly). Every group belongs to
// exactly one pass, the empty ones included, and owns marks the groups of the
// pass being run; neither it nor the map outlives the call. It returns how
// many passes ran.
//
// The one place the grouping is decided, for the merge that rewrites a table
// (mergeSpilledPasses) and for the pair written beside one (writeTableDelta,
// #2126): two loops would drift on the limit.
func (s *changeSpill) eachPass(ctx context.Context, run func(pass map[string]*query.ResultRow, owns *[spillBuckets]bool) error) (int, error) {
	var owns [spillBuckets]bool
	pass := map[string]*query.ResultRow{}
	passes := 0
	flush := func() error {
		if err := run(pass, &owns); err != nil {
			return err
		}
		passes++
		owns = [spillBuckets]bool{}
		pass = map[string]*query.ResultRow{}
		return nil
	}
	last := 0
	passLimit := s.limit
	if pr := s.passRows(); pr > 0 && (passLimit <= 0 || pr < passLimit) {
		passLimit = pr
	}
	warned := false
	for b := range spillBuckets {
		if err := ctx.Err(); err != nil {
			return passes, err
		}
		if len(pass) > 0 && int64(len(pass)+last) > passLimit {
			if err := flush(); err != nil {
				return passes, err
			}
		}
		group, err := s.load(b)
		if err != nil {
			return passes, err
		}
		last = len(group)
		// A group over twice a pass is still read whole; say so once, so a
		// pass well over the target is not silent. A group is about 1/64 of
		// the changes, so this is a window past about 128 times the budget.
		if pr := s.passRows(); !warned && pr > 0 && int64(last) > 2*pr {
			warned = true
			slog.Warn("reconstruct: a group of changed rows read back from disk is larger than the memory budget; it is merged whole",
				"rows", last, "rows_a_pass", pr, "byte_limit", s.maxBytes)
		}
		// Groups hold disjoint keys, so nothing here overwrites.
		maps.Copy(pass, group)
		owns[b] = true
	}
	if err := flush(); err != nil {
		return passes, err
	}
	return passes, nil
}

// restoreEmpty undoes gob's one loss on a row image: it can send an empty
// []byte, map or slice and hand back a nil one, which would turn an empty BLOB into
// NULL and a JSON [] or {} into null. A decoded image never holds a nil one of
// these (JSON null is a nil interface, and base64 decoding returns a non-nil
// slice), so every nil one here was an empty one.
func restoreEmpty(v any) any {
	switch x := v.(type) {
	case []byte:
		if x == nil {
			return []byte{}
		}
	case map[string]any:
		if x == nil {
			return map[string]any{}
		}
		for k, e := range x {
			x[k] = restoreEmpty(e)
		}
	case []any:
		if x == nil {
			return []any{}
		}
		for i, e := range x {
			x[i] = restoreEmpty(e)
		}
	}
	return v
}

// remove closes anything still open and deletes the spill directory. Safe to
// call more than once.
func (s *changeSpill) remove() error {
	if err := s.finish(); err != nil {
		slog.Debug("closing changed rows on disk before removing them", "dir", s.dir, "error", err)
	}
	if s.work == nil {
		return os.RemoveAll(s.dir)
	}
	return s.work.remove()
}
