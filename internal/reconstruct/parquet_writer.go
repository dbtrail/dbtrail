package reconstruct

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/keyidx"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/query"
)

// ParquetWriterCompression / ParquetWriterRowGroupSize are the codec and row
// group size a reconstructed baseline snapshot is written with. They are pinned
// to `bintrail baseline`'s own defaults rather than exposed as flags: the whole
// point of #1169 is that the emitted snapshot is indistinguishable from a
// mydumper-sourced one, and a snapshot chain whose files alternate codecs run to
// run is a needless source of "why is this one different".
//
// pgParquetWriterRowGroupSize is the row group of the files this package
// writes for a PostgreSQL server (a table rewritten in Go before it is retyped,
// a tail's upserts): 500,000, what they were written with before #3655 lowered
// the MySQL one to baseline.DefaultRowGroupSize. PostgreSQL's sizes are its
// own to change.
const (
	ParquetWriterCompression    = "zstd"
	ParquetWriterRowGroupSize   = baseline.DefaultRowGroupSize
	pgParquetWriterRowGroupSize = 500_000
)

// parquetWriterRowGroupSize is the row group of a file this package writes
// with baseline.NewWriter for a PostgreSQL server (pg) or a MySQL one.
func parquetWriterRowGroupSize(pg bool) int {
	if pg {
		return pgParquetWriterRowGroupSize
	}
	return ParquetWriterRowGroupSize
}

// parquetTableWriter writes one table of a reconstructed baseline snapshot.
//
// It is the Parquet-mode sibling of MydumperWriter and deliberately mirrors its
// lifecycle — Close finalizes, Discard unlinks (#1162) — so ReconstructTable's
// error paths behave identically in both output formats. The difference that
// matters is what a partial file means: a truncated Parquet file has no footer
// and does not parse at all, so a crash leaves something visibly broken rather
// than a loadable prefix. Discard still removes it, because a snapshot directory
// containing an unreadable file for one table is a worse diagnostic than one
// where that table is simply absent.
type parquetTableWriter struct {
	w    *baseline.Writer
	cols []baseline.Column
	path string

	rows      int64
	closed    bool
	finalized bool

	// missingWarned tracks columns already warned about being absent from an
	// emitted row, so a systematic mismatch warns once per column instead of once
	// per row.
	missingWarned map[string]bool
}

// newParquetTableWriter creates the table's Parquet file under snapshotDir,
// laid out exactly where baseline.Run puts it (<snapshot>/<db>/<table>.parquet)
// so reconstruct.FindBaseline discovers it by the same glob.
// pg says the file is a PostgreSQL server's: its row groups are
// pgParquetWriterRowGroupSize rows, a MySQL server's ParquetWriterRowGroupSize.
// textDict is baseline.WriterConfig.TextDictionary: on for a table this
// package rewrites whole for a MySQL server, off for a tail's or a pair's
// upserts (#3656).
func newParquetTableWriter(path string, cols []baseline.Column, md map[string]string, textDict, pg bool) (*parquetTableWriter, error) {
	w, err := baseline.NewWriter(path, cols, baseline.WriterConfig{
		Compression:    ParquetWriterCompression,
		RowGroupSize:   parquetWriterRowGroupSize(pg),
		Metadata:       md,
		TextDictionary: textDict,
	})
	if err != nil {
		return nil, fmt.Errorf("create baseline parquet writer %s: %w", path, err)
	}
	return &parquetTableWriter{w: w, cols: cols, path: path, missingWarned: map[string]bool{}}, nil
}

// WriteRow renders one reconstructed row — keyed by column name, as
// mergeBaselineImages emits it — into the text form baseline.Writer converts,
// and appends it to the Parquet file.
func (w *parquetTableWriter) WriteRow(row map[string]any, schema, table string) error {
	if w.closed {
		return ErrWriterClosed
	}
	values := make([]string, len(w.cols))
	nulls := make([]bool, len(w.cols))
	for i, col := range w.cols {
		v, ok := row[col.Name]
		if !ok {
			// Same defensive stance as rowAfterOrdered on the mydumper path: the
			// #602/#843 guards already refused every drift shape that could get
			// here, so this is a bug-catcher, not a supported layout.
			if !w.missingWarned[col.Name] {
				w.missingWarned[col.Name] = true
				slog.Warn("reconstructed row missing column present in the baseline schema; emitting NULL",
					"schema", schema, "table", table, "column", col.Name)
			}
			nulls[i] = true
			continue
		}
		text, isNull, err := renderBaselineValue(col, v)
		if err != nil {
			return fmt.Errorf("%s.%s column %q: %w", schema, table, col.Name, err)
		}
		values[i], nulls[i] = text, isNull
	}
	if err := w.w.WriteRow(values, nulls); err != nil {
		return err
	}
	w.rows++
	return nil
}

// Rows returns how many rows have been written.
func (w *parquetTableWriter) Rows() int64 { return w.rows }

// Close flushes the Parquet footer. Only a successful Close finalizes the file;
// see MydumperWriter.finalized for why that distinction is load-bearing.
func (w *parquetTableWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	if err := w.w.Close(); err != nil {
		return err
	}
	w.finalized = true
	return nil
}

// Discard aborts the writer and unlinks the file it created. A no-op after a
// successful Close, so a completed table's output is structurally undeletable by
// a caller's deferred error path (#1162).
func (w *parquetTableWriter) Discard() error {
	if w.finalized {
		return nil
	}
	if !w.closed {
		w.closed = true
		// Ignore the close error: the file is unlinked immediately below, so
		// whatever failed to flush changes nothing.
		_ = w.w.Close()
	}
	if err := os.Remove(w.path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// baselineMeta identifies the snapshot a reconstruction was derived from.
type baselineMeta struct {
	Path     string
	Time     time.Time
	Metadata baseline.DumpMetadata
}

// Parquet file-metadata keys unique to a RECONSTRUCTED snapshot.
//
// The definitions moved to internal/baseline in #1545, where the rest of the
// footer vocabulary lives and where the dump writers and every reader can reach
// them. These aliases stay so existing call sites and tests keep compiling, and
// because this is the package whose writer stamps them.
//
// Written since #1169 as pure provenance — nothing looked them up, so their
// presence could not change how a consumer treated the snapshot. #1545 gave
// them readers; the string values did not move, because every snapshot already
// on disk carries them.
const (
	MetaKeySnapshotProducer = baseline.MetaKeySnapshotProducer
	MetaKeyDerivedFrom      = baseline.MetaKeyDerivedFrom
	MetaKeyDerivedFromPath  = baseline.MetaKeyDerivedFromPath
	// SnapshotProducerReconstruct is the MetaKeySnapshotProducer value this
	// package stamps. A dump stamps baseline.ProducerDump.
	SnapshotProducerReconstruct = baseline.ProducerReconstruct
)

// mergeBaselineIntoParquet is the OutputFormatParquet sibling of
// mergeBaselineIntoWriter: it runs the identical merge and writes the result as
// a baseline snapshot Parquet file instead of a mydumper SQL dump.
//
// # What makes the output a baseline rather than just a Parquet file
//
//   - Layout: <snapshot>/<db>/<table>.parquet, byte-for-byte where baseline.Run
//     puts it, so FindBaseline's glob discovers it unchanged.
//   - Schema: the columns come from the SOURCE baseline's own
//     MetaKeyCreateTableSQL, parsed by the same ParseSchema code path that read
//     the mydumper schema file originally — so the emitted Parquet has the same
//     column names, the same MySQL→Parquet type mapping, and (via
//     baseline.Writer's alphabetical sort) the same physical column order.
//   - Anchor: MetaKeyBinlogFile/Pos carry the run's cut for every table this
//     path WRITES, the coordinate where
//     the next fold resumes. This is the load-bearing field; see
//     ResolveSnapshotCut.
//   - MetaKeyCreateTableSQL is propagated verbatim, so a reconstruct anchored on
//     THIS snapshot can emit a schema file (or a further snapshot) exactly as it
//     could from the original.
//
// # What is deliberately NOT stamped
//
//   - MetaKeyGTIDSet: binlog_events.gtid is per event, not an accumulated
//     executed-set, and there is no correct way to synthesize one from it. No
//     consumer needs it (the delta fetch anchors on file/pos), and operators read
//     it — so absent beats wrong.
//   - MetaKeyContentDigest / MetaKeyRowCount: the digest certifies that a dump
//     captured the same rows as the SOURCE (#633), and `verify` compares it
//     against a live source. A reconstructed snapshot never touched the source,
//     so any digest here would be a fingerprint of our own arithmetic presented
//     as source fidelity — it would manufacture a mismatch, or worse, a false
//     match. Absent is the honest state, and readers already treat an absent
//     digest as "not verifiable this way" rather than as an error.
func mergeBaselineIntoParquet(ctx context.Context, in mergeInput, rep *TableReport) (retErr error) {
	colNames, err := prepareMerge(ctx, in)
	if err != nil {
		return err
	}

	// The emitted snapshot's schema is the SOURCE snapshot's schema. Parsing the
	// embedded CREATE TABLE (rather than inferring types from the Parquet file
	// we are about to read) is what keeps the types identical across a refresh
	// chain: Parquet's own types are lossy in the other direction — a DECIMAL, a
	// TIME and a JSON column are all "string" once written.
	var cols []baseline.Column
	if in.PG {
		// PostgreSQL (#1596): no CREATE TABLE; the baseline's own text
		// columns, which must be exactly the ones its recorded shape names.
		rel, _, err := baseline.ParsePGRelation(in.SourceBaseline.Metadata.PGRelation)
		if err != nil {
			return fmt.Errorf("%s.%s: read the snapshot's recorded table shape: %w", in.Schema, in.Table, err)
		}
		if err := checkPGFileColumns(rel, colNames, in.Schema, in.Table); err != nil {
			return err
		}
		// A footer whose LSN moved past the source's must say how far back
		// the changes after it reach: without it the reader falls back to a
		// margin before this file's own time, past changes capture had not
		// delivered when it was folded.
		if in.PGCutLSN != 0 && in.PGCutLSN != in.SourceBaseline.Metadata.LSN && in.PGDeltaSince.IsZero() {
			return fmt.Errorf("%s.%s: a PostgreSQL fold to LSN %s was given no bound on how far back the changes after it reach; refusing to write a snapshot its reader would read from too late",
				in.Schema, in.Table, lsnText(in.PGCutLSN))
		}
		// The columns added since the file was read follow its own (#3533).
		names := colNames
		if in.Added != nil {
			names = slices.Clone(colNames)
			for _, c := range in.Added.Columns {
				names = append(names, c.Name)
			}
		}
		cols = rawTextColumns(names)
	} else {
		if cols, err = baseline.ParseSchemaText(in.CreateTableSQL); err != nil {
			return fmt.Errorf("parse the baseline's embedded CREATE TABLE for %s.%s: %w", in.Schema, in.Table, err)
		}
		// The file is compared with the statement it was written under: the
		// new one less the columns this merge adds (#3520).
		fileCols := cols
		if in.Added != nil {
			fileCols = nil
			for _, c := range cols {
				if !in.Added.has(c.Name) {
					fileCols = append(fileCols, c)
				}
			}
		}
		if in.Dropped != nil {
			// And with the columns it leaves out (#3749): the statement
			// the file was written under.
			fileCols = in.Dropped.FileColumns
		}
		if in.Renamed != nil {
			// Or renames (#3749): the file has the old names.
			fileCols = in.Renamed.FileColumns
		}
		if err := checkSchemaMatchesBaseline(fileCols, colNames, in.Schema, in.Table); err != nil {
			return err
		}
	}

	md := snapshotFileMetadata(in)

	// The disk check (#1614) runs here, not before the fold: a table carried
	// forward unchanged never gets this far, so only a table that is really
	// rewritten counts, sized on the file it is rebuilt from, already local.
	if in.SpaceCheck != nil {
		fi, err := os.Stat(in.LocalBaselinePath)
		if err != nil {
			return fmt.Errorf("size the backup file %s.%s is rebuilt from: %w", in.Schema, in.Table, err)
		}
		if err := in.SpaceCheck(in.SnapshotDir, fi.Size()); err != nil {
			return err
		}
	}

	path := filepath.Join(in.SnapshotDir, in.Schema, in.Table+".parquet")
	w, err := newParquetTableWriter(path, cols, md, !in.PG, in.PG)
	if err != nil {
		return err
	}
	// Same #1162 stance as the mydumper path: any error return unlinks this
	// table's file. A removal failure is logged, never returned — it must not
	// shadow the error that triggered the abort.
	defer func() {
		if retErr == nil {
			return
		}
		if derr := w.Discard(); derr != nil {
			slog.Warn("could not remove partial snapshot file for failed table",
				"schema", in.Schema, "table", in.Table, "path", path, "error", derr)
		}
	}()

	stats, err := mergeBaselineImages(ctx, mergeCore{
		LocalBaselinePath: in.LocalBaselinePath,
		Schema:            in.Schema,
		Table:             in.Table,
		PKCols:            in.PKCols,
		Changes:           in.Changes,
		Packed:            in.Packed,
		Spill:             in.Spill,
		PGTextPK:          in.PG,
		RefuseRowless:     in.PG,
		Narrowings:        in.Narrowings,
		CheckPass: func(m map[string]*query.ResultRow) error {
			return checkPostBaselineColumns(in, m, colNames)
		},
		DuckDBTuning: in.DuckDBTuning,
	}, func(rowMap map[string]any) error {
		// A row without an added column existed at its ADD, or is the
		// image of a change before it (#3520).
		// A row with a renamed column under its old name is the file's, or
		// the image of a change before the rename (#3749).
		rowMap, err := in.Renamed.apply(rowMap)
		if err != nil {
			return fmt.Errorf("%s.%s: %w", in.Schema, in.Table, err)
		}
		return w.WriteRow(in.Added.fill(rowMap), in.Schema, in.Table)
	})
	if err != nil {
		return err
	}
	rep.BaselineRows = stats.BaselineRows
	rep.UpdatesApplied = stats.UpdatesApplied
	rep.InsertsEmitted = stats.InsertsEmitted
	rep.DeletesSkipped = stats.DeletesSkipped

	if err := w.Close(); err != nil {
		return fmt.Errorf("close snapshot writer for %s.%s: %w", in.Schema, in.Table, err)
	}
	if in.PG {
		// The columns a snapshot of the table stores as their type, so a
		// fold keeps them (#3315), before the key index is tied to the
		// file. The text file is whole and right: if writing it typed
		// fails, it is published as it is, and the log says why.
		_, unsorted, err := pgRetypeFile(ctx, path, pgPublishedRelation(in), in.DuckDBTuning)
		if err != nil {
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
			slog.Warn("a PostgreSQL table could not be written with its typed columns; it is published with every column as text",
				"schema", in.Schema, "table", in.Table, "error", err)
			rep.PGTypedFallback = "written with every column as text: " + err.Error()
		}
		if rep.PGSortFallback = unsorted; unsorted != "" {
			slog.Warn("a PostgreSQL table could not be written in the order of its key; it is published in no order",
				"schema", in.Schema, "table", in.Table, "reason", unsorted)
		}
	}
	rep.Files = []string{filepath.Join(in.Schema, in.Table+".parquet")}
	rep.RowsWritten = w.Rows()
	// The key index beside the published file (#2496): an accelerator for
	// the next refresh's lookup, never a dependency, so whatever it does is
	// logged and the table is published either way. Not in rep.Files: the
	// manifest lists data files, and the index is tied to its base by the
	// base's own size and footer.
	if wantKeyIndex(in) {
		keys := make([]string, len(in.PKCols))
		for i, c := range in.PKCols {
			keys[i] = c.Name
		}
		res := keyidx.WriteBeside(ctx, in.Schema, in.Table, path, keys, in.DuckDBTuning)
		rep.keyIndex = &res
	}
	// A PostgreSQL table's own key index (#3085): it holds each key's text,
	// whether the file stores the key as text or as a number.
	if in.PG && len(in.PKCols) > 0 {
		pgdelta.WriteKeyIndexBeside(ctx, in.Schema, in.Table, path, pgKeyNames(in.PKCols), in.DuckDBTuning)
	}
	return nil
}

// wantKeyIndex says whether a file the merge wrote gets a key index built:
// a PostgreSQL baseline gets the index of pgdelta instead, which holds its
// key's text whether the file stores the key as text or as a number, so no
// DuckDB session is opened for this one; a table with no key has nothing to
// index.
func wantKeyIndex(in mergeInput) bool {
	return !in.PG && len(in.PKCols) > 0
}

// snapshotFileMetadata is the footer every file a Parquet-mode run writes
// carries: a rewritten table, and both files of a table delta (#1638). One
// builder so the anchor a delta resumes from is derived exactly the way a
// table's is.
func snapshotFileMetadata(in mergeInput) map[string]string {
	md := map[string]string{
		baseline.MetaKeySnapshotTimestamp: in.SnapshotAt.UTC().Format(time.RFC3339),
		"bintrail.source_database":        in.Schema,
		"bintrail.source_table":           in.Table,
		"bintrail.bintrail_version":       baseline.Version,
		baseline.MetaKeyCreateTableSQL:    in.CreateTableSQL,
		MetaKeySnapshotProducer:           SnapshotProducerReconstruct,
		MetaKeyDerivedFrom:                in.SourceBaseline.Time.UTC().Format(time.RFC3339),
		MetaKeyDerivedFromPath:            in.SourceBaseline.Path,
		baseline.MetaKeyCreateTableAsOf:   createTableAsOf(in.SourceBaseline).UTC().Format(time.RFC3339),
	}
	if line := captureGapLines(in); line != "" {
		md[baseline.MetaKeyCaptureGap] = line
	}
	if from := definitionFromFor(in); from != "" {
		md[baseline.MetaKeyDefinitionFrom] = from
	}
	// #1380: a fold reads no source, so how these rows were locked is what
	// the file it folded from says, word for word. No record stays no record:
	// the rows this fold did not touch are the ones a torn read left as they
	// were, so folding cannot make a snapshot consistent.
	if stamp := in.SourceBaseline.Metadata.LockMode; stamp != "" {
		md[baseline.MetaKeyLockMode] = stamp
	}
	in.FoldedFrom.Next().Stamp(md)
	if in.AddedValuesChecked && !in.PG && stampsAddedValuesChecked {
		md[baseline.MetaKeyAddedValuesChecked] = "1"
	}
	if in.PG {
		return pgSnapshotFileMetadata(in, md)
	}
	if in.LastEventID > 0 {
		md[baseline.MetaKeyLastEventID] = strconv.FormatUint(in.LastEventID, 10)
	}
	if in.DDLMark != "" {
		md[baseline.MetaKeyDDLMark] = in.DDLMark
	}
	switch {
	case in.Cut != nil:
		md[baseline.MetaKeyBinlogFile] = in.Cut.File
		md[baseline.MetaKeyBinlogPos] = strconv.FormatUint(in.Cut.Pos, 10)
		if !in.GapsAllowed {
			md[baseline.MetaKeyFoldCut] = in.Cut.File + ":" + strconv.FormatUint(in.Cut.Pos, 10)
		}
		if in.EventMark != "" {
			md[baseline.MetaKeyEventMark] = in.EventMark
		}
		if in.CutEventID > 0 {
			md[baseline.MetaKeyCutEventID] = strconv.FormatUint(in.CutEventID, 10)
		}
	case in.SourceBaseline.Metadata.BinlogFile != "":
		// No cut means the index holds no events, so nothing was folded and the
		// source's anchor is still exactly where deltas resume. Carrying it over
		// keeps the chain unbroken; omitting it would strand the new snapshot with
		// no anchor at all and force the next fetch back onto the imprecise
		// timestamp bound (#797).
		md[baseline.MetaKeyBinlogFile] = in.SourceBaseline.Metadata.BinlogFile
		md[baseline.MetaKeyBinlogPos] = strconv.FormatInt(in.SourceBaseline.Metadata.BinlogPos, 10)
		if m := in.SourceBaseline.Metadata.EventMark; m != "" {
			md[baseline.MetaKeyEventMark] = m
		}
		// And its cut by id, which names the same place (#3497).
		if id := in.SourceBaseline.Metadata.CutEventID; id > 0 {
			md[baseline.MetaKeyCutEventID] = strconv.FormatUint(id, 10)
		}
	}
	return md
}

// captureGapLines builds the snapshot's MetaKeyCaptureGap value: what it
// inherited from the snapshot it was derived from, plus what this run itself
// overrode.
//
// Inheritance is the load-bearing half. A refresh chain folds forward, so the
// events a gapped ancestor never captured are absent from every descendant —
// dropping the ancestor's line at the first refresh would silently launder a
// knowingly-incomplete baseline into a clean-looking one, which is exactly the
// state #1170 exists to make impossible.
func captureGapLines(in mergeInput) string {
	lines := strings.TrimSpace(in.SourceBaseline.Metadata.CaptureGap)
	if in.CaptureGap == nil {
		return lines
	}
	own := in.SnapshotAt.UTC().Format(time.RFC3339) + ": " + in.CaptureGap.Reason()
	if lines == "" {
		return own
	}
	return lines + "\n" + own
}

// checkBaselineSchemaCurrent refuses when the CREATE TABLE embedded in the
// source baseline no longer describes the table's current columns.
//
// The comparison is against the schema SNAPSHOT (the resolver), not the live
// table — that is the newest statement of the schema this index has, and it is
// what every other reconstruct decision is already made against. Generated
// columns are excluded on both sides: mydumper never dumps their values, so
// ParseSchema drops them, and the snapshot marks them explicitly.
//
// Why refuse rather than warn: the emitted snapshot carries the OLD CREATE
// TABLE forward as its own schema. Publish it and every later reconstruct
// anchored on it declares a table shape the source stopped having, with rows
// projected onto the old column set — a dump that loads and is wrong. A real
// re-dump is the only correct answer, so the message says so instead of
// offering a flag.
//
// Column TYPES (#1651), character sets (#2723) and NULL-ness (#1665) are compared against typesTM, not tm, and only when the
// caller has one: the schema snapshot in effect at the fold's target instant,
// and only when that snapshot was taken after the baseline. An older snapshot
// says nothing about the baseline's types (the baseline's own CREATE TABLE,
// dumped from the live table, is newer), and a snapshot taken after the target
// describes a change the fold does not reach, which a restore to an earlier
// moment must not refuse over. nil compares names only.
func checkBaselineSchemaCurrent(createSQL string, tm, typesTM *metadata.TableMeta, schema, table string) error {
	return checkBaselineSchema(createSQL, tm, typesTM, schema, table)
}

// checkBaselineSchema compares column names against tm and, when typesTM is
// not nil, declared types and NULL-ness (#1665) against typesTM. The Iceberg export passes nil: it
// never publishes the carried CREATE TABLE, and it compares the types it maps
// to Iceberg itself (icebergexport.sameTableTypes), so a type change that does
// not move the exported value (an ENUM relabel, a longer VARCHAR) must not
// refuse there.
func checkBaselineSchema(createSQL string, tm, typesTM *metadata.TableMeta, schema, table string) error {
	if strings.TrimSpace(createSQL) == "" || tm == nil {
		// A missing CREATE TABLE is already refused upstream with its own
		// message; a nil TableMeta cannot happen on this path (the resolver
		// errored earlier). Neither is this check's story to tell.
		return nil
	}
	cols, err := baseline.ParseSchemaText(createSQL)
	if err != nil {
		return fmt.Errorf("parse the baseline's embedded CREATE TABLE for %s.%s: %w", schema, table, err)
	}
	inBaseline := make(map[string]baseline.Column, len(cols))
	for _, c := range cols {
		inBaseline[strings.ToLower(c.Name)] = c
	}
	current := make(map[string]bool, len(tm.Columns))
	for _, c := range tm.Columns {
		if !c.IsGenerated {
			current[strings.ToLower(c.Name)] = true
		}
	}
	// retyped is in typesTM's ordinal order, which is already stable.
	var retyped []string
	if typesTM != nil {
		charsets := baseline.ColumnCharsets(createSQL, cols)
		for _, c := range typesTM.Columns {
			if c.IsGenerated {
				continue
			}
			if b, ok := inBaseline[strings.ToLower(c.Name)]; ok {
				if change, changed := columnDefinitionChanged(b, charsets[b.Name], c); changed {
					retyped = append(retyped, fmt.Sprintf("%s (%s)", c.Name, change))
				}
			}
		}
	}
	var added, dropped []string
	for name := range current {
		if _, ok := inBaseline[name]; !ok {
			added = append(added, name)
		}
	}
	for name := range inBaseline {
		if !current[name] {
			dropped = append(dropped, name)
		}
	}
	if len(added) == 0 && len(dropped) == 0 && len(retyped) == 0 {
		return nil
	}
	sort.Strings(added)
	sort.Strings(dropped)
	return fmt.Errorf(
		"%s.%s changed shape since its baseline was taken (added since: %s; gone since: %s; type changed since: %s) — "+
			"a snapshot emitted from it would carry the OLD CREATE TABLE forward and project every row onto the old columns and types, "+
			"so every reconstruct anchored on it would be wrong. Take a real snapshot instead: `bintrail dump` + `bintrail baseline`. "+
			"(If the schema snapshot is what is stale, run `bintrail snapshot` first and retry.): %w",
		schema, table, strings.Join(orNone(added), ", "), strings.Join(orNone(dropped), ", "),
		strings.Join(orNone(retyped), ", "), ErrSchemaChanged)
}

// columnTypeChanged reports whether a column's type in the schema snapshot is
// no longer the type its baseline's CREATE TABLE declares (#1651). The emitted
// snapshot carries that CREATE TABLE forward, and it is what a restore loads:
// reconstruct's mydumper output, the SQL export and drill all write it as the
// table definition. So any real change refuses, not only one that moves the
// Parquet value. An INT widened to BIGINT fails the write past INT's range
// (#1652); a VARCHAR(32) widened to VARCHAR(64), or an ENUM given a new label,
// publishes and then refuses the row at load ("Data too long", "Data
// truncated"); a DATETIME given fractional seconds loads and silently rounds
// them. Only spelling is ignored (baseline.ComparableColumnType), so a display
// width a server upgrade dropped is not a change.
//
// The check runs in Parquet mode only, so it keeps a refresh from carrying a
// wrong definition forward; a mydumper-mode reconstruct or SQL export writes
// the source baseline's CREATE TABLE as it is and is not refused here.
//
// The cost of refusing is bounded: a scheduled backup that refuses falls back
// to a full backup where the daemon may take one, which dumps the current
// CREATE TABLE and so compares equal from then on. The daemon-wide refresh
// interval and a restore have no such fallback; they refuse until a full
// backup exists. A type change the stream saw no DDL for (TRUNCATE is skipped,
// and so is a statement parseDDL does not recognize) leaves no newer snapshot,
// and then nothing is compared at all.
//
// When the snapshot lacks COLUMN_TYPE (taken before column_type was captured)
// only the DATA_TYPE token is compared: INT to BIGINT is seen, a length, a
// scale or a sign change is not. With neither (a PostgreSQL snapshot, which
// carries no MySQL types) nothing is compared, because a missing type is not a
// change.
func columnTypeChanged(declared string, c metadata.ColumnMeta) (was, now string, changed bool) {
	if strings.TrimSpace(declared) == "" {
		return "", "", false
	}
	switch {
	case strings.TrimSpace(c.ColumnType) != "":
		was, now = baseline.ComparableColumnType(declared), baseline.ComparableColumnType(c.ColumnType)
	case strings.TrimSpace(c.DataType) != "":
		was, now = typeToken(baseline.ComparableColumnType(declared)), typeToken(baseline.ComparableColumnType(c.DataType))
	default:
		return "", "", false
	}
	return strings.TrimSpace(declared), strings.TrimSpace(firstNonEmpty(c.ColumnType, c.DataType)), was != now
}

// columnDefinitionChanged is one column's entry in the type-change refusal:
// its declared type (columnTypeChanged), its character set
// (columnCharsetChanged, #2723) and whether it allows NULL
// (columnNullabilityChanged, #1665), as "was -> now". When only the character
// set or the NULL-ness moved, the type is shown unchanged on both sides as each
// side spells it, or left out when the snapshot carries no type. charset is
// the column's character set as the baseline's CREATE TABLE resolves it
// (baseline.ColumnCharsets), "" when it does not.
func columnDefinitionChanged(b baseline.Column, charset string, c metadata.ColumnMeta) (string, bool) {
	was, now, typeChanged := columnTypeChanged(b.DeclaredType, c)
	csWas, csNow, csChanged := columnCharsetChanged(charset, c)
	nullWas, nullNow, nullChanged := columnNullabilityChanged(b.NotNull, c)
	if !typeChanged && !csChanged && !nullChanged {
		return "", false
	}
	if !typeChanged {
		was, now = strings.TrimSpace(b.DeclaredType), strings.TrimSpace(firstNonEmpty(c.ColumnType, c.DataType))
		if now == "" {
			was = ""
		}
	}
	if csChanged {
		was, now = strings.TrimSpace(was+" CHARACTER SET "+csWas), strings.TrimSpace(now+" CHARACTER SET "+csNow)
	}
	if nullChanged {
		was, now = strings.TrimSpace(was+" "+nullWas), strings.TrimSpace(now+" "+nullNow)
	}
	return was + " -> " + now, true
}

// columnCharsetChanged reports whether a text column's character set in the
// schema snapshot is no longer the one its baseline's CREATE TABLE gives it
// (#2723). Two things go wrong when a refresh carries that CREATE TABLE across
// such a change. An ALTER that narrowed the character set where the server
// does not refuse it (MariaDB's ALTER IGNORE, a non-strict sql_mode, CONVERT
// TO) replaced the characters the new one cannot hold with '?' and wrote no
// row event, so the copy keeps values the source no longer has. One that
// widened it (latin1 to utf8mb4) kept every value, and the carried CREATE TABLE
// still declares the old character set, so a restore from it creates a column
// that cannot hold, or changes, what was written after the change.
//
// Both sides are read as baseline.ComparableCharset spells them, so utf8 and
// utf8mb3 are one. Nothing is compared when either side does not know: a
// baseline whose CREATE TABLE names no character set for the column or its
// table (one no server printed), and a snapshot with no CHARACTER_SET_NAME, as
// every non-text column, a PostgreSQL snapshot and a snapshot written before
// #756 have. A collation change within the same character set is not seen,
// because a schema snapshot does not record collations (#2083).
func columnCharsetChanged(charset string, c metadata.ColumnMeta) (was, now string, changed bool) {
	now = baseline.ComparableCharset(c.CharacterSet)
	if charset == "" || now == "" {
		return "", "", false
	}
	return charset, now, charset != now
}

// columnNullabilityChanged reports whether a column's IS_NULLABLE in the
// schema snapshot disagrees with the NOT NULL its baseline's CREATE TABLE
// declares (#1665). Same reason as a type change: the carried CREATE TABLE is
// what a restore loads, so a column made nullable and then set to NULL
// publishes a backup that fails at load ("Column cannot be null"), and one made
// NOT NULL publishes a definition the source no longer has. A snapshot that
// does not know (an empty value, as a PostgreSQL snapshot stores) is not a
// change.
func columnNullabilityChanged(notNull bool, c metadata.ColumnMeta) (was, now string, changed bool) {
	switch strings.ToUpper(strings.TrimSpace(c.IsNullable)) {
	case "YES":
		if notNull {
			return "NOT NULL", "NULL", true
		}
	case "NO":
		if !notNull {
			return "NULL", "NOT NULL", true
		}
	}
	return "", "", false
}

// typeToken is the leading type word of a ComparableColumnType spelling.
func typeToken(comparable string) string {
	if n := strings.IndexAny(comparable, "( "); n >= 0 {
		return comparable[:n]
	}
	return comparable
}

func firstNonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

// checkSchemaMatchesBaseline refuses when the CREATE TABLE embedded in the
// source snapshot does not describe the columns that snapshot actually holds.
//
// The two are written together by baseline.Run and normally agree exactly. When
// they don't — a hand-assembled snapshot, a CREATE TABLE whose DDL shape
// ParseSchema reads differently than it did at dump time (an unusual generated
// column, #767) — the mismatch is silent and directional: a column in the DDL
// but not in the file is written as all-NULL, and a column in the file but not
// in the DDL is dropped. Both produce a snapshot that loads and is wrong, which
// is the one outcome this whole path exists to avoid.
func checkSchemaMatchesBaseline(cols []baseline.Column, colNames []string, schema, table string) error {
	inDDL := make(map[string]bool, len(cols))
	for _, c := range cols {
		inDDL[c.Name] = true
	}
	inFile := make(map[string]bool, len(colNames))
	for _, n := range colNames {
		inFile[n] = true
	}
	var onlyDDL, onlyFile []string
	for _, c := range cols {
		if !inFile[c.Name] {
			onlyDDL = append(onlyDDL, c.Name)
		}
	}
	for _, n := range colNames {
		if !inDDL[n] {
			onlyFile = append(onlyFile, n)
		}
	}
	if len(onlyDDL) == 0 && len(onlyFile) == 0 {
		return nil
	}
	return fmt.Errorf(
		"baseline for %s.%s disagrees with its own embedded CREATE TABLE "+
			"(only in the DDL: %s; only in the Parquet file: %s) — emitting a snapshot from it would NULL-fill or "+
			"drop those columns; re-run `bintrail dump` + `bintrail baseline` to take a consistent snapshot",
		schema, table,
		strings.Join(orNone(onlyDDL), ", "), strings.Join(orNone(onlyFile), ", "))
}

func orNone(s []string) []string {
	if len(s) == 0 {
		return []string{"none"}
	}
	return s
}

// renderBaselineValue converts one reconstructed value into the text form
// baseline.Writer's convertValue parses, plus a NULL flag.
//
// Going through text rather than building parquet.Values directly is
// deliberate: convertValue is the single, test-pinned authority on how a MySQL
// value becomes a Parquet value (UNSIGNED widening #506, zero-date pseudo-NULL,
// hex-blob decoding #503), and every other producer feeding baseline.Writer —
// the mydumper readers, internal/archive, internal/byos — reaches it the same
// way. A parallel typed path would be a second conversion authority free to
// drift from it.
//
// The values arriving here have two provenances and both must round-trip:
//
//   - Baseline pass-through rows carry DuckDB scan types read back out of the
//     PREVIOUS snapshot's Parquet (int32/int64/uint64/float/string/[]byte/
//     time.Time). These are re-rendered into the exact text that produced them,
//     so a row untouched by any delta is byte-identical across a refresh chain —
//     which is what makes repeated refreshes stable rather than slowly drifting.
//   - Delta rows carry a binlog event's row_after image, JSON-decoded upstream
//     (#668/#475), so every number is a float64 regardless of the column's real
//     type. That is why the integer families re-render through a truncation
//     check instead of a bare float format: `1.234568e+06` in an INT column
//     would fail convertValue's ParseInt and abort the run.
//
// An unrecognised Go type falls through to %v rather than failing here.
// convertValue is the fail-loud gate: a value it cannot parse aborts the run
// with the column, type and text in the message, which is a better diagnostic
// than a Go type name from this layer.
func renderBaselineValue(col baseline.Column, v any) (text string, isNull bool, err error) {
	if v == nil {
		return "", true, nil
	}
	if col.RawText {
		// PostgreSQL (#1596): the value is PostgreSQL's own text, in the
		// baseline and in every captured change. Anything else (a decoded
		// number or bool, an unchanged-TOAST marker) has no correct text
		// here: the MySQL rules below would write "1" for true, or a Go map.
		s, ok := v.(string)
		if !ok {
			return "", false, fmt.Errorf("column %s: a %T value where PostgreSQL text was expected", col.Name, v)
		}
		return s, false, nil
	}
	if dt := col.MySQLType; metadata.MariaDBFixedWidth(dt) > 0 {
		// MariaDB UUID/INET: the copy holds the server's text (mydumper dumps
		// it that way), and the event decode renders a stored value to exactly
		// that text. Anything else (a damaged value captured before #1944, or
		// base64 an untyped epoch left) has no correct form; published here it
		// would be inherited by every later refresh, so refuse, as the
		// mydumper writer does.
		s, ok := v.(string)
		if !ok || !metadata.IsMariaDBFixedText(dt, s) {
			return "", false, &unwritableValue{fmt.Sprintf("the captured %s value %q has no correct %s form; until this table has a new snapshot, %s; %s",
				dt, fmt.Sprint(v), dt, refreshFreezeScope, mariaDBFixedRemedy)}
		}
		return s, false, nil
	}
	if strings.EqualFold(strings.TrimSpace(col.MySQLType), "bit") {
		// A BIT value from a row image is a number (go-mysql decodes BIT as an
		// integer); the dump, and so the baseline, holds the column's bytes.
		// Written as the number's text, 6 was stored as "6" (0x36) next to
		// dump rows holding 0x06 (#3690). Text and bytes (a baseline row
		// passing through) keep the handling below.
		switch v.(type) {
		case string, []byte:
		default:
			b, ok := baseline.BitBytes(v, col.DeclaredType)
			if !ok {
				return "", false, &unwritableValue{fmt.Sprintf("the captured %s value %v has no exact bytes (it is not an exact whole number from 0 to 2^64-1; a negative number is read as its 64 bits only in a BIT(64) column); %s",
					col.DeclaredType, v, bitRemedy)}
			}
			return "0x" + hex.EncodeToString(b), false, nil
		}
	}
	switch t := v.(type) {
	case string:
		return t, false, nil

	case []byte:
		if baseline.IsBinaryType(col.MySQLType) {
			if len(t) == 0 {
				// An empty value. "0x" alone is not decoded (decodeBinaryLiteral
				// wants at least one digit), so it would be stored as the two
				// bytes "0x"; the empty text is stored as the empty value.
				return "", false, nil
			}
			// The 0x<hex> form convertValue's decodeBinaryLiteral decodes. Always
			// hex — never the raw bytes — so bytes that happen to spell "0x1234"
			// round-trip as themselves rather than being decoded as a literal.
			return "0x" + hex.EncodeToString(t), false, nil
		}
		return string(t), false, nil

	case time.Time:
		if strings.EqualFold(strings.TrimSpace(col.MySQLType), "date") {
			return t.UTC().Format("2006-01-02"), false, nil
		}
		// The fractional part is elided when zero, which is the form
		// parseDatetimeToMicros's no-dot branch expects; a value with sub-second
		// precision keeps it and takes the other branch. UTC because the Parquet
		// timestamp is microseconds since the Unix epoch and convertValue parses
		// the text back in UTC.
		return t.UTC().Format("2006-01-02 15:04:05.999999"), false, nil

	case bool:
		// MySQL's BOOLEAN is TINYINT(1); a JSON row image can carry it as a real
		// bool, which ParseInt would reject as "true".
		if t {
			return "1", false, nil
		}
		return "0", false, nil

	case float32:
		return formatFloatForColumn(float64(t), col, 32), false, nil
	case float64:
		return formatFloatForColumn(t, col, 64), false, nil

	case json.Number:
		return t.String(), false, nil

	case int, int8, int16, int32, int64:
		return fmt.Sprintf("%d", t), false, nil
	case uint, uint8, uint16, uint32, uint64:
		return fmt.Sprintf("%d", t), false, nil

	default:
		return fmt.Sprintf("%v", t), false, nil
	}
}

// bitRemedy is what a captured BIT value with no exact bytes means and what
// to do: a refresh cycle publishes all of a server's tables or none (a
// failed table fails the run), so one such value freezes every table of the
// server, and the copy can only start again after it.
const bitRemedy = "until this table has a new snapshot taken after that change (`bintrail dump`, then `bintrail baseline`, or Create backup in the console), " +
	refreshFreezeScope

// refreshFreezeScope is what a refused table does to a baseline refresh: the
// cycle publishes all of a server's tables or none, so it publishes none.
const refreshFreezeScope = "every baseline refresh of this server publishes nothing, so all of its tables stay at their last published snapshot"

// unwritableValue is a captured value the copy has no exact form for (a BIT
// number with no exact bytes, a damaged MariaDB UUID/INET). It does not
// change at the next write, so a caller that retries (the live tail) takes it
// as a refusal rather than an error to try again.
type unwritableValue struct{ msg string }

func (e *unwritableValue) Error() string { return e.msg }

// integerTypeTokens names the MySQL types convertValue parses with ParseInt /
// ParseUint, i.e. the ones for which a float rendering must not carry a decimal
// point or an exponent.
var integerTypeTokens = map[string]bool{
	"tinyint": true, "smallint": true, "mediumint": true,
	"int": true, "integer": true, "bigint": true, "year": true,
}

// formatFloatForColumn renders a float value as the text convertValue will parse
// for this column's type. bitSize is the float's own precision, so a float32 is
// not widened into the noise of its float64 expansion (0.1 → 0.10000000149…).
func formatFloatForColumn(f float64, col baseline.Column, bitSize int) string {
	typ := strings.ToLower(strings.TrimSpace(col.MySQLType))
	if integerTypeTokens[typ] {
		if !math.IsInf(f, 0) && !math.IsNaN(f) && f == math.Trunc(f) {
			// 'f' with -1 precision never emits an exponent, so ParseInt sees a
			// plain integer for any magnitude.
			return strconv.FormatFloat(f, 'f', -1, 64)
		}
		// A non-integral value in an integer column is a real inconsistency;
		// render it faithfully and let convertValue refuse it rather than
		// silently truncating data here.
		return strconv.FormatFloat(f, 'f', -1, bitSize)
	}
	if typ == "float" || typ == "double" || typ == "real" {
		// ParseFloat accepts exponent notation, so 'g' is safe here and keeps the
		// shortest exact representation.
		return strconv.FormatFloat(f, 'g', -1, bitSize)
	}
	// Everything else (DECIMAL, and any column whose value arrived as a float
	// through JSON) is stored as text verbatim; avoid an exponent so the stored
	// string still looks like the number MySQL would print.
	return strconv.FormatFloat(f, 'f', -1, bitSize)
}

// createTableAsOf is when the source baseline's CREATE TABLE was read from the
// live table: its own footer value when a fold carried one, else the source
// snapshot's time, which is exact for a dump and the best a pre-#1651 fold
// can offer. The column-type check compares the schema snapshot against it,
// not against the folded snapshot's directory time: a fold copies the CREATE
// TABLE unchanged, so its directory time says nothing about the definition's
// age.
func createTableAsOf(src baselineMeta) time.Time {
	if !src.Metadata.CreateTableAsOf.IsZero() {
		return src.Metadata.CreateTableAsOf
	}
	return src.Time
}
