// Package baseline converts mydumper output into Parquet files, enabling full
// audit reconstruction when combined with binlog change events.
package baseline

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/consistency"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/keyidx"
)

// Version is embedded in Parquet file metadata.
const Version = "0.1.0"

// Config holds all parameters for a baseline conversion run.
type Config struct {
	InputDir     string
	OutputDir    string
	Timestamp    time.Time // zero = read from mydumper metadata
	Tables       []string  // "db.table" filter; nil = all
	Compression  string    // "zstd", "snappy", "gzip", "none"
	RowGroupSize int       // rows per row group
	Retry        bool      // skip tables whose output Parquet file already exists
	// TableDeltas: also write an EMPTY table delta beside every table (#1638),
	// so a full backup taken by a daemon running with table deltas has the
	// layout of the refreshes around it. See WriteEmptyTableDeltas.
	TableDeltas bool
	// WriterID is the identity this snapshot is signed with (#1762): the
	// source's bintrail_id. Empty leaves it unsigned, which readers treat as
	// naming no writer. See writersig.go.
	WriterID string
	// DDLMark is stamped as MetaKeyDDLMark on every file (#1912): the newest
	// schema_changes row in the index before the dump started. Only a caller
	// that read it before starting the dump, from the index of the source it
	// dumped, may set it. Empty leaves the key out.
	DDLMark string
	// EventMark is stamped as MetaKeyEventMark on every file (#2160): the
	// newest binlog_events row in the index before the dump started, read under
	// the same rule as DDLMark. Empty leaves the key out.
	EventMark string
	// RemoveConvertedData deletes a table's dump DATA files as soon as its
	// Parquet file is closed (#1938), so the dump shrinks while the snapshot
	// grows instead of both being whole at the end. Tables convert as many
	// at once as the host has CPUs, and none of a table's files go before
	// that table is done. Schema files and the metadata stay.
	//
	// Only a caller that OWNS the dump and deletes it whatever happens may
	// set this: the console's full read, whose dump folder is its own and is
	// removed when the run ends. `bintrail baseline` converts a dump that is
	// the operator's and never sets it. It cannot be combined with Retry,
	// which exists to convert again from a dump that is still whole: Run
	// refuses the pair.
	RemoveConvertedData bool
	// TableWritten, when set, is told each table whose Parquet file was
	// converted and closed (#3442), from the worker that wrote it, so it may
	// be called from several goroutines at once. The console counts the
	// tables of a full read with it. A table --retry skips is not told.
	TableWritten func(database, table string)
	// Early is the conversion that ran while mydumper was still writing
	// this dump (#3822), nil for a dump converted from the start. Run waits
	// for it, finishes the tables it converted instead of converting them
	// again, and discards the rest of it whatever happens. It cannot be
	// combined with Retry or Tables.
	Early *EarlyConversion
}

// Stats describes the outcome of a baseline run.
type Stats struct {
	TablesProcessed int
	RowsWritten     int64
	FilesWritten    int
	// ViewsSkipped names, as "db.view" and sorted, the views the dump held.
	// A view has no rows of its own, so it is not part of the baseline.
	ViewsSkipped []string
	// TablesLeftOut are the tables the dump held that this snapshot leaves
	// out because their real name cannot be read back from the dump or
	// cannot be stored as a file name (#2006), or because a column has a type
	// a server extension defines (#3467). The rest were published.
	TablesLeftOut []LeftOutTable
}

// Run converts a mydumper output directory into Parquet files.
func Run(ctx context.Context, cfg Config) (Stats, error) {
	if cfg.Early != nil {
		// Whatever happens below, nothing of it is left behind.
		defer cfg.Early.discardRest()
		if cfg.Retry || len(cfg.Tables) > 0 {
			cfg.Early.Abort()
			return Stats{}, errors.New("a dump converted while it was written cannot be retried or converted for some tables only")
		}
		// Every file mydumper finished is converted before the dump is
		// looked at: discovery then sees the files as they will stay.
		cfg.Early.wait()
	}
	// Before anything is read or written (#1938): a retry converts again from
	// the dump, and this would have removed what it needs.
	if cfg.RemoveConvertedData && cfg.Retry {
		return Stats{}, errors.New("a conversion cannot both remove the dump's data as it goes and retry from that dump: " +
			"removing is for a dump the caller deletes anyway, retry for one that is kept")
	}
	// A dump `bintrail dump` refused stays on disk when there was no previous
	// dump to restore (#1744), so its refusal has to be honored here too.
	if reason, refused := ReadRefusedDumpMarker(cfg.InputDir); refused {
		return Stats{}, fmt.Errorf("%s holds a dump that bintrail dump refused, so it is not converted: %s", cfg.InputDir, reason)
	}

	// Resolve timestamp and binlog position from mydumper metadata.
	var (
		meta        DumpMetadata
		metaReadErr error // only the Timestamp-override path continues past one
	)
	ts := cfg.Timestamp
	if ts.IsZero() {
		var err error
		meta, err = ParseMetadata(cfg.InputDir)
		if err != nil {
			// A reconstruct folder holding a table written from recorded
			// changes alone may have no metadata file on purpose (#3545):
			// with a table myloader cannot read, it leaves it out so that
			// myloader refuses the folder. Say what the folder is, not only
			// that its metadata is missing.
			if listed, lerr := ReadChangesOnlyTables(cfg.InputDir); lerr == nil && len(listed) > 0 {
				names := make([]string, 0, len(listed))
				for n := range listed {
					names = append(names, n)
				}
				slices.Sort(names)
				return Stats{}, fmt.Errorf("%w: %s in %s, and the folder has no metadata file to date a snapshot by (%v). "+
					"Nothing was converted. Take a snapshot of %s from the source instead (`bintrail dump`, then `bintrail baseline`)",
					ErrChangesOnlyTable, strings.Join(names, ", "), cfg.InputDir, err, itOrThem(len(names)))
			}
			return Stats{}, fmt.Errorf("parse mydumper metadata: %w", err)
		}
		ts = meta.StartedAt
	} else {
		// Best-effort: try to get binlog position even with timestamp override.
		meta, metaReadErr = ParseMetadata(cfg.InputDir)
	}
	// Read, but no position (#1744): mydumper exits 0 when binary logging is
	// off, when the dump user cannot read the position, and for a build older
	// than 0.16.3 against MySQL 8.4. The conversion still runs (a dump made by
	// hand for another purpose is not this code's to refuse), but it must not
	// be silent: an update or restore from this baseline falls back to
	// timestamps.
	// Unreadable metadata lands here too, with an explicit Timestamp: it also
	// produces a baseline with no position, and used to say so at Info while
	// the read-but-empty case warned — the louder line belongs to both, since
	// the consequence is identical.
	if meta.BinlogFile == "" {
		attrs := []any{"input_dir", cfg.InputDir}
		if metaReadErr != nil {
			attrs = append(attrs, "error", metaReadErr)
		}
		slog.Warn("this dump records no binlog position, so the baseline will carry none and an update or restore "+
			"from it falls back to timestamps; check that binary logging is on, that the dump user has REPLICATION CLIENT, "+
			"and that mydumper is 0.16.3 or newer on MySQL 8.4 and later",
			attrs...)
	}

	// The lock record is a file of its own, so it is read whether or not the
	// metadata beside it could be: under an explicit Timestamp a dump whose
	// metadata does not parse is still converted, and a dump taken with no
	// locks must not come out of that with no record.
	if metaReadErr != nil {
		meta.LockMode = readLockModeMarker(cfg.InputDir)
	}
	switch ReadConsistencyOfStamp(meta.LockMode) {
	case ReadTorn:
		slog.Warn("this dump was taken with no locks, so its rows may not agree with each other; "+
			"the snapshot records it, and every snapshot updated from it inherits the record",
			"input_dir", cfg.InputDir, "lock_mode", meta.LockMode)
	case ReadUnknown:
		slog.Info("this dump does not record how it was locked (it was not made by bintrail dump, or mydumper chose its own mode), "+
			"so the snapshot will not say either",
			"input_dir", cfg.InputDir)
	}

	// Discover tables.
	tables, views, leftOut, err := DiscoverDumpNames(cfg.InputDir)
	if err != nil {
		return Stats{}, fmt.Errorf("discover tables: %w", err)
	}
	if len(tables) == 0 && len(leftOut) > 0 {
		// Every table was left out: there is no snapshot to publish, and
		// "no tables found" would hide why.
		parts := make([]string, len(leftOut))
		for i, l := range leftOut {
			parts[i] = l.Table + ": " + l.Reason
		}
		return Stats{TablesLeftOut: leftOut}, fmt.Errorf("every table in the dump was left out because its real name cannot be read back or stored: %s",
			strings.Join(parts, "; "))
	}
	viewNames := make([]string, len(views))
	for i, v := range views {
		viewNames[i] = v.Database + "." + v.Name
		slog.Info("skipping view: a view holds no rows to copy",
			"db", v.Database, "view", v.Name, "file", v.File)
	}
	if len(tables) == 0 && len(views) > 0 {
		return Stats{}, fmt.Errorf("no tables found in %s: the dump holds %s and no table, and a view has no rows to copy; check the dump's schema filter",
			cfg.InputDir, countNoun(len(views), "view"))
	}
	if len(tables) == 0 {
		// A metadata-only dump is easy to produce with mydumper itself exiting
		// 0 (a --regex that matches nothing, a dump user lacking SELECT on the
		// requested schemas). Returning success here converted that into a
		// missing baseline that surfaces weeks later as ErrNoBaseline — or as
		// Time-travel silently reconstructing from an older snapshot (#461).
		return Stats{}, fmt.Errorf("no tables found in %s — the dump contains no table data; check the dump's schema filter and the dump user's SELECT privileges", cfg.InputDir)
	}

	// Apply table filter.
	if len(cfg.Tables) > 0 {
		// Naming a view is refused, not ignored: the caller asked for a copy
		// of something that has no rows, and would not get one.
		if asked := viewsInFilter(viewNames, cfg.Tables); len(asked) > 0 {
			return Stats{}, fmt.Errorf("--tables names %s (%s): a view has no rows to copy, name tables only",
				countNoun(len(asked), "view"), strings.Join(asked, ", "))
		}
		discovered := len(tables)
		tables = filterTables(tables, cfg.Tables)
		if len(tables) == 0 {
			return Stats{}, fmt.Errorf("--tables filter %v matched none of the %d table(s) in the dump", cfg.Tables, discovered)
		}
	}
	// After the filter, so a table asked for by name and left out is said to
	// be left out, not "not matched" (#3467).
	tables, extLeft := leaveOutExtensionTyped(tables)
	if len(extLeft) > 0 {
		for _, l := range extLeft {
			slog.Warn("leaving a table out of the snapshot: "+l.Reason, "table", l.Table)
		}
		leftOut = append(leftOut, extLeft...)
	}
	if len(tables) == 0 {
		parts := make([]string, len(extLeft))
		for i, l := range extLeft {
			parts[i] = l.Table + ": " + l.Reason
		}
		return Stats{TablesLeftOut: leftOut}, fmt.Errorf("every table to convert was left out: %s", strings.Join(parts, "; "))
	}
	// Before anything is converted: a folder a reconstruct did not finish,
	// and a table it wrote from recorded changes alone, never become a
	// snapshot.
	if err := refuseUnconvertibleDump(cfg.InputDir, tables); err != nil {
		return Stats{}, err
	}

	// Under --tables the caller chose what to copy, so what was left out is
	// not news: the views are reported only for a run that takes everything.
	var stats Stats
	stats.TablesLeftOut = leftOut
	if len(cfg.Tables) == 0 && len(viewNames) > 0 {
		stats.ViewsSkipped = viewNames
	}

	// Timestamp string for directory name and metadata (colons → dashes for
	// filesystem compatibility).
	tsStr := ts.UTC().Format(time.RFC3339)
	tsDir := strings.ReplaceAll(tsStr, ":", "-")

	rowGroupSize := cfg.RowGroupSize
	if rowGroupSize <= 0 {
		rowGroupSize = DefaultRowGroupSize
	}
	compression := cfg.Compression
	if compression == "" {
		compression = "zstd"
	}

	// Crash-safety (#467): create the snapshot directory and flag it _INCOMPLETE
	// BEFORE launching the workers. The graceful failure paths below leave this
	// marker in place; a successful run replaces it with _SUCCESS (which removes
	// _INCOMPLETE). Writing the marker only after wg.Wait() (the original code)
	// left a window where an UNCATCHABLE kill (OOM / SIGKILL / power loss)
	// mid-conversion produced a markerless partial snapshot that SnapshotComplete
	// trusts as complete-by-default and discovery serves as the newest baseline —
	// the exact #467 silent loss this marker exists to close. (It also fixes a
	// latent bug: a context cancelled before any table converted never created
	// snapDir, so the old post-wait markIncomplete wrote into a non-existent
	// directory and silently failed.) The per-table output dirs created lazily by
	// the writers nest under snapDir.
	snapDir := filepath.Join(cfg.OutputDir, tsDir)
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		return Stats{}, fmt.Errorf("create snapshot directory %s: %w", snapDir, err)
	}
	// The marker write is FATAL: marker-absent directories are
	// complete-by-default (legacy compat), so proceeding without _INCOMPLETE
	// and then dying uncatchably mid-conversion would leave a markerless
	// partial snapshot that discovery serves as complete — the very #467 hole
	// the marker closes. A run whose crash-safety net failed to deploy (e.g.
	// ENOSPC) has nothing to salvage; abort before any table converts.
	if err := WriteIncompleteMarker(snapDir); err != nil {
		return Stats{}, fmt.Errorf("could not write incomplete-snapshot marker in %s (refusing to convert without the crash-safety marker): %w", snapDir, err)
	}

	// Process tables in parallel with bounded concurrency.
	concurrency := runtime.NumCPU()
	if concurrency < 1 {
		concurrency = 1
	}
	sem := make(chan struct{}, concurrency)

	// The workers that parse the dump text, for every table of the run
	// (#3852): a table is one stream to its Parquet writer, and its text is
	// parsed on as many CPUs as are free. With many tables the CPUs are
	// already taken by one table each and this changes little; a database
	// that is mostly one table no longer converts on one CPU.
	var pool *parsePool
	if cfg.Early != nil {
		// The early conversion's (#3822): one pool for the read.
		pool = cfg.Early.pool
	} else if workers := tableWorkers(); workers > 1 {
		pool = newParsePool(workers)
		defer pool.close()
	}

	// The row groups being encoded off their table's goroutine, in the whole
	// run (#3852): as many as the parse workers.
	var groupSlots chan struct{}
	if cfg.Early != nil {
		groupSlots = cfg.Early.groupSlots
	} else if pool != nil {
		groupSlots = make(chan struct{}, tableWorkers())
	}

	var (
		mu   sync.Mutex
		errs []error
	)

	var wg sync.WaitGroup
	for _, tf := range tables {
		tf := tf
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			if ctx.Err() != nil {
				return
			}

			outPath := filepath.Join(cfg.OutputDir, tsDir, tf.Database, tf.Table+".parquet")

			if cfg.Retry {
				if fi, err := os.Stat(outPath); err == nil && fi.Size() > 0 {
					// Size>0 alone is NOT proof the file is a usable Parquet
					// (#798): an OOM/SIGKILL mid-processTable can leave a
					// nonzero-but-truncated file with no footer. ReadParquetMetadata
					// parses the footer, so its error is the exact signal that this
					// "existing" file is corrupt — re-convert rather than bless the
					// truncated bytes (WriteManifest would otherwise CRC them and
					// publish _SUCCESS, exploding only at restore time). Only skip
					// when the file both exists AND parses as valid Parquet.
					existing, mErr := ReadParquetMetadata(outPath)
					if mErr != nil {
						slog.Warn("existing baseline file did not parse as valid Parquet (truncated/corrupt) — re-converting instead of skipping (--retry)",
							"db", tf.Database, "table", tf.Table, "file", outPath, "error", mErr)
						// fall through to re-convert
					} else {
						// A retry-skipped file keeps whatever digest it already has.
						// A file written before #633 (or by an older binary across a
						// mid-baseline upgrade) has none, and re-running --retry will
						// not heal it — surface that so the operator knows the
						// snapshot won't be fully verifiable without a fresh run.
						if existing.ContentDigest == "" {
							slog.Warn("skipped existing file has no content digest; this table won't be verifiable without a fresh baseline",
								"db", tf.Database, "table", tf.Table, "file", outPath)
						}
						slog.Info("skipping existing file (--retry)",
							"db", tf.Database, "table", tf.Table, "file", outPath)
						// The index beside it (#2496): a run killed between
						// the conversion and the build left the file without
						// one, and nothing else would ever build it.
						if rawSchema, serr := os.ReadFile(tf.SchemaFile); serr == nil {
							keyidx.EnsureBeside(ctx, tf.Database, tf.Table, outPath, keyidx.PrimaryKeyColumns(string(rawSchema)), duckdbutil.DefaultTuningFor(ctx))
						}
						mu.Lock()
						stats.TablesProcessed++
						stats.FilesWritten++
						mu.Unlock()
						return
					}
				}
			}

			md := map[string]string{
				MetaKeySnapshotTimestamp:    tsStr,
				"bintrail.source_database":  tf.Database,
				"bintrail.source_table":     tf.Table,
				MetaKeyMydumperFormat:       tf.Format,
				"bintrail.bintrail_version": Version,
				// #1545: say so, rather than leaving every reader to infer a
				// dump from the ABSENCE of the fold's keys.
				MetaKeySnapshotProducer: ProducerDump,
				// #1570: a dump IS the read of the source that every fold
				// descending from it inherits, zero folds from itself.
				MetaKeyLastDumpAt:     tsStr,
				MetaKeyFoldGeneration: "0",
			}
			if meta.BinlogFile != "" {
				md[MetaKeyBinlogFile] = meta.BinlogFile
			}
			if meta.BinlogPos != 0 {
				md[MetaKeyBinlogPos] = strconv.FormatInt(meta.BinlogPos, 10)
			}
			if meta.GTIDSet != "" {
				md[MetaKeyGTIDSet] = meta.GTIDSet
			}
			// #1380: how the read was locked, when the dump says. A dump
			// with no record leaves the key out, which reads as unknown.
			if meta.LockMode != "" {
				md[MetaKeyLockMode] = meta.LockMode
			}
			if cfg.DDLMark != "" {
				md[MetaKeyDDLMark] = cfg.DDLMark
			}
			if cfg.EventMark != "" {
				md[MetaKeyEventMark] = cfg.EventMark
			}
			// Embed the raw mydumper <db>.<table>-schema.sql bytes so that
			// full-table reconstruct (#187) can emit a faithful schema file
			// without re-synthesising from Parquet column types. Non-fatal:
			// an older baseline or a schema-file read error just leaves the
			// key absent and full-table reconstruct will abort with a clear
			// "re-run bintrail baseline" message.
			rawSchema, schemaErr := os.ReadFile(tf.SchemaFile)
			if schemaErr != nil {
				slog.Warn("could not read schema file for CREATE TABLE embed",
					"db", tf.Database, "table", tf.Table,
					"path", tf.SchemaFile, "error", schemaErr)
			} else {
				md[MetaKeyCreateTableSQL] = string(rawSchema)
			}
			writerCfg := WriterConfig{
				Compression:  compression,
				RowGroupSize: rowGroupSize,
				Metadata:     md,
				// The repeating text columns of a MySQL table get a
				// dictionary (#3656).
				TextDictionary: true,
			}
			// A table of many row groups has them encoded on the run's
			// free CPUs (#3852); see WriterConfig.GroupSlots.
			writerCfg.GroupSlots = groupSlots

			var (
				n   int64
				err error
			)
			if et := cfg.Early.take(tf.SchemaFile); et != nil {
				n, err = et.finish(ctx, tf, outPath, md, writerCfg)
			} else {
				n, err = processTableOn(ctx, tf, outPath, writerCfg, pool)
			}
			if err == nil {
				// The key index beside the table's file (#2496), for the
				// refreshes that will look its rows up; logged, never a
				// failure of the conversion. The key is the dump's PRIMARY
				// KEY line; a table without one, or with a non-integer key,
				// gets none.
				keyidx.WriteBeside(ctx, tf.Database, tf.Table, outPath, keyidx.PrimaryKeyColumns(string(rawSchema)), duckdbutil.DefaultTuningFor(ctx))
			}
			if err == nil && cfg.RemoveConvertedData {
				// Outside the lock below: unlinking a table's worth of dump
				// can take a while, and every worker that finishes waits on
				// that lock with its slot still taken.
				removeConvertedData(tf)
			}
			if err == nil && cfg.TableWritten != nil {
				cfg.TableWritten(tf.Database, tf.Table)
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				slog.Error("failed to process table",
					"db", tf.Database, "table", tf.Table, "error", err)
				errs = append(errs, fmt.Errorf("%s.%s: %w", tf.Database, tf.Table, err))
				return
			}
			stats.TablesProcessed++
			stats.RowsWritten += n
			stats.FilesWritten++
			slog.Info("table complete",
				"db", tf.Database, "table", tf.Table,
				"rows", n, "file", outPath)
		}()
	}
	wg.Wait()
	// Before anything is signed or counted: the files of the tables this run
	// left out, and the folder they were in.
	cfg.Early.discardRest()

	// snapDir was created and flagged _INCOMPLETE before the workers launched
	// (see above), so every early return below leaves the snapshot positively
	// marked incomplete without re-writing the marker. Only full success
	// replaces it with _SUCCESS. A cancelled run skipped tables without
	// recording errors (workers return on ctx.Err()), so it too must stay
	// _INCOMPLETE rather than publish a partial snapshot as complete.
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	if len(errs) > 0 {
		if len(errs) > 1 {
			return stats, fmt.Errorf("%d of %d tables failed (others logged); first: %w", len(errs), len(tables), errs[0])
		}
		return stats, errs[0]
	}
	// At-rest integrity manifest (#636): CRC-32C every Parquet file before the
	// _SUCCESS marker, so a complete snapshot ALWAYS carries its checksums. Fatal,
	// like the _SUCCESS write below: a complete-but-manifestless snapshot is an
	// undetectable downgrade — at read time it is indistinguishable from a legacy
	// (pre-#636) snapshot, so later corruption of its data would go unnoticed.
	// Re-run rather than publish one. (A read-time rotted manifest is a different
	// case — handled gracefully in ValidateLocalFile, not here.)
	// Before the manifest, which covers the pair like any other file.
	if cfg.TableDeltas {
		if err := WriteEmptyTableDeltas(snapDir); err != nil {
			return stats, err
		}
	}
	SignSnapshot(snapDir, cfg.WriterID)
	// The views this read left out (#1879), kept with the snapshot. Written
	// for a run with none too: that removes the record an earlier attempt at
	// this directory may have left.
	RecordViewsSkipped(snapDir, NewViewsSkipped(stats.ViewsSkipped, ts))
	if err := baselineintegrity.WriteManifest(snapDir); err != nil {
		return stats, fmt.Errorf("snapshot complete but could not write integrity manifest: %w", err)
	}
	if err := CompleteSnapshot(snapDir); err != nil {
		if errors.Is(err, ErrIncompleteMarkerVanished) {
			return stats, err
		}
		// Every table is on disk and the folder still carries _INCOMPLETE,
		// so no listing serves it: the data is whole, the snapshot is not
		// published. Fail loud so the operator can re-run.
		return stats, fmt.Errorf("snapshot complete but could not write %s marker: %w", SuccessMarker, err)
	}
	return stats, nil
}

// removeConvertedData deletes the dump data files of a table whose Parquet
// file is written and closed (#1938). All of a table's files go together and
// only then: a table that fails keeps every one of them. The schema file is
// not a data file and stays.
//
// A file that will not go is logged and left: the caller deletes the whole
// dump when the run ends, and the snapshot does not depend on this.
func removeConvertedData(tf TableFiles) {
	for _, f := range tf.DataFiles {
		if err := os.Remove(f); err != nil && !os.IsNotExist(err) {
			slog.Warn("could not remove a dump file whose table is already converted; it stays until the dump is removed",
				"db", tf.Database, "table", tf.Table, "file", f, "error", err)
		}
	}
}

// processTable converts a single table's mydumper files to Parquet.
// Returns the number of rows written.
func processTable(ctx context.Context, tf TableFiles, outPath string, cfg WriterConfig) (int64, error) {
	return processTableOn(ctx, tf, outPath, cfg, nil)
}

// processTableOn is processTable with the rows of a "sql" dump parsed on
// pool (see parallel.go); with a nil pool, or a "tab" dump, this goroutine
// does it all. The file written holds the same rows in the same order
// either way.
func processTableOn(ctx context.Context, tf TableFiles, outPath string, cfg WriterConfig, pool *parsePool) (int64, error) {
	c, err := beginTable(tf, outPath, cfg)
	if err != nil {
		return 0, err
	}
	if err := c.readFiles(ctx, tf.DataFiles, pool); err != nil {
		c.abandon()
		return c.rowCount, err
	}
	return c.finish()
}

// readFiles writes the rows of data files into the table's Parquet file,
// on pool when there is one and the dump is "sql" (#3852).
func (c *tableConv) readFiles(ctx context.Context, files []string, pool *parsePool) error {
	if pool != nil && c.tf.Format == "sql" {
		i := 0
		next := func() (string, bool) {
			if i >= len(files) {
				return "", false
			}
			i++
			return files[i-1], true
		}
		n, err := convertSQLFilesParallel(ctx, c.tf, next, nil, c.cols, c.isLatin1, c.textCheck, c.w, c.hasher, pool)
		c.rowCount += n
		return err
	}
	for _, f := range files {
		if err := c.readFile(ctx, f); err != nil {
			return err
		}
	}
	return nil
}

// tableConv converts one table's dump files into one Parquet file, a data
// file at a time: beginTable, readFile for each file, then finish (or
// abandon, which removes what was written). processTable runs the three in
// a row over a dump that is whole; an early conversion (#3822) reads each
// file as mydumper finishes it.
type tableConv struct {
	tf      TableFiles
	outPath string
	cols    []Column
	w       *Writer
	// isLatin1 marks the latin1 text columns, nil when the table has none;
	// storedLatin1 is the current data file's, set before each is read.
	isLatin1     []bool
	storedLatin1 bool
	textCheck    *textCheck
	hasher       *consistency.Hasher
	rowCount     int64
	closed       bool
}

// beginTable reads the table's schema file and creates its Parquet file.
func beginTable(tf TableFiles, outPath string, cfg WriterConfig) (*tableConv, error) {
	// Parse schema.
	cols, err := ParseSchema(tf.SchemaFile)
	if err != nil {
		return nil, fmt.Errorf("parse schema: %w", err)
	}

	// latin1 text columns are decoded to UTF-8 on the way into the Parquet
	// file (#2634) when a data file holds them as stored bytes, which is
	// decided per file (fileHoldsStoredLatin1).
	createSQL, err := os.ReadFile(tf.SchemaFile)
	if err != nil {
		return nil, fmt.Errorf("read schema for its character sets: %w", err)
	}
	isLatin1 := Latin1Columns(string(createSQL), cols)
	if !slices.Contains(isLatin1, true) {
		isLatin1 = nil
	}

	// Create writer.
	w, err := NewWriter(outPath, cols, cfg)
	if err != nil {
		return nil, fmt.Errorf("create writer: %w", err)
	}

	// Fingerprint the rows as they stream past, in MySQL column order. The
	// digest is byte-identical to a live consistency.ConsistentTableChecksum of
	// the same rows (#633), so the verify capstone (#634) can compare a baseline
	// against its source. Tapping the parser values (MySQL's text rendering, the
	// form ConsistentTableChecksum reads via the text protocol) costs one extra
	// hash per row and needs no second pass over the dump.
	//
	// Scope: this certifies that the dump captured the SAME ROWS as the source,
	// not that WriteRow encoded them faithfully into Parquet. WriteRow applies
	// value transforms the tap deliberately does NOT mirror — notably a MySQL
	// zero-date is stored as Parquet NULL while the tap (and the live checksum's
	// CAST(... AS CHAR)) both hash the "0000-00-00 00:00:00" string. Mirroring
	// WriteRow here would instead produce a false MISMATCH on every zero-date
	// table; the source-fidelity framing is the correct one. Parquet-encoding
	// fidelity (and the zero-date NULLing) is the verify capstone's concern.
	return &tableConv{tf: tf, outPath: outPath, cols: cols, w: w, isLatin1: isLatin1, storedLatin1: true,
		textCheck: newTextCheck(tf, string(createSQL), cols), hasher: consistency.NewHasher()}, nil
}

// abandon closes the Parquet file and removes it: the table failed, or is
// not wanted after all. After finish it does nothing.
func (c *tableConv) abandon() {
	if c.closed {
		return
	}
	c.closed = true
	c.w.Close() //nolint
	if err := os.Remove(c.outPath); err != nil && !os.IsNotExist(err) {
		slog.Warn("failed to remove partial file", "path", c.outPath, "error", err)
	}
}

// readFile writes the rows of one data file into the table's Parquet file.
func (c *tableConv) readFile(ctx context.Context, dataFile string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	tf, cols := c.tf, c.cols
	rowFn := func(values []string, nulls []bool) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// A row's value count must match the schema's column count exactly.
		// WriteRow tolerates a short row by NULL-padding the missing tail
		// (mysqlIdx >= len(nulls)) — a defensive bounds check, not a supported
		// layout — so a genuine mismatch (e.g. ParseSchema's generated-column
		// detection missing an unusual DDL shape) would otherwise shift or
		// silently NULL a real column instead of failing loud (issue #767).
		if len(values) != len(cols) {
			return fmt.Errorf("row has %d values but schema %s has %d columns "+
				"(generated columns are excluded from both) — dump/schema mismatch for %s.%s",
				len(values), tf.SchemaFile, len(cols), tf.Database, tf.Table)
		}
		written, stored := values, values
		if c.isLatin1 != nil {
			if c.storedLatin1 {
				written = decodeLatin1Row(values, nulls, c.isLatin1)
			} else {
				stored = storedLatin1Row(values, nulls, c.isLatin1)
			}
		}
		c.textCheck.row(written, nulls)
		if err := c.w.WriteRow(written, nulls); err != nil {
			return err
		}
		c.hasher.AddStrings(stored, nulls)
		c.rowCount++
		return nil
	}

	if c.isLatin1 != nil {
		var err error
		c.storedLatin1, err = fileHoldsStoredLatin1(ctx, dataFile, tf.Format, c.isLatin1)
		if err != nil {
			return err
		}
	}
	c.textCheck.setFile(dataFile)
	switch tf.Format {
	case "tab":
		if err := ReadTabFile(dataFile, len(cols), rowFn); err != nil {
			return fmt.Errorf("read tab file %s: %w", dataFile, err)
		}
	case "sql":
		if err := ReadSQLFile(dataFile, rowFn); err != nil {
			return fmt.Errorf("read sql file %s: %w", dataFile, err)
		}
	default:
		return fmt.Errorf("unknown format %q", tf.Format)
	}
	return nil
}

// finish closes the table's Parquet file and returns the rows written.
func (c *tableConv) finish() (int64, error) {
	// Persist the content fingerprint and row count into the Parquet footer
	// before closing. SetMetadata upserts, so these win even if the same keys
	// were seeded at writer construction.
	c.w.SetMetadata(MetaKeyContentDigest, c.hasher.Digest())
	c.w.SetMetadata(MetaKeyRowCount, strconv.FormatInt(c.rowCount, 10))

	c.closed = true
	if err := c.w.Close(); err != nil {
		os.Remove(c.outPath)
		return c.rowCount, fmt.Errorf("close writer: %w", err)
	}
	return c.rowCount, nil
}

// viewsInFilter returns the views a "db.table" filter names, compared the way
// filterTables compares tables.
func viewsInFilter(views, filter []string) []string {
	set := make(map[string]bool, len(filter))
	for _, f := range filter {
		set[strings.ToLower(f)] = true
	}
	var named []string
	for _, v := range views {
		if set[strings.ToLower(v)] {
			named = append(named, v)
		}
	}
	return named
}

// countNoun renders "1 view" or "3 views".
func countNoun(n int, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return strconv.Itoa(n) + " " + noun + "s"
}

// filterTables returns only tables that match the "db.table" filter list.
func filterTables(tables []TableFiles, filter []string) []TableFiles {
	set := make(map[string]bool, len(filter))
	for _, f := range filter {
		set[strings.ToLower(f)] = true
	}
	var result []TableFiles
	for _, tf := range tables {
		key := strings.ToLower(tf.Database + "." + tf.Table)
		if set[key] {
			result = append(result, tf)
		}
	}
	return result
}

// TableWorkersEnv names the environment variable that sets how many
// goroutines parse the dump text of a run (#3852). 1 converts each table on
// one goroutine, as before #3852.
const TableWorkersEnv = "BINTRAIL_BASELINE_TABLE_WORKERS"

// tableWorkers is how many goroutines parse a run's dump text: one per CPU,
// or what TableWorkersEnv says.
func tableWorkers() int {
	if n, err := strconv.Atoi(os.Getenv(TableWorkersEnv)); err == nil && n >= 1 {
		return n
	}
	return max(runtime.NumCPU(), 1)
}
