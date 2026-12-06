package reconstruct

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/latin1"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/recovery"
)

// ErrWriterClosed is returned from MydumperWriter methods called after Close.
// Kept as a sentinel so tests and future callers can match it with errors.Is.
var ErrWriterClosed = errors.New("MydumperWriter: already closed")

// MydumperWriter emits a full-table reconstruction as a mydumper-compatible
// SQL dump directory. Output layout:
//
//	<outputDir>/
//	├── metadata                         # one file for the whole run
//	├── <db>.<table>-schema.sql          # CREATE TABLE (from baseline metadata)
//	├── <db>.<table>.00000.sql           # INSERT statements, chunked
//	├── <db>.<table>.00001.sql
//	└── ...
//
// Each chunk file holds a single multi-row INSERT statement terminated by
// `;\n`. When the accumulated chunk size passes the configured threshold the
// writer closes the current statement, opens the next chunk file, and starts
// a new INSERT.
//
// No file names the database inside it, as in a mydumper dump: the schema
// file says CREATE TABLE `tab` and each chunk INSERT INTO `tab`. The loader
// decides the database: myloader takes it from the file name, or from -B
// when given, and the mysql client uses the one it connects to. So the same
// files load beside the live table (mysql scratch < file) or over it on
// purpose (mysql shop < file), and a client with no database selected stops
// at "No database selected" (#3545). With the database written into the
// INSERT, a load into a scratch database created the empty table there and
// wrote the rows into the live one.
type MydumperWriter struct {
	outputDir string
	schema    string
	table     string
	chunkSize int64
	// spaceCheck, when set, runs before each chunk file is created
	// (FullTableConfig.SpaceCheck).
	spaceCheck func(dir string, need int64) error

	// insertPrefix is the "INSERT INTO `tab` (`c1`, `c2`, ...) VALUES\n" header
	// emitted once at the top of each chunk file. It never names the database
	// (#3545): the loader decides it, see the type comment.
	insertPrefix string

	// cols is the column name list in the order WriteRow receives values.
	cols []string

	// fixed maps the position of each MariaDB UUID/INET4/INET6 column in cols
	// to its data type, set by SetColumnTypes from the index's schema
	// snapshot. Those values are written as X'..' (see writeMariaDBFixed).
	fixed map[int]string

	// latin1 marks the position of each latin1 text column in cols, set by
	// SetColumnTypes. The copy holds their text as UTF-8 (#2634) and the dump
	// loads under SET NAMES binary, so their values are written back as
	// latin1 bytes (see latin1Value).
	latin1 map[int]bool

	files       []string // written file names, for TableReport
	rowsWritten int64    // row tuples written across all chunks — the load expectation drill checks against

	curFile         *os.File
	curBuf          *bufio.Writer
	curBytes        int64
	chunkIdx        int
	firstRowInChunk bool
	closed          bool // true after Close; WriteRow becomes ErrWriterClosed
	// finalized is true only after a Close whose finishChunk succeeded: the
	// output is complete on disk and structurally undeletable — Discard
	// becomes a no-op. Without it, "Discard only runs before a successful
	// Close" would be a property of statement ORDERING at the call sites
	// (Close being the last fallible statement before return), and any future
	// fallible step added between Close and the caller's return would fire
	// the deferred Discard and delete a completed table's output. A FAILED
	// Close leaves finalized false so its rotated chunks are still discarded
	// (a partial table must leave nothing behind).
	finalized bool
}

// mydumperSchemaFile is the name of a table's schema file in a mydumper
// folder: <db>.<table>-schema.sql.
func mydumperSchemaFile(schema, table string) string {
	return schema + "." + table + "-schema.sql"
}

// mydumperChunkFile is the name of a table's data file number idx in a
// mydumper folder: <db>.<table>.NNNNN.sql, five digits or more.
func mydumperChunkFile(schema, table string, idx int) string {
	return fmt.Sprintf("%s.%s.%05d.sql", schema, table, idx)
}

// isMydumperTableFile says whether name is one of the files MydumperWriter
// writes for schema.table: its schema file or one of its data files. The
// comparison is exact, byte for byte, so `orders_archive`, `Orders`, the
// table `orders.00001` and files mydumper writes beside a table
// (-schema-triggers.sql, a .sql.gz) are never taken for `orders`.
//
// One case cannot be told apart by name: schema `a.b` with table `c` and
// schema `a` with table `b.c` have the same files. mydumper's naming has the
// same ambiguity, and a snapshot refuses a schema name with a dot.
func isMydumperTableFile(name, schema, table string) bool {
	if name == mydumperSchemaFile(schema, table) {
		return true
	}
	rest, ok := strings.CutPrefix(name, schema+"."+table+".")
	if !ok {
		return false
	}
	digits, ok := strings.CutSuffix(rest, ".sql")
	if !ok || len(digits) < 5 {
		return false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return false
		}
	}
	return true
}

// NewMydumperWriter creates a writer for a single table. The directory must
// already exist; the caller is expected to pass a freshly-created output
// directory (e.g. from t.TempDir() or the CLI's --output).
func NewMydumperWriter(outputDir, schema, table string, cols []string, chunkSize int64) (*MydumperWriter, error) {
	if chunkSize <= 0 {
		chunkSize = 256 << 20 // 256 MiB default
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("MydumperWriter: at least one column required")
	}

	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = recovery.QuoteName(c)
	}
	// No database name (#3545): the rows go to the database the loader
	// selects, the same one the schema file's CREATE TABLE goes to.
	prefix := fmt.Sprintf("INSERT INTO %s (%s) VALUES\n",
		recovery.QuoteName(table),
		strings.Join(quotedCols, ", "),
	)

	return &MydumperWriter{
		outputDir:       outputDir,
		schema:          schema,
		table:           table,
		chunkSize:       chunkSize,
		cols:            cols,
		insertPrefix:    prefix,
		firstRowInChunk: true,
	}, nil
}

// WriteSchema emits the <db>.<table>-schema.sql file containing the exact
// CREATE TABLE text captured in baseline Parquet metadata. Called once, before
// any WriteRow.
func (w *MydumperWriter) WriteSchema(createSQL string) error {
	if w.closed {
		return ErrWriterClosed
	}
	name := mydumperSchemaFile(w.schema, w.table)
	path := filepath.Join(w.outputDir, name)
	// Track the name BEFORE writing (same order as openChunk): os.WriteFile
	// opens with O_CREATE|O_TRUNC, so a failure mid-write (ENOSPC, EIO) has
	// already created the file — appending only on success would leave an
	// untracked, possibly truncated schema file that Discard walks past.
	// Failure-at-open just leaves a tracked name whose os.Remove is a
	// tolerated IsNotExist. (No portable fault injection exists for the
	// created-then-failed shape, so this ordering is pinned by comment and
	// review rather than a test.)
	w.files = append(w.files, name)
	if err := os.WriteFile(path, []byte(createSQL), 0o644); err != nil {
		return fmt.Errorf("write schema file %s: %w", path, err)
	}
	w.latin1FromCreate(createSQL)
	return nil
}

// latin1FromCreate sets which columns get latin1 bytes from the CREATE TABLE
// the dump carries (#2634): the dump loads into the table that text makes,
// under SET NAMES binary, so its character sets are the ones that count. The
// index's schema snapshot (SetColumnTypes) can disagree, after an ALTER ...
// CONVERT TO CHARACTER SET or on a snapshot that never recorded character
// sets, and decides only when the text cannot be read (a placeholder on the
// binlog-only path).
func (w *MydumperWriter) latin1FromCreate(createSQL string) {
	cols, err := baseline.ParseSchemaText(createSQL)
	if err != nil || len(cols) == 0 {
		return
	}
	isLatin1 := baseline.Latin1Columns(createSQL, cols)
	byName := make(map[string]bool, len(cols))
	for i, c := range cols {
		byName[strings.ToLower(c.Name)] = isLatin1[i]
	}
	w.latin1 = nil
	for i, name := range w.cols {
		if byName[strings.ToLower(name)] {
			if w.latin1 == nil {
				w.latin1 = make(map[int]bool)
			}
			w.latin1[i] = true
		}
	}
}

// SetColumnTypes records which columns are MariaDB UUID/INET4/INET6, from the
// index's schema snapshot for the table (the same metadata the rest of the
// fold reads), so their values are written as X'..' (see writeMariaDBFixed).
// Names match case-insensitively, as they do on the server. Never derived from
// the CREATE TABLE text: on the binlog-only path that text can be a captured
// one-line statement or a placeholder the schema parser cannot read.
func (w *MydumperWriter) SetColumnTypes(cols []metadata.ColumnMeta) {
	types := make(map[string]string, len(cols))
	charsets := make(map[string]string, len(cols))
	for _, c := range cols {
		types[strings.ToLower(c.Name)] = c.DataType
		charsets[strings.ToLower(c.Name)] = c.CharacterSet
	}
	w.latin1 = nil
	for i, name := range w.cols {
		switch strings.ToLower(strings.TrimSpace(types[strings.ToLower(name)])) {
		case "char", "varchar", "tinytext", "text", "mediumtext", "longtext", "enum", "set":
			if latin1.IsLatin1(charsets[strings.ToLower(name)]) {
				if w.latin1 == nil {
					w.latin1 = make(map[int]bool)
				}
				w.latin1[i] = true
			}
		}
	}
	w.fixed = nil
	for i, name := range w.cols {
		if dt := types[strings.ToLower(name)]; metadata.MariaDBFixedWidth(dt) > 0 {
			if w.fixed == nil {
				w.fixed = make(map[int]string)
			}
			w.fixed[i] = strings.ToLower(strings.TrimSpace(dt))
		}
	}
}

// mariaDBFixedRemedy is the fix for an unrestorable MariaDB UUID/INET value.
// Such values are events captured before capture stored these types as bytes
// (#1944). A snapshot taken after the upgrade anchors past them, so no fold or
// dump reads them again.
const mariaDBFixedRemedy = "events captured before this version stored UUID/INET4/INET6 values damaged, and they cannot be restored " +
	"(the same refusal shows when the schema snapshot of the event cannot be read); " +
	"take a new snapshot (`bintrail dump`, then `bintrail baseline`, or Create backup in the console) so the copy starts after them"

// writeMariaDBFixed renders a MariaDB UUID/INET4/INET6 value as X'..' of its
// full-width bytes. The value arrives as the server's text, but a dump is
// loaded under `SET NAMES binary` (mydumper's preamble, which drill replays),
// where MariaDB reads a quoted string as the type's BINARY form and refuses
// the text (ER 1292 in strict mode, NULL or a wrong value otherwise). An X'..'
// literal of the right width is read as the value itself in any charset. A
// value with no such bytes (a damaged event captured before #1944) is refused:
// writing it would restore a wrong value that loads cleanly.
func writeMariaDBFixed(dt, col string, v any) (string, error) {
	var b []byte
	switch val := v.(type) {
	case nil:
		return "NULL", nil
	case string:
		parsed, err := metadata.ParseMariaDBFixed(dt, val)
		if err != nil {
			return "", fmt.Errorf("column %q (%s): %w: %s", col, dt, err, mariaDBFixedRemedy)
		}
		b = parsed
	case []byte:
		if len(val) != metadata.MariaDBFixedWidth(dt) {
			return "", fmt.Errorf("column %q (%s): %d bytes, want %d: %s", col, dt, len(val), metadata.MariaDBFixedWidth(dt), mariaDBFixedRemedy)
		}
		b = val
	default:
		return "", fmt.Errorf("column %q (%s): unexpected value of type %T: %s", col, dt, v, mariaDBFixedRemedy)
	}
	return recovery.FormatSQLValue(b), nil
}

// WriteRow appends one row tuple to the current chunk, rotating to a new
// chunk file when curBytes crosses chunkSize. values must be in the same
// order as the cols slice passed to NewMydumperWriter; len(values) must
// equal len(cols).
//
// Returns ErrWriterClosed if the writer has already been Close()d.
func (w *MydumperWriter) WriteRow(values []any) error {
	if w.closed {
		return ErrWriterClosed
	}
	if len(values) != len(w.cols) {
		return fmt.Errorf("MydumperWriter.WriteRow: got %d values for %d columns", len(values), len(w.cols))
	}

	// Open a new chunk file on first row, or after a previous rotation.
	if w.curFile == nil {
		if err := w.openChunk(); err != nil {
			return err
		}
	}

	// Format the tuple: (v1, v2, ...).
	parts := make([]string, len(values))
	for i, v := range values {
		if dt, ok := w.fixed[i]; ok {
			s, err := writeMariaDBFixed(dt, w.cols[i], v)
			if err != nil {
				return fmt.Errorf("%s.%s: %w", w.schema, w.table, err)
			}
			parts[i] = s
			continue
		}
		if w.latin1[i] {
			lv, err := latin1Value(w.cols[i], v)
			if err != nil {
				return fmt.Errorf("%s.%s: %w", w.schema, w.table, err)
			}
			v = lv
		}
		parts[i] = recovery.FormatSQLValue(v)
	}
	tuple := "(" + strings.Join(parts, ", ") + ")"

	// First row in chunk is preceded by the INSERT prefix (written in
	// openChunk). Subsequent rows are preceded by ",\n" to chain them into
	// the same multi-row INSERT.
	if w.firstRowInChunk {
		if _, err := w.curBuf.WriteString(tuple); err != nil {
			return err
		}
		w.curBytes += int64(len(tuple))
		w.firstRowInChunk = false
	} else {
		if _, err := w.curBuf.WriteString(",\n" + tuple); err != nil {
			return err
		}
		w.curBytes += int64(len(tuple)) + 2
	}

	w.rowsWritten++

	// Rotate if the chunk has grown past the threshold.
	if w.curBytes >= w.chunkSize {
		if err := w.finishChunk(); err != nil {
			return err
		}
	}
	return nil
}

// Rows returns how many row tuples WriteRow has accepted. Exact by
// construction — `bintrail drill` compares the loaded COUNT(*) against it.
func (w *MydumperWriter) Rows() int64 { return w.rowsWritten }

// Close terminates the in-progress INSERT (if any), flushes and closes the
// current chunk file, and marks the writer terminal so subsequent WriteRow
// calls return ErrWriterClosed. Idempotent.
func (w *MydumperWriter) Close() error {
	if w.closed {
		return nil
	}
	var err error
	if w.curFile != nil {
		err = w.finishChunk()
	}
	w.closed = true
	// Only a fully successful Close finalizes the output; see the finalized
	// field's comment. A Close with no open chunk (nothing was ever written,
	// or the last chunk already rotated cleanly) counts as success too.
	if err == nil {
		w.finalized = true
	}
	return err
}

// Files returns every file the writer has produced so far (schema + chunks),
// relative names only.
func (w *MydumperWriter) Files() []string {
	return w.files
}

// Discard aborts the writer on a caller-side failure: it closes the current
// chunk file WITHOUT finalizing it and unlinks every file this writer created
// — the in-progress chunk, already-rotated chunks, and the schema file — so a
// failed table leaves no artifacts on disk (#1162). This is the counterpart
// Close cannot be: Close FINALIZES the current chunk (terminating ";\n",
// flush, keep the file), so calling it on an error path leaves a
// syntactically valid, loadable chunk holding a PREFIX of the table next to
// its schema file, with no in-file signal that it is truncated — and the
// mydumper-output consumers (myloader, `cat *.sql | mysql`) never read the
// directory-level _INCOMPLETE marker.
//
// The writer tracks only its own table's files, so in a multi-table run
// Discard cannot touch a sibling table's completed output. Removal is
// per-file best-effort: every failure is collected and returned joined so the
// caller can log it WITHOUT shadowing the original error that triggered the
// abort. Marks the writer terminal (subsequent WriteRow returns
// ErrWriterClosed); idempotent, and a no-op after a Discard that already ran.
//
// After a SUCCESSFUL Close, Discard is a structural no-op: the finalized flag
// makes a completed table's output undeletable regardless of what a caller's
// deferred error path does afterwards. A FAILED Close does not finalize, so
// its rotated chunks and schema file are still removed here.
func (w *MydumperWriter) Discard() error {
	if w.finalized {
		return nil
	}
	if w.curFile != nil {
		// Drop buffered bytes on the floor and release the handle; the file
		// itself is unlinked below, so a close error changes nothing.
		_ = w.curFile.Close()
		w.curFile = nil
		w.curBuf = nil
	}
	var errs []error
	for _, name := range w.files {
		path := filepath.Join(w.outputDir, name)
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			errs = append(errs, err)
		}
	}
	w.files = nil
	w.closed = true
	return errors.Join(errs...)
}

// openChunk creates the next <db>.<table>.NNNNN.sql file and writes the
// INSERT prefix. Called on first WriteRow and after each rotation.
func (w *MydumperWriter) openChunk() error {
	if w.spaceCheck != nil {
		if err := w.spaceCheck(w.outputDir, w.chunkSize); err != nil {
			return err
		}
	}
	name := mydumperChunkFile(w.schema, w.table, w.chunkIdx)
	path := filepath.Join(w.outputDir, name)
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create chunk file %s: %w", path, err)
	}
	w.curFile = f
	w.curBuf = bufio.NewWriterSize(f, 64<<10)
	w.curBytes = 0
	w.firstRowInChunk = true
	w.files = append(w.files, name)
	if _, err := w.curBuf.WriteString(w.insertPrefix); err != nil {
		return err
	}
	w.curBytes += int64(len(w.insertPrefix))
	return nil
}

// finishChunk terminates the current INSERT statement with ";\n", flushes
// the bufio.Writer, and closes the file. On any write / flush failure the
// partially-written chunk file is removed so downstream `cat *.sql | mysql`
// never sees a half-written statement.
func (w *MydumperWriter) finishChunk() error {
	if w.curFile == nil {
		return nil
	}

	// Capture the chunk's filesystem path up-front so we can remove it on
	// error (w.files[last] holds the relative name).
	chunkPath := filepath.Join(w.outputDir, w.files[len(w.files)-1])

	// removeChunk drops the partial file from disk AND from the files list.
	// Called on any error below so callers never see a dangling chunk.
	removeChunk := func() {
		if rmErr := os.Remove(chunkPath); rmErr != nil && !os.IsNotExist(rmErr) {
			// Best-effort — log but don't shadow the original error. Tests
			// rely on the file list accurately reflecting what's on disk.
			_ = rmErr
		}
		w.files = w.files[:len(w.files)-1]
	}

	// Only emit the trailing semicolon if we actually wrote at least one row.
	// An empty INSERT prefix with nothing after it would be a SQL error.
	if !w.firstRowInChunk {
		if _, err := w.curBuf.WriteString(";\n"); err != nil {
			_ = w.curFile.Close()
			removeChunk()
			w.resetChunkState()
			return fmt.Errorf("finishChunk: write terminator: %w", err)
		}
	}
	if err := w.curBuf.Flush(); err != nil {
		_ = w.curFile.Close()
		removeChunk()
		w.resetChunkState()
		return fmt.Errorf("finishChunk: flush: %w", err)
	}
	if err := w.curFile.Close(); err != nil {
		removeChunk()
		w.resetChunkState()
		return fmt.Errorf("finishChunk: close: %w", err)
	}

	// Successful close: if the chunk was empty (INSERT prefix only, no
	// rows), drop the file so downstream restore doesn't see a dangling
	// "INSERT INTO ... VALUES" statement.
	if w.firstRowInChunk {
		removeChunk()
	}

	w.resetChunkState()
	return nil
}

// resetChunkState clears the per-chunk cursor state after a successful or
// failed chunk close, preparing the writer for the next openChunk call.
func (w *MydumperWriter) resetChunkState() {
	w.curFile = nil
	w.curBuf = nil
	w.curBytes = 0
	w.chunkIdx++
}

// WriteMetadataFile writes a mydumper-compatible top-level "metadata" file
// that baseline.ParseMetadata can read back. The format is symmetric to what
// mydumper produces so myloader recognizes it.
//
// outputDir is the same directory passed to NewMydumperWriter. at is the
// target point-in-time of the reconstruction. binlogFile / binlogPos / gtid
// should come from baseline.ReadParquetMetadataAny so the metadata file
// reflects the baseline's replication position, not some synthetic value.
func WriteMetadataFile(outputDir string, at time.Time, gtid, binlogFile string, binlogPos int64) error {
	return writeMetadataFileNamed(outputDir, "metadata", at, gtid, binlogFile, binlogPos)
}

// writeMetadataFileNamed is WriteMetadataFile under the given file name:
// "metadata", or baseline.HeldBackMetadataFile for a folder myloader must
// refuse (#3545).
func writeMetadataFileNamed(outputDir, name string, at time.Time, gtid, binlogFile string, binlogPos int64) error {
	path := filepath.Join(outputDir, name)
	var sb strings.Builder
	fmt.Fprintf(&sb, "# Started dump at: %s\n", time.Now().UTC().Format("2006-01-02 15:04:05"))
	fmt.Fprintf(&sb, "# Target timestamp: %s\n", at.UTC().Format(time.RFC3339))
	sb.WriteString("# Produced by bintrail reconstruct --output-format mydumper\n\n")

	sb.WriteString("[config]\n")
	// The key and value mydumper 1.0.3 writes, the version the repository
	// pins. myloader reads [config] as its own options: with the former
	// "quote_character = `" it stopped at "Unknown option --quote_character"
	// and loaded nothing (#3545).
	sb.WriteString("quote-character = BACKTICK\n\n")

	sb.WriteString("[myloader_session_variables]\n\n")

	sb.WriteString("[master]\n")
	if binlogFile != "" {
		fmt.Fprintf(&sb, "\tLog: %s\n", binlogFile)
	}
	if binlogPos != 0 {
		fmt.Fprintf(&sb, "\tPos: %d\n", binlogPos)
	}
	if gtid != "" {
		fmt.Fprintf(&sb, "\tGTID: %s\n", gtid)
	}

	if err := os.WriteFile(path, []byte(sb.String()), 0o644); err != nil {
		return fmt.Errorf("write metadata file %s: %w", path, err)
	}
	return nil
}

// latin1Value turns one latin1 column's value into the latin1 bytes MySQL
// stores (latin1.ToStored). Text latin1 has no byte for cannot have come from
// a latin1 column, and writing anything for it would restore a different
// value, so it is refused.
func latin1Value(col string, v any) (any, error) {
	var s string
	switch val := v.(type) {
	case string:
		s = val
	case []byte:
		s = string(val)
	default:
		return v, nil
	}
	enc, err := latin1.ToStored(s)
	if err != nil {
		return nil, fmt.Errorf("column %q is latin1 and its value cannot be written in latin1: %w", col, err)
	}
	return enc, nil
}
