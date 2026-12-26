package baseline

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/compress/gzip"
	"github.com/parquet-go/parquet-go/compress/snappy"
	"github.com/parquet-go/parquet-go/compress/zstd"
)

// errZeroDate marks MySQL's all-zero DATE/DATETIME/TIMESTAMP pseudo-NULL
// sentinel (`0000-00-00`, `0000-00-00 00:00:00`, fractional `.000000` variant).
// These are LEGAL legacy MySQL values (a column with DEFAULT '0000-00-00
// 00:00:00' carries them in every row) that Go's time parser rejects ("month
// out of range"). They are representable as NULL — MySQL itself treats the zero
// date as its pseudo-NULL — so WriteRow maps them to a deliberate NULL plus a
// once-per-column warning, rather than aborting the whole baseline run. This is
// distinct from a genuinely unrepresentable value (non-numeric garbage in an
// integer column, an out-of-range literal), which would be silently corrupted
// by a NULL and must still fail loud.
var errZeroDate = errors.New("zero date sentinel (mydumper pseudo-NULL)")

// DefaultRowGroupSize is the rows per row group of the Parquet files written
// for a MySQL or MariaDB server when nothing else asks for a size: the
// baseline (`bintrail baseline --row-group-size` and the daemon's full
// backups), the table deltas of a refresh (.upserts and .posdel), a table
// rewritten by reconstruct, the event archive, and the BYOS and buffer
// writers (#3655). It is DuckDB's own default, so the files DuckDB writes
// (a resolved state, a compacted chain) and these come out alike.
//
// DuckDB splits a Parquet scan across threads by row group: with 500,000 rows
// per group a table under 500,000 rows was one group and one thread, and a
// key lookup read a whole 500,000-row group. Measured on a 2,000,000-row
// table (DuckDB 1.5.6): a lookup by primary key took 0.004 s instead of
// 0.023 s at 2 and at 8 threads, a GROUP BY 1.8 times less at 8 threads and
// the same at 2, for a file 0.4% larger.
//
// Nothing reads a row group's size: files written with 500,000-row groups
// before this stay readable, and a chain may mix them with newer ones.
// PostgreSQL's writers keep their own sizes.
const DefaultRowGroupSize = 122_880

// WriterConfig carries Parquet writer options.
type WriterConfig struct {
	Compression  string            // "zstd", "snappy", "gzip", "none"
	RowGroupSize int               // rows per row group
	Metadata     map[string]string // key-value pairs written to Parquet file metadata
	// BloomFilters names the columns that get a split-block bloom filter in
	// every row group, sized at BloomBitsPerValue bits per value (0 means
	// DefaultBloomBitsPerValue). Empty: no bloom filter is written.
	BloomFilters      []string
	BloomBitsPerValue uint
	// TextDictionary writes a MySQL table's CHAR, VARCHAR, ENUM and SET
	// columns with a dictionary when their values repeat (#3656): the
	// writer holds the table's first rows, up to mysqlDictionarySampleRows
	// or mysqlDictionarySampleBytes, whichever comes first, and gives a
	// dictionary to each such column whose distinct values are at most half
	// of its values that are not NULL (the rule PGWriter applies to a
	// PostgreSQL table's text columns) and that has at least one value in
	// the sample. The choice holds for the whole file. The logical type does
	// not change: a reader sees the same optional string either way.
	//
	// Without a dictionary the Parquet library writes a string
	// DELTA_LENGTH_BYTE_ARRAY, which DuckDB decodes value by value; with one
	// it compares and groups the dictionary's indices. Measured on a
	// 2,000,000-row table of skewed values (DuckDB 1.5.6, groups of
	// DefaultRowGroupSize rows, two threads): WHERE status = '...' took
	// 0.005 s instead of 0.018 s, GROUP BY status 0.057 s instead of 0.080
	// s, and the file was 5.9% smaller. A column with a value per row
	// would grow (an email column by 39%), which is what the rule keeps out;
	// in that measurement the size broke even at about four values in five
	// distinct.
	//
	// The baseline of a MySQL table and a table reconstruct rewrites turn it
	// on. The event archive, the BYOS and buffer files, a refresh's pairs
	// and every PostgreSQL writer leave it off.
	TextDictionary bool
}

// DefaultBloomBitsPerValue is the bloom filter size per value when a
// WriterConfig asks for filters without a size.
const DefaultBloomBitsPerValue = 10

// Writer wraps a parquet.Writer for a single table's output file.
type Writer struct {
	pw   *parquet.Writer
	file *os.File
	// parquetCols holds columns sorted alphabetically (Parquet column order).
	parquetCols []Column
	// mysqlOrder[parquetIdx] = original MySQL column index in the source data.
	mysqlOrder []int
	// zeroDateWarned tracks parquet column indexes already warned about a
	// zero-date sentinel, so a legacy table with DEFAULT '0000-00-00' (the
	// sentinel in every row) emits one warning per column, not per row.
	zeroDateWarned map[int]bool
	zeroDateMu     sync.Mutex

	// With WriterConfig.TextDictionary and a candidate column, the file
	// opens (pw set) once the sample (dictSample) is over: until then the
	// schema and the options wait here, and dict marks the candidates.
	group parquet.Group
	opts  []parquet.WriterOption
	dict  []bool
	dictSample
}

// NewWriter creates a new Parquet writer for the given table.
// cols is the list of columns in original MySQL order.
// The output file is created at path; parent directories are created as needed.
func NewWriter(path string, cols []Column, cfg WriterConfig) (*Writer, error) {
	if err := ValidateCodec(cfg.Compression); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create output directory: %w", err)
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create parquet file: %w", err)
	}

	// Build column index mapping: MySQL order → Parquet (alphabetical) order.
	// parquet.Group sorts Fields() alphabetically, so we must track the mapping.
	parquetCols, mysqlOrder := sortColumnsForParquet(cols)

	// Build parquet.Group from sorted columns. A RawText column (PostgreSQL
	// baseline, #593) is unconditionally an optional string — its values are
	// stored verbatim, so the MySQL type mapping in ParquetType is bypassed.
	group := make(parquet.Group, len(parquetCols))
	for _, c := range parquetCols {
		if c.RawText {
			group[c.Name] = parquet.Optional(parquet.String())
			continue
		}
		group[c.Name] = c.ParquetType
	}
	// Build writer options; the schema goes first when the file opens.
	opts := []parquet.WriterOption{
		parquet.MaxRowsPerRowGroup(int64(cfg.RowGroupSize)),
	}
	for k, v := range cfg.Metadata {
		opts = append(opts, parquet.KeyValueMetadata(k, v))
	}
	if codec := resolveCodec(cfg.Compression); codec != nil {
		opts = append(opts, parquet.Compression(codec))
	}
	if len(cfg.BloomFilters) > 0 {
		bits := cfg.BloomBitsPerValue
		if bits == 0 {
			bits = DefaultBloomBitsPerValue
		}
		filters := make([]parquet.BloomFilterColumn, len(cfg.BloomFilters))
		for i, name := range cfg.BloomFilters {
			filters[i] = parquet.SplitBlockFilter(bits, name)
		}
		opts = append(opts, parquet.BloomFilters(filters...))
	}

	w := &Writer{
		file:           f,
		parquetCols:    parquetCols,
		mysqlOrder:     mysqlOrder,
		zeroDateWarned: make(map[int]bool),
		group:          group,
		opts:           opts,
	}
	if cfg.TextDictionary {
		dict := make([]bool, len(parquetCols))
		distinct := make([]map[string]struct{}, len(parquetCols))
		for i, c := range parquetCols {
			if dictionaryCandidate(c) {
				dict[i], distinct[i] = true, map[string]struct{}{}
			}
		}
		if slices.Contains(dict, true) {
			w.dict = dict
			w.dictSample = dictSample{maxRows: mysqlDictionarySampleRows, maxBytes: mysqlDictionarySampleBytes,
				distinct: distinct, overflow: make([]bool, len(parquetCols)), nonNull: make([]int, len(parquetCols))}
			return w, nil
		}
	}
	if err := w.open(); err != nil {
		f.Close()
		return nil, err
	}
	return w, nil
}

// open gives each candidate column the sample picked its dictionary node,
// opens the file and writes what the sample held. Without a sample it only
// opens the file.
//
// A column the sample holds no value of gets none, unlike in PGWriter: in a
// MySQL dump, read in key order, that is typically a column added late,
// NULL in the old rows the sample read and with any values at all only in
// the new ones after it. A column NULL in the whole file has no values to
// encode, so it loses nothing.
func (w *Writer) open() error {
	for i, c := range w.parquetCols {
		if w.dict != nil && w.dict[i] && w.nonNull[i] > 0 && w.dictionary(i) {
			w.group[c.Name] = dictionaryStringNode()
		}
	}
	w.pw = parquet.NewWriter(w.file, append([]parquet.WriterOption{parquet.NewSchema("row", w.group)}, w.opts...)...)
	return w.release(w.pw)
}

// WriteRow converts a row of string values (in MySQL column order) into a
// Parquet row and writes it to the file.
func (w *Writer) WriteRow(values []string, nulls []bool) error {
	row, err := w.convertRow(values, nulls)
	if err != nil {
		return err
	}
	return w.writeConverted([]parquet.Row{row})
}

// convertRow converts a row of string values (in MySQL column order) into a
// Parquet row. It may be called from several goroutines at once.
func (w *Writer) convertRow(values []string, nulls []bool) (parquet.Row, error) {
	// #503 item 4 (value/column-count desync): every WriteRow caller must supply
	// exactly len(cols) values. That invariant is enforced UPSTREAM — the mydumper
	// path fails loud on a strict len(values) != len(cols) at baseline.go (issue
	// #767, test-pinned), and the remaining callers build fixed-arity value slices
	// by construction — so WriteRow does not re-check here; it keeps only its
	// defensive NULL-pad for a short row (a bounds check, not a supported layout).
	row := make(parquet.Row, len(w.parquetCols))
	for parquetIdx, col := range w.parquetCols {
		mysqlIdx := w.mysqlOrder[parquetIdx]
		var v parquet.Value
		isNull := mysqlIdx >= len(nulls) || nulls[mysqlIdx]
		if isNull {
			v = parquet.NullValue().Level(0, 0, parquetIdx)
		} else {
			raw := ""
			if mysqlIdx < len(values) {
				raw = values[mysqlIdx]
			}
			converted, err := convertValue(col, raw)
			switch {
			case errors.Is(err, errZeroDate):
				// MySQL's all-zero date/datetime is a LEGAL pseudo-NULL that the
				// Go time parser rejects. It is representable as NULL (that IS
				// its semantics), so map it to a deliberate NULL and warn once
				// per column — visible, not a silent drop. Aborting here would
				// kill the baseline of any legacy table carrying DEFAULT
				// '0000-00-00 00:00:00' (issue #506 review carve-out).
				w.zeroDateMu.Lock()
				warned := w.zeroDateWarned[parquetIdx]
				w.zeroDateWarned[parquetIdx] = true
				w.zeroDateMu.Unlock()
				if !warned {
					slog.Warn("baseline: zero date mapped to NULL",
						"column", col.Name, "type", col.MySQLType, "value", raw)
				}
				v = parquet.NullValue().Level(0, 0, parquetIdx)
			case err != nil:
				// Fail loud: silently coercing an unconvertible value to NULL
				// publishes a lossy baseline (issue #503 item-3). This is a
				// data-recovery tool — abort the run rather than hand back a
				// snapshot that quietly dropped a value. Context lets the
				// operator locate the offending row. (A value that would be
				// silently CORRUPTED by NULL — e.g. non-numeric garbage in an
				// int column, an out-of-range literal — still aborts; only the
				// zero-date pseudo-NULL above does not. In-range UNSIGNED values
				// no longer reach here: they are widened by convertValue.)
				return nil, fmt.Errorf("baseline: column %q (%s) value %q: %w",
					col.Name, col.MySQLType, raw, err)
			default:
				v = converted.Level(0, 1, parquetIdx)
			}
		}
		row[parquetIdx] = v
	}
	return row, nil
}

// writeConverted writes rows convertRow made, in order. One goroutine at a
// time.
func (w *Writer) writeConverted(rows []parquet.Row) error {
	for w.pw == nil && len(rows) > 0 {
		full := w.add(rows[0])
		rows = rows[1:]
		if full {
			if err := w.open(); err != nil {
				return fmt.Errorf("write parquet rows: %w", err)
			}
		}
	}
	if len(rows) == 0 {
		return nil
	}
	_, err := w.pw.WriteRows(rows)
	return err
}

// SetMetadata sets a key/value pair in the Parquet file metadata. It may be
// called after rows are written and before Close — the metadata is serialized
// into the file footer at Close — so it can carry values only known once all
// rows have been seen (e.g. the row count and content digest, #633).
func (w *Writer) SetMetadata(key, value string) {
	if w.pw == nil {
		w.setMetadata(key, value)
		return
	}
	w.pw.SetKeyValueMetadata(key, value)
}

// Close flushes and closes the Parquet writer and the underlying file: a
// table of fewer rows than the sample is written here.
func (w *Writer) Close() error {
	if w.pw == nil {
		if err := w.open(); err != nil {
			w.file.Close()
			return fmt.Errorf("write parquet rows: %w", err)
		}
	}
	if err := w.pw.Close(); err != nil {
		w.file.Close()
		return fmt.Errorf("close parquet writer: %w", err)
	}
	return w.file.Close()
}

// sortColumnsForParquet returns (sorted []Column, mysqlOrder []int) where
// sorted is the alphabetically sorted column slice (matching parquet.Group order),
// and mysqlOrder[parquetIdx] = the original MySQL column index.
func sortColumnsForParquet(cols []Column) ([]Column, []int) {
	type indexed struct {
		col      Column
		mysqlIdx int
	}
	items := make([]indexed, len(cols))
	for i, c := range cols {
		items[i] = indexed{c, i}
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].col.Name < items[j].col.Name
	})
	sorted := make([]Column, len(items))
	order := make([]int, len(items))
	for i, item := range items {
		sorted[i] = item.col
		order[i] = item.mysqlIdx
	}
	return sorted, order
}

// convertValue converts a string value to the appropriate parquet.Value for the
// column's MySQL type. Caller sets Level after.
func convertValue(col Column, raw string) (parquet.Value, error) {
	if col.RawText {
		// PostgreSQL baseline (#593): the value is already the source's text
		// rendering and is stored verbatim — no parsing, no type conversion.
		return parquet.ByteArrayValue([]byte(raw)), nil
	}
	switch col.MySQLType {
	case "tinyint", "smallint", "mediumint":
		// These fit int32 whether signed or unsigned (max 16777215 for
		// MEDIUMINT UNSIGNED), so a plain signed parse is lossless.
		n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.Int32Value(int32(n)), nil

	case "int", "integer":
		if col.Unsigned {
			// INT UNSIGNED reaches 4294967295, which overflows int32.
			// Parse as uint32 and widen into the INT64 column (issue #506).
			n, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 32)
			if err != nil {
				return parquet.Value{}, err
			}
			return parquet.Int64Value(int64(n)), nil
		}
		n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.Int32Value(int32(n)), nil

	case "bigint":
		if col.Unsigned {
			// BIGINT UNSIGNED reaches 18446744073709551615, which overflows
			// int64. Parse as uint64 and store the bit pattern in the UINT64
			// column: int64(MaxUint64) round-trips back via uint64(v.Int64())
			// (issue #506).
			n, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
			if err != nil {
				return parquet.Value{}, err
			}
			return parquet.Int64Value(int64(n)), nil
		}
		n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.Int64Value(n), nil

	case "float":
		f, err := strconv.ParseFloat(strings.TrimSpace(raw), 32)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.FloatValue(float32(f)), nil

	case "double", "real":
		f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.DoubleValue(f), nil

	case "datetime", "timestamp":
		if isZeroDate(raw) {
			return parquet.Value{}, errZeroDate
		}
		us, err := parseDatetimeToMicros(raw)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.Int64Value(us), nil

	case "date":
		if isZeroDate(raw) {
			return parquet.Value{}, errZeroDate
		}
		days, err := parseDateToDays(raw)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.Int32Value(int32(days)), nil

	case "year":
		n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.Int32Value(int32(n)), nil

	default:
		// Binary-family types route through decodeBinaryLiteral so a --hex-blob
		// dump's 0x… literal is stored as bytes, not as UTF-8 text (#503 item 2).
		// The membership test reads the same authority as the Parquet node
		// mapping (binaryTypeTokens in schema.go), so the two can never disagree
		// about which columns are byte arrays. NOTE: the exact form mydumper
		// emits for spatial columns is not verified end-to-end here (mydumper
		// unavailable in the unit env); the type mapping is the safe floor.
		if IsBinaryType(col.MySQLType) {
			return parquet.ByteArrayValue(decodeBinaryLiteral(raw)), nil
		}
		// String types and fallback.
		return parquet.ByteArrayValue([]byte(raw)), nil
	}
}

// decodeBinaryLiteral converts a mydumper/mysqldump binary-column literal into the
// raw column bytes. A --hex-blob dump renders binary columns as 0x<hex>; this
// decodes them to the real bytes. Any other input — the escaped _binary "…" form,
// which the reader has already unescaped to raw bytes — is returned verbatim.
//
// Applied ONLY to binary-family columns (its callers). A --hex-blob dump emits
// binary values exclusively as 0x<hex>, and a non-hex-blob dump emits them as
// _binary "…" (never a bare 0x…), so a 0x<hex> reaching a binary column is
// unambiguously a hex-blob value.
//
// Two accepted residuals, both requiring provenance the caller has already
// discarded (the reader hands convertValue a plain string; baseline.go hashes
// that same string for the #633 source-fidelity digest, so the value text must
// stay verbatim and provenance can't be threaded through it):
//   - A binary value whose actual bytes are the ASCII text "0x<even-hex>", dumped
//     WITHOUT --hex-blob (so it arrived via _binary "…"), is indistinguishable
//     from a hex-blob literal and would be decoded.
//   - An odd-length / non-hex 0x… token (hex.DecodeString errors) falls back to
//     verbatim rather than failing loud. From a bare 0x… literal that shape means
//     a malformed/non-mydumper dump (a real --hex-blob value is always valid even
//     hex) and could justify a loud abort — but the same raw string can also be a
//     legit _binary "0x1" value, so a naive fail-loud here would false-abort a
//     real baseline. Both are strictly better than the pre-#503 behavior (which
//     never decoded at all); a provenance-flag fix is deferred.
func decodeBinaryLiteral(raw string) []byte {
	if len(raw) > 2 && raw[0] == '0' && (raw[1] == 'x' || raw[1] == 'X') {
		if b, err := hex.DecodeString(raw[2:]); err == nil {
			return b
		}
	}
	return []byte(raw)
}

// isZeroDate reports whether raw is MySQL's all-zero date pseudo-NULL sentinel:
// `0000-00-00`, `0000-00-00 00:00:00`, and the `.000000` fractional variant. The
// `0000-00-00` prefix uniquely identifies the family (a real date never starts
// with a zero year), so one prefix check covers DATE, DATETIME, and TIMESTAMP.
// TIME is deliberately excluded — `00:00:00` is legal midnight, stored as a
// string, and round-trips fine; it is not a pseudo-NULL.
func isZeroDate(raw string) bool {
	return strings.HasPrefix(strings.TrimSpace(raw), "0000-00-00")
}

// parseDatetimeToMicros parses MySQL DATETIME/TIMESTAMP strings to microseconds
// since Unix epoch (UTC).
func parseDatetimeToMicros(s string) (int64, error) {
	s = strings.TrimSpace(s)
	// MySQL formats: "2006-01-02 15:04:05" or "2006-01-02 15:04:05.000000"
	var t time.Time
	var err error
	if strings.Contains(s, ".") {
		t, err = time.ParseInLocation("2006-01-02 15:04:05.999999", s, time.UTC)
	} else {
		t, err = time.ParseInLocation("2006-01-02 15:04:05", s, time.UTC)
	}
	if err != nil {
		return 0, fmt.Errorf("parse datetime %q: %w", s, err)
	}
	return t.UnixMicro(), nil
}

// parseDateToDays parses a MySQL DATE string to days since Unix epoch.
func parseDateToDays(s string) (int32, error) {
	s = strings.TrimSpace(s)
	t, err := time.ParseInLocation("2006-01-02", s, time.UTC)
	if err != nil {
		return 0, fmt.Errorf("parse date %q: %w", s, err)
	}
	days := int64(t.Unix()) / 86400
	if days < math.MinInt32 || days > math.MaxInt32 {
		return 0, fmt.Errorf("date %q out of int32 range", s)
	}
	return int32(days), nil
}

// ValidateCodec checks that the compression codec name is supported.
// Valid values: "zstd" (default), "snappy", "gzip", "none", or "".
func ValidateCodec(name string) error {
	switch strings.ToLower(name) {
	case "zstd", "", "snappy", "gzip", "none":
		return nil
	default:
		return fmt.Errorf("unsupported compression codec %q; valid values: zstd, snappy, gzip, none", name)
	}
}

// sharedZstd is the one zstd codec every writer of this package uses (#3445).
// A codec keeps a pool of encoders, each with history buffers of megabytes; a
// codec per writer started every file with an empty pool and built a new
// encoder, which stayed reachable from that pool until two collections later.
// The PostgreSQL port's tails write many small files between collections, and
// those buffers were 530 MB of its heap at the measured peak. Shared, the pool
// hands each file an encoder another file put back. Its fields are never
// changed, its pools are safe for concurrent use, and an encoder compresses an
// input to the same bytes whatever it compressed before.
var sharedZstd = &zstd.Codec{}

// resolveCodec returns the compress.Codec for the given name, or nil for "none".
// Callers should validate with ValidateCodec first.
func resolveCodec(name string) compress.Codec {
	switch strings.ToLower(name) {
	case "zstd", "":
		return sharedZstd
	case "snappy":
		return &snappy.Codec{}
	case "gzip":
		return &gzip.Codec{}
	default:
		return nil
	}
}
