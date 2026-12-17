package baseline

import (
	"strings"

	"github.com/parquet-go/parquet-go"
)

// dictSample is what a writer holds while its first rows decide which text
// columns get a dictionary: the rows themselves, the metadata set before
// the file opens, and each candidate column's distinct values. PGWriter and
// Writer (with WriterConfig.TextDictionary) both use it; each says which
// columns are candidates (a non-nil map in distinct) and how many rows and
// bytes the sample may hold.
type dictSample struct {
	maxRows  int
	maxBytes int

	held      []parquet.Row
	heldBytes int
	// distinct are a candidate column's values seen, nil for a column that
	// is not a candidate or once there are too many for a dictionary
	// (overflow); nonNull counts its values that are not NULL.
	distinct []map[string]struct{}
	overflow []bool
	nonNull  []int
	md       map[string]string
}

// add holds row and counts its candidate columns' values; full says the
// sample has reached its rows or its bytes and the file should open.
func (s *dictSample) add(row parquet.Row) (full bool) {
	// What the row holds counts whatever the column: every value's cell
	// and the bytes it holds besides (a text's, a UUID's, a wide
	// DECIMAL's), the column a candidate or not, with a dictionary to come
	// or not.
	s.heldBytes += pgHeldRowBytes + len(row)*pgHeldCellBytes
	for i, d := range s.distinct {
		if row[i].IsNull() {
			continue
		}
		switch row[i].Kind() {
		case parquet.ByteArray, parquet.FixedLenByteArray:
			s.heldBytes += len(row[i].ByteArray())
		}
		if d == nil {
			// Not a candidate, or a candidate past a dictionary.
			continue
		}
		v := row[i].ByteArray()
		s.nonNull[i]++
		n := len(d)
		d[string(v)] = struct{}{}
		if len(d) > n {
			// A value new to the count: the copy it keeps, and its key.
			s.heldBytes += len(v) + pgDistinctKeyBytes
		}
		if float64(len(d)) > pgDictionaryMaxDistinct*float64(s.maxRows) {
			// More than any sample takes: no dictionary, and no
			// more values kept to count.
			s.distinct[i], s.overflow[i] = nil, true
		}
	}
	s.held = append(s.held, row)
	return len(s.held) >= s.maxRows || s.heldBytes >= s.maxBytes
}

// dictionary reports whether candidate column i, sampled, gets a
// dictionary: its distinct values are at most pgDictionaryMaxDistinct of
// its values that are not NULL (every one, with none at all).
func (s *dictSample) dictionary(i int) bool {
	return !s.overflow[i] && dictionaryWorth(len(s.distinct[i]), s.nonNull[i])
}

// dictionaryWorth is the rule both writers apply to a sampled column.
func dictionaryWorth(distinct, nonNull int) bool {
	return float64(distinct) <= pgDictionaryMaxDistinct*float64(max(nonNull, 1))
}

// setMetadata keeps a key set before the file opens.
func (s *dictSample) setMetadata(key, value string) {
	if s.md == nil {
		s.md = map[string]string{}
	}
	s.md[key] = value
}

// release writes what the sample held, its metadata and its rows, to pw,
// the file just opened, and lets it go.
func (s *dictSample) release(pw *parquet.Writer) error {
	for k, v := range s.md {
		pw.SetKeyValueMetadata(k, v)
	}
	held := s.held
	s.held, s.distinct, s.md, s.heldBytes = nil, nil, nil, 0
	if len(held) == 0 {
		return nil
	}
	_, err := pw.WriteRows(held)
	return err
}

// mysqlDictionarySampleRows and mysqlDictionarySampleBytes bound the sample
// of a MySQL table's writer (WriterConfig.TextDictionary). The rows are
// PostgreSQL's; the bytes a quarter of its 64 MiB, because `bintrail
// baseline` converts as many tables at once as the host has CPUs, each with
// its own sample: 256 MiB held at most on 16 CPUs, not 1 GiB. A table of
// wide rows decides on fewer of them, which only makes a dictionary less
// likely: a smaller sample of a column holds a larger share of distinct
// values.
const (
	mysqlDictionarySampleRows  = 100_000
	mysqlDictionarySampleBytes = 16 << 20
)

// dictionaryCandidate reports whether a MySQL column may be written with a
// dictionary: CHAR, VARCHAR, ENUM or SET, stored as the optional string
// mysqlToParquetNode gives them. The other types stored as text are not:
// a DECIMAL or a TIME is read back by casting it (views), JSON and the TEXT
// family hold long values, and a binary type is not a string at all. A
// RawText column (PostgreSQL's) never is.
func dictionaryCandidate(c Column) bool {
	if c.RawText || c.ParquetType == nil {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(c.MySQLType)) {
	case "char", "varchar", "enum", "set":
	default:
		return false
	}
	return c.ParquetType.Optional() && c.ParquetType.Leaf() && sameLeafType(c.ParquetType.Type(), parquet.String().Type())
}

// dictionaryStringNode is the node of a text column written with a
// dictionary: the same optional string, RLE_DICTIONARY encoded. Readers see
// the same logical type as without it.
func dictionaryStringNode() parquet.Node {
	return parquet.Optional(parquet.Encoded(parquet.String(), &parquet.RLEDictionary))
}
