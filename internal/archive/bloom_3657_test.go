package archive

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// bloomTestRow is one archive row for the #3657 tests: only pk_values varies.
type bloomTestRow struct {
	pk     string
	pkNull bool
}

// writeBloomTestArchive writes rows through archiveWriterConfig, the config
// ArchivePartition uses, with rowGroupSize rows per group (0 keeps the
// production size).
func writeBloomTestArchive(t *testing.T, rows []bloomTestRow, rowGroupSize int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.parquet")
	cfg := archiveWriterConfig("p_2026121600", "zstd", time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC))
	if rowGroupSize > 0 {
		cfg.RowGroupSize = rowGroupSize
	}
	w, err := baseline.NewWriter(path, BinlogEventColumns, cfg)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	for i, r := range rows {
		id := strconv.Itoa(i + 1)
		values := []string{id, "binlog.000001", "100", "200", "2026-12-16 00:00:01", "", "", "mydb", "orders", "1",
			r.pk, "", "", `{"id":1}`, "1", "", "", ""}
		nulls := make([]bool, len(values))
		nulls[5], nulls[6], nulls[11], nulls[12], nulls[15], nulls[16], nulls[17] = true, true, true, true, true, true, true
		nulls[10] = r.pkNull
		if err := w.WriteRow(values, nulls); err != nil {
			t.Fatalf("WriteRow: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return path
}

// openParquet opens path for reading its row groups and bloom filters.
func openParquet(t *testing.T, path string) *parquet.File {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	st, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	return pf
}

// pkFilters returns the pk_values bloom filter of every row group, failing
// the test when one is missing.
func pkFilters(t *testing.T, pf *parquet.File) []parquet.BloomFilter {
	t.Helper()
	leaf, ok := pf.Schema().Lookup("pk_values")
	if !ok {
		t.Fatal("no pk_values column")
	}
	var out []parquet.BloomFilter
	for i, rg := range pf.RowGroups() {
		bf := rg.ColumnChunks()[leaf.ColumnIndex].BloomFilter()
		if bf == nil {
			t.Fatalf("row group %d: no bloom filter on pk_values", i)
		}
		out = append(out, bf)
	}
	return out
}

func bloomHas(t *testing.T, bf parquet.BloomFilter, v string) bool {
	t.Helper()
	ok, err := bf.Check(parquet.ValueOf(v))
	if err != nil {
		t.Fatalf("Check(%q): %v", v, err)
	}
	return ok
}

func TestArchiveWriterConfig_bloomFilterOnPKValues(t *testing.T) {
	cfg := archiveWriterConfig("p_2026121600", "zstd", time.Now())
	if !slices.Equal(cfg.BloomFilters, []string{"pk_values"}) {
		t.Errorf("BloomFilters = %q, want [pk_values]", cfg.BloomFilters)
	}
}

// Every key written must test present in the filter; the keys around it
// (another case, a trailing space dropped, a neighbour) are absent. DuckDB's
// `=` on VARCHAR is byte-exact, so the filter must be too.
func TestArchiveFile_bloomFilterOnPKValues(t *testing.T) {
	cases := []struct {
		name    string
		rows    []bloomTestRow
		present []string
		absent  []string
	}{
		{
			name:    "one row",
			rows:    []bloomTestRow{{pk: "42"}},
			present: []string{"42"},
			absent:  []string{"43", "4", "420"},
		},
		{
			name:    "all events for one key",
			rows:    slices.Repeat([]bloomTestRow{{pk: "7"}}, 1000),
			present: []string{"7"},
			absent:  []string{"8", "77"},
		},
		{
			name:    "empty and NULL keys",
			rows:    []bloomTestRow{{pk: ""}, {pkNull: true}, {pk: "5"}},
			present: []string{"", "5"},
			absent:  []string{"6"},
		},
		{
			name:    "case and spaces are kept",
			rows:    []bloomTestRow{{pk: "Ab"}, {pk: "x "}, {pk: " y"}},
			present: []string{"Ab", "x ", " y"},
			absent:  []string{"ab", "AB", "x", "y"},
		},
		{
			name:    "composite, escaped pipe, newline, unicode",
			rows:    []bloomTestRow{{pk: `1|a\|b`}, {pk: "line1\nline2"}, {pk: "ñandú|2"}},
			present: []string{`1|a\|b`, "line1\nline2", "ñandú|2"},
			absent:  []string{"1|a|b", "line1", "nandu|2"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pf := openParquet(t, writeBloomTestArchive(t, tc.rows, 0))
			filters := pkFilters(t, pf)
			if len(filters) != 1 {
				t.Fatalf("row groups = %d, want 1", len(filters))
			}
			for _, k := range tc.present {
				if !bloomHas(t, filters[0], k) {
					t.Errorf("key %q written but the filter says absent", k)
				}
			}
			for _, k := range tc.absent {
				if bloomHas(t, filters[0], k) {
					t.Errorf("key %q not written but the filter says present", k)
				}
			}
		})
	}
}

// Each row group carries its own filter, which is what lets a lookup skip
// the groups that do not hold the key.
func TestArchiveFile_bloomFilterPerRowGroup(t *testing.T) {
	rows := []bloomTestRow{{pk: "1"}, {pk: "2"}, {pk: "3"}, {pk: "4"}}
	pf := openParquet(t, writeBloomTestArchive(t, rows, 2))
	filters := pkFilters(t, pf)
	if len(filters) != 2 {
		t.Fatalf("row groups = %d, want 2", len(filters))
	}
	if !bloomHas(t, filters[0], "1") || bloomHas(t, filters[1], "1") {
		t.Error(`key "1" must test present in row group 0 only`)
	}
	if bloomHas(t, filters[0], "4") || !bloomHas(t, filters[1], "4") {
		t.Error(`key "4" must test present in row group 1 only`)
	}
}

// Only pk_values gets a filter: the other columns are not looked up by
// equality, and every filter costs space in every row group.
func TestArchiveFile_bloomFilterOnlyOnPKValues(t *testing.T) {
	pf := openParquet(t, writeBloomTestArchive(t, []bloomTestRow{{pk: "1"}}, 0))
	for _, rg := range pf.RowGroups() {
		for i, cc := range rg.ColumnChunks() {
			name := pf.Schema().Columns()[i][0]
			if has := cc.BloomFilter() != nil; has != (name == "pk_values") {
				t.Errorf("column %s: bloom filter = %v", name, has)
			}
		}
	}
}

// An hour with no events still writes a readable file.
func TestArchiveFile_bloomFilterEmptyFile(t *testing.T) {
	pf := openParquet(t, writeBloomTestArchive(t, nil, 0))
	if pf.NumRows() != 0 {
		t.Errorf("rows = %d, want 0", pf.NumRows())
	}
}
