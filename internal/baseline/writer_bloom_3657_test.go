package baseline

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/parquet-go/parquet-go"
)

// writeBloomFile writes n rows of (id, name) with cfg and returns the file.
func writeBloomFile(t *testing.T, cfg WriterConfig, n int) *parquet.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), "t.parquet")
	cols := []Column{
		{Name: "id", MySQLType: "int", ParquetType: MysqlToParquetNode("int")},
		{Name: "name", MySQLType: "varchar", ParquetType: MysqlToParquetNode("varchar")},
	}
	if cfg.RowGroupSize == 0 {
		cfg.RowGroupSize = DefaultRowGroupSize
	}
	w, err := NewWriter(path, cols, cfg)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	for i := range n {
		if err := w.WriteRow([]string{strconv.Itoa(i), "n" + strconv.Itoa(i)}, []bool{false, false}); err != nil {
			t.Fatalf("WriteRow: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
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

// bloomSizes returns the bloom filter size of each column of row group 0, -1
// when the column has none.
func bloomSizes(pf *parquet.File) map[string]int64 {
	out := map[string]int64{}
	for i, cc := range pf.RowGroups()[0].ColumnChunks() {
		name := pf.Schema().Columns()[i][0]
		if bf := cc.BloomFilter(); bf != nil {
			out[name] = bf.Size()
		} else {
			out[name] = -1
		}
	}
	return out
}

// #3657: WriterConfig.BloomFilters puts a filter on the named columns only,
// and no filter at all when empty (every writer but the archive).
func TestWriter_bloomFilters(t *testing.T) {
	none := bloomSizes(writeBloomFile(t, WriterConfig{Compression: "zstd"}, 1000))
	if none["id"] != -1 || none["name"] != -1 {
		t.Errorf("no BloomFilters: sizes = %v, want no filter on any column", none)
	}
	named := bloomSizes(writeBloomFile(t, WriterConfig{Compression: "zstd", BloomFilters: []string{"name"}}, 1000))
	if named["id"] != -1 || named["name"] <= 0 {
		t.Errorf("BloomFilters [name]: sizes = %v, want a filter on name only", named)
	}
}

// BloomBitsPerValue 0 means DefaultBloomBitsPerValue, and a bigger value
// makes a bigger filter.
func TestWriter_bloomBitsPerValue(t *testing.T) {
	size := func(bits uint) int64 {
		pf := writeBloomFile(t, WriterConfig{Compression: "zstd", BloomFilters: []string{"name"}, BloomBitsPerValue: bits}, 50_000)
		return bloomSizes(pf)["name"]
	}
	def, ten, twenty := size(0), size(DefaultBloomBitsPerValue), size(20)
	if def != ten {
		t.Errorf("bits 0 gave %d bytes, bits %d gave %d: 0 must mean the default", def, DefaultBloomBitsPerValue, ten)
	}
	if twenty <= ten {
		t.Errorf("bits 20 gave %d bytes, not more than bits 10's %d", twenty, ten)
	}
	// 10 bits per value over 50,000 values is about 62.5 KB, rounded up to
	// whole 32-byte blocks (a power of two of them in parquet-go).
	if ten < 50_000*10/8 {
		t.Errorf("bits 10 over 50,000 values gave %d bytes, want at least %d", ten, 50_000*10/8)
	}
}
