package archive

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go/format"
)

// #3656: the archive leaves baseline.WriterConfig.TextDictionary off, so
// pk_values (and every other column) keeps its encoding, even when its
// values repeat, and its bloom filter (#3657) is written as before.
func TestArchiveFile_noTextDictionary(t *testing.T) {
	if archiveWriterConfig("p_2026121600", "zstd", time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)).TextDictionary {
		t.Fatal("archiveWriterConfig turns TextDictionary on")
	}
	rows := make([]bloomTestRow, 2000)
	for i := range rows {
		rows[i] = bloomTestRow{pk: []string{"1", "2", "3"}[i%3]}
	}
	pf := openParquet(t, writeBloomTestArchive(t, rows, 0))
	for _, rg := range pf.Metadata().RowGroups {
		for _, c := range rg.Columns {
			if slices.Contains(c.MetaData.Encoding, format.RLEDictionary) {
				t.Errorf("column %s has a dictionary", strings.Join(c.MetaData.PathInSchema, "."))
			}
		}
	}
	for _, bf := range pkFilters(t, pf) {
		if !bloomHas(t, bf, "2") {
			t.Error("the pk_values bloom filter misses a value the file holds")
		}
	}
}
