package baseline

import (
	"context"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

// #3442: a full read counts a table as done when TableWritten tells it, so
// TableWritten must come only once the table's Parquet file is closed (a
// file being written is not a table done), once per table converted, and
// never for a view or a table with no data that has no file.
func TestTableWrittenOnlyOnceTheFileIsClosed(t *testing.T) {
	in := dump1938(t, nil)
	out := t.TempDir()
	var (
		mu   sync.Mutex
		told []string
		bad  []string
	)
	cfg := Config{InputDir: in, OutputDir: out, Compression: "zstd", Timestamp: at1938, RemoveConvertedData: true,
		TableWritten: func(db, table string) {
			// The file must parse as a whole Parquet: a footer is written
			// last, at Close.
			p := filepath.Join(out, snapshotDirNameOf(at1938), db, table+".parquet")
			_, err := ReadParquetMetadata(p)
			mu.Lock()
			defer mu.Unlock()
			told = append(told, db+"."+table)
			if err != nil {
				bad = append(bad, db+"."+table+": "+err.Error())
			}
		}}
	stats, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(bad) > 0 {
		t.Fatalf("told before the file was whole: %v", bad)
	}
	slices.Sort(told)
	if !slices.Contains(told, "shop.orders") || !slices.Contains(told, "shop.items") || slices.Contains(told, "shop.v_orders") || len(slices.Compact(slices.Clone(told))) != len(told) {
		t.Fatalf("told %v: want each table converted once, and no view", told)
	}
	if stats.TablesProcessed != len(told) {
		t.Fatalf("told %d tables, the run counts %d", len(told), stats.TablesProcessed)
	}
}
