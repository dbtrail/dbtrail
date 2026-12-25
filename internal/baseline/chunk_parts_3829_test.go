package baseline

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
)

// mydumper --chunk-filesize splits a chunk into parts named
// <db>.<table>.<chunk>.<part>.sql. They were read as chunk <part> of a
// table called `<table>.<chunk>`, which has no schema file, and their rows
// were left out of the snapshot without an error.

func writePartsDump(t *testing.T, dir string) {
	t.Helper()
	writeFile(t, dir, "metadata", sampleMetadata)
	writeFile(t, dir, "shop.orders-schema.sql", sampleSchema)
	row := func(id string) string {
		return "INSERT INTO `orders` VALUES(" + id + ",10,'9.99','note','2025-01-01 00:00:00','2025-01-15');\n"
	}
	writeFile(t, dir, "shop.orders.00000.sql", row("1"))
	writeFile(t, dir, "shop.orders.00000.00001.sql", row("2"))
	writeFile(t, dir, "shop.orders.00000.00002.sql", row("3"))
	writeFile(t, dir, "shop.orders.00001.sql", row("4"))
	writeFile(t, dir, "shop.orders.00001.00001.sql", row("5"))
}

func TestDiscoverTables_partsOfAChunkBelongToTheirTable(t *testing.T) {
	dir := t.TempDir()
	writePartsDump(t, dir)
	tables, err := DiscoverTables(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 1 || tables[0].Table != "orders" {
		t.Fatalf("tables = %+v, want the one table orders", tables)
	}
	var got []string
	for _, f := range tables[0].DataFiles {
		got = append(got, filepath.Base(f))
	}
	want := []string{"shop.orders.00000.00001.sql", "shop.orders.00000.00002.sql", "shop.orders.00000.sql",
		"shop.orders.00001.00001.sql", "shop.orders.00001.sql"}
	if !slices.Equal(got, want) {
		t.Errorf("data files = %q, want %q", got, want)
	}
}

func TestRun_partsOfAChunkAreConverted(t *testing.T) {
	in, out := t.TempDir(), t.TempDir()
	writePartsDump(t, in)
	stats, err := Run(context.Background(), Config{InputDir: in, OutputDir: out, Compression: "none", RowGroupSize: 100})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.RowsWritten != 5 {
		t.Errorf("rows written = %d, want 5: the rows of the later parts were left out", stats.RowsWritten)
	}
}

// Data files with no schema file under either reading stay left out, as
// before: nothing says what table they are.
func TestDiscoverTables_partsWithNoSchemaAreStillLeftOut(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "shop.other-schema.sql", sampleSchema)
	writeFile(t, dir, "shop.orders.00000.00001.sql", "x")
	tables, err := DiscoverTables(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 1 || tables[0].Table != "other" || len(tables[0].DataFiles) != 0 {
		t.Errorf("tables = %+v, want only other, with no data file", tables)
	}
}
