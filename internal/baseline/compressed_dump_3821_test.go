package baseline

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/parquet-go/parquet-go"
)

// A dump mydumper compressed (--compress) is converted as it is (#3821).

func TestPlainDumpName(t *testing.T) {
	tests := []struct {
		name       string
		plain      string
		compressed bool
	}{
		{"shop.orders.00000.sql.gz", "shop.orders.00000.sql", true},
		{"shop.orders.00000.sql.zst", "shop.orders.00000.sql", true},
		{"shop.orders.00000.dat.gz", "shop.orders.00000.dat", true},
		{"shop.orders.00000.dat.zst", "shop.orders.00000.dat", true},
		{"shop.orders-schema.sql.zst", "shop.orders-schema.sql", true},
		{"SHOP.ORDERS.00000.SQL.GZ", "SHOP.ORDERS.00000.SQL", true},
		{"shop.orders.00000.sql", "shop.orders.00000.sql", false},
		{"shop.orders-schema.sql", "shop.orders-schema.sql", false},
		{"metadata", "metadata", false},
		// A bare .gz that is not a .sql or .dat file is not a dump file.
		{"unrelated-archive.tar.gz", "unrelated-archive.tar.gz", false},
		// A table named `x.zst` has plain files that end in .sql.
		{"shop.x.zst.00000.sql", "shop.x.zst.00000.sql", false},
	}
	for _, tc := range tests {
		plain, compressed := plainDumpName(tc.name)
		if plain != tc.plain || compressed != tc.compressed {
			t.Errorf("plainDumpName(%q) = %q, %v; want %q, %v", tc.name, plain, compressed, tc.plain, tc.compressed)
		}
	}
}

func zstdBytes(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func gzipBytes(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// writeSmallDump writes a two-table dump (one of them in two chunks, one
// empty) with a view, each .sql file passed through pack and named with
// suffix. The metadata stays plain, as mydumper leaves it.
func writeSmallDump(t *testing.T, dir, suffix string, pack func(*testing.T, []byte) []byte) {
	t.Helper()
	files := map[string]string{
		"shop.orders-schema.sql":  sampleSchema,
		"shop.orders.00000.sql":   "INSERT INTO `orders` VALUES(1,10,'9.99','note','2025-01-01 00:00:00','2025-01-15'),(2,11,'19.99',NULL,'2025-01-02 00:00:00',NULL);\n",
		"shop.orders.00001.sql":   "INSERT INTO `orders` VALUES(3,12,'29.99','" + strings.Repeat("long ", 4000) + "','2025-01-03 00:00:00','2025-01-16');\n",
		"shop.empty_t-schema.sql": "CREATE TABLE `empty_t` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n",
		"shop.v-schema.sql":       "CREATE TABLE IF NOT EXISTS `v`(\n`id` int\n) ENGINE=MEMORY ENCRYPTION='N';\n",
		"shop.v-schema-view.sql":  "DROP TABLE IF EXISTS `v`;\nDROP VIEW IF EXISTS `v`;\nCREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `v` AS select 1 AS `id`;\n",
		"shop-schema-create.sql":  "CREATE DATABASE /*!32312 IF NOT EXISTS*/ `shop`;\n",
	}
	for name, content := range files {
		b := []byte(content)
		if pack != nil {
			b = pack(t, b)
		}
		writeFile(t, dir, name+suffix, string(b))
	}
	writeFile(t, dir, "metadata", sampleMetadata)
}

// snapshotFiles returns every file under a run's output, by its path below
// the snapshot folder.
func snapshotFiles(t *testing.T, outputDir string) map[string][]byte {
	t.Helper()
	out := make(map[string][]byte)
	err := filepath.Walk(outputDir, func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return err
		}
		rel, _ := filepath.Rel(outputDir, p)
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		out[rel] = b
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// parquetRowsText is every row of a Parquet file, in order, each as the text
// of its values.
func parquetRowsText(t *testing.T, b []byte) []string {
	t.Helper()
	pf, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatalf("open parquet: %v", err)
	}
	var out []string
	for _, rg := range pf.RowGroups() {
		rows := rg.Rows()
		buf := make([]parquet.Row, 64)
		for {
			n, err := rows.ReadRows(buf)
			for _, row := range buf[:n] {
				out = append(out, fmt.Sprintf("%+v", row))
			}
			if err != nil {
				if !errors.Is(err, io.EOF) {
					t.Fatalf("read rows: %v", err)
				}
				break
			}
		}
		rows.Close()
	}
	return out
}

// TestRunCompressedDumpWritesTheSameSnapshot converts one dump three times,
// plain, zstd and gzip, and wants the same files, the tables with the same
// rows.
func TestRunCompressedDumpWritesTheSameSnapshot(t *testing.T) {
	at := time.Date(2025, 2, 28, 0, 0, 0, 0, time.UTC)
	run := func(suffix string, pack func(*testing.T, []byte) []byte) (map[string][]byte, string) {
		in, out := t.TempDir(), t.TempDir()
		writeSmallDump(t, in, suffix, pack)
		stats, err := Run(context.Background(), Config{
			InputDir: in, OutputDir: out, Timestamp: at, Compression: "zstd", RowGroupSize: 100,
			RemoveConvertedData: true,
		})
		if err != nil {
			t.Fatalf("Run (%q): %v", suffix, err)
		}
		if stats.RowsWritten != 3 {
			t.Fatalf("Run (%q) wrote %d rows, want 3", suffix, stats.RowsWritten)
		}
		return snapshotFiles(t, out), in
	}

	plain, _ := run("", nil)
	if len(plain) == 0 {
		t.Fatal("the plain run wrote no file")
	}
	if n := len(parquetRowsText(t, plain["2025-02-28T00-00-00Z/shop/orders.parquet"])); n != 3 {
		t.Fatalf("the plain run's orders table reads back %d rows, want 3", n)
	}
	for _, tc := range []struct {
		suffix string
		pack   func(*testing.T, []byte) []byte
	}{{".zst", zstdBytes}, {".gz", gzipBytes}} {
		got, in := run(tc.suffix, tc.pack)
		if len(got) != len(plain) {
			t.Errorf("%s: %d files, the plain dump gave %d", tc.suffix, len(got), len(plain))
		}
		for name, want := range plain {
			if _, ok := got[name]; !ok {
				t.Errorf("%s: %s is missing", tc.suffix, name)
				continue
			}
			if !strings.HasSuffix(name, ".parquet") {
				continue
			}
			wantRows, gotRows := parquetRowsText(t, want), parquetRowsText(t, got[name])
			if !slices.Equal(gotRows, wantRows) {
				t.Errorf("%s: %s holds other rows than the one the plain dump gave (%d rows against %d)", tc.suffix, name, len(gotRows), len(wantRows))
			}
		}
		// #1938: a converted table's data files go, compressed or not, and
		// its schema file stays.
		for _, gone := range []string{"shop.orders.00000.sql", "shop.orders.00001.sql"} {
			if _, err := os.Stat(filepath.Join(in, gone+tc.suffix)); !os.IsNotExist(err) {
				t.Errorf("%s: %s is still in the dump after its table was converted (stat: %v)", tc.suffix, gone+tc.suffix, err)
			}
		}
		if _, err := os.Stat(filepath.Join(in, "shop.orders-schema.sql"+tc.suffix)); err != nil {
			t.Errorf("%s: the schema file is gone: %v", tc.suffix, err)
		}
	}
}

// A compressed file that is cut short must fail the run, never give a
// snapshot with fewer rows.
func TestRunTruncatedCompressedDumpFails(t *testing.T) {
	in, out := t.TempDir(), t.TempDir()
	writeSmallDump(t, in, ".zst", zstdBytes)
	p := filepath.Join(in, "shop.orders.00001.sql.zst")
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b[:len(b)/2], 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = Run(context.Background(), Config{InputDir: in, OutputDir: out, Compression: "none", RowGroupSize: 100})
	if err == nil {
		t.Fatal("a dump with a truncated .zst file was converted without an error")
	}
	if !strings.Contains(err.Error(), "shop.orders.00001.sql.zst") {
		t.Errorf("error = %v, want it to name the file", err)
	}
}

// The same file plain and compressed would give its rows twice.
func TestDiscoverRefusesAFileInBothForms(t *testing.T) {
	dir := t.TempDir()
	writeSmallDump(t, dir, "", nil)
	writeFile(t, dir, "shop.orders.00000.sql.zst", string(zstdBytes(t, []byte("INSERT INTO `orders` VALUES(9,9,'1','x','2025-01-01 00:00:00',NULL);\n"))))
	_, err := DiscoverTables(dir)
	if err == nil {
		t.Fatal("a dump holding a file plain and compressed was accepted")
	}
	for _, want := range []string{"shop.orders.00000.sql", "shop.orders.00000.sql.zst", "twice"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %v, want it to hold %q", err, want)
		}
	}
}

func TestDumpFilePath(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "a-schema-create.sql", "x")
	writeFile(t, dir, "b-schema-create.sql.zst", "x")
	writeFile(t, dir, "c-schema-create.sql.gz", "x")
	for name, want := range map[string]string{
		"a-schema-create.sql": "a-schema-create.sql",
		"b-schema-create.sql": "b-schema-create.sql.zst",
		"c-schema-create.sql": "c-schema-create.sql.gz",
		"d-schema-create.sql": "d-schema-create.sql", // neither: the open fails on the name asked for
	} {
		if got := filepath.Base(dumpFilePath(filepath.Join(dir, name))); got != want {
			t.Errorf("dumpFilePath(%s) = %s, want %s", name, got, want)
		}
	}
}
