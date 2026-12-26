package baseline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

// #3852: one table's dump parsed on several goroutines must write the file
// the serial conversion writes: the same rows at the same positions, the same
// content digest and row count, the same refusals.

const schema3852 = "CREATE TABLE `t` (\n  `id` bigint NOT NULL,\n  `name` varchar(40) DEFAULT NULL,\n  `at` datetime DEFAULT NULL,\n  `amount` double DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"

// dumpFile3852 renders rows [from, to) as a mydumper 1.0 data file: a header,
// then statements of perStmt rows, one tuple per line with a leading comma.
func dumpFile3852(from, to, perStmt int) string {
	var b strings.Builder
	b.WriteString("/*!40101 SET NAMES utf8mb4*/;\n/*!40014 SET FOREIGN_KEY_CHECKS=0*/;\n")
	for i := from; i < to; i++ {
		tuple := fmt.Sprintf("(%d,\"name %d; (INSERT INTO x) \\n ,(\",_binary \"2026-01-02 03:04:05\",%d.5)", i, i%7, i)
		if i%5 == 0 {
			tuple = fmt.Sprintf("(%d,NULL,NULL,NULL)", i)
		}
		switch {
		case (i-from)%perStmt == 0:
			b.WriteString("INSERT INTO `t` (`id`,`name`,`at`,`amount`) VALUES" + tuple)
		default:
			b.WriteString("\n," + tuple)
		}
		if (i-from)%perStmt == perStmt-1 || i == to-1 {
			b.WriteString(";\n")
		}
	}
	return b.String()
}

func table3852(t *testing.T, files ...string) TableFiles {
	t.Helper()
	dir := t.TempDir()
	tf := TableFiles{Database: "d", Table: "t", Format: "sql", SchemaFile: filepath.Join(dir, "d.t-schema.sql")}
	if err := os.WriteFile(tf.SchemaFile, []byte(schema3852), 0o644); err != nil {
		t.Fatal(err)
	}
	for i, content := range files {
		p := filepath.Join(dir, fmt.Sprintf("d.t.%05d.sql", i))
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		tf.DataFiles = append(tf.DataFiles, p)
	}
	return tf
}

// pool3852 is a pool that cuts small blocks, so a small dump is many blocks.
func pool3852(t *testing.T, workers, blockBytes int) *parsePool {
	t.Helper()
	p := newParsePool(workers)
	p.blockBytes = blockBytes
	t.Cleanup(func() {
		if n := len(p.tokens); n != 0 {
			t.Errorf("%d of the pool's tokens were not given back", n)
		}
		p.close()
	})
	return p
}

type written3852 struct {
	rows     []string
	groups   int
	digest   string
	rowCount string
}

func readBack3852(t *testing.T, path string) written3852 {
	t.Helper()
	pf := openParquetFile(t, path)
	var out written3852
	out.groups = len(pf.RowGroups())
	for _, kv := range pf.Metadata().KeyValueMetadata {
		switch kv.Key {
		case MetaKeyContentDigest:
			out.digest = kv.Value
		case MetaKeyRowCount:
			out.rowCount = kv.Value
		}
	}
	r := parquet.NewReader(pf)
	defer r.Close()
	buf := make([]parquet.Row, 64)
	for {
		n, err := r.ReadRows(buf)
		for _, row := range buf[:n] {
			out.rows = append(out.rows, fmt.Sprint(row))
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func TestParallelTable_writesWhatTheSerialConversionWrites(t *testing.T) {
	// Three files, the second out of key order as mydumper's are, statements
	// of 37 rows, groups of 100 rows.
	tf := table3852(t, dumpFile3852(0, 1500, 37), dumpFile3852(4000, 5200, 37), dumpFile3852(1500, 4000, 37))
	cfg := WriterConfig{Compression: "zstd", RowGroupSize: 100, TextDictionary: true}

	serialPath := filepath.Join(t.TempDir(), "serial.parquet")
	n, err := processTable(context.Background(), tf, serialPath, cfg)
	if err != nil || n != 5200 {
		t.Fatalf("serial: %d rows, %v", n, err)
	}
	want := readBack3852(t, serialPath)
	if len(want.rows) != 5200 || want.digest == "" {
		t.Fatalf("serial file: %d rows, digest %q", len(want.rows), want.digest)
	}

	for _, tc := range []struct{ workers, blockBytes int }{{1, 1}, {4, 1}, {4, 700}, {3, 64 << 10}, {8, sqlBlockBytes}} {
		t.Run(fmt.Sprintf("workers=%d,block=%d", tc.workers, tc.blockBytes), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "parallel.parquet")
			n, err := processTableOn(context.Background(), tf, path, cfg, pool3852(t, tc.workers, tc.blockBytes))
			if err != nil || n != 5200 {
				t.Fatalf("parallel: %d rows, %v", n, err)
			}
			got := readBack3852(t, path)
			if got.digest != want.digest || got.rowCount != want.rowCount || got.groups != want.groups {
				t.Errorf("digest %q rows %q groups %d, serial wrote %q %q %d", got.digest, got.rowCount, got.groups, want.digest, want.rowCount, want.groups)
			}
			if !reflect.DeepEqual(got.rows, want.rows) {
				for i := range want.rows {
					if i >= len(got.rows) || got.rows[i] != want.rows[i] {
						t.Fatalf("row %d differs (of %d and %d):\n got %v\nwant %v", i, len(got.rows), len(want.rows), got.rows[min(i, len(got.rows)-1)], want.rows[i])
					}
				}
				t.Fatalf("%d rows, serial wrote %d", len(got.rows), len(want.rows))
			}
		})
	}
}

// The blocks of a file, parsed one by one, give the rows ReadSQLFile gives,
// whatever the layout and wherever the cuts fall.
func TestSQLBlocks_sameRowsAsReadSQLFile(t *testing.T) {
	long := strings.Repeat("x", 3<<20) // one line longer than the reader's buffer
	layouts := map[string]string{
		"mydumper":        dumpFile3852(0, 500, 11),
		"one statement":   dumpFile3852(0, 500, 1000),
		"mysqldump lines": "INSERT INTO `t` VALUES (1,'a',NULL,1),(2,'b',NULL,2);\nINSERT INTO `t` VALUES (3,'c',NULL,3);\n\n-- done\nREPLACE INTO `t` VALUES (4,'d',NULL,4);\n",
		"lower case":      "insert into `t` values (1,'a',NULL,1)\n,(2,'b',NULL,2);\n  replace into `t` values (3,'c',NULL,3);\n",
		"long lines":      "INSERT INTO `t` VALUES (1,'" + long + "',NULL,1)\n,(2,'" + long + "',NULL,2);\nINSERT INTO `t` VALUES (3,'" + long + "',NULL,3);\n",
		"no last newline": "INSERT INTO `t` VALUES (1,'a',NULL,1);\nINSERT INTO `t` VALUES (2,'b',NULL,2);",
		"crlf":            "INSERT INTO `t` VALUES (1,'a',NULL,1)\r\n,(2,'b',NULL,2);\r\nINSERT INTO `t` VALUES (3,'c',NULL,3);\r\n",
		"empty":           "",
		"header only":     "/*!40101 SET NAMES binary*/;\n",
	}
	for name, content := range layouts {
		for _, blockBytes := range []int{1, 50, 4096, sqlBlockBytes} {
			t.Run(fmt.Sprintf("%s/block=%d", name, blockBytes), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "f.sql")
				if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
					t.Fatal(err)
				}
				var want, got []string
				collect := func(into *[]string) func([]string, []bool) error {
					return func(values []string, nulls []bool) error {
						*into = append(*into, fmt.Sprint(len(values), values, nulls))
						return nil
					}
				}
				if err := ReadSQLFile(path, collect(&want)); err != nil {
					t.Fatal(err)
				}
				var joined strings.Builder
				nextLine := 1
				err := readSQLBlocks(path, blockBytes, func(firstLine int, text string) error {
					if firstLine != nextLine {
						t.Errorf("block starts at line %d, want %d", firstLine, nextLine)
					}
					nextLine += strings.Count(text, "\n")
					joined.WriteString(text)
					return parseSQLBlock(path, firstLine, text, collect(&got))
				})
				if err != nil {
					t.Fatal(err)
				}
				if joined.String() != content {
					t.Error("the blocks, joined, are not the file")
				}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("%d rows from the blocks, %d from ReadSQLFile", len(got), len(want))
				}
			})
		}
	}
}

// What the serial conversion refuses, the parallel one refuses with the same
// words, and leaves no file.
func TestParallelTable_refusesWhatTheSerialConversionRefuses(t *testing.T) {
	good := dumpFile3852(0, 900, 13)
	cases := map[string]string{
		"value that does not convert": strings.Replace(good, "(601,", "('x601',", 1),
		"row with a value missing":    strings.Replace(good, "(603,\"", "(\"", 1),
		"file cut mid statement":      good[:strings.Index(good, "(700,")],
		"file cut mid tuple":          good[:strings.Index(good, "(700,")+8],
	}
	// A line inside a statement that reads as the start of one: the serial
	// conversion names the token, a block cut before that line ends inside
	// a statement and says so. Refused either way.
	sameWords := map[string]bool{"line that is not a tuple": false}
	cases["line that is not a tuple"] = strings.Replace(good, "\n,(703,", "\nINSERT (703,", 1)
	if cases["line that is not a tuple"] == good {
		t.Fatal("the fixture has no row 703 inside a statement")
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			tf := table3852(t, dumpFile3852(2000, 2400, 13), content, dumpFile3852(3000, 3400, 13))
			cfg := WriterConfig{Compression: "none", RowGroupSize: 100}
			serialPath := filepath.Join(t.TempDir(), "serial.parquet")
			_, wantErr := processTable(context.Background(), tf, serialPath, cfg)
			if wantErr == nil {
				t.Fatal("the serial conversion took this dump")
			}
			for _, blockBytes := range []int{1, 600, sqlBlockBytes} {
				path := filepath.Join(t.TempDir(), "parallel.parquet")
				_, err := processTableOn(context.Background(), tf, path, cfg, pool3852(t, 4, blockBytes))
				if want, ok := sameWords[name]; err == nil || ((!ok || want) && err.Error() != wantErr.Error()) {
					t.Errorf("block=%d:\n got %v\nwant %v", blockBytes, err, wantErr)
				}
				if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
					t.Errorf("block=%d: a refused table left its file (%v)", blockBytes, statErr)
				}
			}
		})
	}
}

func TestParallelTable_missingDataFile(t *testing.T) {
	tf := table3852(t, dumpFile3852(0, 300, 13))
	tf.DataFiles = append(tf.DataFiles, filepath.Join(t.TempDir(), "gone.sql"))
	path := filepath.Join(t.TempDir(), "p.parquet")
	_, err := processTableOn(context.Background(), tf, path, WriterConfig{Compression: "none", RowGroupSize: 100}, pool3852(t, 4, 1))
	if err == nil || !strings.Contains(err.Error(), "gone.sql") {
		t.Fatalf("err = %v, want one naming the missing file", err)
	}
}

// A cancelled run ends, with the context's error, and gives its tokens back.
func TestParallelTable_cancelled(t *testing.T) {
	tf := table3852(t, dumpFile3852(0, 20000, 13))
	ctx, cancel := context.WithCancel(context.Background())
	pool := pool3852(t, 2, 1)
	done := make(chan error, 1)
	go func() {
		_, err := processTableOn(ctx, tf, filepath.Join(t.TempDir(), "p.parquet"), WriterConfig{Compression: "none", RowGroupSize: 100}, pool)
		done <- err
	}()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("a cancelled conversion did not end")
	}
}

// Many tables on one small pool, one of them refused: the others are whole,
// nothing waits forever, and every token comes back.
func TestParallelTable_tablesShareOnePool(t *testing.T) {
	pool := pool3852(t, 2, 200)
	cfg := WriterConfig{Compression: "none", RowGroupSize: 100}
	var wg sync.WaitGroup
	errs := make([]error, 12)
	paths := make([]string, len(errs))
	for i := range errs {
		content := dumpFile3852(i*1000, i*1000+800, 9)
		if i == 5 {
			content = strings.Replace(content, "(5400,", "('x',", 1)
		}
		tf := table3852(t, content, dumpFile3852(i*1000+800, i*1000+900, 9))
		paths[i] = filepath.Join(t.TempDir(), "t.parquet")
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = processTableOn(context.Background(), tf, paths[i], cfg, pool)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if i == 5 {
			if err == nil {
				t.Error("table 5 holds a value that does not convert and was taken")
			}
			continue
		}
		if err != nil {
			t.Errorf("table %d: %v", i, err)
			continue
		}
		if got := readBack3852(t, paths[i]); len(got.rows) != 900 || got.rowCount != "900" {
			t.Errorf("table %d: %d rows, footer says %q, want 900", i, len(got.rows), got.rowCount)
		}
	}
}

func TestTableWorkers(t *testing.T) {
	for value, want := range map[string]int{"": max(runtime.NumCPU(), 1), "1": 1, "6": 6, "0": max(runtime.NumCPU(), 1), "x": max(runtime.NumCPU(), 1)} {
		t.Setenv(TableWorkersEnv, value)
		if got := tableWorkers(); got != want {
			t.Errorf("%s=%q: %d workers, want %d", TableWorkersEnv, value, got, want)
		}
	}
}
