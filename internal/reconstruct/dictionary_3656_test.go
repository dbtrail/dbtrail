package reconstruct

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// #3656: a table this package rewrites whole for a MySQL server gets the
// dictionaries baseline.WriterConfig.TextDictionary gives; a tail's and a
// pair's upserts, and every PostgreSQL file, do not.

func dictColumns3656(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	pf, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, rg := range pf.Metadata().RowGroups {
		for _, c := range rg.Columns {
			if slices.Contains(c.MetaData.Encoding, format.RLEDictionary) {
				seen[strings.Join(c.MetaData.PathInSchema, ".")] = true
			}
		}
	}
	var out []string
	for n := range seen {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

const dictCreate3656 = "CREATE TABLE `orders` (\n" +
	"  `id` int NOT NULL,\n" +
	"  `status` varchar(16) DEFAULT NULL,\n" +
	"  `email` varchar(64) DEFAULT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB;\n"

// The rewrite of a MySQL table from a base written before #3656 (no
// dictionary) and its changes comes out with a dictionary on the column
// whose values repeat, and holds the rows the changes say.
func TestMergeBaselineIntoParquet_textDictionary(t *testing.T) {
	cols, err := baseline.ParseSchemaText(dictCreate3656)
	if err != nil {
		t.Fatal(err)
	}
	src := t.TempDir() + "/orders.parquet"
	w, err := baseline.NewWriter(src, cols, baseline.WriterConfig{Compression: "zstd", RowGroupSize: 100,
		Metadata: map[string]string{baseline.MetaKeyCreateTableSQL: dictCreate3656,
			baseline.MetaKeyBinlogFile: "binlog.000007", baseline.MetaKeyBinlogPos: "4"}})
	if err != nil {
		t.Fatal(err)
	}
	status := []string{"paid", "shipped", "refunded"}
	for i := 1; i <= 300; i++ {
		if err := w.WriteRow([]string{strconv.Itoa(i), status[i%3], "u" + strconv.Itoa(i) + "@example.com"}, []bool{false, false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := dictColumns3656(t, src); len(got) != 0 {
		t.Fatalf("the old base has dictionaries %v", got)
	}

	changes := map[string]*query.ResultRow{
		pkStrForInt(2): {PKValues: pkStrForInt(2), EventType: event.EventUpdate,
			RowAfter: map[string]any{"id": float64(2), "status": "returned", "email": "u2@example.com"}},
		pkStrForInt(3): {PKValues: pkStrForInt(3), EventType: event.EventDelete},
		pkStrForInt(301): {PKValues: pkStrForInt(301), EventType: event.EventInsert,
			RowAfter: map[string]any{"id": float64(301), "status": "paid", "email": "u301@example.com"}},
	}
	at := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	snapDir := t.TempDir() + "/" + SnapshotDirName(at)
	srcMeta, err := baseline.ReadParquetMetadata(src)
	if err != nil {
		t.Fatal(err)
	}
	rep := &TableReport{Schema: "mydb", Table: "orders"}
	err = mergeBaselineIntoParquet(context.Background(), mergeInput{
		LocalBaselinePath: src,
		CreateTableSQL:    dictCreate3656,
		Schema:            "mydb",
		Table:             "orders",
		PKCols:            pkColsIntID(),
		Changes:           changes,
		ImageColumns:      map[string]struct{}{"id": {}, "status": {}, "email": {}},
		SawImage:          true,
		SnapshotDir:       snapDir,
		SnapshotAt:        at,
		Cut:               &query.BinlogPos{File: "binlog.000009", Pos: 4096},
		SourceBaseline:    baselineMeta{Path: src, Time: at.Add(-time.Hour), Metadata: srcMeta},
	}, rep)
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	out := snapDir + "/mydb/orders.parquet"
	if got := dictColumns3656(t, out); !slices.Equal(got, []string{"status"}) {
		t.Fatalf("rewritten table: dictionary columns %v, want [status]", got)
	}
	counts := map[string]int{}
	byID := map[int32]string{}
	for _, row := range readSnapshotRows(t, out) {
		s, _ := row["status"].(string)
		counts[s]++
		byID[row["id"].(int32)] = s
	}
	if len(byID) != 300 || byID[2] != "returned" || byID[301] != "paid" {
		t.Fatalf("rewritten rows: %d ids, id 2 %q, id 301 %q", len(byID), byID[2], byID[301])
	}
	if _, ok := byID[3]; ok {
		t.Fatal("the deleted row is in the rewritten table")
	}
	if counts["paid"] != 100 || counts["returned"] != 1 || counts["shipped"] != 100 || counts["refunded"] != 99 {
		t.Fatalf("status counts %v", counts)
	}
}

// Every writer of this package says whether its file gets text
// dictionaries: only the rewrite of a whole table does, for a MySQL
// server. A tail's or a pair's upserts with a dictionary would hold their
// rows for a sample on every refresh, in the daemon.
func TestNewParquetTableWriter_callersNameTheirTextDictionary(t *testing.T) {
	want := map[string]string{
		"tail.go":           "false",
		"tabledelta.go":     "false",
		"keptrows.go":       "false",
		"pgtail.go":         "false",
		"parquet_writer.go": "!in.PG",
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			if id, ok := call.Fun.(*ast.Ident); !ok || id.Name != "newParquetTableWriter" {
				return true
			}
			seen[name]++
			got := types.ExprString(call.Args[len(call.Args)-2])
			if w, ok := want[name]; !ok {
				t.Errorf("%s: a new caller of newParquetTableWriter; add it here with its text dictionary", fset.Position(call.Pos()))
			} else if got != w {
				t.Errorf("%s: newParquetTableWriter(..., %s, pg), want %s", fset.Position(call.Pos()), got, w)
			}
			return true
		})
	}
	for name := range want {
		if seen[name] != 1 {
			t.Errorf("%s calls newParquetTableWriter %d times, want 1", name, seen[name])
		}
	}
}
