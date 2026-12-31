package reconstruct

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// #3655: the files this package writes for a MySQL server have row groups of
// baseline.DefaultRowGroupSize; a PostgreSQL server's keep 500,000.

func fileRowGroups(t *testing.T, path string) string {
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
	var out []int64
	for _, rg := range pf.Metadata().RowGroups {
		out = append(out, rg.NumRows)
	}
	return fmt.Sprint(out)
}

func TestParquetWriterRowGroupSize(t *testing.T) {
	if got := parquetWriterRowGroupSize(false); got != baseline.DefaultRowGroupSize {
		t.Errorf("MySQL: %d, want baseline.DefaultRowGroupSize (%d)", got, baseline.DefaultRowGroupSize)
	}
	if got := parquetWriterRowGroupSize(true); got != 500_000 {
		t.Errorf("PostgreSQL: %d, want the 500000 it had", got)
	}
}

func TestNewParquetTableWriter_rowGroupsBySource(t *testing.T) {
	cols, err := baseline.ParseSchemaText(tailOrdersDDL)
	if err != nil {
		t.Fatal(err)
	}
	rows := baseline.DefaultRowGroupSize + 1
	for _, tc := range []struct {
		pg   bool
		want string
	}{
		{false, fmt.Sprint([]int64{baseline.DefaultRowGroupSize, 1})},
		{true, fmt.Sprint([]int64{int64(rows)})},
	} {
		path := filepath.Join(t.TempDir(), "orders.parquet")
		w, err := newParquetTableWriter(path, cols, nil, false, tc.pg)
		if err != nil {
			t.Fatal(err)
		}
		for i := range rows {
			if err := w.WriteRow(map[string]any{"id": int64(i), "status": "x"}, "shop", "orders"); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if got := fileRowGroups(t, path); got != tc.want {
			t.Errorf("pg=%v: row groups %s, want %s", tc.pg, got, tc.want)
		}
	}
}

// A MySQL table's tail is written with the default row groups.
func TestTail_writesTheDefaultRowGroups(t *testing.T) {
	dir := t.TempDir()
	tail, err := NewTail("shop", "orders", tailOrdersDDL, writeTailBase(t, dir, "orders.parquet", tailOrdersDDL), tailOrdersPK)
	if err != nil {
		t.Fatal(err)
	}
	page := make([]query.ResultRow, baseline.DefaultRowGroupSize+1)
	for i := range page {
		page[i] = tailEvent(uint64(i+1), event.EventInsert, strconv.Itoa(i+1), "new", uint64(100+20*i))
	}
	if err := tail.Apply(page); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "orders.tail.1.parquet")
	if _, err := tail.WriteFile(path); err != nil {
		t.Fatal(err)
	}
	if got, want := fileRowGroups(t, path), fmt.Sprint([]int64{baseline.DefaultRowGroupSize, 1}); got != want {
		t.Errorf("row groups %s, want %s", got, want)
	}
}

// Every writer of this package says which server family its file is for:
// a refresh's pair and a MySQL tail are MySQL's, a PostgreSQL tail is
// PostgreSQL's, and the rewrite of a table follows its input. A call that
// passed the wrong one would change the other family's files without any
// test of that family failing.
func TestNewParquetTableWriter_callersNameTheirFamily(t *testing.T) {
	want := map[string]string{
		"tail.go":           "false",
		"tabledelta.go":     "false",
		"keptrows.go":       "false",
		"pgtail.go":         "true",
		"parquet_writer.go": "in.PG",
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
			arg := call.Args[len(call.Args)-1]
			var got string
			switch a := arg.(type) {
			case *ast.Ident:
				got = a.Name
			case *ast.SelectorExpr:
				if x, ok := a.X.(*ast.Ident); ok {
					got = x.Name + "." + a.Sel.Name
				}
			}
			if w, ok := want[name]; !ok {
				t.Errorf("%s: a new caller of newParquetTableWriter; add it here with its family", fset.Position(call.Pos()))
			} else if got != w {
				t.Errorf("%s: newParquetTableWriter(..., %s), want %s", fset.Position(call.Pos()), got, w)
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
