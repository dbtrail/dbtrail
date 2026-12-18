package buffer

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// #3655: a buffer flush is written with row groups of
// baseline.DefaultRowGroupSize.
func TestWriteParquet_defaultRowGroups(t *testing.T) {
	buf := New(Config{MaxAge: 6 * time.Hour})
	buf.Insert(makeEvents(baseline.DefaultRowGroupSize+1, "mydb", "users", time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)))
	path := filepath.Join(t.TempDir(), "buffer.parquet")
	if _, err := WriteParquet(buf.Snapshot(), path, "none"); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, _ := f.Stat()
	pf, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		t.Fatal(err)
	}
	var got []int64
	for _, rg := range pf.Metadata().RowGroups {
		got = append(got, rg.NumRows)
	}
	if want := []int64{baseline.DefaultRowGroupSize, 1}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("row groups %v, want %v", got, want)
	}
}
