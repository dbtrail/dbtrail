package pgcompare

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// The copy's views run in the sandbox in one Exec, so they carry no COMMENT
// statements, unlike the views.sql published beside the snapshot.
func TestOpenSnapshotCopy_noComments(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "2026-04-30T03-00-00Z")
	path := filepath.Join(dir, "shop", "orders.parquet")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(path, []baseline.Column{{Name: "id", RawText: true}}, baseline.WriterConfig{Compression: "none", RowGroupSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteRow([]string{"1"}, []bool{false}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := OpenSnapshotCopy(context.Background(), nil, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(c.viewsSQL, `CREATE OR REPLACE VIEW "shop"."orders"`) {
		t.Fatalf("no view in:\n%s", c.viewsSQL)
	}
	if strings.Contains(c.viewsSQL, "COMMENT ON") {
		t.Errorf("the copy's views carry COMMENT statements:\n%s", c.viewsSQL)
	}
}
