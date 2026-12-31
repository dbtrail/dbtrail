package sqlsandbox

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/carrystore"
	"github.com/dbtrail/dbtrail/internal/views"
)

// A table carried forward through the store (#3747) is a symbolic link in
// its snapshot, and DuckDB allows a file by the folder the link leads to.
// The statement is given only the schema's folder of the snapshot, as the
// console gives it, and must still read the table: without the store's
// folder admitted, every statement on a server whose files are carried this
// way fails with "file system operations are disabled by configuration".
func TestRun_readsATableCarriedThroughTheStore_3747(t *testing.T) {
	t.Setenv(carrystore.Env, "store")
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	old := writeFixtureBaseline(t, root)
	const next = "2026-04-30T03-05-00Z"
	carried := filepath.Join(root, next, "shop", "orders.parquet")
	if err := os.MkdirAll(filepath.Dir(carried), 0o755); err != nil {
		t.Fatal(err)
	}
	if stored, err := carrystore.Carry(old, carried); err != nil || !stored {
		t.Fatalf("Carry = %v, %v; want the store", stored, err)
	}
	viewsSQL := views.Generate(views.Input{
		GeneratedAt:      time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC),
		Version:          "test",
		BaselineSource:   root,
		BaselineSnapshot: time.Date(2026, 4, 30, 3, 5, 0, 0, time.UTC),
		Baselines:        []views.BaselineTable{{Schema: "shop", Table: "orders", Path: carried}},
		OmitEvents:       true,
	})
	r := newTestRunner(t, testLimits())
	res, err := r.Run(context.Background(), Job{CopyDirs: []string{filepath.Dir(carried)}, ViewsSQL: viewsSQL, SQL: "SELECT count(*) AS n FROM shop.orders"})
	if err != nil {
		t.Fatalf("a table carried through the store: %v", err)
	}
	if res.Rows[0][0] != json.Number("2") {
		t.Errorf("rows = %#v", res.Rows)
	}
}
