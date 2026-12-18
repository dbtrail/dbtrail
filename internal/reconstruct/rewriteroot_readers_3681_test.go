package reconstruct

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// The rewrite job (#3681, step 4) stages a table folded with its chain under
// <root>/.rewrite/<schema>/<table>/<chain start>-<seq>/, beside the snapshots.
// A finished stage holds a table file and a _SUCCESS marker, the two things a
// listing looks for in a snapshot, so every reader of the snapshots root must
// keep reading only the snapshots: a stage is not a backup until a refresh
// adopts it into one.
func TestSnapshotReaders_skipTheRewriteRoot(t *testing.T) {
	root := t.TempDir()
	put := func(p string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	snapAt := time.Date(2026, 10, 4, 12, 0, 3, 0, time.UTC)
	snap := filepath.Join(root, SnapshotDirName(snapAt))
	put(filepath.Join(snap, "shop", "orders.parquet"))
	put(filepath.Join(snap, baseline.SuccessMarker))
	// A finished stage dated AFTER the snapshot, so a reader that took it for
	// one would also take it for the newest.
	stage := filepath.Join(root, baseline.RewriteDirName, "shop", "orders",
		stageDirName(snapAt.Add(time.Hour), 14))
	put(filepath.Join(stage, "shop", "orders.parquet"))
	put(filepath.Join(stage, StagedMarkerFile))
	put(filepath.Join(stage, baseline.SuccessMarker))
	// And one directly under the root, the shape of a snapshot by marker.
	put(filepath.Join(root, baseline.RewriteDirName, "shop", "orders.parquet"))
	put(filepath.Join(root, baseline.RewriteDirName, baseline.SuccessMarker))

	ctx := context.Background()
	at, tables, err := NewestSnapshot(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	if !at.Equal(snapAt) || len(tables) != 1 || tables[0] != "shop.orders" {
		t.Errorf("NewestSnapshot = %v %v, want %v [shop.orders]", at, tables, snapAt)
	}
	files, err := ListBaselines(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Path != filepath.Join(snap, "shop", "orders.parquet") {
		t.Errorf("ListBaselines = %+v, want only the snapshot's table", files)
	}
	path, _, _, err := FindBaseline(ctx, root, "shop", "orders", snapAt.Add(48*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if path != filepath.Join(snap, "shop", "orders.parquet") {
		t.Errorf("FindBaseline = %s, want the snapshot's file", path)
	}
	if !HasLocalSnapshot(root) {
		t.Error("HasLocalSnapshot = false")
	}
	// A root holding only the rewrite root holds no snapshot.
	only := t.TempDir()
	if err := os.Rename(filepath.Join(root, baseline.RewriteDirName), filepath.Join(only, baseline.RewriteDirName)); err != nil {
		t.Fatal(err)
	}
	if HasLocalSnapshot(only) {
		t.Error("HasLocalSnapshot is true for a root that holds only staged rewrites")
	}
	if at, tables, err := NewestSnapshot(ctx, only); err != nil || !at.IsZero() || len(tables) != 0 {
		t.Errorf("NewestSnapshot over staged rewrites only = %v %v %v, want nothing", at, tables, err)
	}
}
