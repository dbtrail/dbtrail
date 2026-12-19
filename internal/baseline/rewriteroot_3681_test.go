package baseline

import (
	"os"
	"path/filepath"
	"testing"
)

// The rewrite job's staging root is one of the daemon's work directories
// directly under a snapshots root: an upload of the root leaves it out by
// name (not only by its dot, which IsLocalOnly reads), and the cleanup lists
// no snapshot in it.
func TestRewriteRoot_isTheDaemonsWorkAndNoSnapshot(t *testing.T) {
	root := t.TempDir()
	snap := mkUploadSnapshot(t, root, "2026-10-04T12-00-03Z")
	stage := filepath.Join(root, RewriteDirName, "shop", "orders", "2026-10-04T13-00-03Z-000014")
	for _, f := range []string{filepath.Join(stage, "shop", "orders.parquet"), filepath.Join(stage, SuccessMarker)} {
		if err := os.MkdirAll(filepath.Dir(f), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if !isDaemonWorkDir(root, filepath.Join(root, RewriteDirName)) {
		t.Error("isDaemonWorkDir does not name the rewrite root")
	}
	// Inside a snapshot the same name is a schema, the snapshot's data.
	if isDaemonWorkDir(snap, filepath.Join(snap, RewriteDirName)) {
		t.Error("isDaemonWorkDir names a schema of a snapshot")
	}
	snaps, err := enumerateLocalSnapshots(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(snaps) != 1 || snaps[0].name != "2026-10-04T12-00-03Z" {
		t.Errorf("enumerateLocalSnapshots = %+v, want only the snapshot", snaps)
	}
}
