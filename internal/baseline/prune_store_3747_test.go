package baseline

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/carrystore"
)

// A table carried forward through the store (#3747) is a link in each
// snapshot, so removing a snapshot frees none of its bytes. The cleanup
// removes the stored file once no snapshot left names it, and counts it.
func TestPruneWithProbe_removesStoredFilesNoSnapshotNames_3747(t *testing.T) {
	t.Setenv(carrystore.Env, "store")
	root := t.TempDir()
	const (
		snapA = "2026-01-01T00-00-00Z" // old → pruned
		snapB = "2026-03-01T00-00-00Z" // old → pruned
		snapC = "2026-06-25T00-00-00Z" // newest → kept
	)
	makeSnapshot(t, root, snapA, true, "shop/orders", "shop/users")
	file := func(snap, table string) string { return filepath.Join(root, snap, "shop", table+".parquet") }
	carry := func(from, to, table string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(file(to, table)), 0o755); err != nil {
			t.Fatal(err)
		}
		if stored, err := carrystore.Carry(file(from, table), file(to, table)); err != nil || !stored {
			t.Fatalf("Carry %s %s -> %s = %v, %v", table, from, to, stored, err)
		}
	}
	// orders never changes: A → B → C. users is carried to B and rewritten
	// in C, so its stored file is named by A and B only.
	carry(snapA, snapB, "orders")
	carry(snapA, snapB, "users")
	if err := WriteSuccessMarker(filepath.Join(root, snapB)); err != nil {
		t.Fatal(err)
	}
	carry(snapB, snapC, "orders")
	if err := os.WriteFile(file(snapC, "users"), []byte("users-v2"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := WriteSuccessMarker(filepath.Join(root, snapC)); err != nil {
		t.Fatal(err)
	}
	stored := func() []string {
		t.Helper()
		entries, err := os.ReadDir(filepath.Join(carrystore.Dir(root), "shop"))
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		return names
	}
	if got := stored(); len(got) != 2 {
		t.Fatalf("store before the cleanup = %v, want two files", got)
	}

	opts := PruneOptions{
		LocalDir: root,
		S3URL:    "s3://bucket/prefix",
		Retain:   7 * 24 * time.Hour,
		Now:      time.Date(2026, 6, 26, 0, 0, 0, 0, time.UTC),
	}
	probe := func(context.Context, string) (bool, error) { return true, nil }

	// A dry run removes nothing, the store included.
	dry := opts
	dry.DryRun = true
	if _, err := pruneWithProbe(context.Background(), dry, probe); err != nil {
		t.Fatal(err)
	}
	if got := stored(); len(got) != 2 {
		t.Fatalf("store after a dry run = %v, want two files", got)
	}

	res, err := pruneWithProbe(context.Background(), opts, probe)
	if err != nil {
		t.Fatalf("pruneWithProbe: %v", err)
	}
	if len(res.Pruned) != 2 {
		t.Fatalf("pruned = %v, want %s and %s", res.Pruned, snapA, snapB)
	}
	got := stored()
	if len(got) != 1 {
		t.Fatalf("store after the cleanup = %v, want only the file the kept snapshot names", got)
	}
	if b, err := os.ReadFile(file(snapC, "orders")); err != nil || string(b) != "parquet-bytes" {
		t.Fatalf("the kept snapshot's carried table reads %q, %v", b, err)
	}
	if res.ReclaimedBytes < int64(len("parquet-bytes")) {
		t.Errorf("ReclaimedBytes = %d, want at least the removed stored file's %d", res.ReclaimedBytes, len("parquet-bytes"))
	}
}
