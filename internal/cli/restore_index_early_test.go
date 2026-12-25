package cli

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/dbtrail/dbtrail/internal/archive"
)

// An early copy is loaded only for an hour that has no archive from the
// same source: beside one, it is the older of the two.
func TestEarlyCopiesToLoad(t *testing.T) {
	files := []archive.ScannedFile{
		{BintrailID: "a", PartitionName: "p_2026031000"},
		{BintrailID: "a", PartitionName: "p_2026031001"},
	}
	early := []archive.ScannedFile{
		{BintrailID: "a", PartitionName: "p_2026031001"},
		{BintrailID: "a", PartitionName: "p_2026031002"},
		{BintrailID: "b", PartitionName: "p_2026031001"},
	}
	got := earlyCopiesToLoad(files, early)
	if len(got) != 2 || got[0].PartitionName != "p_2026031002" || got[1].BintrailID != "b" {
		t.Fatalf("earlyCopiesToLoad = %+v, want a/p_2026031002 and b/p_2026031001", got)
	}
	if got := earlyCopiesToLoad(files, nil); len(got) != 0 {
		t.Fatalf("with no early copies: %+v", got)
	}
}

func TestScanLocalEarly(t *testing.T) {
	root := t.TempDir()
	if got, err := scanLocalEarly(root); err != nil || len(got) != 0 {
		t.Fatalf("a root with no early folder: %+v, %v", got, err)
	}
	p, err := archive.EarlyPath(root, "src-1", "p_2026031014")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{p, p + ".tmp", filepath.Join(root, "early", "stray.parquet")} {
		if err := os.WriteFile(f, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := scanLocalEarly(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].BintrailID != "src-1" || got[0].PartitionName != "p_2026031014" ||
		got[0].LocalPath != p || got[0].LastModified.IsZero() {
		t.Fatalf("scanLocalEarly = %+v, want the one early copy with its time", got)
	}
	// The archive scan must not see it.
	if files, err := scanLocalArchive(root); err != nil || len(files) != 0 {
		t.Fatalf("scanLocalArchive read an early copy as an archive: %+v, %v", files, err)
	}
}
