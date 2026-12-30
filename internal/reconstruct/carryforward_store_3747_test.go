//go:build linux

package reconstruct

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/carrystore"
)

// Through the store (#3747), carrying a table forward again and again leaves
// its file with ONE name and an unmoved change time: what an NFS client goes
// by to keep, or drop, every page of the file it has cached. The carried
// table still reads back as the same file with its footer.
func TestCarryForward_throughTheStoreTheFileKeepsOneName_3747(t *testing.T) {
	t.Setenv(carrystore.Env, "store")
	root := t.TempDir()
	stamps := []string{"2026-06-03T12-00-00Z", "2026-06-03T12-05-00Z", "2026-06-03T12-10-00Z", "2026-06-03T12-15-00Z"}
	src := writeProvenanceSnapshot(t, root, stamps[0], baseline.ProducerReconstruct)
	want, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}

	var first *syscall.Stat_t
	for i, stamp := range stamps[1:] {
		linked, err := carryForward(context.Background(), src, filepath.Join(root, stamp), "demo", "orders")
		if err != nil || !linked {
			t.Fatalf("carry %d: linked=%v err=%v; want no bytes copied", i+1, linked, err)
		}
		dst := filepath.Join(root, stamp, "demo", "orders.parquet")
		if !carrystore.IsStoreLink(dst) || !carrystore.IsStoreLink(src) {
			t.Fatalf("carry %d: the table is not a link into the store in both snapshots", i+1)
		}
		assertSharesInode(t, src, dst, "the carried table is another file")
		fi, err := os.Stat(dst)
		if err != nil {
			t.Fatal(err)
		}
		st := fi.Sys().(*syscall.Stat_t)
		if st.Nlink != 1 {
			t.Fatalf("carry %d: the file has %d names, want 1", i+1, st.Nlink)
		}
		if first == nil {
			first = st
		} else if st.Ctim != first.Ctim {
			t.Fatalf("carry %d: the file's change time moved (%v -> %v)", i+1, first.Ctim, st.Ctim)
		}
		got, err := os.ReadFile(dst)
		if err != nil || string(got) != string(want) {
			t.Fatalf("carry %d: the carried table does not read back as it was (%v)", i+1, err)
		}
		if _, err := baseline.ReadParquetMetadata(dst); err != nil {
			t.Fatalf("carry %d: the carried table's footer: %v", i+1, err)
		}
		src = dst
	}
	// Removing the oldest snapshots, as the cleanup does, moves nothing
	// either.
	for _, stamp := range stamps[:2] {
		if err := os.RemoveAll(filepath.Join(root, stamp)); err != nil {
			t.Fatal(err)
		}
	}
	fi, err := os.Stat(src)
	if err != nil {
		t.Fatal(err)
	}
	if st := fi.Sys().(*syscall.Stat_t); st.Nlink != 1 || st.Ctim != first.Ctim {
		t.Fatalf("after removing old snapshots: %d names, change time %v (was %v)", st.Nlink, st.Ctim, first.Ctim)
	}
}
