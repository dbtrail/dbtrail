package statefollow

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/carrystore"
)

// A table carried forward through the store is a symbolic link in its
// snapshot (#3747). A follower must still be given it: it is listed as the
// file it names and served through the same folder, and the follower's own
// copy is a plain file.
func TestFollower_bringsATableCarriedThroughTheStore_3747(t *testing.T) {
	t.Setenv(carrystore.Env, "store")
	r := newRig(t)
	r.write("console-servers.yaml", "servers: one\n")
	t0 := time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Second)
	t1 := t0.Add(5 * time.Minute)
	first := r.snapshot(t0, map[string]string{"shop/orders.parquet": "orders v1", "shop/items.parquet": "items v1"})
	// The next refresh: orders did not change and is carried, items did.
	root := filepath.Join(r.src, copyRel)
	second := r.snapshotWith(t1, map[string]string{"shop/items.parquet": "items v2"}, func(dir string) {
		stored, err := carrystore.Carry(filepath.Join(root, first, "shop", "orders.parquet"), filepath.Join(dir, "shop", "orders.parquet"))
		if err != nil || !stored {
			t.Fatalf("Carry = %v, %v; want the store", stored, err)
		}
	})

	r.once()
	for rel, want := range map[string]string{"shop/orders.parquet": "orders v1", "shop/items.parquet": "items v2"} {
		p := filepath.Join(copyRel, second, rel)
		if got := r.read(p); got != want {
			t.Errorf("%s = %q, want %q", p, got, want)
		}
		if fi, err := os.Lstat(filepath.Join(r.dst, p)); err != nil || !fi.Mode().IsRegular() {
			t.Errorf("%s on the follower is not a plain file (%v)", p, err)
		}
	}
	if _, err := os.Stat(filepath.Join(r.dst, copyRel, carrystore.DirName)); !os.IsNotExist(err) {
		t.Errorf("the store itself was brought to the follower (%v)", err)
	}
}
