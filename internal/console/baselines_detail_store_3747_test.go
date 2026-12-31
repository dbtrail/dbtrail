package console

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/dbtrail/dbtrail/internal/carrystore"
)

// A table carried forward through the store (#3747) is a symbolic link in
// the snapshot's folder. The snapshot's detail shows the table's own size,
// and the download carries its bytes: a link's own size is the length of the
// path it holds.
func TestBaselineFiles_aTableCarriedThroughTheStore_3747(t *testing.T) {
	t.Setenv(carrystore.Env, "store")
	dir := newDetailFixture(t)
	// The fixture's orders table came from an earlier snapshot.
	const earlier = "2026-06-10T11-55-00Z"
	orders := filepath.Join(dir, detailSnapDir, "shop", "orders.parquet")
	old := filepath.Join(dir, earlier, "shop", "orders.parquet")
	if err := os.MkdirAll(filepath.Dir(old), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(orders, old); err != nil {
		t.Fatal(err)
	}
	if stored, err := carrystore.Carry(old, orders); err != nil || !stored {
		t.Fatalf("Carry = %v, %v; want the store", stored, err)
	}

	srv := newBaselineServer(t, dir, true)
	rec, body := doServersReq(t, srv, "GET", "/api/baselines/files"+detailQuery(detailSnapAt), "")
	if rec.Code != 200 {
		t.Fatalf("code = %d, body = %s", rec.Code, body)
	}
	var got baselineFilesResponse
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Tables) != 2 || got.Tables[0].Table != "orders" || got.Tables[0].SizeBytes != 4 {
		t.Fatalf("tables = %+v, want orders with its own 4 bytes", got.Tables)
	}
	if got.Files != 4 || got.TotalBytes != 25 {
		t.Fatalf("files/bytes = %d/%d, want 4/25", got.Files, got.TotalBytes)
	}

	rec, body = doServersReq(t, srv, "GET", "/api/baselines/download"+detailQuery(detailSnapAt), "")
	if rec.Code != 200 {
		t.Fatalf("download code = %d, body = %s", rec.Code, body)
	}
	if entries := untarAll(t, body); entries[detailSnapDir+"/shop/orders.parquet"] != "aaaa" {
		t.Fatalf("the download's orders table = %q, want its bytes; entries = %v", entries[detailSnapDir+"/shop/orders.parquet"], keysOf(entries))
	}
}
