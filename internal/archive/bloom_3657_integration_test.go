//go:build integration

package archive

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3657: a partition archived by ArchivePartition carries a bloom filter on
// pk_values that holds the keys it archived.
func TestArchivePartition_bloomFilterOnPKValues(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)

	ts := "2026-02-19 14:00:00"
	for _, pk := range []string{"1", "2", "Ab", `3|x\|y`} {
		testutil.InsertEvent(t, db, "binlog.000001", 100, 200, ts, nil, "mydb", "orders", 1, pk,
			nil, nil, []byte(`{"id":1}`))
	}

	outPath := filepath.Join(t.TempDir(), "events.parquet")
	if _, err := ArchivePartition(context.Background(), db, dbName, "p_future", outPath, "zstd"); err != nil {
		t.Fatalf("ArchivePartition: %v", err)
	}
	filters := pkFilters(t, openParquet(t, outPath))
	if len(filters) != 1 {
		t.Fatalf("row groups = %d, want 1", len(filters))
	}
	for _, k := range []string{"1", "2", "Ab", `3|x\|y`} {
		if !bloomHas(t, filters[0], k) {
			t.Errorf("archived key %q: the filter says absent", k)
		}
	}
	for _, k := range []string{"3", "ab", "4"} {
		if bloomHas(t, filters[0], k) {
			t.Errorf("key %q was not archived: the filter says present", k)
		}
	}
}
