package parquetquery

import (
	"path/filepath"
	"testing"

	"github.com/dbtrail/dbtrail/internal/archive"
)

// isEarlyCopyKey spells the early-copy layout out by hand; this holds it to
// the path rotation writes.
func TestIsEarlyCopyKey(t *testing.T) {
	p, err := archive.EarlyPath("", "abc-123", "p_2026021914")
	if err != nil {
		t.Fatal(err)
	}
	key := filepath.ToSlash(p)
	for _, k := range []string{key, "prefix/" + key} {
		if !isEarlyCopyKey(k) {
			t.Errorf("isEarlyCopyKey(%q) = false", k)
		}
	}
	if isEarlyCopyKey("prefix/bintrail_id=abc-123/event_date=2026-02-19/event_hour=14/events.parquet") {
		t.Error("an archive was taken for an early copy")
	}
}
