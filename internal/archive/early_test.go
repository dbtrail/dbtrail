package archive

import (
	"path/filepath"
	"testing"
)

func TestEarlyPathRoundTrip(t *testing.T) {
	p, err := EarlyPath("/stage/srv", "abc-123", "p_2026021914")
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join("/stage/srv", "early", "source=abc-123", "date=2026-02-19", "hour=14", "events.parquet")
	if p != want {
		t.Fatalf("EarlyPath = %q, want %q", p, want)
	}
	id, part := ParseEarlyPath(p)
	if id != "abc-123" || part != "p_2026021914" {
		t.Fatalf("ParseEarlyPath = (%q, %q)", id, part)
	}
	if _, err := EarlyPath("/stage", "abc", "p_future"); err == nil {
		t.Fatal("EarlyPath accepted p_future")
	}
}

// An early copy must be invisible to everything that scans for archives, and
// an archive must not be taken for an early copy.
func TestEarlyPathIsNotAnArchivePath(t *testing.T) {
	early, err := EarlyPath("prefix", "abc-123", "p_2026021914")
	if err != nil {
		t.Fatal(err)
	}
	if id, part := ParseArchivePath(early); id != "" || part != "" {
		t.Fatalf("ParseArchivePath read an early copy as an archive: (%q, %q)", id, part)
	}
	regular := "prefix/bintrail_id=abc-123/event_date=2026-02-19/event_hour=14/events.parquet"
	if id, part := ParseEarlyPath(regular); id != "" || part != "" {
		t.Fatalf("ParseEarlyPath read an archive as an early copy: (%q, %q)", id, part)
	}
	for _, p := range []string{
		"early/source=a/date=2026-02-19/hour=24/events.parquet",
		"early/source=a/date=2026-02-19/hour=14/events.parquet.tmp",
		"nearly/source=a/date=2026-02-19/hour=14/events.parquet",
		"early/source=a/date=2026-02-19/events.parquet",
	} {
		if id, _ := ParseEarlyPath(p); id != "" {
			t.Errorf("ParseEarlyPath accepted %q", p)
		}
	}
	if id, part := ParseEarlyPath("early/source=a/date=2026-02-19/hour=03/events.parquet"); id != "a" || part != "p_2026021903" {
		t.Errorf("ParseEarlyPath at the root of a prefix = (%q, %q)", id, part)
	}
}
