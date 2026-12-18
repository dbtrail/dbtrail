package archive

import (
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// #3655: an archive file is written with row groups of
// baseline.DefaultRowGroupSize.
func TestArchiveWriterConfig(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.FixedZone("x", -5*3600))
	cfg := archiveWriterConfig("p_2026121615", "zstd", now)
	if cfg.RowGroupSize != baseline.DefaultRowGroupSize {
		t.Errorf("RowGroupSize = %d, want %d", cfg.RowGroupSize, baseline.DefaultRowGroupSize)
	}
	if cfg.Compression != "zstd" {
		t.Errorf("Compression = %q", cfg.Compression)
	}
	for k, want := range map[string]string{
		"bintrail.archive.partition": "p_2026121615",
		"bintrail.archive.timestamp": "2026-12-16T15:00:00Z",
		"bintrail.archive.version":   "1.0.0",
	} {
		if got := cfg.Metadata[k]; got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
}
