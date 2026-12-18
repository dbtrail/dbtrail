package byos

import (
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// #3655: a payload file is written with row groups of
// baseline.DefaultRowGroupSize.
func TestPayloadWriterConfig(t *testing.T) {
	w := NewPayloadWriter(newMemBackend(), "srv-1")
	cfg := w.writerConfig(PayloadRecord{SchemaName: "mydb", TableName: "users"})
	if cfg.RowGroupSize != baseline.DefaultRowGroupSize {
		t.Errorf("RowGroupSize = %d, want %d", cfg.RowGroupSize, baseline.DefaultRowGroupSize)
	}
	if cfg.Compression != "zstd" {
		t.Errorf("Compression = %q", cfg.Compression)
	}
	for k, want := range map[string]string{
		"bintrail.byos.server_id": "srv-1",
		"bintrail.byos.schema":    "mydb",
		"bintrail.byos.table":     "users",
	} {
		if got := cfg.Metadata[k]; got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
}
