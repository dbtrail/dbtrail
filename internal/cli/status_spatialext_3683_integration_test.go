//go:build integration

package cli

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestRunStatus_reportsTheSpatialExtension (#3683): `bintrail status` names
// the spatial extension file it looked for on this machine, in both formats,
// through the real command.
func TestRunStatus_reportsTheSpatialExtension(t *testing.T) {
	ctx := context.Background()
	index, name := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, index, 4, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := indexer.EnsureSchema(index); err != nil {
		t.Fatal(err)
	}
	t.Setenv(duckdbext.DirEnv, t.TempDir())
	want, err := duckdbext.Path("spatial")
	if err != nil {
		t.Fatal(err)
	}

	saved := struct {
		dsn, format, baselineDir string
		failOnGap, ack           bool
	}{stIndexDSN, stFormat, stBaselineDir, stFailOnGap, stAckCaptureSkips}
	t.Cleanup(func() {
		stIndexDSN, stFormat, stBaselineDir = saved.dsn, saved.format, saved.baselineDir
		stFailOnGap, stAckCaptureSkips = saved.failOnGap, saved.ack
	})
	stIndexDSN, stBaselineDir, stFailOnGap, stAckCaptureSkips = testutil.IntegrationDSN(name), "", false, false
	statusCmd.SetContext(ctx)

	stFormat = "text"
	out := captureStdout(t, func() {
		if err := runStatus(statusCmd, nil); err != nil {
			t.Fatal(err)
		}
	})
	for _, w := range []string{
		"=== DuckDB extensions (this machine) ===",
		"  spatial: not installed: looked for " + want + " (folder from " + duckdbext.DirEnv + ")",
	} {
		if !strings.Contains(out, w) {
			t.Errorf("text report lacks %q:\n%s", w, out)
		}
	}

	stFormat = "json"
	out = captureStdout(t, func() {
		if err := runStatus(statusCmd, nil); err != nil {
			t.Fatal(err)
		}
	})
	var got struct {
		Exts []duckdbext.Result `json:"duckdb_extensions"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("decode: %v\n%s", err, out)
	}
	if len(got.Exts) != 1 || got.Exts[0].Name != "spatial" || got.Exts[0].State != duckdbext.StateMissing || got.Exts[0].Path != want {
		t.Fatalf("duckdb_extensions = %+v", got.Exts)
	}
}
