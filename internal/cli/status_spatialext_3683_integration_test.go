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

// TestRunStatus_extensionsOnlyWhenTheBinaryAsks (#3683): through the real
// command, `status` prints the DuckDB extensions section, in both formats,
// only when the binary set StatusExtensions (the core one does); with it nil
// (bintrail-pg) neither the section nor the JSON field appears.
func TestRunStatus_extensionsOnlyWhenTheBinaryAsks(t *testing.T) {
	// The home folder is what this test is about: no shared folder, even on
	// a machine that has a /var/lib/dbtrail-duckdb.
	sharedPrev := duckdbext.SetSystemDir("")
	t.Cleanup(func() { duckdbext.SetSystemDir(sharedPrev) })
	ctx := context.Background()
	index, name := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, index, 4, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := indexer.EnsureSchema(index); err != nil {
		t.Fatal(err)
	}
	saved := struct {
		dsn, format, baselineDir string
		failOnGap, ack           bool
		hook                     func() []duckdbext.Result
	}{stIndexDSN, stFormat, stBaselineDir, stFailOnGap, stAckCaptureSkips, StatusExtensions}
	t.Cleanup(func() {
		stIndexDSN, stFormat, stBaselineDir = saved.dsn, saved.format, saved.baselineDir
		stFailOnGap, stAckCaptureSkips, StatusExtensions = saved.failOnGap, saved.ack, saved.hook
	})
	stIndexDSN, stBaselineDir, stFailOnGap, stAckCaptureSkips = testutil.IntegrationDSN(name), "", false, false
	statusCmd.SetContext(ctx)
	run := func(format string) string {
		stFormat = format
		return captureStdout(t, func() {
			if err := runStatus(statusCmd, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
	type doc struct {
		Exts []duckdbext.Result `json:"duckdb_extensions"`
	}

	const p = "/srv/ext/v1.5.6/linux_arm64/spatial.duckdb_extension"
	r := duckdbext.Result{Name: "spatial", State: duckdbext.StateMissing, Path: p, From: duckdbext.FromHome}
	StatusExtensions = func() []duckdbext.Result { return []duckdbext.Result{r} }
	out := run("text")
	for _, w := range []string{"=== DuckDB extensions (this machine) ===", "  spatial: not installed: looked for " + p + "; folder from HOME"} {
		if !strings.Contains(out, w) {
			t.Errorf("text report lacks %q:\n%s", w, out)
		}
	}
	var got doc
	if err := json.Unmarshal([]byte(run("json")), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Exts) != 1 || got.Exts[0] != r {
		t.Fatalf("duckdb_extensions = %+v", got.Exts)
	}

	StatusExtensions = nil
	if out := run("text"); strings.Contains(out, "DuckDB extensions") {
		t.Errorf("without the hook the section is printed:\n%s", out)
	}
	if out := run("json"); strings.Contains(out, "duckdb_extensions") {
		t.Errorf("without the hook the JSON carries the field:\n%s", out)
	}
}
