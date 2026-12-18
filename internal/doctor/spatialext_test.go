package doctor

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
)

// TestCheckSpatialExtension: found is a pass, every other state a skip with
// the probe's own sentence; never a warning or a failure (#3683).
func TestCheckSpatialExtension(t *testing.T) {
	p := "/h/.duckdb/extensions/v1.5.6/linux_arm64/spatial.duckdb_extension"
	for _, c := range []struct {
		r    duckdbext.Result
		want CheckStatus
	}{
		{duckdbext.Result{Name: "spatial", State: duckdbext.StateFound, Path: p, From: duckdbext.FromHome}, StatusPass},
		{duckdbext.Result{Name: "spatial", State: duckdbext.StateMissing, Path: p, From: duckdbext.FromHome}, StatusSkip},
		{duckdbext.Result{Name: "spatial", State: duckdbext.StateUnreadable, Path: p, From: duckdbext.FromHome, Reason: "permission denied"}, StatusSkip},
		{duckdbext.Result{Name: "spatial", State: duckdbext.StateUnusable, Path: p, From: duckdbext.FromHome, Reason: "it was built for linux_amd64 and this build is linux_arm64"}, StatusSkip},
		{duckdbext.Result{Name: "spatial", State: duckdbext.StateUnknown, From: duckdbext.FromHome, Reason: "HOME is not set"}, StatusSkip},
	} {
		got := CheckSpatialExtension(c.r)
		if got.Name != SpatialExtensionCheckName || got.Status != c.want {
			t.Errorf("%s: %s/%s, want %s", c.r.State, got.Name, got.Status, c.want)
		}
		if !strings.HasPrefix(got.Detail, c.r.Summary()) || !strings.Contains(got.Detail, "on this machine") || !strings.Contains(got.Detail, "for information only") {
			t.Errorf("%s: detail %q", c.r.State, got.Detail)
		}
		if got.Remediation != "" || got.Optional {
			t.Errorf("%s: an informational line carries a remediation or an optional flag: %+v", c.r.State, got)
		}
	}
}
