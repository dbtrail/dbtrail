//go:build integration

package doctor

import (
	"os"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestBuild_namesVillageSQL runs doctor against the test MySQL, and when that
// server is VillageSQL (the villagesql workflow starts one, #3466) the source
// connection row must name it and its code base. On any other server it
// checks the row keeps its plain line. BINTRAIL_REQUIRE_VILLAGESQL=1 (set by
// that workflow) fails instead of passing on a server that is not VillageSQL,
// so the workflow cannot go green against the wrong image.
func TestBuild_namesVillageSQL(t *testing.T) {
	testutil.SkipIfNoMySQL(t)

	r := Build(t.Context(), testutil.BaseDSN()+"/?parseTime=true", "", "", 0)
	var row *CheckResult
	for i := range r.Checks {
		if r.Checks[i].Name == SourceConnectionCheckName {
			row = &r.Checks[i]
		}
	}
	if row == nil || row.Status != StatusPass {
		t.Fatalf("no passing %q row: %+v", SourceConnectionCheckName, r.Checks)
	}
	t.Logf("%s: %s", row.Name, row.Detail)
	village := strings.HasPrefix(row.Detail, "VillageSQL ")
	if os.Getenv("BINTRAIL_REQUIRE_VILLAGESQL") == "1" && !village {
		t.Fatalf("BINTRAIL_REQUIRE_VILLAGESQL=1 and the row says %q", row.Detail)
	}
	if village && !strings.Contains(row.Detail, " on MySQL ") && !strings.Contains(row.Detail, " on Percona Server ") {
		t.Errorf("the row does not name the code base: %q", row.Detail)
	}
	if !village && !strings.HasPrefix(row.Detail, "MySQL ") {
		t.Errorf("a server that is not VillageSQL must keep the plain line: %q", row.Detail)
	}
}
