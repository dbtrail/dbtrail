package cliapp

import (
	"os/exec"
	"strings"
	"testing"
)

// TestOtherBinariesAreMongoFree: only bintrail-mongo links the MongoDB driver
// and the capture built on it (#3940), so an experimental source adds nothing to
// the binaries every other user runs.
func TestOtherBinariesAreMongoFree(t *testing.T) {
	const mod = "github.com/dbtrail/dbtrail/"
	banned := []string{mod + "internal/mongocapture", mod + "internal/mongostreamrun", mod + "internal/mongocolumns", mod + "internal/mongobaseline", "go.mongodb.org/mongo-driver"}
	for _, bin := range []string{"bintrail", "bintrail-console", "bintrail-mcp", "bintrail-pg"} {
		out, err := exec.Command("go", "list", "-deps", mod+"cmd/"+bin).CombinedOutput()
		if err != nil {
			t.Fatalf("go list -deps %s: %v\n%s", bin, err, out)
		}
		for pkg := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
			for _, b := range banned {
				if pkg == b || strings.HasPrefix(pkg, b+"/") {
					t.Errorf("cmd/%s links %s, which only cmd/bintrail-mongo may", bin, pkg)
				}
			}
		}
	}
}
