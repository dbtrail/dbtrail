package keyidx

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbutil"
)

// A build under a context that names a scratch folder (a full read's
// working folder) writes its sorted working file there, not under the OS
// temp dir (#3913).
func TestBuild_workingFileGoesToTheNamedFolder_3913(t *testing.T) {
	parent := t.TempDir()
	ctx := duckdbutil.WithScratchParent(context.Background(), parent)

	base := writeBase(t, "SELECT (i * 7919 % 10007)::INTEGER AS id FROM range(10000) r(i) ORDER BY hash(i)", 1000)
	var seen []string
	blockHook = func() {
		found, _ := filepath.Glob(filepath.Join(parent, "*", "keyidx-sorted-*"))
		seen = append(seen, found...)
	}
	t.Cleanup(func() { blockHook = nil })

	res, err := Build(ctx, base, []string{"id"}, duckdbutil.DefaultTuning())
	if err != nil || res.Skipped != "" {
		t.Fatalf("Build: %v, skipped %q", err, res.Skipped)
	}
	if len(seen) == 0 {
		t.Fatalf("no sorted working file under %s while the index was written", parent)
	}
	if dir := duckdbutil.ScratchDirFor(ctx); !strings.HasPrefix(seen[0], dir+string(filepath.Separator)) {
		t.Fatalf("working file %s is not in this process's directory %s", seen[0], dir)
	}
	if left, _ := filepath.Glob(filepath.Join(parent, "*", "keyidx-sorted-*")); len(left) != 0 {
		t.Fatalf("working file left behind: %v", left)
	}
}
