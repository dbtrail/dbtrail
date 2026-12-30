package consoleapp

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbutil"
)

// A full read's conversion keeps its DuckDB working files under the working
// folder, not under the OS temp dir (#3913), and still runs on the snapshot
// lane's solo budget.
func TestFullReadCtx_scratchIsTheWorkingFolder_3913(t *testing.T) {
	stage := t.TempDir()
	s := &baselineSupervisor{ctx: context.Background(), stagingDir: stage}
	ctx := s.fullReadCtx()
	if got := duckdbutil.ScratchDirFor(ctx); filepath.Dir(got) != stage {
		t.Fatalf("scratch dir = %s, want a directory under the working folder %s", got, stage)
	}
	if want, got := duckdbutil.DefaultTuningFor(soloLaneCtx(context.Background(), laneSnapshot)), duckdbutil.DefaultTuningFor(ctx); got != want {
		t.Fatalf("tuning = %+v, want the snapshot lane's solo budget %+v", got, want)
	}
}
