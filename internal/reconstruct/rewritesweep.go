package reconstruct

import (
	"log/slog"
	"time"
)

// What the rewrite job (#3681, step 4) needs to sweep its staging root
// without reading the stage builder's internals.

// SweepStageWorkDirs removes the working directories StageRewrite left in dir,
// one <root>/<schema>/<table>/ of a staging root, that no process holds: a
// killed job's. A directory a live StageRewrite holds is locked and stays, as
// does anything that is not a working directory. Never an error: what it
// cannot list or remove is logged and left.
func SweepStageWorkDirs(dir string) {
	sweepWorkDirsIn(dir, "the rewrite staging directory "+dir, slog.LevelDebug, workDirHost(), time.Now().Add(-workDirLegacyIdle))
}

// ParseStageDirName reads the name of a finished stage's directory
// (StageDir's last element) back to the chain start and pair it is of; ok is
// false for any other name, a working directory's included.
func ParseStageDirName(name string) (chainStart time.Time, seq int, ok bool) {
	return parseStageDirName(name)
}
