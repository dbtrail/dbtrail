package doctor

import "github.com/dbtrail/dbtrail/internal/duckdbext"

// SpatialExtensionCheckName is the line `bintrail doctor` prints about
// DuckDB's spatial extension file on this machine (#3683).
const SpatialExtensionCheckName = "DuckDB spatial extension"

// spatialExtensionNote ends every outcome: nothing in this version loads the
// extension, so no state of the file affects anything yet, and the file is
// looked for where doctor runs, which need not be where DBTrail runs.
const spatialExtensionNote = ". Checked on this machine for the user running doctor; nothing in this version loads it, so this line is for information only"

// CheckSpatialExtension reports what duckdbext.Probe found: PASS when the
// file is there and built for this engine, SKIP for every other outcome. It
// never warns or fails, because no feature uses the extension yet, and a
// warning would change the count scripts read.
func CheckSpatialExtension(r duckdbext.Result) CheckResult {
	status := StatusSkip
	if r.State == duckdbext.StateFound {
		status = StatusPass
	}
	return CheckResult{Name: SpatialExtensionCheckName, Status: status, Detail: r.Summary() + spatialExtensionNote}
}
